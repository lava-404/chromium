use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};

use chrono::{DateTime, Utc};
use redis::AsyncCommands;
use redis::Client;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Error, Pool, Postgres};
use uuid::Uuid;

// rewrite all jobs as workflows
// introduce activities
// introduce observability for activities

// a workflow contains activities
pub type WorkflowHandler = fn(Option<Value>) -> Pin<Box<dyn Future<Output = Option<Value>> + Send>>;

pub struct Chromium {
    pub db_pool: Pool<Postgres>,
    pub redis: ConnectionManager,
    pub activities: HashMap<Uuid, WorkflowHandler>,
    pub worker_count: i32,
}
#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct Workflow {
    pub id: Uuid,
    pub workflow_name: String,
    pub status: Status,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub max_retries: Option<i32>,
    pub lease_expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct Activity {
    pub id: Uuid,
    pub workflow_id: Uuid,
    pub activity_type: String,
    pub status: Status,
    pub payload: Option<Value>,
    pub output: Option<Value>,
    pub attempt: i32,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Serialize, Deserialize, sqlx::FromRow)]
struct ActivityMessage {
    activity_id: Uuid
}

#[derive(Debug, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "status", rename_all = "PascalCase")]
#[serde(rename_all = "PascalCase")]
pub enum Status {
    Queued,
    Running,
    Completed,
    Failed,
    Retrying,
    Cancelled,
    Scheduled,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RegistrationStatus {
    Registered,
    RegistrationFailure,
}

impl Chromium {
    pub async fn new(&self, db_pool: Pool<Postgres>) -> Self {
        let client = Client::open("redis://127.0.0.1/").unwrap();

        let redis = ConnectionManager::new(client)
            .await
            .expect("Failed to connect to Redis");
        Self {
            db_pool,
            redis,
            activities: HashMap::new(),
            worker_count: 0,
        }
    }

    pub async fn start(self: Arc<Self>) {
        // spawn workers
        for _ in 0..self.worker_count {
            let chromium = Arc::clone(&self);
    
            tokio::spawn(async move {
                chromium.worker_loop().await;
            });
        }
    
        // spawn dispatcher
        let chromium = Arc::clone(&self);
    
        tokio::spawn(async move {
            chromium.dispatcher().await;
        });
    }

    // stores an in memory hashmap of the id and the function code
    pub async fn register_activity(
        &mut self,
        workflow_name: String,
        activity_type: String,
        function: WorkflowHandler,
        payload: Option<Value>,
    ) -> Result<RegistrationStatus, sqlx::Error> {
    
        // find the workflow id.
        let workflow_id: Uuid = sqlx::query_scalar(
            r#"
            SELECT workflow_id
            FROM workflows
            WHERE workflow_name = $1
            "#
        )
        .bind(&workflow_name)
        .fetch_one(&self.db_pool)
        .await?;
    
        let activity_id = Uuid::new_v4();
    

        self.activities.insert(activity_id, function);
    
        // insert activity into Postgres.
        let result = sqlx::query(
            r#"
            INSERT INTO activities (
                id,
                workflow_id,
                activity_type,
                status,
                payload
            )
            VALUES ($1, $2, $3, 'Queued', $4)
            "#
        )
        .bind(activity_id)
        .bind(workflow_id)
        .bind(&activity_type)
        .bind(payload)
        .execute(&self.db_pool)
        .await;
    
        // roll back in-memory registration if db insertion fails.
        if let Err(err) = result {
            self.activities.remove(&activity_id);
            return Err(err);
        }
    
        Ok(RegistrationStatus::Registered)
    }

    pub async fn enqueue(
        &self,
        workflow: Workflow,
    ) -> Result<Uuid, sqlx::Error> {
        sqlx::query(
            r#"
            INSERT INTO workflows (
                workflow_id,
                workflow_name,
                status,
                scheduled_at,
                created_at,
                max_retries,
                lease_expires_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            "#
        )
        .bind(workflow.id)
        .bind(workflow.workflow_name)
        .bind(workflow.status)
        .bind(workflow.scheduled_at)
        .bind(workflow.created_at)
        .bind(workflow.max_retries)
        .bind(workflow.lease_expires_at)
        .execute(&self.db_pool)
        .await?;
    
        Ok(workflow.id)
    }

    async fn claim_workflow(&self) -> Option<Workflow> {
        //checking redis queue length
        let mut redis = self.redis.clone();
        let queue_size: usize = redis
            .llen("chromium:workflows")
            .await
            .expect("Failed to get queue length");

        if queue_size < 20 {
            //fetch workflows
            let workflows: Vec<Workflow> = sqlx::query_as(
                r#"
                SELECT * FROM workflows
                WHERE status = 'Queued'::status
                ORDER BY created_at ASC
                LIMIT 20
                "#,
            )
            .fetch_all(&self.db_pool)
            .await
            .expect("Failed to fetch workflows");

            let workflow_ids: Vec<Uuid> = workflows.iter().map(|w| w.id).collect();

            // fetch activities for those workflows
            let activities: Vec<Activity> = sqlx::query_as(
                r#"
                SELECT a.*
                FROM activities a
                WHERE a.workflow_id = ANY($1)
                  AND a.status = 'Queued'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM activity_dependencies d
                      JOIN activities p
                        ON p.id = d.depends_on
                       AND p.workflow_id = d.workflow_id
                      WHERE d.activity_id = a.id
                        AND d.workflow_id = a.workflow_id
                        AND p.status <> 'Completed'
                  )
                "#,
            )
            .bind(&workflow_ids)
            .fetch_all(&self.db_pool)
            .await.expect("failed to fetch activities, 1st take");

            // push the first batch of activities queried above into the outbox
            sqlx::query(
                r#"
                INSERT INTO activity_dispatch (activity_id)
                SELECT a.id
                FROM activities a
                WHERE a.workflow_id = ANY($1)
                  AND a.status = 'Queued'
                  AND a.remaining_dependencies = 0
                ON CONFLICT (activity_id) DO NOTHING
                "#,
            )
            .bind(&workflow_ids)
            .execute(&self.db_pool)
            .await.expect("failed to push activities to outbox, first take");

            // check which activities are execution ready and push them to redis (have no dependecies/ executed dependecies)
        }

        let job_data: Option<String> = redis
            .lpop("chromium:jobs", None)
            .await
            .expect("failed to pop job from queue");
        let job: Option<Workflow> = if let Some(data) = job_data {
            Some(serde_json::from_str(&data).expect("failed to deserialize job"))
        } else {
            None
        };

        job
    }

    async fn complete_activity(
        &self,
        activity_id: Uuid,
        output: Option<Value>,
    ) -> Result<(), sqlx::Error> {
        let mut tx = self.db_pool.begin().await?;
    
        // mark activity as completed.
        let completed = sqlx::query(
            r#"
            UPDATE activities
            SET status = 'Completed',
                output = $2,
                completed_at = NOW(),
                updated_at = NOW()
            WHERE id = $1
              AND status = 'Running'
            RETURNING id
            "#
        )
        .bind(activity_id)
        .bind(output)
        .fetch_optional(&mut *tx)
        .await?;
    
        // only propagate completion if this was a real state transition.
        if completed.is_some() {
            // decrement counters of dependent activities.
            let ready_activities: Vec<Uuid> = sqlx::query_scalar(
                r#"
                UPDATE activities
                SET remaining_dependencies = remaining_dependencies - 1,
                    updated_at = NOW()
                WHERE id IN (
                    SELECT activity_id
                    FROM activity_dependencies
                    WHERE depends_on = $1
                )
                AND remaining_dependencies > 0
                RETURNING id
                "#
            )
            .bind(activity_id)
            .fetch_all(&mut *tx)
            .await?;
    
            //  insert newly ready activities into the outbox.
            for id in ready_activities {

                sqlx::query(
                    r#"
                    INSERT INTO activity_dispatch (activity_id)
                    SELECT id FROM activities
                    WHERE id = $1
                      AND remaining_dependencies = 0
                      AND status = 'Queued'
                    ON CONFLICT (activity_id) DO NOTHING
                    "#
                )
                .bind(id)
                .execute(&mut *tx)
                .await?;
            }
        }
    
        tx.commit().await?;
        Ok(())
    }

    async fn update_job_status(
        &self,
        job_id: Uuid,
        job_status: Status,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE activities SET status = $1 WHERE id = $2")
            .bind(job_status)
            .bind(job_id)
            .execute(&self.db_pool)
            .await?;

        Ok(())
    }

    async fn execute(&self, activity: ActivityMessage) -> Result<Option<Value>, sqlx::Error> {
        let function = match self.activities.get(&) {
            Some(function) => *function,
            None => {
                eprintln!("Handler not registered: {}", workflow.id);
                self.update_job_status(job.id, Status::Failed)
                    .await?;
                return Ok(None);
            }
        };

        let payload = job.payload;

        self.update_job_status(job.id, Status::Running)
            .await?;

        let fun_result = function(payload).await;

        match fun_result {
            Some(output) => {
                self.complete_activity(job.id, Some(output.clone())).await?;
                Ok(Some(output))
            }

            None => {
                self.update_job_status(job.id, Status::Failed)
                    .await?;
                Ok(None)
            }
        }
    }

    async fn worker_loop(&self) {
        loop {
            if let Some(job) = self.claim_workflow().await {
                let result = self.execute(job).await;
                match result {
                    Ok(Some(output)) => {
                        println!("{}", output)
                    }
                    Err(e) => {
                        eprintln!("{}", e);
                    }
                    Ok(None) => {}
                }
            }
        }
    }

    async fn dispatcher(&self) {
        let mut redis = self.redis.clone();
        let pending_dispatches: Vec<ActivityMessage> = sqlx::query_as(
            r#"
               SELECT * FROM activity_dispatch
               LIMIT 20
                "#,
        )
        .fetch_all(&self.db_pool)
        .await.expect("failed to get pending dispatch activities from activities 291");

        for dispatch in pending_dispatches {
            let serialized_dispatch = serde_json::to_string(&ActivityMessage {
                activity_id: dispatch.activity_id,
            }).expect("failed to serialize dispatch activity");

            let _: usize = redis
                .rpush("chromium:pending_dispatches", serialized_dispatch)
                .await.expect("failed to push into redis queue 301");

            sqlx::query(
                r#"
                    UPDATE activity_dispatch
                    SET status = 'Published',
                        published_at = NOW(),
                        attempts = attempts + 1
                    WHERE id = $1
                      AND status = 'Pending'
                    "#,
            )
            .bind(dispatch.activity_id)
            .execute(&self.db_pool)
            .await.expect("failed to publish 315");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sqlx::postgres::PgPoolOptions;

    fn successful_handler(
        payload: Option<Value>,
    ) -> Pin<Box<dyn Future<Output = Option<Value>> + Send>> {
        Box::pin(async move { Some(payload.unwrap_or(json!({}))) })
    }

    #[tokio::test]
    async fn test_complete_job_workflow() {
        // 1. Connect to PostgreSQL
        let db_pool = PgPoolOptions::new()
            .max_connections(5)
            .connect("postgresql://postgres:1VEJQT3DzOHGlSt5@db.stxylvdjqlwgoakdimvg.supabase.co:5432/postgres")
            .await
            .unwrap();

        // 2. Connect to Redis
        let client = Client::open("redis://127.0.0.1/").unwrap();

        let redis = ConnectionManager::new(client).await.unwrap();

        // 3. Clear the test queue
        let mut redis_conn = redis.clone();
        let _: () = redis_conn.del("chromium:jobs").await.unwrap();

        // Use an isolated test database!
        sqlx::query("TRUNCATE TABLE jobs")
            .execute(&db_pool)
            .await
            .unwrap();

        // 4. Initialize Chromium
        let mut chromium = Chromium {
            db_pool: db_pool.clone(),
            redis,
            activities: HashMap::new(),
            worker_count: 1,
        };

        // 5. Register handler
        chromium
            .register("test_job".to_string(), successful_handler)
            .await;

        // 6. Enqueue job
        let job_id = chromium
            .enqueue(
                "test_job".to_string(),
                Some(json!({"message": "Hello Chromium"})),
                None,
            )
            .await
            .unwrap();

        // 7. Verify initial status
        let initial_status: String =
            sqlx::query_scalar("SELECT status::text FROM jobs WHERE id = $1")
                .bind(job_id)
                .fetch_one(&db_pool)
                .await
                .unwrap();

        assert_eq!(initial_status, "Queued");

        // 8. Claim job from Redis
        let job = chromium.claim_workflow().await.unwrap();

        assert_eq!(job.id, job_id);

        // 9. Execute job
        let output = chromium.execute(job).await.unwrap();

        assert_eq!(output, Some(json!({"message": "Hello Chromium"})));

        // 10. Verify final status
        let final_status: String =
            sqlx::query_scalar("SELECT status::text FROM jobs WHERE id = $1")
                .bind(job_id)
                .fetch_one(&db_pool)
                .await
                .unwrap();

        assert_eq!(final_status, "Completed");

        println!("Complete job workflow passed!");
    }
}
