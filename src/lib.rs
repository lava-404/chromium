use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};

use chrono::{DateTime, Utc};
use redis::AsyncCommands;
use redis::Client;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Pool, Postgres};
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
    pub max_retries: i32,
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
struct ActivityMessage {
    dispatch_id: Uuid,
    activity_id: Uuid,
    workflow_id: Uuid,
    activity_type: String,
    payload: Option<Value>,
    max_retries: i32,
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
    pub async fn add_activity(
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
            "#,
        )
        .bind(&workflow_name)
        .fetch_one(&self.db_pool)
        .await?;

        let activity_id = Uuid::new_v4();

        self.activities.insert(activity_id, function);

        // insert activity into postgres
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
            "#,
        )
        .bind(activity_id)
        .bind(workflow_id)
        .bind(&activity_type)
        .bind(payload)
        .execute(&self.db_pool)
        .await;

        // roll back in-memory registration if db insertion fails
        if let Err(err) = result {
            self.activities.remove(&activity_id);
            return Err(err);
        }

        Ok(RegistrationStatus::Registered)
    }

    pub async fn add_workflow(&self, workflow: Workflow) -> Result<Uuid, sqlx::Error> {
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
            "#,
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

    pub async fn activate_workflows(&self) {
        self.seed_outbox().await;
    }

    async fn seed_outbox(&self) {
        // checking redis queue length
        let mut redis = self.redis.clone();
        let queue_size: usize = redis
            .llen("chromium:workflows")
            .await
            .expect("Failed to get queue length");

        if queue_size < 20 {
            // fetch workflows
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
            let _: Vec<Activity> = sqlx::query_as(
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
            .await
            .expect("failed to fetch activities, 1st take");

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
            .await
            .expect("failed to push activities to outbox, first take");
        }
    }

    async fn update_activity_status(
        &self,
        activity_id: Uuid,
        status: Status,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE activities SET status = $1 WHERE id = $2")
            .bind(status)
            .bind(activity_id)
            .execute(&self.db_pool)
            .await?;

        Ok(())
    }

    async fn worker_loop(&self) {
        let mut redis = self.redis.clone();

        loop {
            let message: Option<(String, String)> =
                match redis.blpop("chromium:pending_dispatches", 5.0).await {
                    Ok(message) => message,
                    Err(err) => {
                        eprintln!("Redis error: {err}");
                        continue;
                    }
                };

            let Some((_, data)) = message else {
                continue;
            };

            let activity: ActivityMessage = match serde_json::from_str(&data) {
                Ok(activity) => activity,
                Err(err) => {
                    eprintln!("Invalid activity message: {err}");
                    continue;
                }
            };

            match self.execute_activity(activity).await {
                Ok(Some(output)) => println!("Activity completed: {output}"),
                Ok(None) => {}
                Err(err) => eprintln!("Activity execution failed: {err}"),
            }
        }
    }

    async fn execute_activity(
        &self,
        activity: ActivityMessage,
    ) -> Result<Option<Value>, sqlx::Error> {
    
        let function = match self.activities.get(&activity.activity_id) {
            Some(function) => *function,
            None => {
                eprintln!("Activity handler not registered: {}", activity.activity_id);
                return Ok(None);
            }
        };
    
        self.update_activity_status(activity.activity_id, Status::Running)
            .await?;
    
        let fun_result = function(activity.payload).await;
    
        match fun_result {
            Some(output) => {
                self.check_dependencies(activity.activity_id, Some(output.clone()))
                    .await?;
                Ok(Some(output))
            }
    
            None => {
                self.handle_activity_failure(activity.activity_id).await?;
                Ok(None)
            }
        }
    }
    
    async fn handle_activity_failure(
        &self,
        activity_id: Uuid,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            UPDATE activities
            SET attempt = attempt + 1,
                status = CASE
                    WHEN attempt + 1 > max_retries THEN 'Failed'::status
                    ELSE 'Retrying'::status
                END,
                updated_at = NOW()
            WHERE id = $1
            "#
        )
        .bind(activity_id)
        .execute(&self.db_pool)
        .await?;
    
        Ok(())
    }

    async fn check_dependencies(
        &self,
        activity_id: Uuid,
        output: Option<Value>,
    ) -> Result<(), sqlx::Error> {
        let mut tx = self.db_pool.begin().await?;

        // mark activity as completed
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
            "#,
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
                "#,
            )
            .bind(activity_id)
            .fetch_all(&mut *tx)
            .await?;

            //  insert newly ready activities into the outbox
            for id in ready_activities {
                sqlx::query(
                    r#"
                    INSERT INTO activity_dispatch (activity_id)
                    SELECT id FROM activities
                    WHERE id = $1
                      AND remaining_dependencies = 0
                      AND status = 'Queued'
                    ON CONFLICT (activity_id) DO NOTHING
                    "#,
                )
                .bind(id)
                .execute(&mut *tx)
                .await?;
            }
        }

        tx.commit().await?;
        Ok(())
    }

    async fn dispatch_to_redis(&self) -> Result<(), sqlx::Error> {
        let mut redis = self.redis.clone();
    
        let pending_dispatches: Vec<ActivityMessage> = sqlx::query_as(
            r#"
            SELECT
                d.id AS dispatch_id,
                a.id AS activity_id,
                a.workflow_id,
                a.activity_type,
                a.payload,
                a.max_retries
            FROM activity_dispatch d
            JOIN activities a ON a.id = d.activity_id
            WHERE d.status = 'Pending'
            ORDER BY d.created_at ASC
            LIMIT 20
            "#
        )
        .fetch_all(&self.db_pool)
        .await?;
    
        for dispatch in pending_dispatches {
            let serialized_dispatch = serde_json::to_string(&dispatch)
                .expect("Failed to serialize activity message");
    
            let _: usize = redis
                .rpush("chromium:pending_dispatches", serialized_dispatch)
                .await
                .expect("Failed to push activity into Redis");
    
            sqlx::query(
                r#"
                UPDATE activity_dispatch
                SET status = 'Published',
                    published_at = NOW(),
                    attempts = attempts + 1
                WHERE id = $1
                  AND status = 'Pending'
                "#
            )
            .bind(dispatch.dispatch_id)
            .execute(&self.db_pool)
            .await?;
        }
    
        Ok(())
    }

    async fn dispatcher(&self) {
        loop {
            if let Err(err) = self.dispatch_to_redis().await {
                eprintln!("Dispatcher error: {err}");
            }

            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }
}
