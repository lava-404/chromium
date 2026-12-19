use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Error, Pool, Postgres};
use redis::Client;
use redis::aio::ConnectionManager;
use serde::{Serialize, Deserialize};
use uuid::Uuid;
use redis::AsyncCommands;

pub type JobHandler =
    fn(Option<Value>) -> Pin<Box<dyn Future<Output = Option<Value>> + Send>>;

pub struct Chromium {
    pub db_pool: Pool<Postgres>,
    pub redis: ConnectionManager,
    pub functions: HashMap<String, JobHandler>,
    pub worker_count: i32
}
#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
#[derive(Clone)]
pub struct Job {
    pub id: Uuid,
    pub job: String,
    pub status: JobStatus,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub payload: Option<Value>,
    pub retry_count: i64
}
#[derive(Debug, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "status", rename_all = "PascalCase")]
#[serde(rename_all = "PascalCase")]
#[derive(Clone)]
pub enum JobStatus {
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
            functions: HashMap::new(),
            worker_count: 0
        }
    }

    pub async fn start(self: Arc<Self>) {
        for _ in 0..self.worker_count {
            let chromium = Arc::clone(&self);
    
            let _ = tokio::spawn(async move {
                chromium.worker_loop().await;
            });
    
            // Store handles if you need shutdown/monitoring.
        }
    }

    pub async fn register(
        &mut self,
        function_handler: String,
        function: JobHandler,
    ) -> RegistrationStatus {
        self.functions.insert(function_handler, function);
        RegistrationStatus::Registered        
    }

    pub async fn enqueue(
        &mut self,
        function_handler: String,
        payload: Option<Value>,
        scheduled_at: Option<DateTime<Utc>>
    ) -> Result<Uuid, Error> {
        let function_id = Uuid::new_v4();

        sqlx::query(
            r#"
            INSERT INTO jobs (created_at, id, job, status, payload, scheduled_at)
            VALUES ($1, $2, $3, $4, $5, $6)
            "#
        )
        .bind(Utc::now())
        .bind(function_id)
        .bind(&function_handler)
        .bind(JobStatus::Queued)
        .bind(&payload)
        .bind(&scheduled_at)
        .execute(&self.db_pool)
        .await?;
    

        Ok(function_id)
    }

    async fn claim_job(&self) -> Option<Job> {
        //batched jobs

        let mut redis = self.redis.clone();
        let queue_size: usize = redis
        .llen("chromium:jobs")
        .await
        .expect("Failed to get queue length");
        
        if queue_size < 20 {
            let jobs: Vec<Job> = sqlx::query_as(
                r#"
                SELECT * FROM jobs
                WHERE status = 'Queued'::status
                ORDER BY created_at ASC
                LIMIT 20
                "#
            )
            .fetch_all(&self.db_pool)
            .await
            .expect("Failed to fetch jobs");
        
            for job in jobs {
                let serialized_job = serde_json::to_string(&job)
                    .expect("Failed to serialize job");
        
                let _ : usize = redis.rpush("chromium:jobs", serialized_job)
                    .await
                    .expect("Failed to push job into Redis");
            }
        }

        let job_data: Option<String> = redis.lpop("chromium:jobs", None).await.expect("failed to pop job from queue");
        let job: Option<Job> = if let Some(data) = job_data {
            Some(serde_json::from_str(&data).expect("failed to deserialize job"))
        } else {
            None
        };
        
        job
    }

    async fn execute(&self, mut job: Job) -> Result<Option<Value>, sqlx::Error> {
        let function = match self.functions.get(&job.job) {
            Some(function) => *function,
            None => {
                eprintln!("Handler not registered: {}", job.job);
                self.update_job_status(job.id, JobStatus::Failed).await?;
                return Ok(None);
            }
        };
    
        let payload = job.payload.clone();
    
        self.update_job_status(job.id, JobStatus::Running).await?;
    
        let fun_result = function(payload).await;
    
        match fun_result {
            Some(output) => {
                self.update_job_status(job.id, JobStatus::Completed).await?;
                Ok(Some(output))
            }
    
            None => {
                self.update_job_status(job.id.clone(), JobStatus::Retrying).await?;
            
                job.retry_count += 1;
            
                if job.retry_count < 3 {
                    let result = Box::pin(self.execute(job.clone())).await?;
                    return Ok(result);
                }
            
                self.update_job_status(job.id, JobStatus::Failed).await?;
                Ok(None)
            }
        }
    }

    async fn update_job_status(
        &self,
        job_id: Uuid,
        job_status: JobStatus
    ) -> Result<(), sqlx::Error> {
    
        sqlx::query(
            "UPDATE jobs SET status = $1 WHERE id = $2"
        )
        .bind(job_status)
        .bind(job_id)
        .execute(&self.db_pool)
        .await?;
    
        Ok(())
    }

    async fn worker_loop(&self) {
        loop {
            if let Some(job) = self.claim_job().await {
                let result  = self.execute(job).await;
                match result {
                    Ok(Some(output)) => {
                        println!("{}",output)
                    }
                    Err(e) => {
                        eprintln!("{}",e);
                    } 
                    Ok(None) => {
                    }
                }
            }
        }
    }


}


#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;
    use serde_json::json;

    fn successful_handler(
        payload: Option<Value>,
    ) -> Pin<Box<dyn Future<Output = Option<Value>> + Send>> {
        Box::pin(async move {
            Some(payload.unwrap_or(json!({})))
        })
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

        let redis = ConnectionManager::new(client)
            .await
            .unwrap();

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
            functions: HashMap::new(),
            worker_count: 1,
        };

        // 5. Register handler
        chromium.register(
            "test_job".to_string(),
            successful_handler,
        ).await;

        // 6. Enqueue job
        let job_id = chromium.enqueue(
            "test_job".to_string(),
            Some(json!({"message": "Hello Chromium"})),
            None,
        ).await.unwrap();

        // 7. Verify initial status
        let initial_status: String = sqlx::query_scalar(
            "SELECT status::text FROM jobs WHERE id = $1"
        )
        .bind(job_id)
        .fetch_one(&db_pool)
        .await
        .unwrap();

        assert_eq!(initial_status, "Queued");

        // 8. Claim job from Redis
        let job = chromium.claim_job().await.unwrap();

        assert_eq!(job.id, job_id);

        // 9. Execute job
        let output = chromium.execute(job).await.unwrap();

        assert_eq!(
            output,
            Some(json!({"message": "Hello Chromium"}))
        );

        // 10. Verify final status
        let final_status: String = sqlx::query_scalar(
            "SELECT status::text FROM jobs WHERE id = $1"
        )
        .bind(job_id)
        .fetch_one(&db_pool)
        .await
        .unwrap();

        assert_eq!(final_status, "Completed");

        println!("Complete job workflow passed!");
    }
}
