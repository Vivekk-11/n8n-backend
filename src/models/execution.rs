use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, sqlx::Type, Clone)]
#[sqlx(type_name = "execution_status", rename_all = "UPPERCASE")]
pub enum ExecutionStatus {
    PENDING,
    RUNNING,
    SUCCESS,
    FAILED,
}

#[derive(Debug, Serialize, Deserialize, sqlx::Type, Clone)]
#[sqlx(type_name = "execution_status", rename_all = "UPPERCASE")]
pub enum TriggeredBy {
    MANUAL,
    FORM,
    WEBHOOK
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct Execution {
    pub id: Uuid,
    pub workflow_id: Uuid,
    pub form_submission_id: Option<Uuid>,
    pub status: ExecutionStatus,
    pub triggered_by: TriggeredBy,
    pub payload: Option<serde_json::Value>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}
