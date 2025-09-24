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
    WAITING
}

#[derive(Debug, Serialize, Deserialize, sqlx::Type, Clone)]
#[sqlx(type_name = "triggered_by", rename_all = "UPPERCASE")]
pub enum TriggeredBy {
    MANUAL,
    FORM,
    WEBHOOK,
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct Execution {
    pub id: Uuid,
    pub workflow_id: Uuid,
    pub status: ExecutionStatus,
    pub triggered_by: TriggeredBy,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub owner_id: Uuid,
}

#[derive(Debug, Deserialize)]
pub struct ToAddress {
    pub Email: String,
    pub Name: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PostmarkInbound {
    pub To: Option<String>,
    pub ToFull: Option<Vec<ToAddress>>,
    pub StrippedTextReply: Option<String>,
    pub TextBody: Option<String>,
}


#[derive(serde::Serialize)]
pub struct OkResp {
    pub ok: bool,
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct ReplyTokenRow {
    pub execution_id: Uuid,
    pub workflow_id: Uuid,
    pub node_id: String,
    pub token: String,
}
