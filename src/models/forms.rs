use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use chrono::{DateTime, Utc};
use sqlx::FromRow;
use uuid::Uuid;
use validator::Validate;

#[derive(Debug, Deserialize, Validate)]
pub struct CreateFormRequest {
    pub workflow_id: Uuid,
    pub schema: JsonValue,
}

#[derive(Debug, Serialize, FromRow)]
pub struct FormResponse {
    pub id: Uuid,
    pub workflow_id: Uuid,
    pub schema: JsonValue,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
