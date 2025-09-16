use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};
use serde_json::Value as JsonValue;
use uuid::Uuid;
use validator::Validate;

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct WorkflowSummary {
    pub id: Uuid,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize, Validate)]
pub struct CreateWorkflowRequest {
    #[validate(length(min = 5, max = 10, message = "Invalid name"))]
    pub name: String,

    #[serde(default)]
    pub workflow_json: JsonValue
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct WorkflowResponse {
    pub id: Uuid,
    pub name: String,

    pub definition: Option<JsonValue>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>
}
