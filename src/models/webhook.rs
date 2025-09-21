use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use sqlx::prelude::FromRow;
use uuid::Uuid;

#[derive(Debug, Deserialize, Serialize, FromRow)]
pub struct WebhookFormResponse {
    pub id: Uuid,
    pub schema: JsonValue,
    pub workflow_id: Uuid,
}
