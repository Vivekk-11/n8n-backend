use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{prelude::FromRow, Type};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, Type)]
#[sqlx(type_name = "credential_type")]
#[serde(rename_all = "UPPERCASE")]
pub enum CredentialType {
    EMAIL,
    TELEGRAM,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateCredentialsRequest {
    pub cred_type: CredentialType,
    pub value: String,
}

#[derive(Debug, Deserialize, Serialize, FromRow)]
pub struct CredentialResponse {
    pub cred_type: CredentialType,
    pub value: String,
    pub id: uuid::Uuid,
    pub owner_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
