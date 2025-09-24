use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use uuid::Uuid;
use validator::Validate;

#[derive(Debug, Serialize, Deserialize)]
pub enum NodeKind {
    TRIGGER,
    ACTION,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum NodeType {
    FORM,
    WEBHOOK,
    MANUAL,
    TELEGRAM,
    EMAIL,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Email {
    pub from: String,
    pub to: Option<String>,
    pub subject: JsonValue,
    pub text: JsonValue,
    pub is_receive: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Telegram {
    pub chat_id: String,
    pub text: JsonValue,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Position {
    pub x: f64,
    pub y: f64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Measured {
    pub height: u64,
    pub width: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Edge {
    pub id: String,
    pub target: String,
    pub source: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NodeData {
    pub kind: NodeKind,
    pub node_type: NodeType,
    pub email: Option<Email>,
    pub telegram: Option<Telegram>,
    pub wait_for_reply: Option<bool>
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Node {
    pub id: String,
    pub position: Position,
    pub measured: Measured,
    pub dragging: Option<bool>,
    pub selected: Option<bool>,
    pub data: NodeData,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct Workflow {
    pub id: Uuid,
    pub name: String,
    pub nodes: sqlx::types::Json<Vec<Node>>,
    pub edges: sqlx::types::Json<Vec<Edge>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub owner_id: Uuid
}

#[derive(Debug, Serialize, Deserialize, Validate)]
pub struct CreateWorkflowRequest {
    #[validate(length(min = 5, max = 12, message = "Invalid name"))]
    pub name: String,

    #[serde(default)]
    pub nodes: Vec<Node>,

    #[serde(default)]
    pub edges: Vec<Edge>,
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct WorkflowSummary {
    pub id: Uuid,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkflowResponse {
    pub id: Uuid,
    pub owner_id: Uuid,
    pub name: String,
    pub nodes: Vec<Node>,
    pub edges: Vec<Edge>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub form_data: Option<JsonValue>,
}

impl From<Workflow> for WorkflowResponse {
    fn from(row: Workflow) -> Self {
        WorkflowResponse {
            id: row.id,
            owner_id: row.owner_id,
            name: row.name,
            nodes: row.nodes.0,
            edges: row.edges.0,
            created_at: row.created_at,
            updated_at: row.updated_at,
            form_data: None,
        }
    }
}
