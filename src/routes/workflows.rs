use axum::{
    Extension, Json,
    extract::{Path, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde_json::Value as JsonValue;
use serde_json::json;
use sqlx::Error as SqlxError;
use sqlx::PgPool;
use sqlx::types::Json as SqlxJson;
use validator::Validate;

use crate::{
    auth::get_user_from_headers,
    models::workflows::{CreateWorkflowRequest, Workflow, WorkflowResponse, WorkflowSummary},
};

pub async fn get_workflows(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
) -> impl IntoResponse {
    match get_user_from_headers(&headers) {
        Ok(val) => {
            let workflows = sqlx::query_as::<_, WorkflowSummary>(
                r#"
                 SELECT id, owner_id, name, created_at, updated_at FROM workflows WHERE owner_id = $1 ORDER by created_at DESC
                "#
            )
            .bind(val).fetch_all(&pool).await;

            match workflows {
                Ok(values) => {
                    return (
                        StatusCode::OK,
                        Json(json!({"status": "success", "workflows": values})),
                    )
                        .into_response();
                }
                Err(err) => {
                    println!("Error: {:?}", err);
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"status": "failed", "error": "Something went wrong"})),
                    )
                        .into_response();
                }
            }
        }
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"status": "failed", "error": "You're not authorized!"})),
            )
                .into_response();
        }
    }
}

pub async fn create_workflow(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
    payload: Result<Json<CreateWorkflowRequest>, JsonRejection>,
) -> impl IntoResponse {
    let Json(payload) = match payload {
        Ok(val) => val,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "failed", "error":  "Invalid Request!"})),
            )
                .into_response();
        }
    };

    if let Err(err) = payload.validate() {
        let mut errors = serde_json::Map::new();
        for (field, kind) in err.field_errors().iter() {
            let msgs: Vec<String> = kind
                .iter()
                .map(|fe| {
                    fe.message
                        .clone()
                        .map(|m| m.to_string())
                        .unwrap_or_else(|| "invalid".into())
                })
                .collect();
            errors.insert(field.to_string(), json!(msgs));
        }
        return (StatusCode::BAD_REQUEST, Json(json!({ "errors": errors }))).into_response();
    }

    let owner_id = match get_user_from_headers(&headers) {
        Ok(val) => val,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"status": "failed", "error": "You're not authorized"})),
            )
                .into_response();
        }
    };

    let name = payload.name;
    let nodes = payload.nodes;
    let edges = payload.edges;

    let q = r#"
        INSERT INTO workflows (owner_id, name, nodes, edges)
        VALUES ($1, $2, $3::jsonb, $4::jsonb)
        RETURNING id, name, created_at, updated_at, nodes, edges, owner_id
    "#;

    match sqlx::query_as::<_, Workflow>(q)
        .bind(owner_id)
        .bind(name)
        .bind(SqlxJson(nodes))
        .bind(SqlxJson(edges))
        .fetch_one(&pool)
        .await
    {
        Ok(row) => {
            let resp = WorkflowResponse {
                id: row.id,
                name: row.name,
                nodes: row.nodes.0,
                edges: row.edges.0,
                created_at: row.created_at,
                owner_id: row.owner_id,
                updated_at: row.updated_at,
                form_data: None,
            };

            (StatusCode::CREATED, Json(json!({ "workflow": resp }))).into_response()
        }
        Err(err) => {
            println!("Error, {:?}", err);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"status": "failed", "error":  "Something went wrong"})),
            )
                .into_response();
        }
    }
}

pub async fn get_single_workflow(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
    Path(workflow_id): Path<uuid::Uuid>,
) -> impl IntoResponse {
    let user_id = match get_user_from_headers(&headers) {
        Ok(val) => val,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"status": "failed", "error": "You're not authorized!"})),
            )
                .into_response();
        }
    };

    let q = r#"
    SELECT id, name, nodes, edges, owner_id, created_at, updated_at
    FROM workflows
    WHERE id = $1 AND owner_id = $2
    "#;

    let workflow_row_res = sqlx::query_as::<_, Workflow>(q)
        .bind(workflow_id)
        .bind(user_id)
        .fetch_one(&pool)
        .await;

    let workflow_row = match workflow_row_res {
        Ok(r) => r,
        Err(e) => match e {
            SqlxError::RowNotFound => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({"status": "failed", "error": "workflow not found"})),
                )
                    .into_response();
            }
            _ => {
                println!("Error: {:?}", e);
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"status": "failed", "error": "Something went wrong!"})),
                )
                    .into_response();
            }
        },
    };

    let mut resp: WorkflowResponse = workflow_row.into();

    let form_q = r#"
        SELECT schema
        FROM forms
        WHERE workflow_id = $1
        ORDER BY created_at ASC
        LIMIT 1
    "#;

    match sqlx::query_scalar::<_, JsonValue>(form_q)
        .bind(workflow_id)
        .fetch_optional(&pool)
        .await
    {
        Ok(Some(schema_json)) => {
            resp.form_data = Some(schema_json);
        }
        Ok(None) => {
            resp.form_data = None;
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"status": "failed", "error": "Something went wrong!"})),
            )
                .into_response();
        }
    };

    (
        StatusCode::OK,
        Json(json!({ "status": "success", "workflow": resp })),
    )
        .into_response()
}

pub async fn edit_workflow(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
    Path(workflow_id): Path<uuid::Uuid>,
    payload: Result<Json<CreateWorkflowRequest>, JsonRejection>,
) -> impl IntoResponse {
    let Json(payload) = match payload {
        Ok(val) => val,
        Err(_) => {
            println!("Payload: {:?}", payload);
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"status": "failed", "error": "Invalid Body Request!"})),
            )
                .into_response();
        }
    };

    if let Err(err) = payload.validate() {
        let mut errors = serde_json::Map::new();
        for (field, kind) in err.field_errors().iter() {
            let msgs: Vec<String> = kind
                .iter()
                .map(|fe| {
                    fe.message
                        .clone()
                        .map(|m| m.to_string())
                        .unwrap_or_else(|| "invalid".into())
                })
                .collect();
            errors.insert(field.to_string(), json!(msgs));
        }
        return (StatusCode::BAD_REQUEST, Json(json!({ "errors": errors }))).into_response();
    }

    let user_id = match get_user_from_headers(&headers) {
        Ok(val) => val,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"status": "failed", "error": "You're not authorized!"})),
            )
                .into_response();
        }
    };

    let name = payload.name;
    let nodes = payload.nodes;
    let edges = payload.edges;

    let query = r#"
        UPDATE workflows
        SET name = $1, nodes = $2::jsonb, edges = $3::jsonb, updated_at = now()
        WHERE id = $4 AND owner_id = $5
        RETURNING id, name, nodes, edges, owner_id, created_at, updated_at
    "#;

    let db_res = sqlx::query_as::<_, Workflow>(query)
        .bind(name)
        .bind(SqlxJson(nodes))
        .bind(SqlxJson(edges))
        .bind(workflow_id)
        .bind(user_id)
        .fetch_one(&pool)
        .await;

    let db_row = match db_res {
        Ok(r) => r,
        Err(e) => match e {
            SqlxError::RowNotFound => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({"status": "failed", "error": "workflow not found"})),
                )
                    .into_response();
            }
            _ => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"status": "failed", "error": "Something went wrong!"})),
                )
                    .into_response();
            }
        },
    };

    let mut resp: WorkflowResponse = db_row.into(); // requires impl From<Workflow> for WorkflowResponse

    let form_q = r#"
        SELECT schema
        FROM forms
        WHERE workflow_id = $1
        ORDER BY created_at ASC
        LIMIT 1
    "#;

    match sqlx::query_scalar::<_, JsonValue>(form_q)
        .bind(workflow_id)
        .fetch_optional(&pool)
        .await
    {
        Ok(Some(schema)) => {
            resp.form_data = Some(schema);
        }
        Ok(None) => {
            resp.form_data = None;
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"status": "failed", "error": "Something went wrong!"})),
            )
                .into_response();
        }
    }

    (
        StatusCode::OK,
        Json(json!({ "status": "success", "workflow": resp })),
    )
        .into_response()
}

pub async fn delete_workflow(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
    Path(workflow_id): Path<uuid::Uuid>,
) -> impl IntoResponse {
    let user_id = match get_user_from_headers(&headers) {
        Ok(val) => val,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"status": "failed", "error": "You're not authorized!"})),
            )
                .into_response();
        }
    };

    let query = r#"
     DELETE FROM workflows
        WHERE id = $1::uuid AND owner_id = $2::uuid
        RETURNING id
    "#;

    let workflow = sqlx::query_scalar::<_, uuid::Uuid>(query)
        .bind(workflow_id)
        .bind(user_id)
        .fetch_one(&pool)
        .await;

    match workflow {
        Ok(_) => {
            return (StatusCode::OK, Json(json!({"status": "success"}))).into_response();
        }
        Err(err) => {
            println!("error: {:?}", err);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"status": "failed", "error": "Something went wrong!"})),
            )
                .into_response();
        }
    }
}
