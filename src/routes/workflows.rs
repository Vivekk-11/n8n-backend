use axum::{
    Extension, Json,
    extract::{Path, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde_json::json;
use sqlx::PgPool;
use validator::Validate;

use crate::{
    auth::get_user_from_headers,
    models::workflows::{CreateWorkflowRequest, WorkflowResponse, WorkflowSummary},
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

    let q = r#"
        INSERT INTO workflows (owner_id, name, definition)
        VALUES ($1, $2, $3)
        RETURNING id, name, created_at, updated_at, definition
    "#;

    match sqlx::query_as::<_, WorkflowResponse>(q)
        .bind(owner_id)
        .bind(payload.name)
        .bind(&payload.workflow_json)
        .fetch_one(&pool)
        .await
    {
        Ok(wf) => (StatusCode::CREATED, Json(json!({ "workflow": wf }))).into_response(),
        Err(err) => {
            println!("Error: {}", err);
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
    SELECT id, name, definition, created_at, updated_at FROM workflows WHERE id = $1 AND owner_id = $2
    "#;

    let workflow = sqlx::query_as::<_, WorkflowResponse>(q)
        .bind(workflow_id)
        .bind(user_id)
        .fetch_one(&pool)
        .await;

    match workflow {
        Ok(val) => {
            return (
                StatusCode::OK,
                Json(json!({"status": "success", "workflow": val})),
            )
                .into_response();
        }
        Err(err) => {
            println!("Error: {:?}", err);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"status": "failed", "error": "Something went wrong!"})),
            )
                .into_response();
        }
    }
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

    let mut definition = payload.workflow_json;
    if definition.is_null() {
        definition = json!({});
    }

    let query = r#"
     UPDATE workflows
        SET name = $1, definition = $2, updated_at = now()
        WHERE id = $3 AND owner_id = $4
        RETURNING id, name, definition, created_at, updated_at
    "#;

    let workflow = sqlx::query_as::<_, WorkflowResponse>(query)
        .bind(payload.name)
        .bind(definition)
        .bind(workflow_id)
        .bind(user_id)
        .fetch_one(&pool)
        .await;

    match workflow {
        Ok(val) => {
            return (
                StatusCode::OK,
                Json(json!({"status": "success", "workflow": val})),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"status": "failed", "error": "Something went wrong!"})),
            )
                .into_response();
        }
    }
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
            return (
                StatusCode::OK,
                Json(json!({"status": "success"})),
            )
                .into_response();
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
