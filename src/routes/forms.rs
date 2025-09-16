use axum::extract::rejection::JsonRejection;
use axum::{
    Json,
    extract::Extension,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde_json::json;
use sqlx::PgPool;

use crate::auth::get_user_from_headers;
use crate::models::forms::{CreateFormRequest, FormResponse};

pub async fn create_form(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
    payload: Result<Json<CreateFormRequest>, JsonRejection>,
) -> impl IntoResponse {
    // 1) Parse payload
    let Json(payload) = match payload {
        Ok(v) => v,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "Invalid request body" })),
            )
                .into_response();
        }
    };

    // 2) Auth
    let owner_id = match get_user_from_headers(&headers) {
        Ok(u) => u,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized" })),
            )
                .into_response();
        }
    };

    // 3) Check workflow belongs to this user
    let wf_exists = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM workflows WHERE id = $1 AND owner_id = $2",
    )
    .bind(payload.workflow_id)
    .bind(owner_id)
    .fetch_one(&pool)
    .await;

    match wf_exists {
        Ok(0) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "Workflow not found or not owned by user" })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("db error: {}", e) })),
            )
                .into_response();
        }
        _ => {}
    }

    // 4) Delete existing form for workflow (if any)
    if let Err(e) = sqlx::query("DELETE FROM forms WHERE workflow_id = $1")
        .bind(payload.workflow_id)
        .execute(&pool)
        .await
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("db error: {}", e) })),
        )
            .into_response();
    }

    // 5) Insert new form
    let q = r#"
        INSERT INTO forms (owner_id, workflow_id, schema)
        VALUES ($1, $2, $3)
        RETURNING id, workflow_id, schema, created_at, updated_at
    "#;

    match sqlx::query_as::<_, FormResponse>(q)
        .bind(owner_id)
        .bind(payload.workflow_id)
        .bind(payload.schema)
        .fetch_one(&pool)
        .await
    {
        Ok(form) => (StatusCode::CREATED, Json(json!(form))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("db error: {}", e) })),
        )
            .into_response(),
    }
}
