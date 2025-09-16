use axum::extract::Path;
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

    if !payload.schema.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Schema must be a JSON object" })),
        )
            .into_response();
    }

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

pub async fn get_form(
    Extension(pool): Extension<PgPool>,
    Path(form_id): Path<uuid::Uuid>,
    headers: HeaderMap,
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
    SELECT id, workflow_id, schema, created_at, updated_at FROM forms WHERE id = $1 AND owner_id = $2
    "#;

    let form = sqlx::query_as::<_, FormResponse>(query)
        .bind(form_id)
        .bind(user_id)
        .fetch_one(&pool)
        .await;

    match form {
        Ok(val) => {
            return (
                StatusCode::OK,
                Json(json!({"status": "success", "form": val})),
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

pub async fn update_form(
    Extension(pool): Extension<PgPool>,
    Path(form_id): Path<uuid::Uuid>,
    headers: HeaderMap,
    payload: Result<Json<CreateFormRequest>, JsonRejection>,
) -> impl IntoResponse {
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

    if !payload.schema.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Schema must be a JSON object" })),
        )
            .into_response();
    }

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

    let q = r#"
        UPDATE forms
        SET schema = $1, workflow_id = $2, updated_at = now()
        WHERE id = $3 AND owner_id = $4
        RETURNING id, workflow_id, schema, created_at, updated_at
    "#;

    match sqlx::query_as::<_, FormResponse>(q)
        .bind(payload.schema)
        .bind(payload.workflow_id)
        .bind(form_id)
        .bind(owner_id)
        .fetch_optional(&pool)
        .await
    {
        Ok(Some(form)) => (StatusCode::OK, Json(json!(form))).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Form not found or not owned by user" })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("db error: {}", e) })),
        )
            .into_response(),
    }
}
