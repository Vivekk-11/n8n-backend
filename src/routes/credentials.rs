use axum::{
    Extension, Json,
    extract::rejection::JsonRejection,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde_json::json;
use sqlx::PgPool;

use crate::{
    auth::get_user_from_headers,
    models::credentials::{CreateCredentialsRequest, CredentialResponse},
};

pub async fn create_credentials(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
    payload: Result<Json<CreateCredentialsRequest>, JsonRejection>,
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
        INSERT INTO credentials (type, value, owner_id)
        VALUES ($1, $2, $3)
        RETURNING id, type, value, owner_id, created_at, updated_at
    "#;

    let res = sqlx::query_as::<_, CredentialResponse>(query)
        .bind(payload.c_type)
        .bind(payload.value)
        .bind(user_id)
        .fetch_one(&pool)
        .await;

    match res {
        Ok(credential) => {
            return (
                StatusCode::CREATED,
                Json(json!({ "status": "success", "credential": credential })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "status": "error", "message": format!("db error: {}", e) })),
            )
                .into_response();
        }
    }
}

pub async fn get_all_credentials(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let user_id = match get_user_from_headers(&headers) {
        Ok(val) => val,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"status": "failed", "msg": "You're not authorized!"})),
            )
                .into_response();
        }
    };

    let query = r#"
    SELECT * FROM credentials WHERE owner_id = $1 ORDER BY created_at DESC
    "#;

    let res = sqlx::query_as::<_, CredentialResponse>(query)
        .bind(user_id)
        .fetch_all(&pool)
        .await;

    match res {
        Ok(val) => {
            return (
                StatusCode::OK,
                Json(json!({"status": "success", "credentials": val})),
            )
                .into_response();
        }

        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"status": "failed", "msg": "Something went wrong!"})),
            )
                .into_response();
        }
    }
}
