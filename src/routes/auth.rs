use argon2::{Argon2, PasswordHash, PasswordVerifier};
use axum::{extract::rejection::JsonRejection, http::{HeaderMap, StatusCode}, response::IntoResponse, Extension, Json};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;
use validator::Validate;

use crate::{auth::{create_jwt, create_user_and_token}, models::auth::SigninRequest};

pub async fn handle_sign_in(
    Extension(pool): Extension<PgPool>,
    payload: Result<Json<SigninRequest>, JsonRejection>,
) -> impl IntoResponse {

    let Json(payload) = match payload {
        Ok(val) => val,
        Err(_) => {
             return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "status": "Failed",
                    "error": "Invalid request body",
                })),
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

    let email = payload.email.to_lowercase();
    let password = payload.password;

    match sqlx::query_as::<_, (Uuid, String)>(
        "SELECT id, password_hash FROM users WHERE email = $1",
    )
    .bind(&email)
    .fetch_optional(&pool)
    .await
    {
        Ok(Some((existing_id, stored_hash))) => {
            let parsed = match PasswordHash::new(&stored_hash) {
                Ok(p) => p,
                Err(_) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"status": "failed", "error": "Something went wrong!"})),
                    )
                        .into_response();
                }
            };

            if Argon2::default()
                .verify_password(password.as_bytes(), &parsed)
                .is_ok()
            {
                match create_jwt(existing_id).map(|t| t) {
                    Ok(token) => {
                        let body = json!({ "status": "exists", "token": token.clone() });
                        let mut headers = HeaderMap::new();
                        let cookie_value =
                            format!("token={}; HttpOnly; Secure; Path=/; Max-Age=604800", token);
                        headers.insert("Set-Cookie", cookie_value.parse().expect("valid cookie"));

                        (StatusCode::OK, (headers, Json(body))).into_response()
                    }
                    Err(_) => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({ "error": "internal_error" })),
                    )
                        .into_response(),
                }
            } else {
                (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "error": "Invalid Credentials" })),
                )
                    .into_response()
            }
        }
        Ok(None) => match create_user_and_token(&pool, &email, &password).await {
            Ok(token) => {
                let body = json!({"status": "success", "token": token.clone()});

                let mut headers = HeaderMap::new();
                let cookie_value = format!("token={}; HttpOnly; Secure; Path=/; Max-Age=604800", token);
                headers.insert("Set-Cookie", cookie_value.parse().expect("valid cookie"));

                (StatusCode::CREATED, (headers, Json(body))).into_response()
            }

            Err(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"status": "failed", "error": "Error while creating user"})),
            )
                .into_response(),
        },
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"status": "failed", "error": "Something went wrong!"})),
        )
            .into_response(),
    }
}