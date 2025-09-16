use anyhow::Result;
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use axum::{
    extract::{rejection::JsonRejection, Extension}, http::{HeaderMap, StatusCode}, response::{IntoResponse, Json}, routing::{get, post}, Router
};
use chrono::{Duration, Utc};
use dotenvy::dotenv;
use jsonwebtoken::{EncodingKey, Header, encode};
use rand::thread_rng;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::PgPool;
use std::env;
use std::net::SocketAddr;
use uuid::Uuid;
use validator::Validate;

#[derive(Debug, Deserialize, Validate)]
struct SigninRequest {
    #[validate(email(message = "Invalid Email"))]
    email: String,

    #[validate(length(min = 8, max = 16, message = "Invalid Password"))]
    password: String,
}

#[derive(Serialize, Deserialize)]
struct Claims {
    sub: String,
    iat: i64,
    exp: i64,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL not found!");

    let pool = PgPool::connect(&database_url).await?;

    let app = Router::new()
        .route("/health", get(health))
        .route("/signin", post(handle_sign_in))
        .layer(Extension(pool));

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    axum::serve(tokio::net::TcpListener::bind(addr).await.unwrap(), app)
        .await
        .unwrap();

    Ok(())
}

async fn health(Extension(pool): Extension<PgPool>) -> Json<serde_json::Value> {
    let res = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&pool)
        .await;

    match res {
        Ok(v) => Json(json!({ "status": "ok", "db": v })),
        Err(e) => Json(json!({ "status": "error", "db_error": format!("{}", e) })),
    }
}

async fn handle_sign_in(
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
        // build simple error map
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
                // password mismatch -> unauthorized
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

async fn create_user_and_token(
    pool: &PgPool,
    email: &str,
    password: &str,
) -> anyhow::Result<String> {
    let password_hash = hash_password(password)?;

    let user_id: Uuid = sqlx::query_scalar::<_, Uuid>(
        r#"
        INSERT INTO users (email, password_hash)
        VALUES ($1, $2)
        RETURNING id
        "#,
    )
    .bind(email)
    .bind(password_hash)
    .fetch_one(pool)
    .await?;

    let token = create_jwt(user_id)?;

    Ok(token)
}

fn hash_password(password: &str) -> anyhow::Result<String> {
    let mut rng = thread_rng();
    let salt = SaltString::generate(&mut rng);
    let argon2 = Argon2::default();
    let password_hash = argon2
        .hash_password(password.as_bytes(), &salt)
        .map_err(|e| anyhow::anyhow!(e))?
        .to_string();

    Ok(password_hash)
}

fn create_jwt(user_id: Uuid) -> anyhow::Result<String> {
    let secret = env::var("JWT_SECRET").expect("jwt secret not found");

    let iat = Utc::now().timestamp();
    let exp = (Utc::now() + Duration::days(7)).timestamp();

    let claims = Claims {
        sub: user_id.to_string(),
        iat,
        exp,
    };

    let token = encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )?;

    Ok(token)
}
