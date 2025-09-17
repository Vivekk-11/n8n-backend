use crate::models::auth::Claims;
use argon2::{Argon2, PasswordHasher, password_hash::SaltString};
use axum::http::HeaderMap;
use chrono::{Duration, Utc};
use jsonwebtoken::{DecodingKey, EncodingKey, Header, Validation, decode, encode};
use rand::thread_rng;
use sqlx::PgPool;
use std::env;
use uuid::Uuid;

pub async fn create_user_and_token(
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

pub fn hash_password(password: &str) -> anyhow::Result<String> {
    let mut rng = thread_rng();
    let salt = SaltString::generate(&mut rng);
    let argon2 = Argon2::default();
    let password_hash = argon2
        .hash_password(password.as_bytes(), &salt)
        .map_err(|e| anyhow::anyhow!(e))?
        .to_string();

    Ok(password_hash)
}

pub fn create_jwt(user_id: Uuid) -> anyhow::Result<String> {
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

fn decode_jwt_token(token: &str) -> Result<Uuid, anyhow::Error> {
    let secret = env::var("JWT_SECRET").expect("jwt secret not found");
    let token_data = decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &Validation::default(),
    )?;

    let sub = token_data.claims.sub;

    Ok(Uuid::parse_str(&sub)?)
}

pub fn get_user_from_headers(headers: &HeaderMap) -> Result<Uuid, anyhow::Error> {
    if let Some(auth_header) = headers.get("authorization") {
        if let Ok(auth_str) = auth_header.to_str() {
            if let Some(token) = auth_str.strip_prefix("Bearer ") {
                return decode_jwt_token(token);
            }
        }
    }

    Err(anyhow::anyhow!("No Auth Token"))
}
