use crate::models::auth::{Claims};
use std::env;
use argon2::{Argon2, PasswordHasher, password_hash::SaltString};
use chrono::{Duration, Utc};
use jsonwebtoken::{encode, EncodingKey, Header};
use rand::thread_rng;
use sqlx::PgPool;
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
