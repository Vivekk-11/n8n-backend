use anyhow::{Result};
use axum::{routing::get, Router, response::Json, extract::Extension};
use serde_json::json;
use std::net::SocketAddr;
use std::env;
use dotenvy::dotenv;
use sqlx::PgPool;

#[tokio::main]
async fn main() -> Result<()>  {

    dotenv().ok();

    let database_url = env::var("DATABASE_URL")
    .expect("DATABASE_URL not found!");

    let pool = PgPool::connect(&database_url).await?;

    let app = Router::new()
    .route("/health", get(health))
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
