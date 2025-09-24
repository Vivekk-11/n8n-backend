mod auth;
mod execution;
mod models;
mod routes;
mod send;
use anyhow::Result;
use axum::{
    Router,
    extract::Extension,
    http::{
        HeaderValue, Method,
        header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
    },
    response::Json,
    routing::{get, post, put},
};
use dotenvy::dotenv;
use serde_json::json;
use sqlx::PgPool;
use std::env;
use std::net::SocketAddr;
use tower_http::cors::CorsLayer;

use crate::{execution::start_workers, routes::{
    auth::handle_sign_in, credentials::{
        create_credentials, delete_credentials, get_all_credentials, update_credentials,
    }, execution::{execute_workflow, form_submit, get_all_executions, inbound_handler, send_html_form}, forms::{create_form, get_form, update_form}, workflows::{
        create_workflow, delete_workflow, edit_workflow, get_single_workflow, get_workflows,
    }
}};

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL not found!");

    let pool = PgPool::connect(&database_url).await?;

    start_workers(4, pool.clone()).await;

    let cors = CorsLayer::new()
        .allow_origin(HeaderValue::from_static("http://localhost:3001"))
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::OPTIONS,
            Method::DELETE,
        ])
        .allow_headers([CONTENT_TYPE, AUTHORIZATION, ACCEPT])
        .allow_credentials(true);

    let app = Router::new()
        .route("/health", get(health))
        .route("/signin", post(handle_sign_in))
        .route("/workflows", get(get_workflows).post(create_workflow))
        .route(
            "/workflows/{id}",
            get(get_single_workflow)
                .put(edit_workflow)
                .delete(delete_workflow),
        )
        .route("/workflow/execute/{workflow_id}", get(execute_workflow))
        .route("/form", post(create_form))
        .route("/form/{form_id}", get(get_form).put(update_form))
        .route("/form/user/{workflow_id}", get(send_html_form))
        .route("/forms/{form_id}/submit", post(form_submit))
        .route(
            "/credentials",
            post(create_credentials).get(get_all_credentials),
        )
        .route(
            "/credentials/{credential_id}",
            put(update_credentials).delete(delete_credentials),
        )
        .route("/executions", get(get_all_executions))
        .route("/email/inbound", post(inbound_handler))
        .layer(cors)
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
