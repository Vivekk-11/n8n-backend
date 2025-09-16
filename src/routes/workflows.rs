use axum::{
    Extension, Json,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde_json::json;
use sqlx::PgPool;

use crate::{auth::get_user_from_headers, models::workflows::WorkflowSummary};

pub async fn get_workflows(
    Extension(pool): Extension<PgPool>,
    headers: HeaderMap,
) -> impl IntoResponse {
    match get_user_from_headers(&headers) {
        Ok(val) => {
            println!("UserId: {}", val);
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
