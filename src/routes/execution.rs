use std::collections::HashMap;

use crate::{
    auth::get_user_from_headers,
    execution::{
        extract_plus_token, get_workflow_nodes, lookup_reply_token, queue_execution,
        queue_resume_execution,
    },
    models::{
        execution::{Execution, ExecutionStatus, PostmarkInbound, TriggeredBy},
        webhook::WebhookFormResponse,
        workflows::{NodeKind, NodeType, Workflow},
    },
};
use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path, Query},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse},
};
use serde_json::{Map, Value, json};
use sqlx::PgPool;
use uuid::Uuid;

pub async fn send_html_form(
    Extension(pool): Extension<PgPool>,
    Path(workflow_id): Path<uuid::Uuid>,
) -> Result<Html<String>, (StatusCode, Json<serde_json::Value>)> {
    let form_query = r#"
    SELECT id, workflow_id, schema FROM forms WHERE workflow_id = $1 LIMIT 1
    "#;

    let val = sqlx::query_as::<_, WebhookFormResponse>(form_query)
        .bind(workflow_id)
        .fetch_one(&pool)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "status": "failed", "error": format!("db error: {}", e) })),
            )
        })?;

    let mut html = String::new();

    html.push_str(
        "<!doctype html>
<html>
<head>
<meta charset=\"utf-8\">
<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">
<style>
    body {
        font-family: system-ui, Helvetica, Arial, sans-serif;
        margin: 0;
        height: 100vh;
        display: flex;
        flex-direction: column;
        align-items: center;
        gap: 2rem;
        justify-content: center;
        background: #f7f7f7;
    }
    form {
        display: flex;
        flex-direction: column;
        width: 100%;
        max-width: 500px;
        padding: 24px;
        background: white;
        border-radius: 10px;
        box-shadow: 0 4px 10px rgba(0,0,0,0.1);
    }
    .checkbox-wrapper {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-top: 12px;
  cursor: pointer;
}

.checkbox-wrapper input[type=\"checkbox\"] {
  display: none; /* hide native */
}

.checkbox-custom {
  width: 18px;
  height: 18px;
  border: 2px solid #4f46e5;
  border-radius: 4px;
  display: flex;
  align-items: center;
  justify-content: center;
  transition: background 0.2s, border-color 0.2s;
}

.checkbox-wrapper input[type=\"checkbox\"]:checked + .checkbox-custom {
  background: #4f46e5;
}

.checkbox-custom::after {
  content: \"✓\";
  color: white;
  font-size: 14px;
  display: none;
}

.checkbox-wrapper input[type=\"checkbox\"]:checked + .checkbox-custom::after {
  display: block;
}

    h1 {
        text-align: center;
        margin-bottom: 20px;
    }
    label {
        margin-top: 12px;
        font-weight: 600;
    }
    input, textarea, select {
        margin-top: 6px;
        padding: 10px 14px;
        border: 1px solid #ccc;
        border-radius: 6px;
        font-size: 15px;
    }
    button {
        margin-top: 20px;
        padding: 12px 16px;
        border-radius: 6px;
        border: none;
        background: #4f46e5;
        color: white;
        font-size: 16px;
        font-weight: bold;
        cursor: pointer;
        transition: background 0.2s ease;
    }
    button:hover {
        background: #4338ca;
    }
</style>
</head>
<body>",
    );

    if let Some(title) = val.schema.get("title").and_then(|v| v.as_str()) {
        html.push_str(&format!("<h1>{}</h1>", html_escape::encode_text(title)));
    }

    html.push_str(&format!(
        "<form method=\"post\" action=\"/forms/{}/submit\">",
        val.id
    ));

    if let Some(fields) = val.schema.get("fields").and_then(|v| v.as_array()) {
        for f in fields {
            let f_type = f.get("type").and_then(|v| v.as_str()).unwrap_or("");
            let label = f.get("label").and_then(|v| v.as_str()).unwrap_or("");
            let required = f.get("required").and_then(|v| v.as_bool()).unwrap_or(false);

            if f_type != "checkbox" {
                html.push_str(&format!(
                    "<label for\"{}\">{}</label>",
                    html_escape::encode_double_quoted_attribute(label),
                    html_escape::encode_text(label)
                ));
            }

            match f_type {
                "textarea" => {
                    html.push_str(&format!(
                        "<textarea id=\"{label}\" name=\"{label}\" {req}></textarea>",
                        req = if required { "required" } else { "" }
                    ));
                }
                "checkbox" => {
                    html.push_str(&format!(
                        "
                        <label class=\"checkbox-wrapper\">
                        <input {req} type=\"checkbox\" name=\"{label}\" id=\"{label}\" value=\"1\">
                        <span class=\"checkbox-custom\"></span>
                        <span>{label}</span>
                        </label>
                        ",
                        req = if required { "required" } else { "" }
                    ));
                }
                _ => {
                    let input_type = match f_type {
                        "email" => "email",
                        "password" => "password",
                        "number" => "number",
                        "text" => "text",
                        _ => "text",
                    };
                    html.push_str(&format!(
                        "<input type=\"{itype}\" id=\"{id}\" name=\"{name}\" {req}>",
                        itype = input_type,
                        id = html_escape::encode_double_quoted_attribute(label),
                        name = html_escape::encode_double_quoted_attribute(label),
                        req = if required { "required" } else { "" }
                    ));
                }
            }
        }
    }

    let submit_label = val
        .schema
        .get("submit_label")
        .and_then(|v| v.as_str())
        .unwrap_or("Submit");

    html.push_str(&format!(
        "<button type=\"submit\">{}</button>",
        html_escape::encode_text(submit_label)
    ));

    html.push_str("</form></body></html>");

    Ok(Html(html))
}

pub async fn form_submit(
    Path(form_id): Path<uuid::Uuid>,
    headers: HeaderMap,
    Extension(pool): Extension<PgPool>,
    body: Bytes,
) -> impl IntoResponse {
    let q = "SELECT id, workflow_id, schema FROM forms WHERE id = $1 LIMIT 1";
    let form_row = match sqlx::query_as::<_, WebhookFormResponse>(q)
        .bind(form_id)
        .fetch_optional(&pool)
        .await
    {
        Ok(Some(r)) => r,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "form not found" })),
            )
                .into_response();
        }
        Err(e) => {
            eprintln!("db error fetching form: {:?}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "Something went wrong" })),
            )
                .into_response();
        }
    };

    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_lowercase();

    let parsed_json: Value = if content_type.starts_with("application/json") {
        match serde_json::from_slice::<Value>(&body) {
            Ok(v) => v,
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "invalid json" })),
                )
                    .into_response();
            }
        }
    } else if content_type.starts_with("application/x-www-form-urlencoded")
        || content_type.starts_with("text/plain")
    {
        match serde_urlencoded::from_bytes::<HashMap<String, String>>(&body) {
            Ok(map) => {
                let mut m = Map::new();
                for (k, v) in map {
                    m.insert(k, Value::String(v));
                }
                Value::Object(m)
            }
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "invalid form data" })),
                )
                    .into_response();
            }
        }
    } else {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(json!({ "error": "unsupported content-type" })),
        )
            .into_response();
    };

    let submission_map = match parsed_json {
        Value::Object(m) => m,
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "submission must be an object" })),
            )
                .into_response();
        }
    };

    if let Some(fields) = form_row.schema.get("fields").and_then(|v| v.as_array()) {
        for f in fields {
            if let (Some(label), Some(required)) = (
                f.get("label").and_then(|v| v.as_str()),
                f.get("required").and_then(|v| v.as_bool()),
            ) {
                if required {
                    let ok = submission_map
                        .get(label)
                        .map(|val| match val {
                            Value::String(s) => !s.trim().is_empty(),
                            _ => true,
                        })
                        .unwrap_or(false);

                    if !ok {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({ "error": format!("missing required field: {}", label) })),
                        )
                            .into_response();
                    }
                }
            }
        }
    }

    let execution_id = Uuid::new_v4();
    let payload = Value::Object(submission_map.clone());

    let owner_id: Uuid =
        match sqlx::query_scalar::<_, Uuid>("SELECT owner_id FROM workflows WHERE id = $1 LIMIT 1")
            .bind(form_row.workflow_id)
            .fetch_optional(&pool)
            .await
        {
            Ok(Some(o)) => o,
            Ok(None) => {
                eprintln!(
                    "workflow not found when creating execution for form {}",
                    form_id
                );
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": "workflow not found" })),
                )
                    .into_response();
            }
            Err(e) => {
                eprintln!("db error fetching workflow owner: {:?}", e);
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": "could not create execution" })),
                )
                    .into_response();
            }
        };

    if let Err(e) = sqlx::query(
        "INSERT INTO executions (id, workflow_id, status, triggered_by, owner_id, created_at)
         VALUES ($1, $2, $3, $4, $5, now())",
    )
    .bind(execution_id)
    .bind(form_row.workflow_id)
    .bind(ExecutionStatus::PENDING)
    .bind(TriggeredBy::FORM)
    .bind(owner_id)
    .execute(&pool)
    .await
    {
        eprintln!("insert execution error: {:?}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "could not create execution" })),
        )
            .into_response();
    }

    if let Err(e) = queue_execution(
        execution_id,
        form_row.workflow_id,
        Some(payload),
        TriggeredBy::FORM,
    )
    .await
    {
        eprintln!("queue error: {:?}", e);

        let _ = sqlx::query("UPDATE executions SET status = $1, finished_at = now() WHERE id = $2")
            .bind(ExecutionStatus::FAILED)
            .bind(execution_id)
            .execute(&pool)
            .await;

        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "could not enqueue execution" })),
        )
            .into_response();
    }

    (
        StatusCode::OK,
        Json(json!({ "status": "ok", "execution_id": execution_id })),
    )
        .into_response()
}

pub async fn execute_workflow(
    Path(workflow_id): Path<uuid::Uuid>,
    Query(params): Query<HashMap<String, String>>,
    Extension(pool): Extension<PgPool>,
) -> impl IntoResponse {
    let triggered_by = match params.get("trigger").map(|s| s.as_str()) {
        Some("manual") => TriggeredBy::MANUAL,
        _ => TriggeredBy::WEBHOOK,
    };

    let wf_row = match sqlx::query_as::<_, Workflow>(
        "SELECT id, owner_id, name, nodes, edges, created_at, updated_at FROM workflows WHERE id = $1",
    )
    .bind(workflow_id)
    .fetch_optional(&pool)
    .await
    {
        Ok(Some(w)) => w,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "workflow not found" })),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "internal error" })),
            )
                .into_response();
        }
    };

    let trigger_node_opt = wf_row
        .nodes
        .0
        .iter()
        .find(|node| matches!(node.data.kind, NodeKind::TRIGGER));

    let trigger_node = match trigger_node_opt {
        Some(n) => n,
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "workflow has no trigger node" })),
            )
                .into_response();
        }
    };

    if matches!(trigger_node.data.node_type, NodeType::FORM) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "workflow trigger is FORM and cannot be executed via this endpoint" })),
        )
            .into_response();
    }

    let execution_id = Uuid::new_v4();
    if let Err(e) = sqlx::query(
        "INSERT INTO executions (id, workflow_id, status, triggered_by, owner_id, created_at)
         VALUES ($1, $2, $3, $4, $5, now())",
    )
    .bind(execution_id)
    .bind(workflow_id)
    .bind(ExecutionStatus::PENDING)
    .bind(triggered_by.clone())
    .bind(wf_row.owner_id)
    .execute(&pool)
    .await
    {
        println!("Error: {:?}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "could not create execution" })),
        )
            .into_response();
    }

    if let Err(_) = queue_execution(execution_id, workflow_id, None, triggered_by.clone()).await {
        let _ = sqlx::query("UPDATE executions SET status = $1, finished_at = now() WHERE id = $2")
            .bind(ExecutionStatus::FAILED)
            .bind(execution_id)
            .execute(&pool)
            .await;

        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "could not enqueue execution" })),
        )
            .into_response();
    }

    (
        StatusCode::CREATED,
        Json(json!({
            "execution_id": execution_id,
            "status": "queued",
            "triggered_by": format!("{:?}", triggered_by)
        })),
    )
        .into_response()
}

pub async fn get_all_executions(
    headers: HeaderMap,
    Extension(pool): Extension<PgPool>,
) -> impl IntoResponse {
    let owner_id: Uuid = match get_user_from_headers(&headers) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "unauthorized" })),
            )
                .into_response();
        }
    };

    let rows = match sqlx::query_as::<_, Execution>(
        r#"
        SELECT 
            e.id,
            e.workflow_id,
            w.name as workflow_name,
            e.status,
            e.triggered_by,
            e.created_at,
            e.started_at,
            e.finished_at,
            e.owner_id
        FROM executions e
        JOIN workflows w ON e.workflow_id = w.id
        WHERE e.owner_id = $1
        ORDER BY e.created_at DESC
        "#,
    )
    .bind(owner_id)
    .fetch_all(&pool)
    .await
    {
        Ok(r) => r,
        Err(e) => {
            println!("Error: {:?}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "internal error" })),
            )
                .into_response();
        }
    };

    (StatusCode::OK, Json(json!({ "executions": rows }))).into_response()
}

pub async fn inbound_handler(
    Extension(pool): Extension<PgPool>,
    Json(payload): Json<PostmarkInbound>,
) -> () {
    let to_field = if let Some(t) = payload.To.as_deref() {
        t.to_string()
    } else if let Some(vec) = payload.ToFull.as_ref() {
        if let Some(first) = vec.get(0) {
            first.Email.clone()
        } else {
            String::new()
        }
    } else {
        String::new()
    };

    if to_field.is_empty() {
        println!("No To field in payload");
        return ();
    }

    let token = match extract_plus_token(&to_field) {
        Some(v) => v,
        None => {
            println!("To field: {to_field}");
            println!("No token found for this email!");
            return ();
        }
    };

    let token_row = match lookup_reply_token(&pool, &token).await {
        Ok(opt) => opt,
        Err(e) => {
            println!("DB error looking up token: {}", e);
            None
        }
    };

    let token_row = match token_row {
        Some(r) => r,
        None => {
            println!("No mapping found for token {}", token);
            return ();
        }
    };

    let nodes_opt = match get_workflow_nodes(&pool, token_row.workflow_id).await {
        Ok(n) => n,
        Err(e) => {
            println!("Error loading workflow nodes: {}", e);
            return ();
        }
    };

    let nodes = match nodes_opt {
        Some(n) => n,
        None => {
            println!("Workflow not found: {}", token_row.workflow_id);
            return ();
        }
    };

    let node_opt = nodes.into_iter().find(|n| n.id == token_row.node_id);

    let node = match node_opt {
        Some(n) => n,
        None => {
            println!(
                "Node {} not found in workflow {}",
                token_row.node_id, token_row.workflow_id
            );
            return ();
        }
    };

    let should_receive = node.data.wait_for_reply.unwrap_or(false)
        || node
            .data
            .email
            .as_ref()
            .and_then(|e| e.is_receive)
            .unwrap_or(false);

    if !should_receive {
        println!("Node {} is not a receive node. Ignoring.", node.id);
        return ();
    }

    let reply_text = payload
        .StrippedTextReply
        .as_ref()
        .and_then(|s| {
            if s.trim().is_empty() {
                None
            } else {
                Some(s.as_str())
            }
        })
        .map(|s| s.to_string())
        .or_else(|| {
            payload.TextBody.as_ref().and_then(|s| {
                if s.trim().is_empty() {
                    None
                } else {
                    Some(s.clone())
                }
            })
        });

    let reply_text = reply_text.unwrap_or_else(|| "<empty reply>".to_string());

    if let Err(e) = queue_resume_execution(
        token_row.execution_id,
        token_row.workflow_id,
        token_row.node_id,
        reply_text,
    )
    .await {
        println!("ERROR while calling the fucking queue execution function: {:?}", e)
    };

    ()
}
