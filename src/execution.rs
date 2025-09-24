use std::{env, sync::Arc, time::Duration};

use crate::models::{
    credentials::{CredentialResponse, CredentialType},
    execution::{ExecutionStatus, ReplyTokenRow, TriggeredBy},
    webhook::WebhookFormResponse,
    workflows::{Node, NodeKind, NodeType, Workflow},
};
use crate::send::{send_email, send_telegram};
use anyhow::Result;
use redis::{AsyncCommands, Client, aio::MultiplexedConnection};
use regex::Regex;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::Semaphore;
use uuid::Uuid;

const MAX_CONCURRENCY: usize = 50;

pub async fn queue_execution(
    execution_id: Uuid,
    workflow_id: Uuid,
    payload: Option<Value>,
    triggered_by: TriggeredBy,
) -> Result<()> {
    let job = if matches!(triggered_by, TriggeredBy::FORM) {
        json!({
            "execution_id": execution_id.to_string(),
            "workflow_id": workflow_id.to_string(),
            "triggered_by": triggered_by,
            "payload": payload,
        })
    } else {
        json!({
            "execution_id": execution_id.to_string(),
            "workflow_id": workflow_id.to_string(),
            "triggered_by": triggered_by,
        })
    };

    let job_str = serde_json::to_string(&job)?;

    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());
    let client = Client::open(redis_url.as_str())?;
    let mut conn: MultiplexedConnection = client.get_multiplexed_async_connection().await?;
    let _: () = conn.lpush("executions", job_str).await?;

    Ok(())
}

pub async fn start_workers(worker_count: usize, pool: PgPool) {
    let sem = Arc::new(Semaphore::new(MAX_CONCURRENCY));

    for _ in 0..worker_count {
        let pool = pool.clone();
        let sem_clone = sem.clone();

        tokio::spawn(async move {
            let redis_url =
                env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());

            let client = match Client::open(redis_url.as_str()) {
                Ok(c) => c,
                Err(_) => {
                    return;
                }
            };

            let mut conn: MultiplexedConnection =
                match client.get_multiplexed_async_connection().await {
                    Ok(c) => c,
                    Err(_) => {
                        return;
                    }
                };

            loop {
                let res: Result<Option<(String, String)>, redis::RedisError> =
                    conn.brpop("executions", 0.0).await;

                match res {
                    Ok(Some((_q, job_str))) => {
                        let job_json: Value = match serde_json::from_str(&job_str) {
                            Ok(v) => v,
                            Err(_) => {
                                eprintln!("Invalid job JSON: {}", job_str);
                                continue;
                            }
                        };

                        let permit = match sem_clone.clone().acquire_owned().await {
                            Ok(p) => p,
                            Err(_) => {
                                return;
                            }
                        };

                        let pool_for_job = pool.clone();

                        tokio::spawn(async move {
                            let job_type = job_json
                                .get("job_type")
                                .and_then(|v| v.as_str())
                                .unwrap_or("NORMAL");

                            let result = if job_type == "RESUME" {
                                let execution_id = job_json["execution_id"]
                                    .as_str()
                                    .and_then(|s| Uuid::parse_str(s).ok())
                                    .expect("missing execution_id");

                                let workflow_id = job_json["workflow_id"]
                                    .as_str()
                                    .and_then(|s| Uuid::parse_str(s).ok())
                                    .expect("missing workflow_id");

                                let node_id = job_json["resume_from_node_id"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string();

                                let reply_text =
                                    job_json["reply_text"].as_str().unwrap_or("").to_string();

                                process_job_resume(
                                    execution_id,
                                    workflow_id,
                                    node_id,
                                    Some(reply_text),
                                    pool_for_job,
                                )
                                .await
                            } else {
                                process_job(job_json, pool_for_job).await
                            };

                            if let Err(e) = result {
                                eprintln!("Worker error: {}", e);
                            }

                            drop(permit);
                        });
                    }

                    Ok(None) => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }

                    Err(_) => {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                }
            }
        });
    }
}

pub async fn process_job(job: Value, pool_for_job: PgPool) -> Result<()> {
    let execution_id_str = job
        .get("execution_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("missing execution_id"))?;
    let workflow_id_str = job
        .get("workflow_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("missing workflow_id"))?;
    let triggered_by: TriggeredBy = serde_json::from_value(
        job.get("triggered_by")
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing triggered_by"))?,
    )?;

    let payload = job.get("payload").cloned().unwrap_or(Value::Null);

    let execution_id = Uuid::parse_str(execution_id_str)?;
    let workflow_id = Uuid::parse_str(workflow_id_str)?;

    let exists: Option<bool> = sqlx::query_scalar("SELECT true FROM executions WHERE id = $1")
        .bind(execution_id)
        .fetch_optional(&pool_for_job)
        .await?;

    if exists.is_none() {
        return Err(anyhow::anyhow!("no execution row found: {}", execution_id));
    }

    sqlx::query("UPDATE executions SET status = $1, started_at = now() WHERE id = $2")
        .bind(ExecutionStatus::RUNNING)
        .bind(execution_id)
        .execute(&pool_for_job)
        .await?;

    let wf_row = sqlx::query_as::<_, Workflow>(
        "SELECT id, owner_id, name, nodes, edges, created_at, updated_at FROM workflows WHERE id = $1"
    )
    .bind(workflow_id)
    .fetch_optional(&pool_for_job)
    .await?;

    let workflow = match wf_row {
        Some(w) => w,
        None => {
            let err_text = format!("workflow not found: {}", workflow_id);
            println!("ERROR: {}", err_text);
            let _ =
                sqlx::query("UPDATE executions SET status = $1, finished_at = now() WHERE id = $2")
                    .bind(ExecutionStatus::FAILED)
                    .bind(execution_id)
                    .execute(&pool_for_job)
                    .await;
            return Err(anyhow::anyhow!(err_text));
        }
    };

    let owner_id = workflow.owner_id;
    let nodes = workflow.nodes.0;

    let mut node_results: Vec<Value> = Vec::new();

    for node in nodes.into_iter() {
        if let NodeKind::ACTION = node.data.kind {
            let node_result = run_node(
                &node,
                workflow_id,
                execution_id,
                owner_id,
                &triggered_by,
                &payload,
                &pool_for_job,
            )
            .await?;

            node_results.push(node_result.clone());

            if let Some(status) = node_result.get("status").and_then(|v| v.as_str()) {
                match status {
                    "ok" => {}
                    "paused" | "pause" => {
                        println!(
                            "Execution {} paused again at node {}",
                            execution_id, node.id
                        );
                        return Ok(());
                    }
                    "error" => {
                        let err_text = node_result
                            .get("error")
                            .and_then(|v| v.as_str())
                            .unwrap_or("action failed");
                        println!("ERROR {}", err_text);
                        let _ = sqlx::query(
                            "UPDATE executions SET status = $1, finished_at = now() WHERE id = $2",
                        )
                        .bind(ExecutionStatus::FAILED)
                        .bind(execution_id)
                        .execute(&pool_for_job)
                        .await;
                        return Err(anyhow::anyhow!("node failed: {}", err_text));
                    }
                    _ => {
                        println!("Unrecognized status!")
                    }
                }
            }
        }
    }

    sqlx::query("UPDATE executions SET status = $1, finished_at = now() WHERE id = $2")
        .bind(ExecutionStatus::SUCCESS)
        .bind(execution_id)
        .execute(&pool_for_job)
        .await?;

    Ok(())
}

async fn fetch_credential_for_owner(
    pool: &PgPool,
    owner_id: Uuid,
    cred_type: CredentialType,
) -> anyhow::Result<Option<CredentialResponse>> {
    let row = sqlx::query_as::<_, CredentialResponse>(
        "SELECT id, owner_id, cred_type, value, created_at, updated_at
         FROM credentials
         WHERE owner_id = $1 AND cred_type = $2
         LIMIT 1",
    )
    .bind(owner_id)
    .bind(cred_type)
    .fetch_optional(pool)
    .await?;

    Ok(row)
}

pub fn render_simple_template(template: &str, payload: &Value, empty_on_missing: bool) -> String {
    let re = Regex::new(r"\{\{\s*([A-Za-z0-9_-]+)\s*\}\}").unwrap();

    re.replace_all(template, |caps: &regex::Captures| {
        let key = &caps[1];
        match payload.get(key) {
            Some(val) => match val {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                Value::Bool(b) => b.to_string(),
                Value::Null => {
                    if empty_on_missing {
                        "".to_string()
                    } else {
                        caps[0].to_string()
                    }
                }
                other => {
                    if empty_on_missing {
                        "".to_string()
                    } else {
                        other.to_string()
                    }
                }
            },
            None => {
                if empty_on_missing {
                    "".to_string()
                } else {
                    caps[0].to_string()
                }
            }
        }
    })
    .into_owned()
}

fn extract_credential_key(value: &str, key: &str) -> Option<String> {
    if let Ok(json) = serde_json::from_str::<Value>(value) {
        if let Some(s) = json.get(key).and_then(|v| v.as_str()) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }

    let raw = value.trim();
    if !raw.is_empty() {
        return Some(raw.to_string());
    }

    None
}

pub async fn extract_email_from_form_by_workflow(
    pool: &PgPool,
    workflow_id: uuid::Uuid,
    payload: &Value,
) -> anyhow::Result<Option<String>> {
    let schema_opt = sqlx::query_as::<_, WebhookFormResponse>(
        r#"
        SELECT schema, id, workflow_id FROM forms WHERE workflow_id = $1
        ORDER BY created_at DESC
        LIMIT 1
        "#,
    )
    .bind(workflow_id)
    .fetch_optional(pool)
    .await?;

    let schema = match schema_opt {
        Some(s) => s.schema,
        None => return Ok(None),
    };

    let fields = match schema.get("fields").and_then(|v| v.as_array()) {
        Some(arr) => arr,
        None => return Ok(None),
    };

    for field in fields {
        let ftype = field.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if ftype.eq_ignore_ascii_case("email") {
            if let Some(label) = field.get("label").and_then(|v| v.as_str()) {
                if let Some(val) = payload.get(label).and_then(|v| v.as_str()) {
                    let trimmed = val.trim();
                    if !trimmed.is_empty() {
                        return Ok(Some(trimmed.to_string()));
                    }
                }
            }
        }
    }

    Ok(None)
}

pub fn extract_plus_token(to: &str) -> Option<String> {
    lazy_static::lazy_static! {
    static ref RE: Regex = Regex::new(r"\+([A-Za-z0-9_\-]+)@").unwrap();
        };

    RE.captures(to)
        .and_then(|cap| cap.get(1).map(|m| m.as_str().to_string()))
}

pub async fn get_workflow_nodes(
    pool: &PgPool,
    workflow_id: Uuid,
) -> anyhow::Result<Option<Vec<Node>>> {
    let row = sqlx::query!(
        r#"
        SELECT nodes
        FROM workflows
        WHERE id = $1
        "#,
        workflow_id
    )
    .fetch_optional(pool)
    .await?;

    if let Some(r) = row {
        let nodes_value: Value = r.nodes;
        let nodes: Vec<Node> = serde_json::from_value(nodes_value)?;
        Ok(Some(nodes))
    } else {
        Ok(None)
    }
}

pub async fn lookup_reply_token(
    pool: &PgPool,
    token: &str,
) -> anyhow::Result<Option<ReplyTokenRow>> {
    let row = sqlx::query!(
        r#"
        SELECT execution_id, workflow_id, node_id
        FROM reply_tokens
        WHERE token = $1
        "#,
        token
    )
    .fetch_optional(pool)
    .await?;

    Ok(row.map(|r| ReplyTokenRow {
        execution_id: r.execution_id,
        workflow_id: r.workflow_id,
        node_id: r.node_id,
        token: token.to_string(),
    }))
}

pub async fn queue_resume_execution(
    execution_id: Uuid,
    workflow_id: Uuid,
    node_id: String,
    reply_text: String,
) -> Result<()> {
    let job = json!({
        "execution_id": execution_id.to_string(),
        "workflow_id": workflow_id.to_string(),
        "resume_from_node_id": node_id,
        "reply_text": reply_text,
        "job_type": "RESUME"
    });

    let job_str = serde_json::to_string(&job)?;

    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());
    let client = Client::open(redis_url.as_str())?;
    let mut conn: MultiplexedConnection = client.get_multiplexed_async_connection().await?;
    let _: () = conn.lpush("executions", job_str).await?;

    Ok(())
}

pub async fn process_job_resume(
    execution_id: Uuid,
    workflow_id: Uuid,
    resume_from_node_id: String,
    reply_text: Option<String>,
    pool: PgPool,
) -> Result<()> {
    let wf_row = sqlx::query_as::<_, Workflow>(
        "SELECT id, owner_id, name, nodes, edges, created_at, updated_at FROM workflows WHERE id = $1"
    )
    .bind(workflow_id)
    .fetch_optional(&pool)
    .await?;

    let workflow = match wf_row {
        Some(w) => w,
        None => {
            let _ =
                sqlx::query("UPDATE executions SET status = $1, finished_at = now() WHERE id = $2")
                    .bind(ExecutionStatus::FAILED)
                    .bind(execution_id)
                    .execute(&pool)
                    .await;
            return Err(anyhow::anyhow!("workflow not found: {}", workflow_id));
        }
    };

    let nodes_vec = workflow.nodes.0;
    let pos_opt = nodes_vec.iter().position(|n| n.id == resume_from_node_id);

    let start_index = match pos_opt {
        Some(pos) => pos + 1,
        None => {
            println!(
                "Resume node {} not found in workflow {}. Nothing to do.",
                resume_from_node_id, workflow_id
            );
            return Ok(());
        }
    };

    let resume_payload = match reply_text {
        Some(rt) => json!({ "reply": rt }),
        None => json!({}),
    };

    for node in nodes_vec.into_iter().skip(start_index) {
        let triggered_by = TriggeredBy::MANUAL;
        let node_result: Value = match run_node(
            &node,
            workflow_id,
            execution_id,
            workflow.owner_id,
            &triggered_by,
            &resume_payload,
            &pool,
        )
        .await
        {
            Ok(v) => v,
            Err(e) => {
                println!("Error executing node {}: {}", node.id, e);
                let _ = sqlx::query(
                    "UPDATE executions SET status = $1, finished_at = now() WHERE id = $2",
                )
                .bind(ExecutionStatus::FAILED)
                .bind(execution_id)
                .execute(&pool)
                .await;
                return Err(e);
            }
        };

        if let Some(status) = node_result.get("status").and_then(|v| v.as_str()) {
            match status {
                "ok" => {}
                "paused" | "pause" => {
                    println!(
                        "Execution {} paused again at node {}",
                        execution_id, node.id
                    );
                    return Ok(());
                }
                "error" => {
                    let err_text = node_result
                        .get("error")
                        .and_then(|v| v.as_str())
                        .unwrap_or("action failed");
                    println!("Node {} failed: {}", node.id, err_text);
                    let _ = sqlx::query(
                        "UPDATE executions SET status = $1, finished_at = now() WHERE id = $2",
                    )
                    .bind(ExecutionStatus::FAILED)
                    .bind(execution_id)
                    .execute(&pool)
                    .await;
                    return Err(anyhow::anyhow!("node failed: {}", err_text));
                }
                other => {
                    println!("Node {} returned unrecognized status: {:?}", node.id, other);
                }
            }
        } else {
        }
    }

    sqlx::query("UPDATE executions SET status = $1, finished_at = now() WHERE id = $2")
        .bind(ExecutionStatus::SUCCESS)
        .bind(execution_id)
        .execute(&pool)
        .await?;

    println!(
        "Execution {} resumed and completed successfully",
        execution_id
    );

    Ok(())
}

pub async fn run_node(
    node: &Node,
    workflow_id: Uuid,
    execution_id: Uuid,
    owner_id: Uuid,
    triggered_by: &TriggeredBy,
    payload: &Value,
    pool: &PgPool,
) -> Result<Value> {
    if let NodeKind::ACTION = node.data.kind {
        match node.data.node_type {
            NodeType::EMAIL => {
                if let Some(email_cfg) = &node.data.email {
                    let from_addr = email_cfg.from.clone();

                    let to = if matches!(triggered_by, TriggeredBy::FORM) {
                        match extract_email_from_form_by_workflow(pool, workflow_id, payload)
                            .await?
                        {
                            Some(e) => e,
                            None => {
                                let err_text = "No email found in form payload".to_string();
                                eprintln!("ERROR: {}", err_text);
                                "".to_string()
                            }
                        }
                    } else {
                        email_cfg.to.clone().unwrap_or_default()
                    };

                    let subject_template = email_cfg.subject.to_string();
                    let body_template = email_cfg.text.to_string();

                    let should_render_with_payload =
                        payload.get("reply").is_some() || matches!(triggered_by, TriggeredBy::FORM);

                    let (subject, body_html) = if should_render_with_payload {
                        (
                            render_simple_template(&subject_template, payload, true),
                            render_simple_template(&body_template, payload, true),
                        )
                    } else {
                        (subject_template, body_template)
                    };

                    let cred_opt =
                        fetch_credential_for_owner(pool, owner_id, CredentialType::EMAIL).await?;
                    let api_key_opt = cred_opt
                        .as_ref()
                        .and_then(|c| extract_credential_key(&c.value, "api_key"));
                    let api_key = match api_key_opt {
                        Some(k) => k,
                        None => {
                            let err_text = "EMAIL credential missing valid api_key".to_string();
                            println!("ERROR: {} {:?}", err_text, api_key_opt);
                            let _ = sqlx::query(
                                "UPDATE executions SET status = $1, finished_at = now() WHERE id = $2"
                            )
                            .bind(ExecutionStatus::FAILED)
                            .bind(execution_id)
                            .execute(pool)
                            .await;
                            return Err(anyhow::anyhow!(err_text));
                        }
                    };

                    let wait_flag_node = node.data.wait_for_reply.unwrap_or(false);
                    let wait_flag_email = email_cfg.is_receive.unwrap_or(false);
                    let should_wait = wait_flag_node && wait_flag_email;

                    let mut reply_to_address: Option<String> = None;
                    if should_wait {
                        let token = uuid::Uuid::new_v4().to_string();
                        sqlx::query!(
                            r#"
                            INSERT INTO reply_tokens (token, execution_id, workflow_id, node_id)
                            VALUES ($1, $2, $3, $4)
                            "#,
                            token,
                            execution_id,
                            workflow_id,
                            node.id
                        )
                        .execute(pool)
                        .await?;
                        reply_to_address = Some(format!("token+{}@reply.vivekchimnani.com", token));
                    }

                    match tokio::time::timeout(
                        Duration::from_secs(15),
                        send_email(
                            &to,
                            serde_json::from_str(&subject)?,
                            serde_json::from_str(&body_html)?,
                            &from_addr,
                            &api_key,
                            reply_to_address.as_deref(),
                        ),
                    )
                    .await
                    {
                        Ok(Ok(())) => {
                            if should_wait {
                                let _ =
                                    sqlx::query("UPDATE executions SET status = $1 WHERE id = $2")
                                        .bind(ExecutionStatus::WAITING)
                                        .bind(execution_id)
                                        .execute(pool)
                                        .await?;

                                return Ok(json!({
                                    "node_id": node.id,
                                    "type": "EMAIL",
                                    "status": "paused",
                                    "to": to
                                }));
                            }

                            Ok(json!({
                                "node_id": node.id,
                                "type": "EMAIL",
                                "status": "ok",
                                "to": to
                            }))
                        }
                        Ok(Err(e)) => {
                            if let Some(tok) = reply_to_address.as_ref() {
                                let token_only = tok.split('@').next().unwrap_or("");
                                let _ = sqlx::query!(
                                    "DELETE FROM reply_tokens WHERE token = $1",
                                    token_only
                                )
                                .execute(pool)
                                .await;
                            }
                            Ok(
                                json!({"node_id": node.id, "type":"EMAIL", "status":"error", "error": format!("{}", e)}),
                            )
                        }
                        Err(_) => {
                            if let Some(tok) = reply_to_address.as_ref() {
                                let token_only = tok.split('@').next().unwrap_or("");
                                let _ = sqlx::query!(
                                    "DELETE FROM reply_tokens WHERE token = $1",
                                    token_only
                                )
                                .execute(pool)
                                .await;
                            }
                            Ok(
                                json!({"node_id": node.id, "type":"EMAIL", "status":"error", "error":"timeout"}),
                            )
                        }
                    }
                } else {
                    Ok(
                        json!({"node_id": node.id, "type":"EMAIL", "status":"skipped", "reason":"no email config"}),
                    )
                }
            }

            NodeType::TELEGRAM => {
                if let Some(tg_cfg) = &node.data.telegram {
                    let chat_id = tg_cfg.chat_id.clone();
                    let template = tg_cfg.text.to_string();

                    let should_render_with_payload =
                        payload.get("reply").is_some() || matches!(triggered_by, TriggeredBy::FORM);
                    let text = if should_render_with_payload {
                        render_simple_template(&template, payload, true)
                    } else {
                        template
                    };

                    let cred_opt =
                        fetch_credential_for_owner(pool, owner_id, CredentialType::TELEGRAM)
                            .await?;
                    let bot_token_opt = cred_opt
                        .as_ref()
                        .and_then(|c| extract_credential_key(&c.value, "token"));

                    let bot_token = match bot_token_opt {
                        Some(t) => t,
                        None => {
                            let err_text = format!("no TELEGRAM token for owner {}", owner_id);
                            println!("ERROR: {}", err_text);
                            let _ = sqlx::query(
                                "UPDATE executions SET status = $1, finished_at = now() WHERE id = $2"
                            )
                            .bind(ExecutionStatus::FAILED)
                            .bind(execution_id)
                            .execute(pool)
                            .await;
                            return Err(anyhow::anyhow!(err_text));
                        }
                    };

                    match tokio::time::timeout(
                        Duration::from_secs(10),
                        send_telegram(&bot_token, &chat_id, serde_json::from_str(&text)?),
                    )
                    .await
                    {
                        Ok(Ok(())) => Ok(
                            json!({"node_id": node.id, "type":"TELEGRAM", "status":"ok", "chat_id": chat_id}),
                        ),
                        Ok(Err(e)) => Ok(
                            json!({"node_id": node.id, "type":"TELEGRAM", "status":"error", "error": format!("{}", e)}),
                        ),
                        Err(_) => Ok(
                            json!({"node_id": node.id, "type":"TELEGRAM", "status":"error", "error":"timeout"}),
                        ),
                    }
                } else {
                    Ok(
                        json!({"node_id": node.id, "type":"TELEGRAM", "status":"skipped", "reason":"no telegram config"}),
                    )
                }
            }

            _ => Ok(
                json!({"node_id": node.id, "type": format!("{:?}", node.data.node_type), "status":"skipped", "reason":"unsupported"}),
            ),
        }
    } else {
        Ok(json!({"node_id": node.id, "status":"skipped", "reason":"not an action"}))
    }
}
