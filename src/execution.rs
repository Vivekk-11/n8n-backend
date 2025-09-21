use std::{env, sync::Arc, time::Duration};

use crate::models::{
    credentials::{CredentialResponse, CredentialType},
    execution::{ExecutionStatus, TriggeredBy},
    workflows::{NodeKind, NodeType, Workflow},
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
                        // parse job JSON
                        let job_json: Value = match serde_json::from_str(&job_str) {
                            Ok(v) => v,
                            Err(_) => {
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
                            if let Err(_) = process_job(job_json, pool_for_job).await {}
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
            let node_type = node.data.node_type;

            let node_result = match node_type {
                NodeType::EMAIL => {
                    if let Some(email_cfg) = &node.data.email {
                        let from_addr = email_cfg.from.clone();
                        let to = email_cfg
                            .to
                            .clone()
                            .or_else(|| {
                                if matches!(triggered_by, TriggeredBy::FORM) {
                                    payload
                                        .get("email")
                                        .and_then(|v| v.as_str())
                                        .map(|s| s.to_string())
                                } else {
                                    None
                                }
                            })
                            .unwrap_or_default();

                        let subject_template = email_cfg.subject.to_string();
                        let body_template = email_cfg.text.to_string();

                        let (subject, body_html) = if matches!(triggered_by, TriggeredBy::FORM) {
                            (
                                render_simple_template(&subject_template, &payload, true),
                                render_simple_template(&body_template, &payload, true),
                            )
                        } else {
                            (subject_template, body_template)
                        };

                        let cred_opt = fetch_credential_for_owner(
                            &pool_for_job,
                            owner_id,
                            CredentialType::EMAIL,
                        )
                        .await?;
                        let api_key_opt = cred_opt.as_ref().and_then(|c| {
                            serde_json::from_str::<Value>(&c.value).ok().and_then(|j| {
                                j.get("api_key")
                                    .and_then(|v| v.as_str())
                                    .map(|s| s.to_string())
                            })
                        });

                        let api_key = match api_key_opt {
                            Some(k) => k,
                            None => {
                                let err_text = "EMAIL credential missing valid api_key".to_string();
                                let _ = sqlx::query(
                    "UPDATE executions SET status = $1, finished_at = now() WHERE id = $2"
                )
                .bind(ExecutionStatus::FAILED)
                .bind(execution_id)
                .execute(&pool_for_job)
                .await;
                                return Err(anyhow::anyhow!(err_text));
                            }
                        };

                        match tokio::time::timeout(
                            Duration::from_secs(15),
                            send_email(&to, &subject, &body_html, &from_addr, &api_key),
                        )
                        .await
                        {
                            Ok(Ok(())) => {
                                json!({"node_id": node.id, "type": "EMAIL", "status": "ok", "to": to})
                            }
                            Ok(Err(e)) => {
                                json!({"node_id": node.id, "type": "EMAIL", "status": "error", "error": format!("{}", e)})
                            }
                            Err(_) => {
                                json!({"node_id": node.id, "type": "EMAIL", "status": "error", "error": "timeout"})
                            }
                        }
                    } else {
                        json!({"node_id": node.id, "type":"EMAIL", "status":"skipped", "reason":"no email config"})
                    }
                }

                NodeType::TELEGRAM => {
                    if let Some(tg_cfg) = &node.data.telegram {
                        let chat_id = tg_cfg.chat_id.clone();
                        let template = tg_cfg.text.to_string();

                        let text = if matches!(triggered_by, TriggeredBy::FORM) {
                            render_simple_template(&template, &payload, true)
                        } else {
                            template
                        };

                        let cred_opt = fetch_credential_for_owner(
                            &pool_for_job,
                            owner_id,
                            CredentialType::TELEGRAM,
                        )
                        .await?;
                        let bot_token = cred_opt.as_ref().and_then(|c| {
                            serde_json::from_str::<Value>(&c.value)
                                .ok()
                                .and_then(|j| {
                                    j.get("token")
                                        .and_then(|v| v.as_str())
                                        .map(|s| s.to_string())
                                })
                                .or_else(|| Some(c.value.clone()))
                        });

                        let bot_token = match bot_token {
                            Some(t) => t,
                            None => {
                                let err_text = format!("no TELEGRAM token for owner {}", owner_id);
                                let _ = sqlx::query("UPDATE executions SET status = $1, finished_at = now() WHERE id = $2")
                                    .bind(ExecutionStatus::FAILED)
                                    .bind(execution_id)
                                    .execute(&pool_for_job)
                                    .await;
                                return Err(anyhow::anyhow!(err_text));
                            }
                        };

                        match tokio::time::timeout(
                            Duration::from_secs(10),
                            send_telegram(&bot_token, &chat_id, &text),
                        )
                        .await
                        {
                            Ok(Ok(())) => {
                                json!({"node_id": node.id, "type":"TELEGRAM", "status":"ok", "chat_id": chat_id})
                            }
                            Ok(Err(e)) => {
                                json!({"node_id": node.id, "type":"TELEGRAM", "status":"error", "error": format!("{}", e)})
                            }
                            Err(_) => {
                                json!({"node_id": node.id, "type":"TELEGRAM", "status":"error", "error":"timeout"})
                            }
                        }
                    } else {
                        json!({"node_id": node.id, "type":"TELEGRAM", "status":"skipped", "reason":"no telegram config"})
                    }
                }

                _ => {
                    json!({"node_id": node.id, "type": format!("{:?}", node_type), "status":"skipped", "reason":"unsupported"})
                }
            };

            node_results.push(node_result.clone());

            if let Some(status) = node_result.get("status").and_then(|v| v.as_str()) {
                if status == "error" {
                    let err_text = node_result
                        .get("error")
                        .and_then(|v| v.as_str())
                        .unwrap_or("action failed");
                    let _ = sqlx::query(
                        "UPDATE executions SET status = $1, finished_at = now() WHERE id = $2",
                    )
                    .bind(ExecutionStatus::FAILED)
                    .bind(execution_id)
                    .execute(&pool_for_job)
                    .await;
                    return Err(anyhow::anyhow!("node failed: {}", err_text));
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
