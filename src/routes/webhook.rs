use crate::models::webhook::WebhookFormResponse;
use axum::{Extension, Json, extract::Path, http::StatusCode, response::Html};
use serde_json::json;
use sqlx::PgPool;

pub async fn send_html_form(
    Extension(pool): Extension<PgPool>,
    Path(workflow_id): Path<uuid::Uuid>,
) -> Result<Html<String>, (StatusCode, Json<serde_json::Value>)> {
    let form_query = r#"
    SELECT id, schema FROM forms WHERE workflow_id = $1 LIMIT 1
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
    
      .checkbox-wrapper-1 *,
  .checkbox-wrapper-1 ::after,
  .checkbox-wrapper-1 ::before {
    box-sizing: border-box;
  }

  .checkbox-wrapper-1 { position: relative; display: inline-flex; align-items: center; }

  .checkbox-wrapper-1 input[type=\"checkbox\"].substituted {
  position: absolute;
  opacity: 0;
  width: 1px;
  height: 1px;
  margin: 0;
  padding: 0;
  clip: rect(0 0 0 0);
  clip-path: inset(50%);
  border: 0;
  overflow: hidden;
  white-space: nowrap;
  }

  .checkbox-wrapper-1 input[type=\"checkbox\"].substituted + label:before {
  content: \"\";
  display: inline-block;
  vertical-align: top;
  height: 1.15em;
  width: 1.15em;
  margin-right: 0.6em;
  color: rgba(0, 0, 0, 0.275);
  border: solid 0.06em;
  box-shadow: 0 0 0.04em, 0 0.06em 0.16em -0.03em inset, 0 0 0 0.07em transparent inset;
  border-radius: 0.2em;
  background: white;
  background-size: 0;
  will-change: color, border, background, background-size, box-shadow;
  transform: translate3d(0, 0, 0);
  transition: color 0.1s, border 0.1s, background 0.15s, box-shadow 0.1s;
  }

  .checkbox-wrapper-1 [type=checkbox].substituted:enabled:active + label:before,
  .checkbox-wrapper-1 [type=checkbox].substituted:enabled + label:active:before {
    box-shadow: 0 0 0.04em, 0 0.06em 0.16em -0.03em transparent inset, 0 0 0 0.07em rgba(0, 0, 0, 0.1) inset;
    background-color: #f0f0f0;
  }
  .checkbox-wrapper-1 input[type=\"checkbox\"].substituted:checked + label:before {
  background-color: #3B99FC;
  background-size: 0.75em;
  color: rgba(0, 0, 0, 0.075);
}

  .checkbox-wrapper-1 [type=checkbox].substituted:checked:enabled:active + label:before,
  .checkbox-wrapper-1 [type=checkbox].substituted:checked:enabled + label:active:before {
    background-color: #0a7ffb;
    color: rgba(0, 0, 0, 0.275);
  }
  .checkbox-wrapper-1 [type=checkbox].substituted:focus + label:before {
    box-shadow: 0 0 0.04em, 0 0.06em 0.16em -0.03em transparent inset, 0 0 0 0.07em rgba(0, 0, 0, 0.1) inset, 0 0 0 3.3px rgba(65, 159, 255, 0.55), 0 0 0 5px rgba(65, 159, 255, 0.3);
  }
  .checkbox-wrapper-1 [type=checkbox].substituted:focus:active + label:before,
  .checkbox-wrapper-1 [type=checkbox].substituted:focus + label:active:before {
    box-shadow: 0 0 0.04em, 0 0.06em 0.16em -0.03em transparent inset, 0 0 0 0.07em rgba(0, 0, 0, 0.1) inset, 0 0 0 3.3px rgba(65, 159, 255, 0.55), 0 0 0 5px rgba(65, 159, 255, 0.3);
  }
  .checkbox-wrapper-1 [type=checkbox].substituted:disabled + label:before {
    opacity: 0.5;
  }

  .checkbox-wrapper-1 [type=checkbox].substituted.dark + label:before {
    color: rgba(255, 255, 255, 0.275);
    background-color: #222;
    background-image: url('data:image/svg+xml;charset=UTF-8,<svg xmlns=\"http://www.w3.org/2000/svg\" version=\"1.1\" xml:space=\"preserve\" fill=\"rgba(34, 34, 34, 0.999)\" viewBox=\"0 0 9 9\"><rect x=\"0\" y=\"4.3\" transform=\"matrix(-0.707 -0.7072 0.7072 -0.707 0.5891 10.4702)\" width=\"4.3\" height=\"1.6\" /><rect x=\"2.2\" y=\"2.9\" transform=\"matrix(-0.7071 0.7071 -0.7071 -0.7071 12.1877 2.9833)\" width=\"6.1\" height=\"1.7\" /></svg>');
  }
  .checkbox-wrapper-1 [type=checkbox].substituted.dark:enabled:active + label:before,
  .checkbox-wrapper-1 [type=checkbox].substituted.dark:enabled + label:active:before {
    background-color: #444;
    box-shadow: 0 0 0.04em, 0 0.06em 0.16em -0.03em transparent inset, 0 0 0 0.07em rgba(255, 255, 255, 0.1) inset;
  }
  .checkbox-wrapper-1 [type=checkbox].substituted.dark:checked + label:before {
    background-color: #a97035;
    color: rgba(255, 255, 255, 0.075);
  }
  .checkbox-wrapper-1 [type=checkbox].substituted.dark:checked:enabled:active + label:before,
  .checkbox-wrapper-1 [type=checkbox].substituted.dark:checked:enabled + label:active:before {
    background-color: #c68035;
    color: rgba(0, 0, 0, 0.275);
  }
  .checkbox-wrapper-1 [type=checkbox].substituted + label {
    -webkit-user-select: none;
    user-select: none;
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
                        "<div class=\"checkbox-wrapper-1\">
                        <input {req} id=\"{label}\" class=\"substituted\" type=\"checkbox\" aria-hidden=true hidden=true />
                        <label for=\"{label}\">{label}</label>
                        </div>",
                        req = if required { "required" } else { "" }
                    ));
                }
                _ => {
                    let input_type = match f_type {
                        "email" => "email",
                        "password" => "password",
                        "number" => "number",
                        "date" => "date",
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
