use std::env;

use anyhow::{Context, Ok, Result};
use reqwest::Client;
use serde_json::json;

pub async fn send_email(to: &str, subject: &str, html_body: &str) -> Result<()> {
    let api_key = env::var("SENDGRID_API_KEY").context("API Key not found!")?;
    let from_email = env::var("FROM_EMAIL").context("From email not defined!")?;

    println!("API KEY: {}", api_key);
    println!("FROM EMAIL: {}", from_email);

    let body = json!({
        "personalizations": [{
            "to": [{ "email": to }],
            "subject": subject
        }],
        "from": {"email": from_email},
        "content": [{
            "type": "text/html",
            "value": html_body
        }]
    });

    let client = Client::new();

    let res = client
        .post("https://api.sendgrid.com/v3/mail/send")
        .bearer_auth(&api_key)
        .json(&body)
        .send()
        .await?;

    if res.status().is_success() {
        println!("FUCKING SUCCESS!");
        Ok(())
    } else {
        let err_text = res.text().await.unwrap_or_default();
        println!("FUCKING FAILURE!, {:?}", err_text);
        Err(anyhow::anyhow!(err_text))
    }
}

pub async fn send_telegram() -> Result<()> {
    let token = env::var("TELEGRAM_BOT_TOKEN")?;
    let chat_id = env::var("TELEGRAM_CHAT_ID")?;

    let url = format!("https://api.telegram.org/bot{}/sendMessage", token);

    let body = json!({
        "chat_id": chat_id,
        "text": "FUCK YEAH!"
    });

    let client = Client::new();
    let res = client.post(&url).json(&body).send().await?;

    if res.status().is_success() {
        println!("Message sent successfully!");
        Ok(())
    } else {
        let err_text = res.text().await.unwrap_or_default();
        Err(anyhow::anyhow!("Telegram error: {}", err_text))
    }
}
