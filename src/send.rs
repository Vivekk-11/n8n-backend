use anyhow::{Ok, Result};
use reqwest::Client;
use serde_json::json;

pub async fn send_email(to: &str, subject: &str, html_body: &str, from_email: &str, api_key: &str) -> Result<()> {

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

pub async fn send_telegram(token: &str, chat_id: &str, text: &str) -> Result<()> {
    let url = format!("https://api.telegram.org/bot{}/sendMessage", token);

    let body = json!({
        "chat_id": chat_id,
        "text": text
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
