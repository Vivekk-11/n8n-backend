use anyhow::{Ok, Result};
use reqwest::Client;
use serde_json::json;

pub async fn send_email(
    to: &str,
    subject: &str,
    html_body: &str,
    from_email: &str,
    api_key: &str,
    reply_to: Option<&str>,
) -> Result<()> {
    let mut body = json!({
        "from": from_email,
        "to": [to],
        "subject": subject,
        "html": html_body
    });

    if let Some(r) = reply_to {
        body["reply_to"] = json!(r);
    }

    let client = Client::new();

    let res = client
        .post("https://api.resend.com/emails")
        .bearer_auth(api_key)
        .json(&body)
        .send()
        .await?;

    if res.status().is_success() {
        println!("Email sent successfully via Resend!");
        Ok(())
    } else {
        let err_text = res.text().await.unwrap_or_default();
        println!("FUCK! Error while sending the email: {:?}", err_text);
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
