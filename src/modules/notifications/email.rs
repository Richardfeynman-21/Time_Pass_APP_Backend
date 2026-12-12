use async_trait::async_trait;
use serde_json::json;

#[derive(Debug)]
pub enum EmailSendError {
    Retryable(String),
    Permanent(String),
}

#[async_trait]
pub trait EmailSender: Send + Sync {
    async fn send_email(
        &self,
        to: &[String],
        subject: &str,
        text_body: &str,
        html_body: Option<&str>,
    ) -> Result<(), EmailSendError>;
}

pub struct ResendEmailSender {
    http: reqwest::Client,
    api_key: String,
    from: String,
}

impl ResendEmailSender {
    pub fn new(http: reqwest::Client, api_key: String, from: String) -> Self {
        Self {
            http,
            api_key,
            from,
        }
    }
}

#[async_trait]
impl EmailSender for ResendEmailSender {
    async fn send_email(
        &self,
        to: &[String],
        subject: &str,
        text_body: &str,
        html_body: Option<&str>,
    ) -> Result<(), EmailSendError> {
        if self.api_key.trim().is_empty() || to.is_empty() {
            tracing::info!(
                to = ?to,
                subject = %subject,
                body = %text_body,
                "RESEND_API_KEY or ADMIN_ALERT_EMAILS unset; logged admin alert locally"
            );
            return Ok(());
        }

        let mut payload = serde_json::Map::new();
        payload.insert("from".to_string(), json!(self.from));
        payload.insert("to".to_string(), json!(to));
        payload.insert("subject".to_string(), json!(subject));
        payload.insert("text".to_string(), json!(text_body));
        if let Some(html) = html_body {
            payload.insert("html".to_string(), json!(html));
        }

        let resp = self
            .http
            .post("https://api.resend.com/emails")
            .bearer_auth(self.api_key.trim())
            .json(&payload)
            .send()
            .await
            .map_err(|e| EmailSendError::Retryable(format!("Resend network error: {e}")))?;

        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }

        let body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 429 || status.is_server_error() {
            return Err(EmailSendError::Retryable(format!(
                "Resend HTTP {status}: {body}"
            )));
        }
        Err(EmailSendError::Permanent(format!(
            "Resend HTTP {status}: {body}"
        )))
    }
}

pub async fn send_admin_webhook(
    http: &reqwest::Client,
    webhook_url: &str,
    subject: &str,
    body: &str,
) -> Result<(), EmailSendError> {
    if webhook_url.trim().is_empty() {
        return Ok(());
    }

    let message = format!("**{subject}**\n{body}");
    let resp = http
        .post(webhook_url.trim())
        .json(&json!({
            "content": message,
            "text": message,
        }))
        .send()
        .await
        .map_err(|e| EmailSendError::Retryable(format!("Webhook network error: {e}")))?;

    let status = resp.status();
    if status.is_success() {
        return Ok(());
    }
    let text = resp.text().await.unwrap_or_default();
    if status.as_u16() == 429 || status.is_server_error() {
        return Err(EmailSendError::Retryable(format!(
            "Webhook HTTP {status}: {text}"
        )));
    }
    Err(EmailSendError::Permanent(format!(
        "Webhook HTTP {status}: {text}"
    )))
}
