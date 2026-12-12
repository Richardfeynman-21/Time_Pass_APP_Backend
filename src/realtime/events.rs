use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientEvent {
    #[serde(rename = "ping")]
    Ping,
    #[serde(rename = "typing.start")]
    TypingStart { chat_id: String },
    #[serde(rename = "typing.stop")]
    TypingStop { chat_id: String },
}

#[derive(Debug, Clone, Serialize)]
pub struct ServerEvent {
    #[serde(rename = "type")]
    pub event_type: &'static str,
    pub payload: Value,
}

impl ServerEvent {
    pub fn new(event_type: &'static str, payload: Value) -> Self {
        Self {
            event_type,
            payload,
        }
    }

    pub fn pong() -> Self {
        Self {
            event_type: "pong",
            payload: serde_json::json!({}),
        }
    }
}
