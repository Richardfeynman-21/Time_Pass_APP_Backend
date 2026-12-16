use dashmap::DashMap;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::realtime::events::ServerEvent;

#[derive(Debug, Default)]
pub struct WsHub {
    connections: DashMap<Uuid, Vec<(Uuid, mpsc::UnboundedSender<ServerEvent>)>>,
}

impl WsHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, user_id: Uuid) -> (Uuid, mpsc::UnboundedReceiver<ServerEvent>) {
        let conn_id = Uuid::new_v4();
        let (tx, rx) = mpsc::unbounded_channel();
        self.connections
            .entry(user_id)
            .or_default()
            .push((conn_id, tx));
        (conn_id, rx)
    }

    pub fn unregister(&self, user_id: Uuid, conn_id: Uuid) {
        if let Some(mut entry) = self.connections.get_mut(&user_id) {
            entry.retain(|(id, _)| *id != conn_id);
            if entry.is_empty() {
                drop(entry);
                self.connections.remove_if(&user_id, |_, list| list.is_empty());
            }
        }
    }

    pub fn is_user_online(&self, user_id: Uuid) -> bool {
        self.connections
            .get(&user_id)
            .map(|list| !list.is_empty())
            .unwrap_or(false)
    }

    pub fn active_users_count(&self) -> i64 {
        self.connections.len() as i64
    }

    pub fn send_to_user(&self, user_id: Uuid, event: ServerEvent) {
        if let Some(mut entry) = self.connections.get_mut(&user_id) {
            entry.retain(|(_, tx)| tx.send(event.clone()).is_ok());
            if entry.is_empty() {
                drop(entry);
                self.connections.remove_if(&user_id, |_, list| list.is_empty());
            }
        }
    }

    pub fn broadcast(&self, event: ServerEvent) {
        let user_ids: Vec<Uuid> = self.connections.iter().map(|r| *r.key()).collect();
        for uid in user_ids {
            self.send_to_user(uid, event.clone());
        }
    }

    pub fn disconnect_user(&self, user_id: Uuid) {
        self.connections.remove(&user_id);
    }
}
