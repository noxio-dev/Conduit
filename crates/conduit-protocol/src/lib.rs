use serde::{Deserialize, Serialize};

/// Version of the Conduit protocol format and rules.
pub const PROTOCOL_VERSION: u16 = 2;

/// Information sent by the client on connection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientHello {
    pub protocol_version: u16,
    pub app_version: String,
    pub os: String,
}

/// Server response after client verification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerHello {
    pub accepted: bool,
    pub protocol_version: u16,
    pub app_version: String,
    pub reason: Option<String>,
}

impl ServerHello {
    pub fn accepted(app_version: &str) -> Self {
        Self {
            accepted: true,
            protocol_version: PROTOCOL_VERSION,
            app_version: app_version.to_string(),
            reason: None,
        }
    }

    pub fn rejected(app_version: &str, reason: &str) -> Self {
        Self {
            accepted: false,
            protocol_version: PROTOCOL_VERSION,
            app_version: app_version.to_string(),
            reason: Some(reason.to_string()),
        }
    }
}

/// Reliable message exchanged over TCP after the handshake.
///
/// TCP guarantees ordering and delivery: use it for anything that must
/// arrive (chat, state synchronization, commands).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TcpMessage {
    /// Announces the client's UDP socket port for real-time messages.
    UdpRegistration { port: u16 },
    /// Reliable text message.
    Text { text: String },
    /// Round-trip latency probe.
    Ping { id: u64 },
    /// Reply to a latency probe.
    Pong { id: u64 },
    /// Clean session shutdown.
    Quit,
}

/// Real-time message exchanged over UDP.
///
/// UDP guarantees neither delivery, ordering, nor uniqueness: reserve it for
/// data that can be lost or superseded (cursor, keystrokes, etc.).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RealtimeMessage {
    /// Cursor position.
    Cursor { x: f32, y: f32 },
    /// Real-time text (demo while waiting for cursor movements).
    Text { text: String },
}

/// Serializes a message to JSON.
pub fn encode<T: Serialize>(message: &T) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(message)
}

/// Deserializes a JSON message.
pub fn decode<T: for<'de> Deserialize<'de>>(data: &[u8]) -> Result<T, serde_json::Error> {
    serde_json::from_slice(data)
}
