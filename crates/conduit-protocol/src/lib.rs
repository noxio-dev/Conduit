
use serde::{Deserialize, Serialize};

/// Version du format et des règles du protocole Conduit.
pub const PROTOCOL_VERSION: u16 = 1;

/// Informations envoyées par le client lors de la connexion.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientHello {
    pub protocol_version: u16,
    pub app_version: String,
    pub os: String,
}

/// Réponse du serveur après vérification du client.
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

/// Sérialise un message en JSON.
pub fn encode<T: Serialize>(message: &T) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(message)
}

/// Désérialise un message JSON.
pub fn decode<T: for<'de> Deserialize<'de>>(
    data: &[u8],
) -> Result<T, serde_json::Error> {
    serde_json::from_slice(data)
}
