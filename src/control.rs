use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use conduit_network::Peer;
use conduit_protocol::{decode, encode};
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};

pub const CONTROL_ADDR: &str = "127.0.0.1:24801";

pub fn control_addr() -> String {
    std::env::var("CONDUIT_CONTROL_ADDR").unwrap_or_else(|_| CONTROL_ADDR.to_string())
}

const MAX_CONTROL_FRAME_SIZE: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Client,
    Server,
}

impl Role {
    pub fn label(self) -> &'static str {
        match self {
            Self::Client => "Client",
            Self::Server => "Server",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientInfo {
    pub id: u64,
    pub address: String,
    pub os: String,
    pub ping_ms: Option<u64>,
    pub udp_registered: bool,
    pub connected_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionInfo {
    Server {
        listen_addr: String,
        clients: Vec<ClientInfo>,
    },
    Client {
        server_addr: String,
        connected: bool,
        ping_ms: Option<u64>,
        server_version: Option<String>,
        error: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Status {
    pub role: Role,
    pub uptime_secs: u64,
    pub connection: ConnectionInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlRequest {
    GetStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlResponse {
    Status(Status),
    Error(String),
}

pub type StatusProvider = Arc<dyn Fn() -> Status + Send + Sync + 'static>;

/// Serves status requests from GUI instances on the local machine.
pub fn spawn(listener: TcpListener, provider: StatusProvider) {
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let provider = Arc::clone(&provider);
                    tokio::spawn(async move {
                        if let Err(error) = handle_request(stream, provider).await {
                            eprintln!("[Control] Request error: {error}");
                        }
                    });
                }
                Err(error) => eprintln!("[Control] Accept error: {error}"),
            }
        }
    });
}

async fn handle_request(
    stream: TcpStream,
    provider: StatusProvider,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut peer = Peer::new(stream);
    let data = peer.receive().await?;
    let request: ControlRequest = decode(&data)?;

    let response = match request {
        ControlRequest::GetStatus => ControlResponse::Status(provider()),
    };

    peer.send(&encode(&response)?).await?;

    Ok(())
}

/// Queries the running daemon from the GUI thread.
pub fn query_status() -> Result<Status, String> {
    match send_request(ControlRequest::GetStatus)? {
        ControlResponse::Status(status) => Ok(status),
        ControlResponse::Error(error) => Err(error),
    }
}

fn send_request(request: ControlRequest) -> Result<ControlResponse, String> {
    let addr: SocketAddr = control_addr()
        .parse()
        .expect("control address should always be valid");

    let mut stream = std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(300))
        .map_err(|error| format!("daemon unreachable: {error}"))?;

    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(|error| error.to_string())?;
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .map_err(|error| error.to_string())?;

    let data = encode(&request).map_err(|error| error.to_string())?;
    write_frame(&mut stream, &data).map_err(|error| error.to_string())?;
    let response = read_frame(&mut stream).map_err(|error| error.to_string())?;

    decode(&response).map_err(|error| format!("invalid control response: {error}"))
}

fn write_frame(stream: &mut std::net::TcpStream, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let size = (data.len() as u32).to_be_bytes();

    stream.write_all(&size)?;
    stream.write_all(data)?;
    stream.flush()
}

fn read_frame(stream: &mut std::net::TcpStream) -> std::io::Result<Vec<u8>> {
    use std::io::Read;

    let mut header = [0u8; std::mem::size_of::<u32>()];
    stream.read_exact(&mut header)?;

    let size = u32::from_be_bytes(header) as usize;

    if size > MAX_CONTROL_FRAME_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "control frame too large",
        ));
    }

    let mut buffer = vec![0u8; size];

    stream.read_exact(&mut buffer)?;

    Ok(buffer)
}
