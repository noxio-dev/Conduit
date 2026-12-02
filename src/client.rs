use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use conduit_network::{DatagramSocket, PeerWriter, connect};
use conduit_protocol::{
    ClientHello, PROTOCOL_VERSION, RealtimeMessage, ServerHello, TcpMessage, decode, encode,
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::{Duration, MissedTickBehavior};

use crate::control::{self, ConnectionInfo, Role, Status, StatusProvider};

struct ClientInner {
    server_addr: String,
    connected: bool,
    ping_ms: Option<u64>,
    server_version: Option<String>,
    error: Option<String>,
    next_ping_id: u64,
    pending_ping: Option<(u64, Instant)>,
}

#[derive(Clone)]
pub struct ClientState {
    inner: Arc<Mutex<ClientInner>>,
    started: Instant,
}

impl ClientState {
    fn new(server_addr: &str) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ClientInner {
                server_addr: server_addr.to_string(),
                connected: false,
                ping_ms: None,
                server_version: None,
                error: None,
                next_ping_id: 0,
                pending_ping: None,
            })),
            started: Instant::now(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, ClientInner> {
        self.inner.lock().expect("client state poisoned")
    }

    fn status(&self) -> Status {
        let inner = self.lock();

        Status {
            role: Role::Client,
            uptime_secs: self.started.elapsed().as_secs(),
            connection: ConnectionInfo::Client {
                server_addr: inner.server_addr.clone(),
                connected: inner.connected,
                ping_ms: inner.ping_ms,
                server_version: inner.server_version.clone(),
                error: inner.error.clone(),
            },
        }
    }

    fn set_connecting(&self) {
        let mut inner = self.lock();
        inner.connected = false;
        inner.ping_ms = None;
    }

    fn set_connected(&self, server_version: String) {
        let mut inner = self.lock();
        inner.connected = true;
        inner.server_version = Some(server_version);
        inner.error = None;
        inner.pending_ping = None;
    }

    fn set_disconnected(&self, error: Option<String>) {
        let mut inner = self.lock();
        inner.connected = false;
        inner.ping_ms = None;
        inner.pending_ping = None;
        inner.error = error;
    }

    fn begin_ping(&self) -> TcpMessage {
        let mut inner = self.lock();
        inner.next_ping_id = inner.next_ping_id.wrapping_add(1);
        let ping_id = inner.next_ping_id;
        inner.pending_ping = Some((ping_id, Instant::now()));

        TcpMessage::Ping { id: ping_id }
    }

    fn handle_pong(&self, ping_id: u64) {
        let mut inner = self.lock();

        if let Some((pending_id, sent_at)) = inner.pending_ping
            && pending_id == ping_id
        {
            inner.ping_ms = Some(sent_at.elapsed().as_millis() as u64);
            inner.pending_ping = None;
        }
    }
}

pub async fn run(server_addr: &str) -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = server_addr.parse()?;
    let state = ClientState::new(server_addr);
    let control_listener = TcpListener::bind(control::control_addr()).await?;

    let provider: StatusProvider = {
        let state = state.clone();
        Arc::new(move || state.status())
    };

    control::spawn(control_listener, provider);

    println!(
        "[Client] Conduit {} connecting to {server_addr} (protocol {PROTOCOL_VERSION})",
        env!("CARGO_PKG_VERSION")
    );

    loop {
        state.set_connecting();

        match connect_and_serve(addr, state.clone()).await {
            Ok(()) => state.set_disconnected(None),
            Err(error) => {
                eprintln!("[Client] Connection failed: {error}");
                state.set_disconnected(Some(error.to_string()));
            }
        }

        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn connect_and_serve(
    addr: SocketAddr,
    state: ClientState,
) -> Result<(), Box<dyn std::error::Error>> {
    let app_version = env!("CARGO_PKG_VERSION");
    let mut peer = connect(&addr.to_string()).await?;

    let hello = ClientHello {
        protocol_version: PROTOCOL_VERSION,
        app_version: app_version.to_string(),
        os: std::env::consts::OS.to_string(),
    };

    peer.send(&encode(&hello)?).await?;

    let data = peer.receive().await?;
    let response: ServerHello = decode(&data)?;

    if !response.accepted {
        let reason = response
            .reason
            .unwrap_or_else(|| "server refused the connection".to_string());

        return Err(io::Error::new(io::ErrorKind::ConnectionRefused, reason).into());
    }

    let udp_bind = if addr.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };

    let udp = DatagramSocket::bind(udp_bind).await?;
    let udp_port = udp.local_addr()?.port();

    let (mut reader, writer) = peer.split();
    let (tx, rx) = mpsc::channel(64);
    spawn_tcp_writer(writer, rx);

    send_message(&tx, TcpMessage::UdpRegistration { port: udp_port }).await?;

    state.set_connected(response.app_version.clone());

    println!(
        "[Client] Connected to {} (server {})",
        addr, response.app_version
    );

    let mut ticker = tokio::time::interval(Duration::from_secs(2));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            result = reader.receive() => {
                let data = result?;
                let message: TcpMessage = decode(&data)?;

                match message {
                    TcpMessage::Text { text } => {
                        println!("[Client] {text}");
                    }

                    TcpMessage::Ping { id } => {
                        send_message(&tx, TcpMessage::Pong { id }).await?;
                    }

                    TcpMessage::Pong { id } => {
                        state.handle_pong(id);
                    }

                    TcpMessage::Quit => {
                        return Ok(());
                    }

                    TcpMessage::UdpRegistration { .. } => {}
                }
            }

            result = udp.receive_from() => {
                let (data, _from) = result?;

                match decode::<RealtimeMessage>(&data) {
                    Ok(RealtimeMessage::Text { text }) => println!("[Client] [UDP] {text}"),
                    Ok(RealtimeMessage::Cursor { x, y }) => {
                        println!("[Client] [UDP] cursor -> ({x:.1}, {y:.1})");
                    }
                    Err(error) => eprintln!("[Client] Invalid UDP message: {error}"),
                }
            }

            _ = ticker.tick() => {
                send_message(&tx, state.begin_ping()).await?;
            }
        }
    }
}

async fn send_message(
    sender: &mpsc::Sender<TcpMessage>,
    message: TcpMessage,
) -> Result<(), Box<dyn std::error::Error>> {
    sender
        .send(message)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "TCP writer task stopped"))?;

    Ok(())
}

fn spawn_tcp_writer(mut writer: PeerWriter, mut messages: mpsc::Receiver<TcpMessage>) {
    tokio::spawn(async move {
        while let Some(message) = messages.recv().await {
            let data = match encode(&message) {
                Ok(data) => data,
                Err(error) => {
                    eprintln!("[Client] Failed to encode TCP message: {error}");
                    continue;
                }
            };

            if let Err(error) = writer.send(&data).await {
                eprintln!("[Client] TCP send error: {error}");
                break;
            }
        }
    });
}
