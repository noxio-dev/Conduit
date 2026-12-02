use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use conduit_network::{DatagramSocket, Listener, NetworkError, Peer, PeerWriter};
use conduit_protocol::{
    ClientHello, PROTOCOL_VERSION, RealtimeMessage, ServerHello, TcpMessage, decode, encode,
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::{Duration, MissedTickBehavior};

use crate::PORT;
use crate::control::{self, ClientInfo, ConnectionInfo, Role, Status, StatusProvider};

type ClientId = u64;

struct Client {
    label: String,
    os: String,
    tcp_addr: SocketAddr,
    udp_addr: Option<SocketAddr>,
    tcp_tx: mpsc::Sender<TcpMessage>,
    connected_at: Instant,
    ping_ms: Option<u64>,
    pending_ping: Option<(u64, Instant)>,
}

#[derive(Default)]
struct Inner {
    clients: HashMap<ClientId, Client>,
    udp_routes: HashMap<SocketAddr, ClientId>,
    next_id: ClientId,
    next_ping_id: u64,
}

#[derive(Clone)]
pub struct ServerState {
    inner: Arc<Mutex<Inner>>,
    started: Instant,
}

impl ServerState {
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            started: Instant::now(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("server state poisoned")
    }

    fn status(&self) -> Status {
        let inner = self.lock();

        let mut clients: Vec<ClientInfo> = inner
            .clients
            .iter()
            .map(|(id, client)| ClientInfo {
                id: *id,
                address: client.tcp_addr.to_string(),
                os: client.os.clone(),
                ping_ms: client.ping_ms,
                udp_registered: client.udp_addr.is_some(),
                connected_secs: client.connected_at.elapsed().as_secs(),
            })
            .collect();

        clients.sort_by_key(|client| client.id);

        Status {
            role: Role::Server,
            uptime_secs: self.started.elapsed().as_secs(),
            connection: ConnectionInfo::Server {
                listen_addr: format!("0.0.0.0:{PORT}"),
                clients,
            },
        }
    }

    fn next_id(&self) -> ClientId {
        let mut inner = self.lock();
        inner.next_id += 1;
        inner.next_id
    }

    fn register(
        &self,
        id: ClientId,
        tcp_addr: SocketAddr,
        os: String,
        label: String,
        tcp_tx: mpsc::Sender<TcpMessage>,
    ) {
        let mut inner = self.lock();

        inner.clients.insert(
            id,
            Client {
                label,
                os,
                tcp_addr,
                udp_addr: None,
                tcp_tx,
                connected_at: Instant::now(),
                ping_ms: None,
                pending_ping: None,
            },
        );
    }

    fn unregister(&self, id: ClientId) {
        let mut inner = self.lock();

        if let Some(client) = inner.clients.remove(&id)
            && let Some(udp_addr) = client.udp_addr
        {
            inner.udp_routes.remove(&udp_addr);
        }
    }

    fn register_udp(&self, id: ClientId, udp_addr: SocketAddr) {
        let mut inner = self.lock();

        let Some(client) = inner.clients.get_mut(&id) else {
            return;
        };

        if let Some(previous) = client.udp_addr.replace(udp_addr) {
            inner.udp_routes.remove(&previous);
        }

        inner.udp_routes.insert(udp_addr, id);
    }

    fn label_for_udp(&self, addr: SocketAddr) -> Option<String> {
        let inner = self.lock();

        inner
            .udp_routes
            .get(&addr)
            .and_then(|id| inner.clients.get(id))
            .map(|client| client.label.clone())
    }

    fn tcp_senders(&self) -> Vec<mpsc::Sender<TcpMessage>> {
        self.lock()
            .clients
            .values()
            .map(|client| client.tcp_tx.clone())
            .collect()
    }

    fn udp_addrs(&self, except: Option<SocketAddr>) -> Vec<SocketAddr> {
        self.lock()
            .udp_routes
            .keys()
            .copied()
            .filter(|addr| Some(*addr) != except)
            .collect()
    }

    fn begin_pings(&self) -> Vec<(u64, mpsc::Sender<TcpMessage>)> {
        let mut inner = self.lock();
        inner.next_ping_id = inner.next_ping_id.wrapping_add(1);
        let ping_id = inner.next_ping_id;
        let now = Instant::now();

        inner
            .clients
            .values_mut()
            .map(|client| {
                client.pending_ping = Some((ping_id, now));
                (ping_id, client.tcp_tx.clone())
            })
            .collect()
    }

    fn handle_pong(&self, id: ClientId, ping_id: u64) {
        let mut inner = self.lock();

        let Some(client) = inner.clients.get_mut(&id) else {
            return;
        };

        if let Some((pending_id, sent_at)) = client.pending_ping
            && pending_id == ping_id
        {
            client.ping_ms = Some(sent_at.elapsed().as_millis() as u64);
            client.pending_ping = None;
        }
    }

    async fn send_tcp(&self, id: ClientId, message: TcpMessage) {
        let sender = {
            let inner = self.lock();
            inner.clients.get(&id).map(|client| client.tcp_tx.clone())
        };

        if let Some(sender) = sender
            && let Err(error) = sender.send(message).await
        {
            eprintln!("[Server] Failed to queue TCP message: {error}");
        }
    }

    async fn broadcast_tcp(&self, message: TcpMessage) {
        for sender in self.tcp_senders() {
            if let Err(error) = sender.send(message.clone()).await {
                eprintln!("[Server] Failed to queue TCP broadcast: {error}");
            }
        }
    }

    async fn broadcast_udp(
        &self,
        socket: &DatagramSocket,
        message: &RealtimeMessage,
        except: Option<SocketAddr>,
    ) {
        let data = match encode(message) {
            Ok(data) => data,
            Err(error) => {
                eprintln!("[Server] Failed to encode UDP message: {error}");
                return;
            }
        };

        for addr in self.udp_addrs(except) {
            if let Err(error) = socket.send_to(addr, &data).await {
                eprintln!("[Server] UDP send to {addr} failed: {error}");
            }
        }
    }
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let state = ServerState::new();
    let listener = Listener::bind(&format!("0.0.0.0:{PORT}")).await?;
    let udp = Arc::new(DatagramSocket::bind(&format!("0.0.0.0:{PORT}")).await?);
    let control_listener = TcpListener::bind(control::control_addr()).await?;

    let provider: StatusProvider = {
        let state = state.clone();
        Arc::new(move || state.status())
    };

    control::spawn(control_listener, provider);
    spawn_ping_loop(state.clone());
    spawn_udp_receiver(Arc::clone(&udp), state.clone());

    println!(
        "[Server] Conduit {} listening on TCP/UDP port {PORT} (protocol {PROTOCOL_VERSION})",
        env!("CARGO_PKG_VERSION")
    );

    loop {
        let peer = listener.accept().await?;
        let state = state.clone();

        tokio::spawn(async move {
            if let Err(error) = handle_peer(peer, state).await {
                eprintln!("[Server] Connection error: {error}");
            }
        });
    }
}

async fn handle_peer(peer: Peer, state: ServerState) -> Result<(), Box<dyn std::error::Error>> {
    let server_version = env!("CARGO_PKG_VERSION");
    let tcp_addr = peer.peer_addr()?;

    println!("[Server] Incoming connection from {tcp_addr}...");

    let (mut reader, mut writer) = peer.split();

    // Receive client identification.
    let data = match reader.receive().await {
        Ok(data) => data,
        Err(error) => {
            eprintln!("[Server] Failed to receive handshake from {tcp_addr}: {error}");
            return Ok(());
        }
    };

    // Decode client identification.
    let hello: ClientHello = match decode(&data) {
        Ok(hello) => hello,
        Err(error) => {
            eprintln!("[Server] Invalid handshake from {tcp_addr}: {error}");
            return Ok(());
        }
    };

    println!(
        "[Server] Client identification: OS={}, version={}, protocol={}",
        hello.os, hello.app_version, hello.protocol_version
    );

    // Check protocol version.
    if hello.protocol_version != PROTOCOL_VERSION {
        let response = ServerHello::rejected(
            server_version,
            &format!(
                "Protocol version mismatch. Server uses {}, client uses {}.",
                PROTOCOL_VERSION, hello.protocol_version
            ),
        );

        writer.send(&encode(&response)?).await?;

        println!("[Server] Connection rejected: protocol mismatch.");
        return Ok(());
    }

    // Check Conduit application version.
    if hello.app_version != server_version {
        let response = ServerHello::rejected(
            server_version,
            &format!(
                "Version mismatch. Server uses {}, client uses {}.",
                server_version, hello.app_version
            ),
        );

        writer.send(&encode(&response)?).await?;

        println!("[Server] Connection rejected: version mismatch.");
        return Ok(());
    }

    // Accept client.
    let response = ServerHello::accepted(server_version);
    writer.send(&encode(&response)?).await?;

    let id = state.next_id();
    let label = format!("#{id} ({}, {tcp_addr})", hello.os);

    // Each client gets its own outgoing queue. This is what lets the server
    // (and other tasks) push messages asynchronously without owning the socket.
    let (tcp_tx, tcp_rx) = mpsc::channel(64);
    state.register(id, tcp_addr, hello.os.clone(), label.clone(), tcp_tx);
    spawn_tcp_writer(writer, tcp_rx);

    println!(
        "[Server] {label} accepted. Running Conduit {}.",
        hello.app_version
    );

    state
        .broadcast_tcp(TcpMessage::Text {
            text: format!("[Server] {label} joined."),
        })
        .await;

    // Keep the read half here: incoming traffic never blocks outgoing traffic.
    loop {
        let data = match reader.receive().await {
            Ok(data) => data,
            Err(NetworkError::ConnectionClosed) => {
                println!("[Server] {label} disconnected.");
                break;
            }
            Err(error) => {
                println!("[Server] {label} connection error: {error}");
                break;
            }
        };

        let message: TcpMessage = match decode(&data) {
            Ok(message) => message,
            Err(error) => {
                eprintln!("[Server] {label}: invalid TCP message: {error}");
                continue;
            }
        };

        match message {
            TcpMessage::UdpRegistration { port } => {
                let udp_addr = SocketAddr::new(tcp_addr.ip(), port);
                state.register_udp(id, udp_addr);

                println!("[Server] {label}: UDP endpoint registered at {udp_addr}");

                state
                    .send_tcp(
                        id,
                        TcpMessage::Text {
                            text: format!("[Server] UDP endpoint registered on port {port}."),
                        },
                    )
                    .await;
            }

            TcpMessage::Text { text } => {
                println!("[Server] {label}: {text}");

                state
                    .broadcast_tcp(TcpMessage::Text {
                        text: format!("{label}: {text}"),
                    })
                    .await;
            }

            TcpMessage::Ping { id: ping_id } => {
                state.send_tcp(id, TcpMessage::Pong { id: ping_id }).await;
            }

            TcpMessage::Pong { id: ping_id } => {
                state.handle_pong(id, ping_id);
            }

            TcpMessage::Quit => {
                println!("[Server] {label} is leaving.");
                break;
            }
        }
    }

    state.unregister(id);
    state
        .broadcast_tcp(TcpMessage::Text {
            text: format!("[Server] {label} left."),
        })
        .await;

    Ok(())
}

fn spawn_tcp_writer(mut writer: PeerWriter, mut messages: mpsc::Receiver<TcpMessage>) {
    tokio::spawn(async move {
        while let Some(message) = messages.recv().await {
            let data = match encode(&message) {
                Ok(data) => data,
                Err(error) => {
                    eprintln!("[Server] Failed to encode TCP message: {error}");
                    continue;
                }
            };

            if let Err(error) = writer.send(&data).await {
                eprintln!("[Server] TCP send error: {error}");
                break;
            }
        }
    });
}

fn spawn_ping_loop(state: ServerState) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(2));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            ticker.tick().await;

            for (ping_id, sender) in state.begin_pings() {
                if sender.send(TcpMessage::Ping { id: ping_id }).await.is_err() {
                    // The writer task already stopped; the reader loop will
                    // clean up this client.
                }
            }
        }
    });
}

fn spawn_udp_receiver(udp: Arc<DatagramSocket>, state: ServerState) {
    tokio::spawn(async move {
        loop {
            let (data, from) = match udp.receive_from().await {
                Ok(datagram) => datagram,
                Err(error) => {
                    eprintln!("[Server] UDP receive error: {error}");
                    continue;
                }
            };

            let message: RealtimeMessage = match decode(&data) {
                Ok(message) => message,
                Err(error) => {
                    eprintln!("[Server] Invalid UDP message from {from}: {error}");
                    continue;
                }
            };

            let Some(label) = state.label_for_udp(from) else {
                eprintln!("[Server] UDP message from unregistered endpoint {from}");
                continue;
            };

            match message {
                RealtimeMessage::Text { text } => {
                    println!("[Server] [UDP] {label}: {text}");

                    state
                        .broadcast_udp(
                            &udp,
                            &RealtimeMessage::Text {
                                text: format!("{label}: {text}"),
                            },
                            Some(from),
                        )
                        .await;
                }

                RealtimeMessage::Cursor { x, y } => {
                    println!("[Server] [UDP] {label}: cursor -> ({x:.1}, {y:.1})");

                    state
                        .broadcast_udp(&udp, &RealtimeMessage::Cursor { x, y }, Some(from))
                        .await;
                }
            }
        }
    });
}
