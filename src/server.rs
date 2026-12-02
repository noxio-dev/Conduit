use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use conduit_network::{DatagramSocket, Listener, NetworkError, Peer, PeerWriter};
use conduit_protocol::{
    ClientHello, PROTOCOL_VERSION, RealtimeMessage, ServerHello, TcpMessage, decode, encode,
};
use local_ip_address::list_afinet_netifas;
use tokio::sync::mpsc;

use crate::PORT;

type ClientId = u64;

struct Client {
    label: String,
    udp_addr: Option<SocketAddr>,
    tcp_tx: mpsc::Sender<TcpMessage>,
}

#[derive(Default)]
struct Inner {
    clients: HashMap<ClientId, Client>,
    udp_routes: HashMap<SocketAddr, ClientId>,
    next_id: ClientId,
}

#[derive(Clone, Default)]
struct ServerState {
    inner: Arc<Mutex<Inner>>,
}

impl ServerState {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("server state poisoned")
    }

    fn next_id(&self) -> ClientId {
        let mut inner = self.lock();
        inner.next_id += 1;
        inner.next_id
    }

    fn register(&self, id: ClientId, label: String, tcp_tx: mpsc::Sender<TcpMessage>) {
        let mut inner = self.lock();

        inner.clients.insert(
            id,
            Client {
                label,
                udp_addr: None,
                tcp_tx,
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

    fn client_count(&self) -> usize {
        self.lock().clients.len()
    }

    fn udp_client_count(&self) -> usize {
        self.lock().udp_routes.len()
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
    println!("\nStarting Conduit server...\n");

    let listener = Listener::bind(&format!("0.0.0.0:{PORT}")).await?;
    let udp = Arc::new(DatagramSocket::bind(&format!("0.0.0.0:{PORT}")).await?);

    let state = ServerState::default();
    let server_version = env!("CARGO_PKG_VERSION");

    println!("Conduit server v{server_version}");
    println!("Protocol version: {PROTOCOL_VERSION}");
    println!("TCP listening on port {PORT} (reliable sync)");
    println!("UDP listening on port {PORT} (real-time messages)");

    println!("\nAvailable IP addresses:");

    let interfaces = list_afinet_netifas()?;
    let mut found = false;

    for (name, ip) in interfaces {
        if ip.is_ipv4() && !ip.is_loopback() && !ip.is_unspecified() {
            println!("  {} ({})", ip, name);
            println!("  Connect using: {}:{}", ip, PORT);
            found = true;
        }
    }

    if !found {
        println!("  No local IPv4 address found.");
    }

    println!("\nWaiting for connections...");
    println!("Server console: type a message to broadcast it over TCP.");
    println!("Commands: /udp <text> to broadcast a real-time UDP message.\n");

    spawn_console(state.clone(), Arc::clone(&udp));
    spawn_udp_receiver(Arc::clone(&udp), state.clone());

    loop {
        let peer = listener.accept().await?;
        let state = state.clone();

        tokio::spawn(async move {
            if let Err(error) = handle_peer(peer, state, server_version).await {
                eprintln!("[Server] Connection error: {error}");
            }
        });
    }
}

async fn handle_peer(
    peer: Peer,
    state: ServerState,
    server_version: &'static str,
) -> Result<(), Box<dyn std::error::Error>> {
    let tcp_addr = peer.peer_addr()?;

    println!("\n[Server] Incoming connection from {tcp_addr}...");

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
    state.register(id, label.clone(), tcp_tx);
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

fn spawn_console(state: ServerState, udp: Arc<DatagramSocket>) {
    tokio::spawn(async move {
        let (line_tx, mut line_rx) = mpsc::channel::<String>(32);

        // Stdin is blocking: keep it on the blocking pool and forward lines
        // to an async task that can broadcast without blocking the runtime.
        tokio::task::spawn_blocking(move || {
            use std::io::BufRead;

            for line in std::io::stdin().lock().lines() {
                match line {
                    Ok(line) => {
                        if line_tx.blocking_send(line).is_err() {
                            break;
                        }
                    }
                    Err(error) => {
                        eprintln!("[Server] Console read error: {error}");
                        break;
                    }
                }
            }
        });

        while let Some(line) = line_rx.recv().await {
            let line = line.trim();

            if line.is_empty() {
                continue;
            }

            if let Some(text) = line.strip_prefix("/udp ") {
                state
                    .broadcast_udp(
                        &udp,
                        &RealtimeMessage::Text {
                            text: format!("[Server] {text}"),
                        },
                        None,
                    )
                    .await;

                println!(
                    "[Server] UDP message sent to {} client(s).",
                    state.udp_client_count()
                );

                continue;
            }

            let text = match line.strip_prefix("/tcp ") {
                Some(text) => format!("[Server] {text}"),
                None => format!("[Server] {line}"),
            };

            state.broadcast_tcp(TcpMessage::Text { text }).await;

            println!(
                "[Server] TCP message sent to {} client(s).",
                state.client_count()
            );
        }
    });
}
