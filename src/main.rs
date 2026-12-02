use conduit_network::{connect, Listener, NetworkError};
use conduit_protocol::{
    decode, encode, ClientHello, ServerHello, PROTOCOL_VERSION,
};
use local_ip_address::list_afinet_netifas;

use std::io::{self, Write};
use std::net::{IpAddr, SocketAddr};

const PORT: u16 = 24800;

fn prompt(message: &str) -> io::Result<String> {
    print!("{message}");
    io::stdout().flush()?;

    let mut input = String::new();
    io::stdin().read_line(&mut input)?;

    Ok(input.trim().to_string())
}

async fn run_server() -> Result<(), Box<dyn std::error::Error>> {
    println!("\nStarting Conduit chat server...\n");

    let listener = Listener::bind(&format!("0.0.0.0:{PORT}")).await?;

    let server_version = env!("CARGO_PKG_VERSION");

    println!("Conduit server v{server_version}");
    println!("Protocol version: {PROTOCOL_VERSION}");
    println!("Server listening on port {PORT}");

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

    println!("\nWaiting for connections...\n");

    loop {
        let mut peer = listener.accept().await?;

        println!("\n[Server] Incoming connection...");

        // Receive client identification.
        let data = match peer.receive().await {
            Ok(data) => data,
            Err(error) => {
                eprintln!("[Server] Failed to receive handshake: {error}");
                continue;
            }
        };

        // Decode client identification.
        let hello: ClientHello = match decode(&data) {
            Ok(hello) => hello,
            Err(error) => {
                eprintln!("[Server] Invalid handshake: {error}");
                continue;
            }
        };

        println!(
            "[Server] Client identification: OS={}, version={}, protocol={}",
            hello.os,
            hello.app_version,
            hello.protocol_version
        );

        // Check protocol version.
        if hello.protocol_version != PROTOCOL_VERSION {
            let response = ServerHello::rejected(
                server_version,
                &format!(
                    "Protocol version mismatch. Server uses {}, client uses {}.",
                    PROTOCOL_VERSION,
                    hello.protocol_version
                ),
            );

            peer.send(&encode(&response)?).await?;

            println!("[Server] Connection rejected: protocol mismatch.");
            continue;
        }

        // Check Conduit application version.
        if hello.app_version != server_version {
            let response = ServerHello::rejected(
                server_version,
                &format!(
                    "Version mismatch. Server uses {}, client uses {}.",
                    server_version,
                    hello.app_version
                ),
            );

            peer.send(&encode(&response)?).await?;

            println!("[Server] Connection rejected: version mismatch.");
            continue;
        }

        // Accept client.
        let response = ServerHello::accepted(server_version);
        peer.send(&encode(&response)?).await?;

        println!(
            "[Server] Client accepted! Running Conduit {} on {}.",
            hello.app_version,
            hello.os
        );

        // Start chat only after successful handshake.
        tokio::spawn(async move {
            loop {
                match peer.receive().await {
                    Ok(data) => {
                        let message = String::from_utf8_lossy(&data);

                        println!("\n[Client] {message}");

                        if message == "/quit" {
                            let _ = peer.send(b"Goodbye!").await;
                            println!("[Server] Client disconnected.");
                            break;
                        }

                        let response = format!("Server received: {message}");

                        if let Err(error) = peer.send(response.as_bytes()).await {
                            eprintln!("[Server] Send error: {error}");
                            break;
                        }
                    }

                    Err(NetworkError::ConnectionClosed) => {
                        println!("[Server] Client disconnected.");
                        break;
                    }

                    Err(error) => {
                        println!("[Server] Connection error: {error}");
                        break;
                    }
                }
            }
        });
    }
}

async fn run_client() -> Result<(), Box<dyn std::error::Error>> {
    println!("\nConduit Chat Client\n");

    let address = prompt("Server IP address: ")?;

    let socket_addr: SocketAddr = match address.parse::<SocketAddr>() {
        Ok(addr) => addr,
        Err(_) => {
            let ip: IpAddr = address.parse()?;
            SocketAddr::new(ip, PORT)
        }
    };

    let app_version = env!("CARGO_PKG_VERSION");

    println!("\nConduit v{app_version}");
    println!("Protocol version: {PROTOCOL_VERSION}");
    println!("Connecting to {}...", socket_addr);

    let mut peer = connect(&socket_addr.to_string()).await?;

    println!("Connected to server!");
    println!("Sending identification...");

    // Send client identification.
    let hello = ClientHello {
        protocol_version: PROTOCOL_VERSION,
        app_version: app_version.to_string(),
        os: std::env::consts::OS.to_string(),
    };

    peer.send(&encode(&hello)?).await?;

    // Wait for server response.
    let data = peer.receive().await?;
    let response: ServerHello = decode(&data)?;

    // Check server decision.
    if !response.accepted {
        println!("\nConnection refused!");

        if let Some(reason) = response.reason {
            println!("Reason: {reason}");
        }

        println!("Server version: {}", response.app_version);

        return Ok(());
    }

    println!(
        "\nConnection accepted! Server version: {}",
        response.app_version
    );

    println!("\nWelcome to Conduit Chat!");
    println!("Type a message and press Enter.");
    println!("Type /quit to disconnect.\n");

    // Chat loop.
    loop {
        let message = prompt("You > ")?;

        if message.is_empty() {
            continue;
        }

        peer.send(message.as_bytes()).await?;

        let response = peer.receive().await?;
        let response = String::from_utf8_lossy(&response);

        println!("\n{response}\n");

        if message == "/quit" {
            println!("Disconnected from server.");
            break;
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Conduit");
    println!();

    loop {
        println!("What do you want to do?");
        println!();
        println!("  1. Client");
        println!("  2. Server");
        println!();

        let choice = prompt("Conduit > ")?;

        match choice.to_lowercase().as_str() {
            "1" | "client" => {
                if let Err(error) = run_client().await {
                    eprintln!("\nClient error: {error}");
                }
                break;
            }

            "2" | "server" => {
                if let Err(error) = run_server().await {
                    eprintln!("\nServer error: {error}");
                }
                break;
            }

            _ => {
                println!("\nInvalid choice. Try again.\n");
            }
        }
    }

    Ok(())
}
