use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use conduit_network::{DatagramSocket, NetworkError, connect};
use conduit_protocol::{
    ClientHello, PROTOCOL_VERSION, RealtimeMessage, ServerHello, TcpMessage, decode, encode,
};

use crate::prompt;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    println!("\nConduit Chat Client\n");

    let address = prompt("Server IP address: ")?;

    let socket_addr: SocketAddr = match address.parse::<SocketAddr>() {
        Ok(addr) => addr,
        Err(_) => {
            let ip: IpAddr = address.parse()?;
            SocketAddr::new(ip, crate::PORT)
        }
    };

    let app_version = env!("CARGO_PKG_VERSION");

    println!("\nConduit v{app_version}");
    println!("Protocol version: {PROTOCOL_VERSION}");
    println!("Connecting to {}...", socket_addr);

    let mut peer = connect(&socket_addr.to_string()).await?;

    println!("Connected to server!");
    println!("Sending identification...");

    let hello = ClientHello {
        protocol_version: PROTOCOL_VERSION,
        app_version: app_version.to_string(),
        os: std::env::consts::OS.to_string(),
    };

    peer.send(&encode(&hello)?).await?;

    let data = peer.receive().await?;
    let response: ServerHello = decode(&data)?;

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

    // UDP uses the same port number as TCP, but it is a separate transport.
    let udp_bind = if socket_addr.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };

    let udp = Arc::new(DatagramSocket::bind(udp_bind).await?);
    let udp_port = udp.local_addr()?.port();
    let realtime_addr = SocketAddr::new(socket_addr.ip(), socket_addr.port());

    let (mut reader, mut writer) = peer.split();

    writer
        .send(&encode(&TcpMessage::UdpRegistration { port: udp_port })?)
        .await?;

    println!("\nWelcome to Conduit Chat!");
    println!("Type a message and press Enter to send it over TCP (reliable).");
    println!("Type /udp <text> to send a real-time message over UDP.");
    println!("Type /quit to disconnect.\n");

    // Messages from the server arrive asynchronously, without a client request.
    tokio::spawn(async move {
        loop {
            match reader.receive().await {
                Ok(data) => match decode::<TcpMessage>(&data) {
                    Ok(TcpMessage::Text { text }) => println!("\n{text}\n"),
                    Ok(TcpMessage::Quit) => {
                        println!("\n[Server] Session closed by server.");
                        break;
                    }
                    Ok(other) => {
                        println!("\n[Client] Unexpected TCP message: {other:?}\n");
                    }
                    Err(error) => {
                        eprintln!("\n[Client] Invalid TCP message: {error}");
                    }
                },

                Err(NetworkError::ConnectionClosed) => {
                    println!("\n[Client] Disconnected from server.");
                    break;
                }

                Err(error) => {
                    eprintln!("\n[Client] Receive error: {error}");
                    break;
                }
            }
        }
    });

    let udp_receiver = Arc::clone(&udp);

    tokio::spawn(async move {
        loop {
            match udp_receiver.receive_from().await {
                Ok((data, _from)) => match decode::<RealtimeMessage>(&data) {
                    Ok(RealtimeMessage::Text { text }) => println!("\n[UDP] {text}\n"),
                    Ok(RealtimeMessage::Cursor { x, y }) => {
                        println!("\n[UDP] Cursor -> ({x:.1}, {y:.1})\n");
                    }
                    Err(error) => {
                        eprintln!("\n[Client] Invalid UDP message: {error}");
                    }
                },

                Err(error) => {
                    eprintln!("\n[Client] UDP receive error: {error}");
                    break;
                }
            }
        }
    });

    loop {
        let message = prompt("You > ")?;

        if message.is_empty() {
            continue;
        }

        if message == "/quit" {
            writer.send(&encode(&TcpMessage::Quit)?).await?;
            println!("Disconnected from server.");
            break;
        }

        if let Some(text) = message.strip_prefix("/udp ") {
            let datagram = RealtimeMessage::Text {
                text: text.to_string(),
            };

            match udp.send_to(realtime_addr, &encode(&datagram)?).await {
                Ok(()) => println!("[UDP] Message sent (unreliable)."),
                Err(error) => eprintln!("[UDP] Send error: {error}"),
            }

            continue;
        }

        writer
            .send(&encode(&TcpMessage::Text { text: message })?)
            .await?;
    }

    Ok(())
}
