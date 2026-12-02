use conduit_network::{connect, Listener};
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
    println!("\nStarting Conduit server...\n");

    let listener = Listener::bind(&format!("0.0.0.0:{PORT}")).await?;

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

        println!("New client connected!");

        tokio::spawn(async move {
            loop {
                match peer.receive().await {
                    Ok(message) => {
                        println!(
                            "Received: {}",
                            String::from_utf8_lossy(&message)
                        );

                        if let Err(error) =
                            peer.send(b"Hello from Conduit server!").await
                        {
                            eprintln!("Send error: {error}");
                            break;
                        }
                    }

                    Err(error) => {
                        println!("Client disconnected: {error}");
                        break;
                    }
                }
            }
        });
    }
}

async fn run_client() -> Result<(), Box<dyn std::error::Error>> {
    println!("\nConduit Client\n");

    let address = prompt("Server IP address: ")?;

    let socket_addr: SocketAddr = match address.parse::<SocketAddr>() {
        Ok(addr) => addr,

        Err(_) => {
            let ip: IpAddr = address.parse()?;
            SocketAddr::new(ip, PORT)
        }
    };

    println!("\nConnecting to {}...", socket_addr);

    let mut peer = connect(&socket_addr.to_string()).await?;

    println!("Connected successfully!\n");

    peer.send(b"Hello from Conduit client!").await?;

    let response = peer.receive().await?;

    println!(
        "Server response: {}",
        String::from_utf8_lossy(&response)
    );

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
