mod client;
mod server;

use std::io::{self, Write};

pub(crate) const PORT: u16 = 24800;

pub(crate) fn prompt(message: &str) -> io::Result<String> {
    print!("{message}");
    io::stdout().flush()?;

    let mut input = String::new();
    io::stdin().read_line(&mut input)?;

    Ok(input.trim().to_string())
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
                if let Err(error) = client::run().await {
                    eprintln!("\nClient error: {error}");
                }
                break;
            }

            "2" | "server" => {
                if let Err(error) = server::run().await {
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
