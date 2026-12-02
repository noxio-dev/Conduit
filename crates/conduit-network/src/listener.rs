use tokio::net::{TcpListener, TcpStream};

use crate::error::NetworkError;
use crate::peer::Peer;

pub struct Listener {
    listener: TcpListener,
}

impl Listener {
    pub async fn bind(addr: &str) -> Result<Self, NetworkError> {
        let listener = TcpListener::bind(addr).await?;

        Ok(Self { listener })
    }

    pub async fn accept(&self) -> Result<Peer, NetworkError> {
        let (stream, _) = self.listener.accept().await?;

        Ok(Peer::new(stream))
    }
}

pub async fn connect(addr: &str) -> Result<Peer, NetworkError> {
    let stream = TcpStream::connect(addr).await?;

    Ok(Peer::new(stream))
}
