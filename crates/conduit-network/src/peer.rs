use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::error::NetworkError;

const MAX_FRAME_SIZE: usize = 1024 * 1024; // 1 MiB

pub struct Peer {
    stream: TcpStream,
}

impl Peer {
    pub fn new(stream: TcpStream) -> Self {
        Self { stream }
    }

    pub async fn send(&mut self, data: &[u8]) -> Result<(), NetworkError> {
        if data.len() > MAX_FRAME_SIZE {
            return Err(NetworkError::FrameTooLarge);
        }

        let size = (data.len() as u32).to_be_bytes();

        self.stream.write_all(&size).await?;
        self.stream.write_all(data).await?;
        self.stream.flush().await?;

        Ok(())
    }

    pub async fn receive(&mut self) -> Result<Vec<u8>, NetworkError> {
        let size = self.stream.read_u32().await? as usize;

        if size > MAX_FRAME_SIZE {
            return Err(NetworkError::FrameTooLarge);
        }

        let mut buffer = vec![0u8; size];

        self.stream.read_exact(&mut buffer).await?;

        Ok(buffer)
    }
}
