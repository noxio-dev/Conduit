use std::io::ErrorKind;
use std::net::SocketAddr;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::error::NetworkError;

const MAX_FRAME_SIZE: usize = 1024 * 1024; // 1 MiB
const FRAME_HEADER_SIZE: usize = std::mem::size_of::<u32>();

pub struct Peer {
    stream: TcpStream,
}

impl Peer {
    pub fn new(stream: TcpStream) -> Self {
        // Latency matters more than packet efficiency for cursor and input
        // events, so disable Nagle's algorithm.
        let _ = stream.set_nodelay(true);

        Self { stream }
    }

    pub fn peer_addr(&self) -> Result<SocketAddr, NetworkError> {
        Ok(self.stream.peer_addr()?)
    }

    pub async fn send(&mut self, data: &[u8]) -> Result<(), NetworkError> {
        write_frame(&mut self.stream, data).await
    }

    pub async fn receive(&mut self) -> Result<Vec<u8>, NetworkError> {
        read_frame(&mut self.stream).await
    }

    /// Splits the TCP stream into independent reader and writer halves.
    ///
    /// This allows receiving and sending at the same time, for example so a
    /// server can push messages without waiting for a request.
    pub fn split(self) -> (PeerReader, PeerWriter) {
        let (stream, writer) = self.stream.into_split();

        (PeerReader { stream }, PeerWriter { stream: writer })
    }
}

pub struct PeerReader {
    stream: OwnedReadHalf,
}

impl PeerReader {
    pub async fn receive(&mut self) -> Result<Vec<u8>, NetworkError> {
        read_frame(&mut self.stream).await
    }
}

pub struct PeerWriter {
    stream: OwnedWriteHalf,
}

impl PeerWriter {
    pub async fn send(&mut self, data: &[u8]) -> Result<(), NetworkError> {
        write_frame(&mut self.stream, data).await
    }
}

async fn write_frame<W>(writer: &mut W, data: &[u8]) -> Result<(), NetworkError>
where
    W: AsyncWrite + Unpin,
{
    if data.len() > MAX_FRAME_SIZE {
        return Err(NetworkError::FrameTooLarge);
    }

    let size = (data.len() as u32).to_be_bytes();

    writer.write_all(&size).await?;
    writer.write_all(data).await?;
    writer.flush().await?;

    Ok(())
}

async fn read_frame<R>(reader: &mut R) -> Result<Vec<u8>, NetworkError>
where
    R: AsyncRead + Unpin,
{
    let mut header = [0u8; FRAME_HEADER_SIZE];

    if let Err(error) = reader.read_exact(&mut header).await {
        return Err(frame_read_error(error));
    }

    let size = u32::from_be_bytes(header) as usize;

    if size > MAX_FRAME_SIZE {
        return Err(NetworkError::FrameTooLarge);
    }

    let mut buffer = vec![0u8; size];

    if let Err(error) = reader.read_exact(&mut buffer).await {
        return Err(frame_read_error(error));
    }

    Ok(buffer)
}

fn frame_read_error(error: std::io::Error) -> NetworkError {
    if error.kind() == ErrorKind::UnexpectedEof {
        NetworkError::ConnectionClosed
    } else {
        NetworkError::Io(error)
    }
}
