use std::net::SocketAddr;

use tokio::net::UdpSocket;

use crate::error::NetworkError;

/// Maximum size of an application datagram.
///
/// Stay below the Ethernet MTU (1500 bytes) to avoid IP fragmentation,
/// which increases the risk of loss. Larger messages must go over TCP.
pub const MAX_DATAGRAM_SIZE: usize = 1400;

/// Minimal UDP socket for real-time messages.
pub struct DatagramSocket {
    socket: UdpSocket,
}

impl DatagramSocket {
    pub async fn bind(addr: &str) -> Result<Self, NetworkError> {
        let socket = UdpSocket::bind(addr).await?;

        Ok(Self { socket })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, NetworkError> {
        Ok(self.socket.local_addr()?)
    }

    pub async fn send_to(&self, addr: SocketAddr, data: &[u8]) -> Result<(), NetworkError> {
        if data.len() > MAX_DATAGRAM_SIZE {
            return Err(NetworkError::DatagramTooLarge);
        }

        self.socket.send_to(data, addr).await?;

        Ok(())
    }

    pub async fn receive_from(&self) -> Result<(Vec<u8>, SocketAddr), NetworkError> {
        let mut buffer = [0u8; MAX_DATAGRAM_SIZE];
        let (size, addr) = self.socket.recv_from(&mut buffer).await?;

        Ok((buffer[..size].to_vec(), addr))
    }
}
