use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::Mutex;
use tokio_util::codec::{FramedRead, FramedWrite};
use futures::stream::StreamExt;
use futures::sink::SinkExt;

use crate::config::FutuConfig;
use crate::protocol::FutuMessage;
use crate::protocol::codec::FrameCodec;

type Writer = FramedWrite<OwnedWriteHalf, FrameCodec>;
type Reader = FramedRead<OwnedReadHalf, FrameCodec>;

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Manages the TCP connection to Futu OpenD.
/// Read and write halves are split to avoid deadlocks.
pub struct FutuConnection {
    config: FutuConfig,
    writer: Mutex<Writer>,
    reader: Mutex<Reader>,
    serial_counter: AtomicU32,
    conn_id: Mutex<u64>,
    /// Unix time (ms) of the last frame received from OpenD.  Used by the
    /// keepalive loop to detect half-open connections where sends still
    /// succeed but nothing ever comes back.
    last_recv_ms: AtomicU64,
}

impl FutuConnection {
    /// Connect to Futu OpenD gateway.
    pub async fn connect(config: FutuConfig) -> Result<Self, ConnectionError> {
        let addr = format!("{}:{}", config.host, config.port);
        tracing::info!("Connecting to Futu OpenD at {}", addr);
        let stream = TcpStream::connect(&addr).await?;
        stream.set_nodelay(true)?;
        // Split TCP stream into independent read/write halves (no shared lock)
        let (read_half, write_half) = stream.into_split();
        let reader = FramedRead::new(read_half, FrameCodec::Plain);
        let writer = FramedWrite::new(write_half, FrameCodec::Plain);

        Ok(Self {
            config,
            writer: Mutex::new(writer),
            reader: Mutex::new(reader),
            serial_counter: AtomicU32::new(1),
            conn_id: Mutex::new(0),
            last_recv_ms: AtomicU64::new(now_millis()),
        })
    }

    /// Get the next serial number.
    pub fn next_serial(&self) -> u32 {
        self.serial_counter.fetch_add(1, Ordering::SeqCst)
    }

    /// Send a message (with optional encryption), auto-generating serial number.
    pub async fn send(&self, proto_id: u32, body: &[u8]) -> Result<u32, ConnectionError> {
        let serial_no = self.next_serial();
        self.send_with_serial(proto_id, body, serial_no).await?;
        Ok(serial_no)
    }

    /// Send a message with a specific serial number (with optional encryption).
    pub async fn send_with_serial(&self, proto_id: u32, body: &[u8], serial_no: u32) -> Result<(), ConnectionError> {
        tracing::debug!("SEND proto_id={}, serial_no={}, body_len={}", proto_id, serial_no, body.len());
        let msg = FutuMessage { proto_id, serial_no, body: body.to_vec() };
        let mut writer = self.writer.lock().await;
        writer.send(msg).await.map_err(|e| ConnectionError::Send(e.to_string()))?;
        Ok(())
    }

    /// Receive the next message (with optional decryption).
    pub async fn recv(&self) -> Result<FutuMessage, ConnectionError> {
        let mut reader = self.reader.lock().await;
        match reader.next().await {
            Some(Ok(msg)) => {
                tracing::debug!("RECV proto_id={}, serial_no={}, body_len={}", msg.proto_id, msg.serial_no, msg.body.len());
                self.last_recv_ms.store(now_millis(), Ordering::Relaxed);
                Ok(msg)
            }
            Some(Err(e)) => {
                tracing::error!("Receive error: {}", e);
                Err(ConnectionError::Receive(e.to_string()))
            }
            None => {
                tracing::warn!("Connection disconnected");
                Err(ConnectionError::Disconnected)
            }
        }
    }

    /// Milliseconds elapsed since the last frame was received from OpenD.
    pub fn millis_since_last_recv(&self) -> u64 {
        now_millis().saturating_sub(self.last_recv_ms.load(Ordering::Relaxed))
    }

    /// Only performed by InitConnect, before starting keepalive and receive tasks.
    pub(super) async fn set_codec(&self, codec: FrameCodec) {
        *self.reader.lock().await.decoder_mut() = codec.clone();
        *self.writer.lock().await.encoder_mut() = codec;
    }

    pub async fn is_encrypted(&self) -> bool {
        matches!(self.writer.lock().await.encoder(), FrameCodec::Aes(_))
    }

    /// Set the connection ID.
    pub async fn set_conn_id(&self, id: u64) {
        let mut conn_id = self.conn_id.lock().await;
        *conn_id = id;
    }

    /// Get the connection ID.
    pub async fn conn_id(&self) -> u64 {
        *self.conn_id.lock().await
    }

    pub fn config(&self) -> &FutuConfig {
        &self.config
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectionError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("send error: {0}")]
    Send(String),
    #[error("receive error: {0}")]
    Receive(String),
    #[error("decryption error: {0}")]
    Decryption(String),
    #[error("connection disconnected")]
    Disconnected,
    #[error("TCP connection timed out after {0}s")]
    ConnectTimeout(u64),
    #[error("request timed out after {0}s (proto_id={1})")]
    Timeout(u64, u32),
}
