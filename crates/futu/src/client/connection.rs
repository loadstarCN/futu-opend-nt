use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::Mutex;
use tokio::time::{timeout_at, Instant};
use tokio_util::codec::{FramedRead, FramedWrite};
use tokio_util::sync::CancellationToken;
use futures::stream::StreamExt;
use futures::sink::SinkExt;

use crate::config::FutuConfig;
use crate::protocol::FutuMessage;
use crate::protocol::codec::FrameCodec;

type Writer = FramedWrite<OwnedWriteHalf, FrameCodec>;
type Reader = FramedRead<OwnedReadHalf, FrameCodec>;

pub(super) fn request_deadline(timeout: Duration) -> Result<Instant, ConnectionError> {
    Instant::now().checked_add(timeout).ok_or_else(|| {
        ConnectionError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "request timeout exceeds the platform clock range",
        ))
    })
}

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
    closed: CancellationToken,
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
            closed: CancellationToken::new(),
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
        let deadline = request_deadline(Duration::from_secs(self.config.request_timeout_secs.max(1)))?;
        self.send_until(proto_id, body, serial_no, deadline).await
    }

    /// Waiting for the writer and flushing a frame share the request's deadline.
    pub(super) async fn send_until(
        &self,
        proto_id: u32,
        body: &[u8],
        serial_no: u32,
        deadline: Instant,
    ) -> Result<(), ConnectionError> {
        tracing::debug!("SEND proto_id={}, serial_no={}, body_len={}", proto_id, serial_no, body.len());
        let timeout = || ConnectionError::Timeout(self.config.request_timeout_secs.max(1), proto_id);
        let mut writer = tokio::select! {
            biased;
            _ = self.closed.cancelled() => return Err(ConnectionError::Disconnected),
            lock = timeout_at(deadline, self.writer.lock()) => lock.map_err(|_| timeout())?,
        };
        if Instant::now() >= deadline {
            return Err(timeout());
        }
        let msg = FutuMessage { proto_id, serial_no, body: body.to_vec() };
        self.flush_frame(&mut *writer, msg, deadline).await
    }

    async fn flush_frame<W: AsyncWrite + Unpin>(
        &self,
        writer: &mut FramedWrite<W, FrameCodec>,
        msg: FutuMessage,
        deadline: Instant,
    ) -> Result<(), ConnectionError> {
        let proto_id = msg.proto_id;
        // Once send starts, cancellation can leave a partial frame buffered.
        // Seal this session before releasing the writer in every failure path.
        let guard = self.closed.clone().drop_guard();
        tokio::select! {
            biased;
            _ = self.closed.cancelled() => return Err(ConnectionError::Disconnected),
            result = timeout_at(deadline, writer.send(msg)) => {
                result.map_err(|_| ConnectionError::Timeout(self.config.request_timeout_secs.max(1), proto_id))?
                    .map_err(|e| ConnectionError::Send(e.to_string()))?;
            }
        }
        guard.disarm();
        Ok(())
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed.is_cancelled()
    }

    pub(super) async fn cancelled(&self) {
        self.closed.cancelled().await;
    }

    pub(super) async fn shutdown(&self) {
        self.closed.cancel();
        // Bypass the framed writer so a canceled send is never flushed later.
        let _ = self.writer.lock().await.get_mut().shutdown().await;
    }

    /// Receive the next message (with optional decryption).
    pub async fn recv(&self) -> Result<FutuMessage, ConnectionError> {
        let mut reader = self.reader.lock().await;
        let frame = tokio::select! {
            biased;
            _ = self.closed.cancelled() => return Err(ConnectionError::Disconnected),
            frame = reader.next() => frame,
        };
        match frame {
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


#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn unrepresentable_deadline_is_an_input_error() {
        assert!(matches!(
            request_deadline(Duration::from_secs(u64::MAX)),
            Err(ConnectionError::Io(err)) if err.kind() == std::io::ErrorKind::InvalidInput
        ));
    }

    async fn unresponsive_peer() -> (FutuConnection, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = FutuConfig {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
            request_timeout_secs: 1,
            ..Default::default()
        };
        let conn = FutuConnection::connect(config).await.unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        (conn, peer)
    }

    #[tokio::test]
    async fn waiting_for_writer_expires_without_poisoning_transport() {
        let (conn, _peer) = unresponsive_peer().await;
        let guard = conn.writer.lock().await;
        let deadline = Instant::now() + Duration::from_millis(20);
        let result = conn.send_until(3001, b"test", 1, deadline).await;
        assert!(matches!(result, Err(ConnectionError::Timeout(1, 3001))));
        drop(guard);
        assert!(!conn.is_closed());
        conn.send(3001, b"test").await.unwrap();
    }

    #[tokio::test]
    async fn blocked_write_seals_socket_and_interrupts_reader() {
        let (conn, _peer) = unresponsive_peer().await;
        // Keep the write buffer smaller than one 44-byte header. A TCP socket's
        // OS-dependent loopback buffer can swallow even multi-megabyte writes.
        let (stream, mut peer) = tokio::io::duplex(16);
        let mut writer = FramedWrite::new(stream, FrameCodec::Plain);
        let msg = FutuMessage { proto_id: 3001, serial_no: 1, body: vec![] };
        let deadline = Instant::now() + Duration::from_millis(20);
        let (send, recv) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(conn.flush_frame(&mut writer, msg, deadline), conn.recv())
        }).await.expect("blocked socket must time out");
        assert!(matches!(send, Err(ConnectionError::Timeout(1, 3001))), "{send:?}");
        assert!(matches!(recv, Err(ConnectionError::Disconnected)));
        drop(writer);
        let mut partial = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut peer, &mut partial).await.unwrap();
        assert_eq!(partial.len(), 16);
        assert!(matches!(conn.send(3001, &[]).await, Err(ConnectionError::Disconnected)));
        conn.shutdown().await;
    }
}
