use std::collections::HashMap;
use tokio::sync::{mpsc, oneshot, Mutex};
use crate::protocol::FutuMessage;

/// Bound queued frames per consumer. Overflow invalidates the session so
/// clients restore subscriptions and reconcile rather than silently lose pushes.
const PUSH_CAPACITY: usize = 4096;

type PendingRequests = HashMap<(u32, u32), oneshot::Sender<FutuMessage>>;

/// Dispatches incoming messages to the appropriate handler.
/// - Request/response messages are matched by protocol and serial number.
/// - Push messages are dispatched by proto_id.
pub struct Dispatcher {
    /// Pending request-response pairs, keyed by (protocol, serial number).
    pending: Mutex<PendingRequests>,
    /// Push notification handlers, keyed by proto_id.
    push_handlers: Mutex<HashMap<u32, Vec<mpsc::Sender<FutuMessage>>>>,
}

impl Default for Dispatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl Dispatcher {
    pub fn new() -> Self {
        Self {
            pending: Mutex::new(HashMap::new()),
            push_handlers: Mutex::new(HashMap::new()),
        }
    }

    /// Register a pending request. Returns a receiver for the response.
    pub async fn register_request(&self, proto_id: u32, serial_no: u32) -> oneshot::Receiver<FutuMessage> {
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert((proto_id, serial_no), tx);
        rx
    }

    /// Remove a pending request (e.g. after the caller timed out) so a late
    /// response is not mistaken for a push and the map does not grow forever.
    pub async fn remove_pending(&self, proto_id: u32, serial_no: u32) -> bool {
        self.pending.lock().await.remove(&(proto_id, serial_no)).is_some()
    }

    /// Number of in-flight requests (for diagnostics/tests).
    pub async fn pending_count(&self) -> usize {
        self.pending.lock().await.len()
    }

    pub async fn register_push(&self, proto_id: u32) -> mpsc::Receiver<FutuMessage> {
        self.register_stream(&[proto_id]).await
    }

    /// One sender per consumer for all of its protocols. The receive loop
    /// dispatches them in wire order without racing per-protocol forwarders.
    pub async fn register_stream(&self, proto_ids: &[u32]) -> mpsc::Receiver<FutuMessage> {
        let (tx, rx) = mpsc::channel(PUSH_CAPACITY);
        let mut handlers = self.push_handlers.lock().await;
        handlers.retain(|_, senders| {
            senders.retain(|s| !s.is_closed());
            !senders.is_empty()
        });
        for &proto_id in proto_ids {
            let senders = handlers.entry(proto_id).or_default();
            if !senders.iter().any(|sender| sender.same_channel(&tx)) {
                senders.push(tx.clone());
            }
        }
        rx
    }

    /// Clear all pending request senders.
    /// Dropping the oneshot senders causes callers to receive `RecvError`,
    /// which maps to `ConnectionError::Disconnected`.
    pub async fn clear_pending(&self) {
        let mut pending = self.pending.lock().await;
        let count = pending.len();
        pending.clear();
        if count > 0 {
            tracing::debug!("Cleared {} pending requests", count);
        }
    }

    /// Drop all push handler senders so every registered receiver observes
    /// end-of-stream.  Called when the connection is torn down.
    pub async fn clear_push_handlers(&self) {
        self.push_handlers.lock().await.clear();
    }

    /// Return false on overflow. Do not block pending replies behind a slow consumer.
    pub async fn dispatch(&self, msg: FutuMessage) -> bool {
        if let Some(tx) = self.pending.lock().await.remove(&(msg.proto_id, msg.serial_no)) {
            let _ = tx.send(msg);
            return true;
        }
        let mut handlers = self.push_handlers.lock().await;
        let Some(senders) = handlers.get_mut(&msg.proto_id) else { return true };
        senders.retain(|s| !s.is_closed());
        for sender in senders {
            if let Err(mpsc::error::TrySendError::Full(_)) = sender.try_send(msg.clone()) {
                tracing::error!("OpenD push queue full for proto_id={}, disconnecting", msg.proto_id);
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_msg(proto_id: u32, serial_no: u32, body: &[u8]) -> FutuMessage {
        FutuMessage {
            proto_id,
            serial_no,
            body: body.to_vec(),
        }
    }

    #[tokio::test]
    async fn test_request_response_dispatch() {
        let dispatcher = Dispatcher::new();
        let rx = dispatcher.register_request(1001, 100).await;
        let msg = make_msg(1001, 100, b"response");
        dispatcher.dispatch(msg).await;
        let received = rx.await.unwrap();
        assert_eq!(received.serial_no, 100);
        assert_eq!(received.body, b"response");
    }

    #[tokio::test]
    async fn test_request_unmatched() {
        let dispatcher = Dispatcher::new();
        // Dispatch a message with no registered handler — should not panic
        let msg = make_msg(1001, 999, b"orphan");
        dispatcher.dispatch(msg).await;
    }

    #[tokio::test]
    async fn test_remove_pending() {
        let dispatcher = Dispatcher::new();
        let rx = dispatcher.register_request(1001, 7).await;
        assert_eq!(dispatcher.pending_count().await, 1);
        assert!(dispatcher.remove_pending(1001, 7).await);
        assert!(!dispatcher.remove_pending(1001, 7).await);
        assert_eq!(dispatcher.pending_count().await, 0);
        // Sender dropped -> receiver errors instead of hanging
        assert!(rx.await.is_err());
    }

    #[tokio::test]
    async fn test_push_dispatch() {
        let dispatcher = Dispatcher::new();
        let mut rx = dispatcher.register_push(3001).await;
        let msg = make_msg(3001, 0, b"push data");
        dispatcher.dispatch(msg).await;
        let received = rx.recv().await.unwrap();
        assert_eq!(received.proto_id, 3001);
        assert_eq!(received.body, b"push data");
    }

    #[tokio::test]
    async fn test_push_multiple_listeners() {
        let dispatcher = Dispatcher::new();
        let mut rx1 = dispatcher.register_push(3001).await;
        let mut rx2 = dispatcher.register_push(3001).await;
        let msg = make_msg(3001, 0, b"broadcast");
        dispatcher.dispatch(msg).await;
        let r1 = rx1.recv().await.unwrap();
        let r2 = rx2.recv().await.unwrap();
        assert_eq!(r1.body, b"broadcast");
        assert_eq!(r2.body, b"broadcast");
    }

    #[tokio::test]
    async fn test_clear_push_handlers_closes_receivers() {
        let dispatcher = Dispatcher::new();
        let mut rx = dispatcher.register_push(3005).await;
        dispatcher.clear_push_handlers().await;
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn test_serial_no_priority_over_proto_id() {
        let dispatcher = Dispatcher::new();
        // Register both a request handler (serial_no=50) and a push handler (proto_id=3001)
        let rx_req = dispatcher.register_request(3001, 50).await;
        let mut rx_push = dispatcher.register_push(3001).await;
        // Message matches both serial_no=50 and proto_id=3001 → request path wins
        let msg = make_msg(3001, 50, b"priority");
        dispatcher.dispatch(msg).await;
        let received = rx_req.await.unwrap();
        assert_eq!(received.body, b"priority");
        // Push handler should NOT have received anything
        assert!(rx_push.try_recv().is_err());
    }

    #[tokio::test]
    async fn push_with_same_serial_does_not_steal_request() {
        let dispatcher = Dispatcher::new();
        let reply = dispatcher.register_request(2201, 42).await;
        let mut events = dispatcher.register_stream(&[2208, 2218, 2208]).await;
        for proto in [2218, 2208, 2218] {
            assert!(dispatcher.dispatch(make_msg(proto, 42, b"event")).await);
        }
        assert_eq!(dispatcher.pending_count().await, 1);
        assert!(dispatcher.dispatch(make_msg(2201, 42, b"reply")).await);
        assert_eq!(reply.await.unwrap().body, b"reply");
        for proto in [2218, 2208, 2218] {
            assert_eq!(events.try_recv().unwrap().proto_id, proto);
        }
        assert!(events.try_recv().is_err());
    }

    #[tokio::test]
    async fn overflow_is_explicit_and_closed_consumers_are_removed() {
        let dispatcher = Dispatcher::new();
        let events = dispatcher.register_push(3005).await;
        for _ in 0..PUSH_CAPACITY {
            assert!(dispatcher.dispatch(make_msg(3005, 0, b"tick")).await);
        }
        assert!(!dispatcher.dispatch(make_msg(3005, 0, b"overflow")).await);
        drop(events);
        assert!(dispatcher.dispatch(make_msg(3005, 0, b"unsubscribed")).await);
    }

    #[tokio::test]
    async fn test_request_oneshot_consumed() {
        let dispatcher = Dispatcher::new();
        let rx = dispatcher.register_request(1001, 77).await;
        // First dispatch — consumed by the oneshot
        dispatcher.dispatch(make_msg(1001, 77, b"first")).await;
        let received = rx.await.unwrap();
        assert_eq!(received.body, b"first");
        // Second dispatch with same serial_no — no handler, should not panic
        dispatcher.dispatch(make_msg(1001, 77, b"second")).await;
    }
}
