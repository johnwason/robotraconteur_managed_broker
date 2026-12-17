//! Control link after the handshake: `ManagedNodeControl` requests in both directions plus
//! heartbeats (spec §2.2, §2.5). Used by both the broker and the member.

use crate::elements::set_entry_error;
use crate::handshake::{connection_test_ret, is_single, read_frame, write_frame, MAX_CONTROL_MESSAGE_SIZE};
use crate::CONTROL_SERVICE_PATH;
use async_trait::async_trait;
use robotraconteur::message::{Message, MessageElement, MessageEntry, MessageEntryType};
use robotraconteur::{NodeID, RRError, RRResult};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::time::Instant;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

/// Receives requests and close notifications from a [`ControlLink`].
#[async_trait]
pub trait ControlHandler: Send + Sync + 'static {
    /// Handle a request. Return the response elements, or an error that is sent back as the
    /// entry error. Unknown operations should return `RRError::member_not_found`.
    async fn handle_request(&self, link: Arc<ControlLink>, req: MessageEntry) -> RRResult<Vec<MessageElement>>;
    /// A response whose request timed out or was dropped.
    fn late_response(&self, _link: &Arc<ControlLink>, _res: MessageEntry) {}
    /// The link closed (called once).
    fn link_closed(&self, _link: &Arc<ControlLink>) {}
}

#[derive(Clone, Debug)]
pub struct ControlLinkConfig {
    /// Send `ConnectionTest` after this much send inactivity.
    pub heartbeat_period: Duration,
    /// Close the link after this long without receiving anything.
    pub receive_timeout: Duration,
}

impl Default for ControlLinkConfig {
    fn default() -> Self {
        ControlLinkConfig {
            heartbeat_period: Duration::from_secs(5),
            receive_timeout: Duration::from_secs(30),
        }
    }
}

pub struct ControlLink {
    send_tx: mpsc::UnboundedSender<Message>,
    pending: Mutex<HashMap<u32, oneshot::Sender<RRResult<MessageEntry>>>>,
    next_id: AtomicU32,
    closed: CancellationToken,
    ids: Mutex<(NodeID, String, NodeID)>,
    start: Instant,
    last_recv_ms: AtomicU64,
    last_send_ms: AtomicU64,
    config: ControlLinkConfig,
    handler: Mutex<Option<Weak<dyn ControlHandler>>>,
    strong_handler: Mutex<Option<Arc<dyn ControlHandler>>>,
}

impl ControlLink {
    /// Start the link tasks on an established (handshaken) stream.
    ///
    /// The link keeps a weak reference to `handler`, so a handler that owns its link does not
    /// leak; use [`Self::start_owned`] to have the link keep the handler alive.
    pub fn start<S>(
        stream: S,
        handler: Weak<dyn ControlHandler>,
        local_id: NodeID,
        local_name: String,
        remote_id: NodeID,
        config: ControlLinkConfig,
    ) -> Arc<ControlLink>
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        Self::start_impl(stream, Some(handler), None, local_id, local_name, remote_id, config)
    }

    /// Like [`Self::start`], but the link holds a strong reference to the handler until it
    /// closes.
    pub fn start_owned<S>(
        stream: S,
        handler: Arc<dyn ControlHandler>,
        local_id: NodeID,
        local_name: String,
        remote_id: NodeID,
        config: ControlLinkConfig,
    ) -> Arc<ControlLink>
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        Self::start_impl(stream, None, Some(handler), local_id, local_name, remote_id, config)
    }

    fn start_impl<S>(
        stream: S,
        weak: Option<Weak<dyn ControlHandler>>,
        strong: Option<Arc<dyn ControlHandler>>,
        local_id: NodeID,
        local_name: String,
        remote_id: NodeID,
        config: ControlLinkConfig,
    ) -> Arc<ControlLink>
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        let (send_tx, send_rx) = mpsc::unbounded_channel();
        let link = Arc::new(ControlLink {
            send_tx,
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicU32::new(0),
            closed: CancellationToken::new(),
            ids: Mutex::new((local_id, local_name, remote_id)),
            start: Instant::now(),
            last_recv_ms: AtomicU64::new(0),
            last_send_ms: AtomicU64::new(0),
            config,
            handler: Mutex::new(weak),
            strong_handler: Mutex::new(strong),
        });
        let (r, w) = tokio::io::split(stream);
        tokio::spawn(writer_task(link.clone(), w, send_rx));
        tokio::spawn(reader_task(link.clone(), r));
        tokio::spawn(heartbeat_task(Arc::downgrade(&link)));
        link
    }

    fn now_ms(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }

    fn handler(&self) -> Option<Arc<dyn ControlHandler>> {
        if let Some(h) = self.strong_handler.lock().unwrap().clone() {
            return Some(h);
        }
        self.handler.lock().unwrap().as_ref().and_then(|w| w.upgrade())
    }

    /// Update the local identity used in message headers (after identity assignment).
    pub fn set_local_identity(&self, id: NodeID, name: &str) {
        let mut g = self.ids.lock().unwrap();
        g.0 = id;
        g.1 = name.to_string();
    }

    pub fn remote_node_id(&self) -> NodeID {
        self.ids.lock().unwrap().2
    }

    fn wrap(&self, e: MessageEntry) -> Message {
        let (lid, lname, rid) = self.ids.lock().unwrap().clone();
        let mut m = Message::new();
        m.header.sender_node_id = lid;
        m.header.sender_node_name = lname;
        m.header.receiver_node_id = rid;
        m.entries.push(e);
        m
    }

    fn send_raw(&self, m: Message) -> RRResult<()> {
        if self.closed.is_cancelled() {
            return Err(RRError::connection("ManagedTransport control link closed"));
        }
        self.send_tx
            .send(m)
            .map_err(|_| RRError::connection("ManagedTransport control link closed"))
    }

    /// Send a request and wait for its response. Errors in the response are returned as `Err`.
    pub async fn request(
        &self,
        op: &str,
        elements: Vec<MessageElement>,
        timeout: Duration,
    ) -> RRResult<MessageEntry> {
        let mut id = self.next_id.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        if id == 0 {
            id = self.next_id.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        }
        let mut e = MessageEntry::new(MessageEntryType::FunctionCallReq, op);
        e.service_path = CONTROL_SERVICE_PATH.to_string();
        e.request_id = id;
        e.elements = elements;
        let (tx, rx) = oneshot::channel();
        {
            let mut p = self.pending.lock().unwrap();
            if self.closed.is_cancelled() {
                return Err(RRError::connection("ManagedTransport control link closed"));
            }
            p.insert(id, tx);
        }
        if let Err(err) = self.send_raw(self.wrap(e)) {
            self.pending.lock().unwrap().remove(&id);
            return Err(err);
        }
        let r = tokio::select! {
            r = rx => r.unwrap_or_else(|_| Err(RRError::connection("ManagedTransport control link closed"))),
            _ = tokio::time::sleep(timeout) => {
                self.pending.lock().unwrap().remove(&id);
                Err(RRError::request_timeout(format!("ManagedTransport {op} timed out")))
            }
        };
        let e = r?;
        e.check_error()?;
        Ok(e)
    }

    /// Close the link. Outstanding requests fail. Idempotent.
    pub fn close(self: &Arc<Self>) {
        if self.closed.is_cancelled() {
            return;
        }
        self.closed.cancel();
        let p: Vec<_> = self.pending.lock().unwrap().drain().collect();
        for (_, tx) in p {
            let _ = tx.send(Err(RRError::connection("ManagedTransport control link closed")));
        }
        if let Some(h) = self.handler() {
            h.link_closed(self);
        }
        self.strong_handler.lock().unwrap().take();
    }

    pub fn is_closed(&self) -> bool {
        self.closed.is_cancelled()
    }

    pub fn closed_token(&self) -> CancellationToken {
        self.closed.clone()
    }

    fn received(self: &Arc<Self>, m: Message) {
        self.last_recv_ms.store(self.now_ms(), Ordering::Relaxed);
        if m.entries.is_empty() {
            return;
        }
        if m.entries.len() != 1 {
            tracing::debug!("ManagedTransport control message must have one entry, closing");
            self.close();
            return;
        }
        if is_single(&m, MessageEntryType::ConnectionTest) {
            let lid = self.ids.lock().unwrap().0;
            let _ = self.send_raw(connection_test_ret(&m, lid));
            return;
        }
        let e = m.entries.into_iter().next().unwrap();
        if e.entry_type.0 < 500 {
            // other transport level messages (ConnectionTestRet, stray StreamOps) are ignored
            return;
        }
        if e.service_path != CONTROL_SERVICE_PATH {
            tracing::debug!("ManagedTransport ignoring control message for path \"{}\"", e.service_path);
            return;
        }
        match e.entry_type {
            MessageEntryType::FunctionCallRes => {
                let tx = self.pending.lock().unwrap().remove(&e.request_id);
                let late = match tx {
                    // the send fails if the caller dropped the request
                    Some(tx) => tx.send(Ok(e)).err().and_then(Result::ok),
                    None => Some(e),
                };
                if let (Some(e), Some(h)) = (late, self.handler()) {
                    h.late_response(self, e);
                }
            }
            MessageEntryType::FunctionCallReq => {
                let link = self.clone();
                tokio::spawn(async move {
                    let mut ret = e.response();
                    let r = match link.handler() {
                        Some(h) => h.handle_request(link.clone(), e).await,
                        None => Err(RRError::connection("ManagedTransport closed")),
                    };
                    match r {
                        Ok(els) => ret.elements = els,
                        Err(err) => set_entry_error(&mut ret, &err),
                    }
                    let m = link.wrap(ret);
                    let _ = link.send_raw(m);
                });
            }
            _ => {}
        }
    }
}

async fn writer_task<W: AsyncWrite + Unpin + Send + 'static>(
    link: Arc<ControlLink>,
    mut w: W,
    mut rx: mpsc::UnboundedReceiver<Message>,
) {
    let closed = link.closed.clone();
    let weak = Arc::downgrade(&link);
    drop(link);
    loop {
        let m = tokio::select! {
            m = rx.recv() => match m { Some(m) => m, None => break },
            _ = closed.cancelled() => break,
        };
        let Some(link) = weak.upgrade() else { break };
        if let Err(e) = write_frame(&mut w, &m).await {
            tracing::debug!("ManagedTransport control write failed: {e}");
            link.close();
            break;
        }
        link.last_send_ms.store(link.now_ms(), Ordering::Relaxed);
    }
    use tokio::io::AsyncWriteExt;
    let _ = w.shutdown().await;
}

async fn reader_task<R: AsyncRead + Unpin + Send + 'static>(link: Arc<ControlLink>, mut r: R) {
    let closed = link.closed.clone();
    loop {
        let m = tokio::select! {
            m = read_frame(&mut r, MAX_CONTROL_MESSAGE_SIZE) => m,
            _ = closed.cancelled() => break,
        };
        match m {
            Ok(m) => link.received(m),
            Err(e) => {
                tracing::debug!("ManagedTransport control read ended: {e}");
                break;
            }
        }
    }
    link.close();
}

async fn heartbeat_task(weak: Weak<ControlLink>) {
    let closed = match weak.upgrade() {
        Some(l) => l.closed.clone(),
        None => return,
    };
    let mut iv = tokio::time::interval(Duration::from_millis(250));
    loop {
        tokio::select! {
            _ = iv.tick() => {}
            _ = closed.cancelled() => return,
        }
        let Some(link) = weak.upgrade() else { return };
        let now = link.now_ms();
        if now.saturating_sub(link.last_send_ms.load(Ordering::Relaxed))
            > link.config.heartbeat_period.as_millis() as u64
        {
            link.last_send_ms.store(now, Ordering::Relaxed);
            let e = MessageEntry::new(MessageEntryType::ConnectionTest, "");
            let m = link.wrap(e);
            let _ = link.send_raw(m);
        }
        if now.saturating_sub(link.last_recv_ms.load(Ordering::Relaxed))
            > link.config.receive_timeout.as_millis() as u64
        {
            tracing::debug!("ManagedTransport control link receive timeout, closing");
            link.close();
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::elements::*;

    struct Echo;
    #[async_trait]
    impl ControlHandler for Echo {
        async fn handle_request(&self, _l: Arc<ControlLink>, req: MessageEntry) -> RRResult<Vec<MessageElement>> {
            match req.member_name.as_str() {
                "Echo" => Ok(vec![string_el("v", &get_string(&req, "v"))]),
                _ => Err(RRError::member_not_found("Unknown op")),
            }
        }
    }

    #[tokio::test]
    async fn requests_both_ways() {
        let (a, b) = tokio::io::duplex(65536);
        let h: Arc<dyn ControlHandler> = Arc::new(Echo);
        let la = ControlLink::start(a, Arc::downgrade(&h), NodeID::ANY, String::new(), NodeID::ANY, Default::default());
        let lb = ControlLink::start(b, Arc::downgrade(&h), NodeID::ANY, String::new(), NodeID::ANY, Default::default());
        let r = la
            .request("Echo", vec![string_el("v", "hello")], Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(get_string(&r, "v"), "hello");
        let r = lb.request("Echo", vec![string_el("v", "x")], Duration::from_secs(1)).await.unwrap();
        assert_eq!(get_string(&r, "v"), "x");
        let e = la.request("Nope", vec![], Duration::from_secs(1)).await.unwrap_err();
        assert_eq!(e.name, "RobotRaconteur.MemberNotFound");
        lb.close();
        let e = la.request("Echo", vec![], Duration::from_secs(1)).await.unwrap_err();
        assert!(e.name == "RobotRaconteur.ConnectionError", "{e}");
        tokio::time::timeout(Duration::from_secs(1), la.closed_token().cancelled()).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeat_keeps_alive_and_timeout_closes() {
        let (a, b) = tokio::io::duplex(65536);
        let h: Arc<dyn ControlHandler> = Arc::new(Echo);
        let cfg = ControlLinkConfig {
            heartbeat_period: Duration::from_secs(1),
            receive_timeout: Duration::from_secs(3),
        };
        let la = ControlLink::start(a, Arc::downgrade(&h), NodeID::ANY, String::new(), NodeID::ANY, cfg.clone());
        let lb = ControlLink::start(b, Arc::downgrade(&h), NodeID::ANY, String::new(), NodeID::ANY, cfg);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(!la.is_closed() && !lb.is_closed());
        drop(lb);
        drop(la);
        // a raw peer that never answers: the link times out
        let (a, _b) = tokio::io::duplex(65536);
        let lc = ControlLink::start(
            a,
            Arc::downgrade(&h),
            NodeID::ANY,
            String::new(),
            NodeID::ANY,
            ControlLinkConfig {
                heartbeat_period: Duration::from_secs(1),
                receive_timeout: Duration::from_secs(3),
            },
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(lc.is_closed());
    }
}
