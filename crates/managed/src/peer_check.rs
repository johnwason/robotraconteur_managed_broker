//! Checks the sender NodeID of the messages a client sends (spec §2.5, `peer_nodeid`).
//!
//! `StreamConnection` accepts any client NodeID, so the check runs on the bytes before it reads
//! them. Only the start of each message header is examined.

use robotraconteur::message::message_flags::ROUTING_INFO;
use robotraconteur::NodeID;
use std::io::{Error, ErrorKind, Result};
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use tokio::io::{AsyncRead, BufReader, ReadBuf};

/// Magic, size and version.
const PREFIX: usize = 10;
/// Longest start of a message up to the end of the sender NodeID: version 4 with a 5 byte header
/// size, the flags and the NodeID.
const MAX_HEAD: usize = PREFIX + 5 + 1 + 16;

/// Passes a Robot Raconteur message stream through, and fails before delivering a message whose
/// sender is not `expected`.
///
/// The first message (`CreateConnection`) must carry the expected NodeID. Later ones may leave it
/// out, since the connection then uses the one from `CreateConnection`.
pub(crate) struct PeerCheckedReader<R> {
    inner: BufReader<R>,
    expected: Option<NodeID>,
    head: [u8; MAX_HEAD],
    /// Bytes of `head` read and delivered.
    filled: usize,
    delivered: usize,
    /// Bytes of the current message after `head`.
    body: usize,
    /// `head` is complete and checked.
    checked: bool,
    first: bool,
}

/// Where the sender NodeID is in a message.
enum Sender {
    /// More bytes are needed, up to this length.
    Need(usize),
    At(usize),
    Absent,
}

fn locate_sender(h: &[u8]) -> Result<Sender> {
    if h.len() < PREFIX {
        return Ok(Sender::Need(PREFIX));
    }
    let at = match u16::from_le_bytes([h[8], h[9]]) {
        // A uint16 header size follows the prefix
        2 => PREFIX + 2,
        // A variable length header size and the flags follow the prefix
        4 => {
            let Some(l) = h.get(PREFIX) else { return Ok(Sender::Need(PREFIX + 1)) };
            let flags = PREFIX
                + match l {
                    0..=252 => 1,
                    253 => 3,
                    254 => 5,
                    255 => return Err(invalid("invalid message header size")),
                };
            match h.get(flags) {
                None => return Ok(Sender::Need(flags + 1)),
                Some(f) if f & ROUTING_INFO == 0 => return Ok(Sender::Absent),
                Some(_) => flags + 1,
            }
        }
        _ => return Err(invalid("unknown message version")),
    };
    Ok(if h.len() < at + 16 { Sender::Need(at + 16) } else { Sender::At(at) })
}

fn invalid(m: &str) -> Error {
    Error::new(ErrorKind::InvalidData, format!("ManagedTransport {m}"))
}

impl<R: AsyncRead + Unpin> PeerCheckedReader<R> {
    /// `expected` is the attested NodeID. `None` disables the check.
    pub(crate) fn new(inner: R, expected: Option<NodeID>) -> Self {
        PeerCheckedReader {
            inner: BufReader::new(inner),
            expected,
            head: [0; MAX_HEAD],
            filled: 0,
            delivered: 0,
            body: 0,
            checked: false,
            first: true,
        }
    }

    /// Read and check the start of the next message. False at the end of the stream.
    fn poll_head(&mut self, cx: &mut Context<'_>, expected: NodeID) -> Poll<Result<bool>> {
        loop {
            let h = &self.head[..self.filled];
            let sender = match locate_sender(h)? {
                Sender::Need(n) => {
                    let mut b = ReadBuf::new(&mut self.head[self.filled..n]);
                    ready!(Pin::new(&mut self.inner).poll_read(cx, &mut b))?;
                    let n = b.filled().len();
                    if n == 0 {
                        return Poll::Ready(if self.filled == 0 {
                            Ok(false)
                        } else {
                            Err(ErrorKind::UnexpectedEof.into())
                        });
                    }
                    self.filled += n;
                    continue;
                }
                Sender::At(p) => NodeID::from_bytes(&h[p..p + 16]).map_err(|e| invalid(&e.message))?,
                Sender::Absent => NodeID::ANY,
            };
            if sender != expected && (self.first || !sender.is_any()) {
                tracing::warn!("ManagedTransport client NodeID {sender} does not match broker attestation {expected}");
                return Poll::Ready(Err(invalid("client NodeID does not match broker attestation")));
            }
            let size = u32::from_le_bytes([h[4], h[5], h[6], h[7]]) as usize;
            self.body = size.checked_sub(self.filled).ok_or_else(|| invalid("invalid message size"))?;
            self.first = false;
            self.checked = true;
            return Poll::Ready(Ok(true));
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for PeerCheckedReader<R> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<Result<()>> {
        let me = self.get_mut();
        let Some(expected) = me.expected else {
            return Pin::new(&mut me.inner).poll_read(cx, buf);
        };
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if me.checked && me.delivered == me.filled && me.body == 0 {
            (me.filled, me.delivered, me.checked) = (0, 0, false);
        }
        if !me.checked && !ready!(me.poll_head(cx, expected))? {
            return Poll::Ready(Ok(()));
        }
        if me.delivered < me.filled {
            let n = buf.remaining().min(me.filled - me.delivered);
            buf.put_slice(&me.head[me.delivered..me.delivered + n]);
            me.delivered += n;
            return Poll::Ready(Ok(()));
        }
        let n = buf.remaining().min(me.body);
        let mut part = ReadBuf::new(buf.initialize_unfilled_to(n));
        ready!(Pin::new(&mut me.inner).poll_read(cx, &mut part))?;
        let n = part.filled().len();
        buf.advance(n);
        me.body -= n;
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use robotraconteur::message::io::write_message;
    use robotraconteur::message::{Message, MessageElementData, MessageEntryType};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn message(sender: NodeID, version: u16, routing: bool, size: usize) -> Vec<u8> {
        let mut m = Message::new();
        m.header.sender_node_id = sender;
        if !routing {
            m.header.message_flags &= !ROUTING_INFO;
        }
        // Makes the header size of version 4 take more than one byte
        m.header.metadata = "x".repeat(size % 1000);
        let e = m.add_entry(MessageEntryType::FunctionCallReq, "f");
        e.add_element("data", MessageElementData::UInt8(vec![7; size]));
        write_message(&m, version).unwrap()
    }

    /// Send `bytes` in pieces of `chunk` and return what passes.
    async fn pass(bytes: &[u8], chunk: usize, expected: Option<NodeID>) -> (Vec<u8>, Result<()>) {
        let (mut tx, rx) = tokio::io::duplex(chunk);
        let b = bytes.to_vec();
        let w = tokio::spawn(async move {
            let _ = tx.write_all(&b).await;
        });
        let mut out = Vec::new();
        let r = PeerCheckedReader::new(rx, expected).read_to_end(&mut out).await;
        w.abort();
        (out, r.map(|_| ()))
    }

    #[tokio::test]
    async fn passes_the_expected_sender() {
        let a = NodeID::new_random();
        let mut b = message(a, 2, true, 10);
        for (v, routing, size) in [(4, true, 0), (4, false, 5), (2, true, 70_000), (4, true, 999), (4, false, 998)] {
            b.extend(message(a, v, routing, size));
        }
        // No sender in a later message is fine
        b.extend(message(NodeID::ANY, 2, true, 3));
        for chunk in [1, 3, 27, 4096, 1 << 20] {
            let (out, r) = pass(&b, chunk, Some(a)).await;
            r.unwrap();
            assert!(out == b, "chunk {chunk}");
        }
    }

    #[tokio::test]
    async fn stops_before_another_sender() {
        let (a, x) = (NodeID::new_random(), NodeID::new_random());
        let good = message(a, 2, true, 10);
        for v in [2, 4] {
            for size in [0, 999] {
                let bad = message(x, v, true, size);
                assert!(pass(&bad, 64, Some(a)).await.1.is_err());
                let (out, r) = pass(&[good.clone(), bad.clone()].concat(), 64, Some(a)).await;
                assert!(r.is_err());
                assert_eq!(out, good);
                // Not checked without an attested NodeID
                let (out, r) = pass(&bad, 64, None).await;
                assert!(r.is_ok() && out == bad);
            }
        }
        // The first message must carry the NodeID
        assert!(pass(&message(NodeID::ANY, 2, true, 0), 64, Some(a)).await.1.is_err());
        assert!(pass(&message(a, 4, false, 0), 64, Some(a)).await.1.is_err());
        // Not a message, or cut off
        assert!(pass(b"GET / HTTP/1.1\r\n\r\n", 64, Some(a)).await.1.is_err());
        assert!(pass(&good[..20], 64, Some(a)).await.1.is_err());
    }
}
