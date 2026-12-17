//! Control link framing and the `ManagedConnect` handshake (spec §2.2, §2.3).

use crate::elements::*;
use crate::{capabilities, HANDSHAKE_OP};
use robotraconteur::message::io::read_frame_prefix;
use robotraconteur::message::{read_message, write_message, Message, MessageEntry, MessageEntryType};
use robotraconteur::{NodeID, RRError, RRResult};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Largest control message accepted (service index replies can be large).
pub const MAX_CONTROL_MESSAGE_SIZE: usize = 12 * 1024 * 1024;

/// Largest message accepted before the handshake is complete: the broker has not authenticated
/// the member yet (spec §2.2).
pub const MAX_HANDSHAKE_MESSAGE_SIZE: usize = 64 * 1024;

/// Read one message-format-2 (or 4) framed message.
pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R, max: usize) -> RRResult<Message> {
    let mut prefix = [0u8; 10];
    r.read_exact(&mut prefix).await?;
    let (size, _ver) = read_frame_prefix(&prefix)?;
    let size = size as usize;
    if size < 16 || size > max {
        return Err(RRError::protocol("Received message with invalid size"));
    }
    let mut buf = vec![0u8; size];
    buf[..10].copy_from_slice(&prefix);
    r.read_exact(&mut buf[10..]).await?;
    read_message(&buf)
}

/// Write one message in format 2.
pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, m: &Message) -> RRResult<()> {
    let b = write_message(m, 2)?;
    w.write_all(&b).await?;
    w.flush().await?;
    Ok(())
}

pub(crate) fn connection_test_ret(m: &Message, local: NodeID) -> Message {
    let mut ret = Message::new();
    ret.header.sender_node_id = local;
    ret.header.receiver_node_id = m.header.sender_node_id;
    let mut e = MessageEntry::new(MessageEntryType::ConnectionTestRet, "");
    e.request_id = m.entries[0].request_id;
    ret.entries.push(e);
    ret
}

pub(crate) fn is_single(m: &Message, t: MessageEntryType) -> bool {
    m.entries.len() == 1 && m.entries[0].entry_type == t
}

/// `ManagedConnect` request (member → broker).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ManagedConnectRequest {
    pub schemes: Vec<String>,
    pub role: String,
    pub token: Option<String>,
    pub nodeid: Option<String>,
    pub nodename: Option<String>,
    /// Paged capability codes (spec §2.4). Members build this with
    /// [`capabilities::member_offer`].
    pub capabilities: Vec<u32>,
    pub pid: Option<u32>,
    /// Header identity of the member, if it has one.
    pub sender_node_id: NodeID,
    pub sender_node_name: String,
}

impl ManagedConnectRequest {
    pub fn is_client(&self) -> bool {
        self.role.split(',').any(|r| r.trim() == "client")
    }
    pub fn is_server(&self) -> bool {
        self.role.split(',').any(|r| r.trim() == "server")
    }
    /// Whether the member offered a Member page feature bit.
    pub fn has_member_capability(&self, bit: u32) -> bool {
        capabilities::page_bits(&self.capabilities, capabilities::MEMBER_PAGE) & bit != 0
    }

    pub fn to_message(&self) -> Message {
        let mut m = Message::new();
        m.header.sender_node_id = self.sender_node_id;
        m.header.sender_node_name = self.sender_node_name.clone();
        let mut e = MessageEntry::new(MessageEntryType::StreamOp, HANDSHAKE_OP);
        e.elements.push(string_list_el("schemes", &self.schemes));
        e.elements.push(string_el("role", &self.role));
        if let Some(t) = &self.token {
            e.elements.push(string_el("token", t));
        }
        if let Some(t) = &self.nodeid {
            e.elements.push(string_el("nodeid", t));
        }
        if let Some(t) = &self.nodename {
            e.elements.push(string_el("nodename", t));
        }
        e.elements.push(u32_array_el("capabilities", &self.capabilities));
        if let Some(p) = self.pid {
            e.elements.push(u32_el("pid", p));
        }
        m.entries.push(e);
        m
    }

    pub fn from_message(m: &Message) -> RRResult<Self> {
        if !is_single(m, MessageEntryType::StreamOp) || m.entries[0].member_name != HANDSHAKE_OP {
            return Err(RRError::protocol("Expected ManagedConnect handshake"));
        }
        let e = &m.entries[0];
        Ok(ManagedConnectRequest {
            schemes: get_string_list(e, "schemes"),
            role: get_string(e, "role"),
            token: get_opt_string(e, "token"),
            nodeid: get_opt_string(e, "nodeid"),
            nodename: get_opt_string(e, "nodename"),
            capabilities: get_u32_array(e, "capabilities"),
            pid: has_element(e, "pid").then(|| get_u32(e, "pid", 0)),
            sender_node_id: m.header.sender_node_id,
            sender_node_name: m.header.sender_node_name.clone(),
        })
    }
}

/// `ManagedConnect` response (broker → member).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ManagedConnectResponse {
    /// Negotiated capability codes (spec §2.4). Brokers build this with
    /// [`capabilities::broker_answer`].
    pub capabilities: Vec<u32>,
    pub schemes: Vec<String>,
    pub nodeid: Option<String>,
    pub nodename: Option<String>,
    pub data_address: Option<String>,
    pub listen_dir: Option<String>,
    pub flags: Vec<String>,
    /// Broker session id, which scopes connection ids (spec §2.6).
    pub session: Option<String>,
    /// Broker NodeID (header `SenderNodeID`).
    pub broker_id: NodeID,
}

impl ManagedConnectResponse {
    pub fn has_flag(&self, f: &str) -> bool {
        self.flags.iter().any(|x| x == f)
    }

    /// The selected control protocol version bit.
    pub fn control_version(&self) -> u32 {
        capabilities::page_bits(&self.capabilities, capabilities::CONTROL_PAGE)
    }

    /// Build the StreamOpRet message. `result` is `Err` to refuse the member.
    pub fn to_message(result: &RRResult<ManagedConnectResponse>, broker_id: NodeID, member_id: NodeID) -> Message {
        let mut m = Message::new();
        m.header.sender_node_id = broker_id;
        m.header.receiver_node_id = member_id;
        let mut e = MessageEntry::new(MessageEntryType::StreamOpRet, HANDSHAKE_OP);
        match result {
            Ok(r) => {
                e.elements.push(u32_array_el("capabilities", &r.capabilities));
                e.elements.push(string_list_el("schemes", &r.schemes));
                if let Some(v) = &r.nodeid {
                    e.elements.push(string_el("nodeid", v));
                }
                if let Some(v) = &r.nodename {
                    e.elements.push(string_el("nodename", v));
                }
                if let Some(v) = &r.data_address {
                    e.elements.push(string_el("data_address", v));
                }
                if let Some(v) = &r.listen_dir {
                    e.elements.push(string_el("listen_dir", v));
                }
                e.elements.push(string_list_el("flags", &r.flags));
                if let Some(v) = &r.session {
                    e.elements.push(string_el("session", v));
                }
            }
            Err(err) => set_entry_error(&mut e, err),
        }
        m.entries.push(e);
        m
    }

    pub fn from_message(m: &Message) -> RRResult<Self> {
        if !is_single(m, MessageEntryType::StreamOpRet) || m.entries[0].member_name != HANDSHAKE_OP {
            return Err(RRError::protocol("Expected ManagedConnect response"));
        }
        let e = &m.entries[0];
        e.check_error()?;
        let r = ManagedConnectResponse {
            capabilities: get_u32_array(e, "capabilities"),
            schemes: get_string_list(e, "schemes"),
            nodeid: get_opt_string(e, "nodeid"),
            nodename: get_opt_string(e, "nodename"),
            data_address: get_opt_string(e, "data_address"),
            listen_dir: get_opt_string(e, "listen_dir"),
            flags: get_string_list(e, "flags"),
            session: get_opt_string(e, "session"),
            broker_id: m.header.sender_node_id,
        };
        capabilities::check_answer(&r.capabilities)?;
        Ok(r)
    }
}

/// Member side: send `ManagedConnect` and wait for the answer.
pub async fn member_handshake<S>(
    s: &mut S,
    req: &ManagedConnectRequest,
    timeout: Duration,
) -> RRResult<ManagedConnectResponse>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let fut = async {
        write_frame(s, &req.to_message()).await?;
        loop {
            let m = read_frame(s, MAX_HANDSHAKE_MESSAGE_SIZE).await?;
            if is_single(&m, MessageEntryType::ConnectionTest) {
                write_frame(s, &connection_test_ret(&m, req.sender_node_id)).await?;
                continue;
            }
            if is_single(&m, MessageEntryType::StreamOpRet) {
                let r = ManagedConnectResponse::from_message(&m)?;
                for sch in &r.schemes {
                    if !req.schemes.contains(sch) {
                        return Err(RRError::protocol(format!(
                            "Broker accepted scheme \"{sch}\" that was not requested"
                        )));
                    }
                }
                return Ok(r);
            }
            // anything else before the handshake completes is ignored
        }
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| RRError::request_timeout("ManagedTransport handshake timed out"))?
}

/// Broker side: read the `ManagedConnect` request.
pub async fn broker_read_handshake<S>(s: &mut S, timeout: Duration) -> RRResult<ManagedConnectRequest>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let fut = async {
        loop {
            let m = read_frame(s, MAX_HANDSHAKE_MESSAGE_SIZE).await?;
            if is_single(&m, MessageEntryType::ConnectionTest) {
                write_frame(s, &connection_test_ret(&m, NodeID::ANY)).await?;
                continue;
            }
            if is_single(&m, MessageEntryType::StreamOp) {
                if m.entries[0].member_name != HANDSHAKE_OP {
                    // e.g. CreateConnection from a client that dialed the wrong socket
                    let mut ret = Message::new();
                    let mut e = MessageEntry::new(MessageEntryType::StreamOpRet, m.entries[0].member_name.clone());
                    set_entry_error(&mut e, &RRError::protocol("Invalid Stream Operation"));
                    ret.entries.push(e);
                    let _ = write_frame(s, &ret).await;
                    return Err(RRError::protocol("Expected ManagedConnect handshake"));
                }
                return ManagedConnectRequest::from_message(&m);
            }
            return Err(RRError::protocol("Expected ManagedConnect handshake"));
        }
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| RRError::request_timeout("ManagedTransport handshake timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn handshake_roundtrip() {
        let (mut a, mut b) = tokio::io::duplex(4096);
        let broker_id = NodeID::new_random();
        let srv = tokio::spawn(async move {
            let req = broker_read_handshake(&mut b, Duration::from_secs(1)).await.unwrap();
            assert_eq!(req.schemes, vec!["rr+x".to_string()]);
            assert!(req.is_server() && req.is_client());
            assert!(req.has_member_capability(capabilities::CAN_LISTEN));
            assert!(!req.has_member_capability(capabilities::FDPASS));
            assert_eq!(req.token.as_deref(), Some("t"));
            let r = ManagedConnectResponse {
                capabilities: capabilities::broker_answer(&req.capabilities).unwrap(),
                schemes: req.schemes.clone(),
                nodename: Some("n1".into()),
                flags: vec!["exclusive".into()],
                session: Some("s1".into()),
                ..Default::default()
            };
            write_frame(&mut b, &ManagedConnectResponse::to_message(&Ok(r), broker_id, NodeID::ANY))
                .await
                .unwrap();
        });
        let req = ManagedConnectRequest {
            schemes: vec!["rr+x".into()],
            role: "client,server".into(),
            token: Some("t".into()),
            capabilities: capabilities::member_offer(capabilities::CAN_LISTEN),
            ..Default::default()
        };
        let r = member_handshake(&mut a, &req, Duration::from_secs(1)).await.unwrap();
        assert_eq!(r.nodename.as_deref(), Some("n1"));
        assert!(r.has_flag("exclusive"));
        assert_eq!(r.session.as_deref(), Some("s1"));
        assert_eq!(r.broker_id, broker_id);
        assert_eq!(r.control_version(), capabilities::CONTROL_V1);
        srv.await.unwrap();
    }

    #[tokio::test]
    async fn handshake_bad_version_answer() {
        let (mut a, mut b) = tokio::io::duplex(4096);
        tokio::spawn(async move {
            let req = broker_read_handshake(&mut b, Duration::from_secs(1)).await.unwrap();
            let r = ManagedConnectResponse {
                // a version the member did not offer
                capabilities: vec![capabilities::CONTROL_PAGE | 0x8],
                schemes: req.schemes.clone(),
                ..Default::default()
            };
            write_frame(&mut b, &ManagedConnectResponse::to_message(&Ok(r), NodeID::ANY, NodeID::ANY))
                .await
                .unwrap();
        });
        let req = ManagedConnectRequest {
            schemes: vec!["rr+x".into()],
            role: "client".into(),
            capabilities: capabilities::member_offer(0),
            ..Default::default()
        };
        let e = member_handshake(&mut a, &req, Duration::from_secs(1)).await.unwrap_err();
        assert_eq!(e.name, "RobotRaconteur.ProtocolError");
    }

    #[tokio::test]
    async fn handshake_size_limit() {
        let (mut a, mut b) = tokio::io::duplex(4096);
        let req = ManagedConnectRequest {
            schemes: vec!["rr+x".into()],
            role: "client".into(),
            token: Some("t".repeat(MAX_HANDSHAKE_MESSAGE_SIZE)),
            capabilities: capabilities::member_offer(0),
            ..Default::default()
        };
        tokio::spawn(async move { write_frame(&mut a, &req.to_message()).await });
        let e = broker_read_handshake(&mut b, Duration::from_secs(1)).await.unwrap_err();
        assert_eq!(e.name, "RobotRaconteur.ProtocolError");
    }

    #[tokio::test]
    async fn handshake_refused() {
        let (mut a, mut b) = tokio::io::duplex(4096);
        tokio::spawn(async move {
            let _ = broker_read_handshake(&mut b, Duration::from_secs(1)).await.unwrap();
            let m = ManagedConnectResponse::to_message(
                &Err(RRError::authentication("Invalid broker token")),
                NodeID::ANY,
                NodeID::ANY,
            );
            write_frame(&mut b, &m).await.unwrap();
        });
        let req = ManagedConnectRequest {
            schemes: vec!["rr+x".into()],
            role: "client".into(),
            capabilities: capabilities::member_offer(0),
            ..Default::default()
        };
        let e = member_handshake(&mut a, &req, Duration::from_secs(1)).await.unwrap_err();
        assert_eq!(e.name, "RobotRaconteur.AuthenticationError");
    }
}
