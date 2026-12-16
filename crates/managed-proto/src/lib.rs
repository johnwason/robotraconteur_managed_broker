//! Wire protocol of the Robot Raconteur **ManagedTransport** (spec: `managed_transport.md`,
//! control protocol V1, preface V1). Shared by the broker library and the Rust member.
//!
//! * constants, scheme rules and tickets;
//! * message element helpers (strings, `uint32`, `string{list}`, `string{string}`);
//! * the data stream preface (`RRMT`);
//! * the control link: message format 2 framing, the `ManagedConnect` handshake and the
//!   `ManagedNodeControl` requests ([`ControlLink`]).

#![allow(clippy::result_large_err)]

mod control;
mod elements;
mod handshake;
mod preface;

pub use control::{ControlHandler, ControlLink, ControlLinkConfig};
pub use elements::*;
pub use handshake::*;
pub use preface::*;

use rand::RngCore;

/// Data stream preface versions, as a bit mask (spec §3.1).
pub const PREFACE_V1: u16 = 0x0001;
/// Preface versions this implementation supports.
pub const SUPPORTED_PREFACE_VERSIONS: u16 = PREFACE_V1;
/// Data stream preface magic.
pub const PREFACE_MAGIC: &[u8; 4] = b"RRMT";
/// Ticket length limits in bytes.
pub const MIN_TICKET_LEN: usize = 16;
pub const MAX_TICKET_LEN: usize = 64;
/// Service path of control requests.
pub const CONTROL_SERVICE_PATH: &str = "ManagedNodeControl";
/// StreamOp member name of the handshake.
pub const HANDSHAKE_OP: &str = "ManagedConnect";

/// Control operations.
pub mod ops {
    pub const REQUEST_TRANSPORT_CONNECTION: &str = "RequestTransportConnection";
    pub const SERVICES_CHANGED: &str = "ServicesChanged";
    pub const QUERY_NODES: &str = "QueryNodes";
    pub const INCOMING_TRANSPORT_CONNECTION: &str = "IncomingTransportConnection";
    pub const GET_LOCAL_NODE_SERVICES: &str = "GetLocalNodeServices";
    pub const CLOSE_CONNECTIONS: &str = "CloseConnections";
    pub const CONNECTIONS_CLOSED: &str = "ConnectionsClosed";
    pub const CONNECTIONS_RESUMED: &str = "ConnectionsResumed";
}

/// Handshake flags.
pub mod flags {
    pub const EXCLUSIVE: &str = "exclusive";
    pub const CLOSE_DIRECT_ON_BROKER_LOSS: &str = "close_direct_on_broker_loss";
}

/// Handshake capability codes (spec §2.4): a page in the top 12 bits ORed with feature bits,
/// as for `CreateConnection` (`TransportCapabilityCode_*`).
pub mod capabilities {
    use robotraconteur::{RRError, RRResult};

    pub const PAGE_MASK: u32 = 0xFFF0_0000;

    /// Control page: one bit per control protocol version.
    pub const CONTROL_PAGE: u32 = 0x1000_0000;
    pub const CONTROL_V1: u32 = 0x0000_0001;
    /// Control protocol versions this implementation supports.
    pub const SUPPORTED_CONTROL_VERSIONS: u32 = CONTROL_V1;

    /// Member page: member features.
    pub const MEMBER_PAGE: u32 = 0x1010_0000;
    pub const CAN_LISTEN: u32 = 0x0000_0001;
    pub const FDPASS: u32 = 0x0000_0002;
    /// Member features this implementation recognises.
    pub const KNOWN_MEMBER_CAPABILITIES: u32 = CAN_LISTEN | FDPASS;

    /// The bits of `page` in `caps` (repeated pages are ORed), 0 if absent.
    pub fn page_bits(caps: &[u32], page: u32) -> u32 {
        caps.iter()
            .filter(|c| *c & PAGE_MASK == page)
            .fold(0, |a, c| a | (c & !PAGE_MASK))
    }

    /// The highest bit set in a version mask, 0 if none.
    pub fn select_highest_version(versions: u32) -> u32 {
        if versions == 0 {
            0
        } else {
            1 << (31 - versions.leading_zeros())
        }
    }

    /// The capabilities a member offers: every supported control version, plus its features.
    pub fn member_offer(member_bits: u32) -> Vec<u32> {
        let mut c = vec![CONTROL_PAGE | SUPPORTED_CONTROL_VERSIONS];
        if member_bits != 0 {
            c.push(MEMBER_PAGE | member_bits);
        }
        c
    }

    /// Broker side: negotiate against a member's offer. Returns the answer, with the selected
    /// control version and the recognised member bits, or a protocol error if no control
    /// version is shared.
    pub fn broker_answer(offer: &[u32]) -> RRResult<Vec<u32>> {
        let v = select_highest_version(page_bits(offer, CONTROL_PAGE) & SUPPORTED_CONTROL_VERSIONS);
        if v == 0 {
            return Err(RRError::protocol("Unsupported version"));
        }
        Ok(vec![
            CONTROL_PAGE | v,
            MEMBER_PAGE | (page_bits(offer, MEMBER_PAGE) & KNOWN_MEMBER_CAPABILITIES),
        ])
    }

    /// Member side: check a broker's answer and return the selected control version.
    pub fn check_answer(answer: &[u32]) -> RRResult<u32> {
        let v = page_bits(answer, CONTROL_PAGE);
        if v.count_ones() != 1 || v & SUPPORTED_CONTROL_VERSIONS == 0 {
            return Err(RRError::protocol("ManagedTransport unsupported broker protocol version"));
        }
        Ok(v)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn pages() {
            let caps = [CONTROL_PAGE | 1, MEMBER_PAGE | CAN_LISTEN, CONTROL_PAGE | 4, 0x0200_0001];
            assert_eq!(page_bits(&caps, CONTROL_PAGE), 5);
            assert_eq!(page_bits(&caps, MEMBER_PAGE), CAN_LISTEN);
            assert_eq!(page_bits(&caps, 0x1020_0000), 0);
            assert_eq!(select_highest_version(5), 4);
            assert_eq!(select_highest_version(0), 0);
            assert_eq!(select_highest_version(0x8000_0000), 0x8000_0000);
        }

        #[test]
        fn negotiate() {
            // A member offering V1 and a future version settles on V1
            let offer = [CONTROL_PAGE | CONTROL_V1 | 0x8, MEMBER_PAGE | CAN_LISTEN | 0x400];
            let a = broker_answer(&offer).unwrap();
            assert_eq!(a, vec![CONTROL_PAGE | CONTROL_V1, MEMBER_PAGE | CAN_LISTEN]);
            assert_eq!(check_answer(&a).unwrap(), CONTROL_V1);
            // No shared version, or no control page
            assert!(broker_answer(&[CONTROL_PAGE | 0x8]).is_err());
            assert!(broker_answer(&[MEMBER_PAGE | CAN_LISTEN]).is_err());
            // The answer must select exactly one supported version
            assert!(check_answer(&[CONTROL_PAGE | 0x3]).is_err());
            assert!(check_answer(&[CONTROL_PAGE | 0x8]).is_err());
            assert!(check_answer(&[]).is_err());
        }
    }
}

/// Data stream modes.
pub mod modes {
    pub const DIRECT: &str = "direct";
    pub const RELAY: &str = "relay";
}

/// Preface status codes.
pub mod status {
    pub const OK: u16 = 0;
    pub const BAD_TICKET: u16 = 1;
    pub const UNSUPPORTED_VERSION: u16 = 2;
    pub const EXPIRED: u16 = 3;
    pub const MALFORMED: u16 = 4;
}

/// Name of the environment variable used to bootstrap broker-launched processes.
pub const BROKERS_ENV_VAR: &str = "ROBOTRACONTEUR_MANAGED_BROKERS";

/// Built-in schemes that a managed instance may not claim.
pub const RESERVED_SCHEMES: &[&str] = &[
    "rr+local",
    "rr+tcp",
    "rrs+tcp",
    "rr+ws",
    "rrs+ws",
    "rr+wss",
    "rrs+wss",
    "rr+intra",
    "rr+usb",
    "rr+pci",
    "rr+bluetooth",
    "rr+quic",
    "rrs+quic",
    "tcp",
];

/// `^[a-z][a-z0-9+.-]*$`
pub fn is_valid_scheme(s: &str) -> bool {
    let mut c = s.chars();
    matches!(c.next(), Some(f) if f.is_ascii_lowercase())
        && c.all(|x| x.is_ascii_lowercase() || x.is_ascii_digit() || matches!(x, '+' | '.' | '-'))
}

pub fn is_reserved_scheme(s: &str) -> bool {
    RESERVED_SCHEMES.contains(&s)
}

/// Lower-case hex encoding of a ticket.
pub fn encode_ticket(t: &[u8]) -> String {
    const D: &[u8; 16] = b"0123456789abcdef";
    let mut o = String::with_capacity(t.len() * 2);
    for b in t {
        o.push(D[(b >> 4) as usize] as char);
        o.push(D[(b & 0xf) as usize] as char);
    }
    o
}

/// Decode a hex ticket; `None` if malformed or out of the 16..=64 byte range.
pub fn decode_ticket(hex: &str) -> Option<Vec<u8>> {
    let b = hex.as_bytes();
    if !b.len().is_multiple_of(2) || b.len() / 2 < MIN_TICKET_LEN || b.len() / 2 > MAX_TICKET_LEN {
        return None;
    }
    let digit = |c: u8| -> Option<u8> {
        match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            b'A'..=b'F' => Some(c - b'A' + 10),
            _ => None,
        }
    };
    b.chunks(2)
        .map(|p| Some((digit(p[0])? << 4) | digit(p[1])?))
        .collect()
}

/// A new random ticket (hex), from the OS random source.
pub fn new_ticket_bytes(len: usize) -> Vec<u8> {
    let mut t = vec![0u8; len.clamp(MIN_TICKET_LEN, MAX_TICKET_LEN)];
    rand::rngs::OsRng.fill_bytes(&mut t);
    t
}

/// A new random 16 byte ticket, hex encoded.
pub fn new_ticket() -> String {
    encode_ticket(&new_ticket_bytes(MIN_TICKET_LEN))
}

/// Constant time comparison (length is not secret).
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut d = 0u8;
    for (x, y) in a.iter().zip(b) {
        d |= x ^ y;
    }
    d == 0
}

/// A random alphanumeric string (listener names).
pub fn random_name(len: usize) -> String {
    const C: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut b = vec![0u8; len];
    rand::rngs::OsRng.fill_bytes(&mut b);
    b.iter().map(|x| C[(*x as usize) % C.len()] as char).collect()
}

/// One entry of `ROBOTRACONTEUR_MANAGED_BROKERS`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerEnvEntry {
    pub schemes: Vec<String>,
    /// Socket path, or `fd:<N>`.
    pub target: BrokerTarget,
    pub token: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BrokerTarget {
    Path(String),
    Fd(i32),
}

impl std::fmt::Display for BrokerEnvEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@", self.schemes.join(","))?;
        match &self.target {
            BrokerTarget::Path(p) => write!(f, "{p}")?,
            BrokerTarget::Fd(n) => write!(f, "fd:{n}")?,
        }
        if let Some(t) = &self.token {
            write!(f, "#{t}")?;
        }
        Ok(())
    }
}

/// Parse `ROBOTRACONTEUR_MANAGED_BROKERS` (spec §6).
pub fn parse_brokers_env(v: &str) -> robotraconteur::RRResult<Vec<BrokerEnvEntry>> {
    use robotraconteur::RRError;
    let mut out = Vec::new();
    for entry in v.split(';').map(str::trim).filter(|e| !e.is_empty()) {
        let (schemes, rest) = entry.split_once('@').ok_or_else(|| {
            RRError::invalid_argument(format!("Invalid {BROKERS_ENV_VAR} entry \"{entry}\""))
        })?;
        let schemes: Vec<String> = schemes
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect();
        if schemes.is_empty() {
            return Err(RRError::invalid_argument(format!(
                "No schemes in {BROKERS_ENV_VAR} entry \"{entry}\""
            )));
        }
        let (target, token) = match rest.rsplit_once('#') {
            Some((t, tok)) => (t, Some(tok.to_string())),
            None => (rest, None),
        };
        if target.is_empty() {
            return Err(RRError::invalid_argument(format!(
                "No target in {BROKERS_ENV_VAR} entry \"{entry}\""
            )));
        }
        let target = match target.strip_prefix("fd:") {
            Some(n) => BrokerTarget::Fd(n.parse().ok().filter(|n| *n >= 0).ok_or_else(|| {
                RRError::invalid_argument(format!("Invalid fd in {BROKERS_ENV_VAR} entry \"{entry}\""))
            })?),
            None => BrokerTarget::Path(target.to_string()),
        };
        for (i, s) in schemes.iter().enumerate() {
            if schemes[..i].contains(s) || out.iter().any(|e: &BrokerEnvEntry| e.schemes.contains(s)) {
                return Err(RRError::invalid_argument(format!(
                    "Scheme \"{s}\" appears more than once in {BROKERS_ENV_VAR}"
                )));
            }
        }
        out.push(BrokerEnvEntry {
            schemes,
            target,
            token,
        });
    }
    Ok(out)
}

/// The `ROBOTRACONTEUR_MANAGED_BROKERS` value for a child launched with `entry` (spec §6): the
/// `inherited` value of this process without its `fd:` entries, whose descriptors the child does
/// not have, and without the schemes of `entry`, followed by `entry`. Malformed inherited entries
/// are dropped.
pub fn child_brokers_env(inherited: Option<&str>, entry: &BrokerEnvEntry) -> String {
    let mut out: Vec<String> = Vec::new();
    for raw in inherited.unwrap_or("").split(';') {
        let Ok(parsed) = parse_brokers_env(raw) else { continue };
        for mut e in parsed {
            if matches!(e.target, BrokerTarget::Fd(_)) {
                continue;
            }
            e.schemes.retain(|s| !entry.schemes.contains(s));
            if !e.schemes.is_empty() {
                out.push(e.to_string());
            }
        }
    }
    out.push(entry.to_string());
    out.join(";")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tickets() {
        let t = new_ticket();
        assert_eq!(t.len(), 32);
        let b = decode_ticket(&t).unwrap();
        assert_eq!(encode_ticket(&b), t);
        assert!(decode_ticket("abc").is_none());
        assert!(decode_ticket(&"0".repeat(30)).is_none());
        assert!(decode_ticket(&"zz".repeat(16)).is_none());
        assert_eq!(decode_ticket(&"AB".repeat(16)).unwrap(), vec![0xab; 16]);
        assert!(constant_time_eq(&b, &b));
        assert!(!constant_time_eq(&b, &b[1..]));
    }

    #[test]
    fn schemes_and_names() {
        assert!(is_valid_scheme("rr+workers"));
        assert!(!is_valid_scheme("Rr+x"));
        assert!(!is_valid_scheme("rr workers"));
        assert!(is_reserved_scheme("rr+tcp"));
    }

    #[test]
    fn env() {
        let e = parse_brokers_env(" rr+a, rr+b@/tmp/x#y.sock#tok ; ;rr+c@fd:5").unwrap();
        assert_eq!(e.len(), 2);
        assert_eq!(e[0].schemes, vec!["rr+a", "rr+b"]);
        assert_eq!(e[0].target, BrokerTarget::Path("/tmp/x#y.sock".into()));
        assert_eq!(e[0].token.as_deref(), Some("tok"));
        assert_eq!(e[1].target, BrokerTarget::Fd(5));
        assert_eq!(e[1].token, None);
        assert_eq!(e[1].to_string(), "rr+c@fd:5");
        assert!(parse_brokers_env("nothing").is_err());
        assert!(parse_brokers_env("@/x").is_err());
        assert!(parse_brokers_env("rr+a@fd:x").is_err());
        assert!(parse_brokers_env("").unwrap().is_empty());
        assert!(parse_brokers_env("rr+a@fd:-1").is_err());
        assert!(parse_brokers_env("rr+a@/x;rr+b,rr+a@/y").is_err());
        assert!(parse_brokers_env("rr+a,rr+a@/x").is_err());
    }

    #[test]
    fn child_env() {
        let mine = BrokerEnvEntry {
            schemes: vec!["rr+w".into()],
            target: BrokerTarget::Fd(7),
            token: None,
        };
        assert_eq!(child_brokers_env(None, &mine), "rr+w@fd:7");
        assert_eq!(child_brokers_env(Some(" "), &mine), "rr+w@fd:7");
        // inherited descriptors and shadowed schemes go, other path entries stay
        assert_eq!(
            child_brokers_env(Some("rr+p@fd:5;rr+w,rr+q@/run/b.sock#tok;rr+w@/run/c.sock;junk"), &mine),
            "rr+q@/run/b.sock#tok;rr+w@fd:7"
        );
    }
}
