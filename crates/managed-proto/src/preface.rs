//! Data stream preface (spec §3.1).

use crate::{status, MAX_TICKET_LEN, MIN_TICKET_LEN, PREFACE_MAGIC, PREFACE_V1, SUPPORTED_PREFACE_VERSIONS};
use robotraconteur::{RRError, RRResult};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub fn encode_preface(ticket: &[u8]) -> Vec<u8> {
    let mut o = Vec::with_capacity(8 + ticket.len());
    o.extend_from_slice(PREFACE_MAGIC);
    o.extend_from_slice(&SUPPORTED_PREFACE_VERSIONS.to_le_bytes());
    o.extend_from_slice(&(ticket.len() as u16).to_le_bytes());
    o.extend_from_slice(ticket);
    o
}

/// The reply carries the selected version on OK (V1, the only one), otherwise the supported
/// versions mask.
pub fn encode_preface_reply(st: u16) -> [u8; 8] {
    let ver = if st == status::OK { PREFACE_V1 } else { SUPPORTED_PREFACE_VERSIONS };
    let mut o = [0u8; 8];
    o[..4].copy_from_slice(PREFACE_MAGIC);
    o[4..6].copy_from_slice(&ver.to_le_bytes());
    o[6..8].copy_from_slice(&st.to_le_bytes());
    o
}

pub fn preface_status_text(st: u16) -> String {
    match st {
        status::BAD_TICKET => "invalid ticket".into(),
        status::UNSUPPORTED_VERSION => "unsupported version".into(),
        status::EXPIRED => "ticket expired".into(),
        status::MALFORMED => "malformed preface".into(),
        o => format!("error {o}"),
    }
}

/// Dial side: send the preface and wait for an OK reply.
pub async fn client_preface<S>(s: &mut S, ticket: &[u8], timeout: Duration) -> RRResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let fut = async {
        s.write_all(&encode_preface(ticket)).await?;
        s.flush().await?;
        let mut r = [0u8; 8];
        s.read_exact(&mut r).await?;
        if &r[..4] != PREFACE_MAGIC {
            return Err(RRError::protocol("ManagedTransport invalid preface reply"));
        }
        let st = u16::from_le_bytes([r[6], r[7]]);
        if st != status::OK {
            return Err(RRError::connection(format!(
                "ManagedTransport connection refused: {}",
                preface_status_text(st)
            )));
        }
        let ver = u16::from_le_bytes([r[4], r[5]]);
        if ver.count_ones() != 1 || ver & SUPPORTED_PREFACE_VERSIONS == 0 {
            return Err(RRError::protocol("ManagedTransport invalid preface reply version"));
        }
        Ok(())
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| RRError::request_timeout("ManagedTransport preface timed out"))?
}

/// Result of reading a preface on the accept side.
#[derive(Debug, PartialEq, Eq)]
pub enum PrefaceRead {
    /// Well-formed preface carrying this ticket. The caller checks it and replies.
    Ticket(Vec<u8>),
    /// Malformed or unsupported preface; reply with this status and close.
    Reject(u16),
}

/// Accept side: read the preface (does not reply).
pub async fn server_read_preface<S>(s: &mut S, timeout: Duration) -> RRResult<PrefaceRead>
where
    S: AsyncRead + Unpin,
{
    let fut = async {
        let mut h = [0u8; 8];
        s.read_exact(&mut h).await?;
        if &h[..4] != PREFACE_MAGIC {
            return Ok(PrefaceRead::Reject(status::MALFORMED));
        }
        let versions = u16::from_le_bytes([h[4], h[5]]);
        let len = u16::from_le_bytes([h[6], h[7]]) as usize;
        // The ticket layout is the same in every version, so only whether one is shared matters
        if versions & SUPPORTED_PREFACE_VERSIONS == 0 {
            return Ok(PrefaceRead::Reject(status::UNSUPPORTED_VERSION));
        }
        if !(MIN_TICKET_LEN..=MAX_TICKET_LEN).contains(&len) {
            return Ok(PrefaceRead::Reject(status::MALFORMED));
        }
        let mut t = vec![0u8; len];
        s.read_exact(&mut t).await?;
        Ok::<_, RRError>(PrefaceRead::Ticket(t))
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| RRError::request_timeout("ManagedTransport preface timed out"))?
}

pub async fn server_write_preface_reply<S>(s: &mut S, st: u16) -> RRResult<()>
where
    S: AsyncWrite + Unpin,
{
    s.write_all(&encode_preface_reply(st)).await?;
    s.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn roundtrip() {
        let (mut a, mut b) = tokio::io::duplex(256);
        let t = crate::new_ticket_bytes(16);
        let t2 = t.clone();
        let srv = tokio::spawn(async move {
            let r = server_read_preface(&mut b, Duration::from_secs(1)).await.unwrap();
            assert_eq!(r, PrefaceRead::Ticket(t2));
            server_write_preface_reply(&mut b, status::OK).await.unwrap();
            b
        });
        client_preface(&mut a, &t, Duration::from_secs(1)).await.unwrap();
        srv.await.unwrap();
    }

    #[test]
    fn v1_bytes() {
        let p = encode_preface(&[1u8; 16]);
        assert_eq!(&p[4..6], &[1, 0]);
        assert_eq!(&encode_preface_reply(status::OK)[4..6], &[1, 0]);
    }

    #[tokio::test]
    async fn unknown_version() {
        let (mut a, mut b) = tokio::io::duplex(256);
        let srv = tokio::spawn(async move {
            let r = server_read_preface(&mut b, Duration::from_secs(1)).await.unwrap();
            assert_eq!(r, PrefaceRead::Reject(status::UNSUPPORTED_VERSION));
        });
        // Only an unknown version bit: refused
        let mut p = encode_preface(&[1u8; 16]);
        p[4..6].copy_from_slice(&0x0008u16.to_le_bytes());
        a.write_all(&p).await.unwrap();
        srv.await.unwrap();

        let (mut a, mut b) = tokio::io::duplex(256);
        let srv = tokio::spawn(async move {
            let r = server_read_preface(&mut b, Duration::from_secs(1)).await.unwrap();
            assert_eq!(r, PrefaceRead::Ticket(vec![1u8; 16]));
        });
        // An unknown version bit alongside V1: accepted
        let mut p = encode_preface(&[1u8; 16]);
        p[4..6].copy_from_slice(&0x0009u16.to_le_bytes());
        a.write_all(&p).await.unwrap();
        srv.await.unwrap();
    }

    #[tokio::test]
    async fn rejects() {
        let (mut a, mut b) = tokio::io::duplex(256);
        let srv = tokio::spawn(async move {
            let r = server_read_preface(&mut b, Duration::from_secs(1)).await.unwrap();
            assert_eq!(r, PrefaceRead::Reject(status::MALFORMED));
            server_write_preface_reply(&mut b, status::MALFORMED).await.unwrap();
        });
        // 8 byte ticket is too short
        let e = client_preface(&mut a, &[1u8; 8], Duration::from_secs(1)).await.unwrap_err();
        assert!(e.message.contains("malformed"), "{e}");
        srv.await.unwrap();
    }
}
