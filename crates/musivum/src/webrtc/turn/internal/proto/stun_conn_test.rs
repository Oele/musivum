// Ported from pion/turn, internal/proto/stun_conn_test.go at v5.1.3.
// Copyright (c) The Pion community <https://pion.ly>. Licensed under the MIT License.
// Changes: translated from Go to Rust. The mock connection answers for the trait
// `net::Conn`; it has no deadlines (the port has none), so "nextConn Called" checks
// `LocalAddr` and `Close` only, and `Close` is the port's (it ends reads; the mock is not told).
// The address a read gives cannot be nil: the mock's remote address stands for it. The
// error a read gives is matched by its text (`errors.Is`).

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::*;
use crate::webrtc::turn::internal::proto::{ChannelData, MIN_CHANNEL_NUMBER};
use crate::webrtc::turn::net::Addr;

#[derive(Default)]
struct MockConn {
    did_local_addr: Arc<AtomicBool>,
    did_remote_addr: Arc<AtomicBool>,
}

const MOCK_ADDR: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0);

impl AsyncRead for MockConn {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for MockConn {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Poll::Ready(Ok(0))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl Conn for MockConn {
    fn local_addr(&self) -> Addr {
        self.did_local_addr.store(true, Ordering::SeqCst);
        Addr::Tcp(MOCK_ADDR)
    }

    fn remote_addr(&self) -> Addr {
        self.did_remote_addr.store(true, Ordering::SeqCst);
        Addr::Tcp(MOCK_ADDR)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_stun_conn() {
    // nextConn Called
    {
        let test_conn = MockConn::default();
        let did_local_addr = test_conn.did_local_addr.clone();
        let stun_conn = StunConn::new(Box::new(test_conn));

        assert_eq!(
            Addr::Tcp(MOCK_ADDR),
            stun_conn.local_addr(),
            "nextConn Called"
        );
        assert!(did_local_addr.load(Ordering::SeqCst), "nextConn Called");

        assert!(stun_conn.close().is_ok(), "nextConn Called");
        let mut buf = [0u8; 8];
        assert!(
            stun_conn.read_from(&mut buf).await.is_err(),
            "nextConn Called"
        );
    }

    // Invalid STUN Frames
    {
        let stun_conn = StunConn::new(Box::new(MockConn::default()));
        *stun_conn.buff.lock() = vec![0; STUN_HEADER_SIZE as usize + 1];

        let err = stun_conn.read_from(&mut []).await.unwrap_err();
        assert_eq!(
            Error::InvalidTurnFrame.to_string(),
            err.to_string(),
            "Invalid STUN Frames"
        );
    }

    // Invalid ChannelData size
    {
        let n = consume_single_turn_frame(&[
            0x40, 0x00, 0x00, 0x12, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        ]);
        assert_eq!(
            Err(Error::IncompleteTurnFrame),
            n,
            "Invalid ChannelData size"
        );
    }

    // Padding
    {
        let test_conn = MockConn::default();
        let did_remote_addr = test_conn.did_remote_addr.clone();
        let stun_conn = StunConn::new(Box::new(test_conn));
        *stun_conn.buff.lock() = vec![0x40, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];

        let (n, addr) = stun_conn.read_from(&mut [0; 8]).await.unwrap();
        assert_eq!(n, 8, "Padding");
        assert_eq!(Addr::Tcp(MOCK_ADDR), addr, "Padding");
        assert!(did_remote_addr.load(Ordering::SeqCst), "Padding");
    }

    // Frame Larger Than Buffer
    {
        // A complete ChannelData frame of 65540 bytes cannot fit in a
        // 1600-byte buffer. ReadFrom must reject it rather than report more
        // bytes than it copied, and it must consume the frame so the next
        // one still parses.
        let mut next = ChannelData {
            data: vec![1, 2, 3, 4, 5],
            number: ChannelNumber(MIN_CHANNEL_NUMBER),
            ..Default::default()
        };
        next.encode();

        let stun_conn = StunConn::new(Box::new(MockConn::default()));
        let mut buff = channel_data_frame(0xFFFF, 65540);
        buff.extend_from_slice(&next.raw);
        *stun_conn.buff.lock() = buff;

        let mut payload = vec![0u8; 1600];
        let err = stun_conn.read_from(&mut payload).await.unwrap_err();
        assert_eq!(
            Error::TurnFrameTooLarge.to_string(),
            err.to_string(),
            "Frame Larger Than Buffer"
        );

        let (n, _) = stun_conn.read_from(&mut payload).await.unwrap();
        assert_eq!(next.raw.len(), n, "Frame Larger Than Buffer");
    }
}

// channelDataFrame builds a ChannelData frame of total size bytes whose
// declared length field is length.
fn channel_data_frame(length: u16, size: usize) -> Vec<u8> {
    let mut b = vec![0u8; size];
    b[0..2].copy_from_slice(&MIN_CHANNEL_NUMBER.to_be_bytes());
    b[2..4].copy_from_slice(&length.to_be_bytes());

    b
}

// oldPaddedSize replicates the original uint16 padding math, widened to
// uint32 so its arithmetic never overflows. It is the reference for proving
// the rewritten padding formula is equivalent.
fn old_padded_size(x: u32) -> u32 {
    let mut s = x;
    let padding_overflow = (s + CHANNEL_DATA_PADDING) % CHANNEL_DATA_PADDING;
    if padding_overflow != 0 {
        s = (s + CHANNEL_DATA_PADDING) - padding_overflow;
    }

    s
}

// TestPaddingFormulaEquivalence exhaustively proves the rewritten padding
// formula matches the original one for every possible uint16 length.
#[test]
fn test_padding_formula_equivalence() {
    for x in 0u32..=0xFFFF {
        let padded = (x + CHANNEL_DATA_PADDING - 1) & !(CHANNEL_DATA_PADDING - 1);
        assert_eq!(
            old_padded_size(x),
            padded,
            "padding formula diverged at {x}"
        );
    }
}

// TestConsumeSingleTURNFrameLengthOverflow covers the length values whose
// frame size overflowed uint16 arithmetic and wrapped to a small (or zero)
// size, making ReadFrom return a valid frame that consumed nothing.
#[test]
fn test_consume_single_turn_frame_length_overflow() {
    // ChannelData
    for l in 0xFFF8u32..=0xFFFF {
        // 16 available bytes can never hold a frame this large.
        let r = consume_single_turn_frame(&channel_data_frame(l as u16, 16));
        assert_eq!(
            Err(Error::IncompleteTurnFrame),
            r,
            "ChannelData: length={l:#x}"
        );
    }

    // STUN
    {
        // A declared length of 0xFFFD used to wrap to a 17-byte frame.
        let mut b = vec![0u8; STUN_HEADER_SIZE as usize];
        b[1] = 0x01; // binding request
        b[2..4].copy_from_slice(&0xFFFDu16.to_be_bytes());
        b[4..8].copy_from_slice(&0x2112A442u32.to_be_bytes()); // magic cookie
        assert!(is_stun_message(&b), "STUN");

        let r = consume_single_turn_frame(&b);
        assert_eq!(Err(Error::IncompleteTurnFrame), r, "STUN");
    }

    // Max Frame
    {
        // The largest legal ChannelData frame is computed exactly.
        let r = consume_single_turn_frame(&channel_data_frame(0xFFFF, 65540));
        assert_eq!(Ok(65540), r, "Max Frame");
    }
}

#[test]
fn test_consume_single_turn_frame() {
    struct TestCase {
        data: Vec<u8>,
        err: Option<Error>,
    }
    let cases = [
        (
            "channel data",
            TestCase {
                data: vec![
                    0x40, 0x01, 0x00, 0x08, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0,
                ],
                err: None,
            },
        ),
        (
            "partial data less than channel header",
            TestCase {
                data: vec![1],
                err: Some(Error::IncompleteTurnFrame),
            },
        ),
        (
            "partial stun message",
            TestCase {
                data: vec![0x0, 0x16, 0x02, 0xDC, 0x21, 0x12, 0xA4, 0x42, 0x0, 0x0, 0x0],
                err: Some(Error::IncompleteTurnFrame),
            },
        ),
        (
            "stun message",
            TestCase {
                data: vec![
                    0x00, 0x16, 0x00, 0x02, 0x21, 0x12, 0xA4, 0x42, 0xf7, 0x43, 0x81, 0xa3, 0xc9,
                    0xcd, 0x88, 0x89, 0x70, 0x58, 0xac, 0x73, 0x00, 0x00,
                ],
                err: None,
            },
        ),
    ];

    for (name, c) in cases {
        let r = consume_single_turn_frame(&c.data);
        assert_eq!(c.err, r.err(), "{name}");
        if let Ok(n) = r {
            assert_eq!(c.data.len(), n, "{name}");
        }
    }
}
