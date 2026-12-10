// Ported from LiveKit, pkg/sfu/buffer/factory_limits_test.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; `require.IsType` is a match on the variant of
// `ReadWriteCloser`. The buffers are taken out of the factory's maps before they are closed,
// as closing one takes the factory's lock. The test at the end is new and says so.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::testutils::eventually;

#[test]
fn test_factory_budget_supports_negotiated_media_sections() {
    let f = FactoryOfBufferFactory::new(500, 200).create_buffer_factory();
    for i in 0..limits::MAX_SDP_MEDIA_SECTIONS as u32 {
        // A subscriber needs RTCP readers for both the primary and RTX SSRC.
        assert!(matches!(
            f.get_or_new(BufferPacketType::Rtcp, 2 * i),
            ReadWriteCloser::RtcpReader(_)
        ));
        assert!(matches!(
            f.get_or_new(BufferPacketType::Rtcp, 2 * i + 1),
            ReadWriteCloser::RtcpReader(_)
        ));
        // Leave capacity for a publisher's RTP and RTCP buffer per section too.
        let ssrc = 2 * limits::MAX_SDP_MEDIA_SECTIONS as u32 + i;
        assert!(matches!(
            f.get_or_new(BufferPacketType::Rtp, ssrc),
            ReadWriteCloser::Buffer(_)
        ));
        assert!(matches!(
            f.get_or_new(BufferPacketType::Rtcp, ssrc),
            ReadWriteCloser::RtcpReader(_)
        ));
    }
    let (rtp_buffers, rtcp_readers): (Vec<_>, Vec<_>) = {
        let inner = f.lock.read();
        (
            inner.rtp_buffers.values().cloned().collect(),
            inner.rtcp_readers.values().cloned().collect(),
        )
    };
    for b in rtp_buffers {
        b.close().unwrap();
    }
    for b in rtcp_readers {
        b.close().unwrap();
    }
}

// New for musivum: over the bound the factory gives a buffer that takes nothing, keeps
// nothing more, and runs each overflow callback once, also one registered after the
// overflow.
#[tokio::test(flavor = "multi_thread")]
async fn over_the_bound_buffers_are_rejected_and_the_callbacks_run_once() {
    let f = FactoryOfBufferFactory::new(500, 200).create_buffer_factory();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = || {
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
        }
    };
    f.on_overflow(count());
    f.on_overflow(count());
    for i in 0..limits::MAX_MEDIA_BUFFERS as u32 {
        let packet_type = if i % 2 == 0 {
            BufferPacketType::Rtp
        } else {
            BufferPacketType::Rtcp
        };
        assert!(!matches!(
            f.get_or_new(packet_type, i),
            ReadWriteCloser::Rejected
        ));
    }
    assert_eq!(0, calls.load(Ordering::SeqCst));

    // one that the factory has is still given
    assert!(matches!(
        f.get_or_new(BufferPacketType::Rtp, 0),
        ReadWriteCloser::Buffer(_)
    ));
    let rejected = f.get_or_new(BufferPacketType::Rtcp, u32::MAX);
    assert!(matches!(rejected, ReadWriteCloser::Rejected));
    assert_eq!(Err(Error::ClosedPipe), rejected.write(Bytes::new()));
    assert_eq!(Ok(()), rejected.close());
    assert!(matches!(
        f.get_or_new(BufferPacketType::Rtp, u32::MAX),
        ReadWriteCloser::Rejected
    ));
    assert_eq!(None, f.get_buffer(u32::MAX).map(|_| ()));
    eventually(
        || calls.load(Ordering::SeqCst) == 2,
        std::time::Duration::from_secs(1),
        std::time::Duration::from_millis(1),
    );

    f.on_overflow(count());
    eventually(
        || calls.load(Ordering::SeqCst) == 3,
        std::time::Duration::from_secs(1),
        std::time::Duration::from_millis(1),
    );
    // the callbacks ran once each
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert_eq!(3, calls.load(Ordering::SeqCst));
}
