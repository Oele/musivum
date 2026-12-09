// Ported from LiveKit, pkg/sfu/downtrack_test.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the subtests are blocks of the one test. Upstream added
// this file after v1.13.11. The helpers of downtrack_downstream_integration_test.go it uses
// are in that file here. The down track holds its listener as a `Weak`, so the test holds
// the listener; `t.Cleanup(dt.Close)` is the drop of what holds both. `require.Same` and the
// equality of two receivers compare the `Arc`s. Has upstream's fixes after v1.13.11:
// 08770220c (livekit/livekit#5179).

use std::sync::{Arc, Weak};

use super::downtrack_downstream_integration_test::{
    new_fake_track_receiver, new_null_bwe, vp8_codec_params,
};
use super::{DownTrack, DownTrackParams};
use crate::protocol::logger;
use crate::sfu::buffer;
use crate::sfu::pacer;
use crate::sfu::{DownTrackListener, FakeDownTrackListener, TrackReceiver, TrackSender};

// A down track of the test, closed when it goes (`t.Cleanup(dt.Close)`).
struct TestDownTrack {
    dt: Arc<DownTrack>,
    _listener: Arc<FakeDownTrackListener>,
}

impl Drop for TestDownTrack {
    fn drop(&mut self) {
        self.dt.close();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_set_receiver() {
    let new_down_track = |r: Arc<dyn TrackReceiver>| -> TestDownTrack {
        let listener = Arc::new(FakeDownTrackListener::default());
        let weak_listener: Weak<dyn DownTrackListener> = Arc::downgrade(&listener) as _;
        let dt = DownTrack::new(DownTrackParams {
            codecs: vec![vp8_codec_params()],
            receiver: r,
            buffer_factory: buffer::FactoryOfBufferFactory::new(500, 500).create_buffer_factory(),
            pacer: pacer::PassThrough::new(logger::get_logger(), new_null_bwe()),
            logger: logger::get_logger(),
            listener: weak_listener,
            stream_id: "fake-stream".to_string(),
            sub_id: "fake-sub".into(),
            max_track: 500,
            is_encrypted: false,
            source: Default::default(),
            playout_delay_limit: None,
            trailer: Default::default(),
            rtcp_writer: None,
            disable_sender_report_pass_through: false,
            supports_codec_change: false,
            strip_packet_trailer: false,
            enable_start_at_desired_quality: false,
            rtx_budget: Default::default(),
            bindable_codecs: Vec::new(),
        })
        .unwrap();
        TestDownTrack {
            dt,
            _listener: listener,
        }
    };

    // t.Run("moves to the new receiver")
    {
        let r1 = new_fake_track_receiver(&vp8_codec_params());
        let dt = new_down_track(r1.clone());

        let r2 = new_fake_track_receiver(&vp8_codec_params());
        dt.dt.set_receiver(r2.clone());

        let r2_receiver: Arc<dyn TrackReceiver> = r2.clone();
        assert!(Arc::ptr_eq(&r2_receiver, &dt.dt.receiver()));
        assert_eq!(1, r1.delete_down_track_call_count());
        assert_eq!(1, r2.add_down_track_call_count());
        let dt_sender: Arc<dyn TrackSender> = dt.dt.clone();
        assert!(Arc::ptr_eq(&dt_sender, &r2.add_down_track_args_for_call(0)));
    }

    // t.Run("closed before the switch")
    {
        let r1 = new_fake_track_receiver(&vp8_codec_params());
        let dt = new_down_track(r1.clone());
        dt.dt.close();

        let r2 = new_fake_track_receiver(&vp8_codec_params());
        dt.dt.set_receiver(r2.clone());

        let r1_receiver: Arc<dyn TrackReceiver> = r1.clone();
        assert!(Arc::ptr_eq(&r1_receiver, &dt.dt.receiver()));
        assert_eq!(0, r2.add_on_ready_call_count());
        assert_eq!(0, r2.add_down_track_call_count());
    }

    // SetReceiver releases bindLock while it registers for readiness and handles a codec
    // change; a close in that window deletes the down track from the new receiver before
    // it was added, so it must not be added afterwards
    //
    // t.Run("closed during the switch")
    {
        let r1 = new_fake_track_receiver(&vp8_codec_params());
        let dt = new_down_track(r1.clone());

        let r2 = new_fake_track_receiver(&vp8_codec_params());
        r2.add_on_ready_calls({
            let dt = dt.dt.clone();
            move |f| {
                dt.close();
                f();
            }
        });
        dt.dt.set_receiver(r2.clone());

        assert!(dt.dt.is_closed());
        assert_eq!(1, r2.delete_down_track_call_count());
        assert_eq!(
            0,
            r2.add_down_track_call_count(),
            "closed down track was added to the new receiver"
        );
    }
}
