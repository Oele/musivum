// Ported from LiveKit, pkg/rtc/signalling/signalhandler_fec_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The handler holds the participant weakly (see
// signalhandler.rs); the request goes to it as the router's message. A nil `FECProtection`
// is `None`.

use std::sync::Arc;

use musivum_protocol::Message as _;

use super::*;
use crate::rtc::types::FakeLocalParticipant;

#[test]
fn test_signal_track_fec_protection() {
    for level in [
        None,
        Some(livekit::FecProtection::default()),
        Some(livekit::FecProtection {
            mode: livekit::FecProtectionMode::FecModeAdaptive as i32,
            ..Default::default()
        }),
        Some(livekit::FecProtection {
            mode: livekit::FecProtectionMode::FecModeFixed as i32,
            level: livekit::FecProtectionLevel::FecLevelHigh as i32,
        }),
        Some(livekit::FecProtection {
            mode: livekit::FecProtectionMode::FecModeMinimum as i32,
            level: livekit::FecProtectionLevel::FecLevelMedium as i32,
        }),
    ] {
        let participant = Arc::new(FakeLocalParticipant::default());
        let p: Arc<dyn LocalParticipant> = participant.clone();
        let handler = SignalHandler::new(SignalHandlerParams {
            participant: Arc::downgrade(&p),
            logger: logger::get_logger(),
        });
        let signal = livekit::SignalRequest {
            message: Some(signal_request::Message::TrackSetting(
                livekit::UpdateTrackSettings {
                    track_sids: vec!["track-a".to_string(), "track-b".to_string()],
                    fec: level,
                    ..Default::default()
                },
            )),
        };
        let wire = signal.encode_to_vec();
        let decoded = livekit::SignalRequest::decode(wire.as_slice()).unwrap();
        handler.handle_message(decoded.into()).unwrap();
        assert_eq!(2, participant.update_subscribed_track_settings_call_count());
        for (i, sid) in ["track-a", "track-b"].into_iter().enumerate() {
            let (actual_sid, settings) =
                participant.update_subscribed_track_settings_args_for_call(i);
            assert_eq!(livekit::TrackId::from(sid), actual_sid);
            assert_eq!(level, settings.fec);
        }
    }
}
