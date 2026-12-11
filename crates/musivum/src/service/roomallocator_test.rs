// Ported from LiveKit, pkg/service/roomallocator_test.go at v1.14.0.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. There is no router and no local node to make: the
// allocator takes neither. In "return the request with the room preset applied" only the
// half without a preset is ported: named room configurations are left out (see
// `apply_named_room_configuration`), and `require.Same` is equality, since the request comes
// back as a copy. `SelectRoomNode(t)` of the original is not a test (its name does not start
// with `Test`, so Go never runs it); it needs node statistics, which musivum does not
// collect, and is not ported. The node of "update a stored room without an internal record"
// is not made either: the allocator takes no router.
// "switching auto-egress shape replaces the stored one" is not ported (egress, see
// `roomallocator.rs`).

use std::sync::Arc;

use super::*;
use crate::config::{Config, PlayoutDelayConfig};
use crate::protocol::livekit;
use crate::service::{FakeObjectStore, ObjectStore, RoomAllocator};

#[test]
fn test_create_room() {
    {
        // ensure default room settings are applied
        let conf = Arc::new(Config::new("", true).unwrap());

        let (ra, conf) = new_test_room_allocator(conf);

        let (room, _, _, _) = ra
            .create_room(
                &livekit::CreateRoomRequest {
                    name: "myroom".into(),
                    ..Default::default()
                },
                true,
            )
            .unwrap();
        assert_eq!(conf.room.empty_timeout, room.empty_timeout);
        assert_eq!(conf.room.departure_timeout, room.departure_timeout);
        assert!(!room.enabled_codecs.is_empty());
    }

    {
        // return the request with the room preset applied
        let conf = Arc::new(Config::new("", true).unwrap());

        let (ra, _conf) = new_test_room_allocator(conf);

        // without a preset, the request itself is returned
        let req = livekit::CreateRoomRequest {
            name: "myroom".into(),
            ..Default::default()
        };
        let (_, _, applied, _) = ra.create_room(&req, true).unwrap();
        assert_eq!(req, applied);

        // with a preset, a copy with the preset applied is returned, leaving both the
        // request and the preset unchanged: not ported, there are no presets
    }

    {
        // update a stored room without an internal record
        let mut conf = Config::new("", true).unwrap();
        conf.room.playout_delay = PlayoutDelayConfig {
            enabled: true,
            min: 100,
            max: 200,
        };
        let conf = Arc::new(conf);

        let store = Arc::new(FakeObjectStore::default());
        store.load_room_returns(Ok((
            livekit::Room {
                sid: "RM_existing".into(),
                name: "myroom".into(),
                empty_timeout: 77,
                ..Default::default()
            },
            None,
        )));
        let ra = new_room_allocator(conf, store as Arc<dyn ObjectStore>);

        let (room, internal, _, created) = ra
            .create_room(
                &livekit::CreateRoomRequest {
                    name: "myroom".into(),
                    sync_streams: true,
                    ..Default::default()
                },
                true,
            )
            .unwrap();
        assert!(!created);
        let internal = internal.unwrap_or_default();
        assert!(internal.sync_streams);
        // the internal defaults are restored, the stored room keeps its own settings
        assert_eq!(100u32, internal.playout_delay.unwrap_or_default().min);
        assert_eq!(77u32, room.empty_timeout);
    }
}

fn new_test_room_allocator(conf: Arc<Config>) -> (Arc<dyn RoomAllocator>, Arc<Config>) {
    let store = Arc::new(FakeObjectStore::default());
    store.load_room_returns(Err(Error::RoomNotFound));

    let ra = new_room_allocator(conf.clone(), store as Arc<dyn ObjectStore>);
    (ra, conf)
}
