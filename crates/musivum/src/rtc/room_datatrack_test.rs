// Ported from LiveKit, pkg/rtc/room_datatrack_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The rooms and participants are those of room_test.rs
// and participant_internal_test.rs; `p.params.EnableDataTracks = true` is an option of the
// latter, since the params cannot change once the participant is made. The wrapper that
// embeds a `types.DataTrack` hands every other method on to it. The stubs of the
// participant helpers hold the room weakly, and `t.Cleanup` is a guard that closes the
// participants. `require.EventuallyWithT` is a wait for all its conditions at once.

use std::time::Duration as StdDuration;

use super::room_test::{TestRoomOpts, ice_servers_for_room, new_room_with_participants};
use super::*;
use crate::protocol::datatrack;
use crate::routing::{FakeMessageSink, Message};
use crate::rtc::ParticipantImpl;
use crate::rtc::participant::participant_internal_test::{
    ParticipantOpts, new_participant_for_test_with_opts,
};
use crate::rtc::types::{
    DataDownTrack, DataTrack, DataTrackSender, FakeLocalParticipantHelper, LocalParticipant as _,
    Participant as _,
};
use crate::testutils::{eventually_async, fakes};

struct CloseDuringDataTrackAdd {
    data_track: Arc<dyn DataTrack>,
    after_add: Box<dyn Fn() + Send + Sync>,
}

impl DataTrack for CloseDuringDataTrackAdd {
    fn add_subscriber(
        &self,
        p: Arc<dyn types::LocalParticipant>,
    ) -> Result<Option<Arc<dyn DataDownTrack>>, Error> {
        let down = self.data_track.add_subscriber(p);
        if down.is_ok() {
            (self.after_add)();
        }
        down
    }

    // the methods of the embedded `types.DataTrack`

    fn id(&self) -> livekit::TrackId {
        self.data_track.id()
    }

    fn pub_handle(&self) -> u16 {
        self.data_track.pub_handle()
    }

    fn name(&self) -> String {
        self.data_track.name()
    }

    fn to_proto(&self) -> livekit::DataTrackInfo {
        self.data_track.to_proto()
    }

    fn publisher_id(&self) -> livekit::ParticipantId {
        self.data_track.publisher_id()
    }

    fn publisher_identity(&self) -> livekit::ParticipantIdentity {
        self.data_track.publisher_identity()
    }

    fn remove_subscriber(&self, participant_id: &livekit::ParticipantId) {
        self.data_track.remove_subscriber(participant_id);
    }

    fn is_subscriber(&self, sub_id: &livekit::ParticipantId) -> bool {
        self.data_track.is_subscriber(sub_id)
    }

    fn get_all_subscribers(&self) -> Vec<livekit::ParticipantId> {
        self.data_track.get_all_subscribers()
    }

    fn revoke_disallowed_subscribers(
        &self,
        allowed_subscriber_identities: &[livekit::ParticipantIdentity],
    ) -> Vec<livekit::ParticipantIdentity> {
        self.data_track
            .revoke_disallowed_subscribers(allowed_subscriber_identities)
    }

    fn notify_subscription_node(&self, node_id: &livekit::NodeId, enabled: bool) {
        self.data_track.notify_subscription_node(node_id, enabled);
    }

    fn clear_subscriber_nodes(&self) {
        self.data_track.clear_subscriber_nodes();
    }

    fn resend_demand(&self) {
        self.data_track.resend_demand();
    }

    fn add_data_down_track(&self, sender: Arc<dyn DataTrackSender>) -> Result<(), Error> {
        self.data_track.add_data_down_track(sender)
    }

    fn delete_data_down_track(&self, subscriber_id: &livekit::ParticipantId) {
        self.data_track.delete_data_down_track(subscriber_id);
    }

    fn handle_packet(&self, data: &[u8], packet: &datatrack::Packet, arrival_time: i64) {
        self.data_track.handle_packet(data, packet, arrival_time);
    }

    fn close(&self) {
        self.data_track.close();
    }
}

// `p.params.ParticipantHelper.(*typesfakes.FakeLocalParticipantHelper)`
fn participant_helper(p: &ParticipantImpl) -> Arc<FakeLocalParticipantHelper> {
    fakes::downcast::<FakeLocalParticipantHelper>(p.params.participant_helper.clone().unwrap())
}

// `ResolveDataTrackCalls(room.ResolveDataTrackForSubscriber)`, holding the room weakly
fn resolve_data_track_for_subscriber(
    room: &Arc<Room>,
) -> impl Fn(Arc<dyn types::LocalParticipant>, &livekit::TrackId) -> types::DataResolverResult
+ Send
+ Sync
+ 'static {
    let room = Arc::downgrade(room);
    move |p, id| match room.upgrade() {
        Some(room) => room.resolve_data_track_for_subscriber(p, id),
        None => types::DataResolverResult::default(),
    }
}

// `t.Cleanup(func() { p.Close(false, types.ParticipantCloseReasonNone, false) })`
struct CloseOnDrop(Vec<Arc<ParticipantImpl>>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        for p in &self.0 {
            let _ = p.close(false, types::ParticipantCloseReason::None, false);
        }
    }
}

fn new_room_data_track_participants() -> (
    room_test::TestRoom,
    Arc<ParticipantImpl>,
    Arc<ParticipantImpl>,
    CloseOnDrop,
) {
    let room = new_room_with_participants(TestRoomOpts::default());
    let new_participant = |identity: &str| {
        new_participant_for_test_with_opts(
            identity,
            Some(ParticipantOpts {
                enable_data_tracks: true,
                ..Default::default()
            }),
        )
    };
    let publisher = new_participant("pub");
    let sub = new_participant("sub");
    let mut cleanup = CloseOnDrop(Vec::new());
    for p in [&publisher, &sub] {
        p.set_listener(Some(room.local_participant_listener()));
        participant_helper(p).resolve_data_track_calls(resolve_data_track_for_subscriber(&room));
        assert_eq!(
            Ok(()),
            room.join(
                p.clone(),
                None,
                Some(ParticipantOptions {
                    auto_subscribe_data_track: true,
                    ..Default::default()
                }),
                &ice_servers_for_room(),
            )
        );
        p.update_state(livekit::participant_info::State::Active);
        cleanup.0.push(p.clone());
    }
    (room, publisher, sub, cleanup)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_close_during_install() {
    let (room, publisher, sub, _cleanup) = new_room_data_track_participants();
    let once = Arc::new(std::sync::Once::new());
    let revoked = Arc::new(crate::go::atomic::Bool::default());
    let wrapped: Arc<Mutex<Option<Arc<dyn DataTrack>>>> = Arc::default();
    participant_helper(&sub).resolve_data_track_calls({
        let resolve = resolve_data_track_for_subscriber(&room);
        let publisher = Arc::downgrade(&publisher);
        let (once, revoked) = (once.clone(), revoked.clone());
        move |p, id| {
            let mut res = resolve(p, id);
            if let Some(data_track) = res.data_track.take() {
                let mut wrapped = wrapped.lock();
                // wrapOnce
                let wrapped = wrapped.get_or_insert_with(|| {
                    let (publisher, once, revoked) =
                        (publisher.clone(), once.clone(), revoked.clone());
                    Arc::new(CloseDuringDataTrackAdd {
                        data_track,
                        after_add: Box::new(move || {
                            once.call_once(|| {
                                let publisher = publisher.upgrade().unwrap();
                                assert_eq!(
                                    Ok(()),
                                    publisher.handle_update_subscription_permission(
                                        &livekit::SubscriptionPermission::default()
                                    )
                                );
                                revoked.store(true);
                            });
                        }),
                    })
                });
                res.data_track = Some(wrapped.clone());
            }
            res
        }
    });
    publisher.handle_publish_data_track_request(&livekit::PublishDataTrackRequest {
        pub_handle: 1,
        name: "test".to_string(),
        ..Default::default()
    });
    let track = publisher.get_published_data_track(1);
    assert!(track.is_some());
    let track = track.unwrap();

    eventually_async(
        || revoked.load(),
        StdDuration::from_secs(1),
        StdDuration::from_millis(1),
    )
    .await; // revoke must run during the real add
    assert_eq!(
        Ok(()),
        publisher.handle_update_subscription_permission(&livekit::SubscriptionPermission {
            all_participants: true,
            ..Default::default()
        })
    );
    eventually_async(
        || {
            track.is_subscriber(&sub.id())
                && sub.get_subscribed_data_tracks().len() == 1
                && sub.is_subscribed_to(&publisher.id())
        },
        StdDuration::from_secs(1),
        StdDuration::from_millis(1),
    )
    .await; // regrant must restore the auto-subscription
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_close_before_publisher_mark() {
    let (room, publisher, sub, _cleanup) = new_room_data_track_participants();
    let once = Arc::new(std::sync::Once::new());
    participant_helper(&sub).resolve_data_track_calls({
        let resolve = resolve_data_track_for_subscriber(&room);
        let (publisher_weak, sub_weak) = (Arc::downgrade(&publisher), Arc::downgrade(&sub));
        move |p, id| {
            let res = resolve(p, id);
            let (Some(publisher), Some(sub)) = (publisher_weak.upgrade(), sub_weak.upgrade())
            else {
                return res;
            };
            if let Some(data_track) = &res.data_track
                && res.has_permission
                && data_track.is_subscriber(&sub.id())
                && !sub.is_subscribed_to(&publisher.id())
            {
                // Keep the permitted snapshot, but close the real downtrack before the
                // subscription manager consumes it and marks the publisher.
                once.call_once(|| {
                    assert_eq!(
                        Ok(()),
                        publisher.handle_update_subscription_permission(
                            &livekit::SubscriptionPermission::default()
                        )
                    );
                });
            }
            res
        }
    });
    publisher.handle_publish_data_track_request(&livekit::PublishDataTrackRequest {
        pub_handle: 1,
        name: "test".to_string(),
        ..Default::default()
    });
    let track = publisher.get_published_data_track(1);
    assert!(track.is_some());
    let track = track.unwrap();
    let sink = fakes::downcast::<FakeMessageSink>(sub.params.sink.clone().unwrap());
    let denied_update_sent = || {
        for i in 0..sink.write_message_call_count() {
            let Message::SignalResponse(res) = sink.write_message_args_for_call(i) else {
                panic!("not a SignalResponse");
            };
            if let Some(livekit::signal_response::Message::SubscriptionPermissionUpdate(update)) =
                &res.message
                && update.track_sid == track.id().as_str()
                && !update.allowed
            {
                return true;
            }
        }
        false
    };
    eventually_async(
        || {
            // closed subscription must retry and report denied permission
            denied_update_sent()
                && !track.is_subscriber(&sub.id())
                && sub.get_subscribed_data_tracks().is_empty()
                // closed subscription must not mark the publisher
                && !sub.is_subscribed_to(&publisher.id())
                // closed subscription must not list the publisher
                && !sub.get_subscribed_participants().contains(&publisher.id())
        },
        StdDuration::from_secs(1),
        StdDuration::from_millis(1),
    )
    .await;
    assert_eq!(
        Ok(()),
        publisher.handle_update_subscription_permission(&livekit::SubscriptionPermission {
            all_participants: true,
            ..Default::default()
        })
    );
    eventually_async(
        || {
            track.is_subscriber(&sub.id())
                && sub.get_subscribed_data_tracks().len() == 1
                && sub.is_subscribed_to(&publisher.id())
        },
        StdDuration::from_secs(1),
        StdDuration::from_millis(1),
    )
    .await; // regrant must restore the auto-subscription
}
