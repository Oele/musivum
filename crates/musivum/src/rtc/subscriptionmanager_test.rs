// Ported from LiveKit, pkg/rtc/subscriptionmanager_test.go at v1.14.1.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the subtests are blocks.
// - `init()`, which shortens three times for every test of the package, is the three
//   constants at the top, which `subscriptionmanager.rs` uses in a test build.
// - The original's tests replace fields of `sm.params` after the manager is made. The params
//   cannot change here, so a test manager (`TestSubscriptionManager`) has params that pass
//   each call on to what is in a slot of `TestParams`, and `sm.set_track_resolver(..)`
//   stands for `sm.params.TrackResolver = ..`. The pacer and the reconcile interval, which
//   are no callbacks, are given when the manager is made (`TestSubscriptionParams` has them
//   beside the two limits). The test manager also holds the fake participant, which the
//   manager holds weakly, and closes the manager when it goes out of scope (`defer
//   sm.Close(false)`). The data track resolver, nil in the original where a test subscribes
//   no data track, resolves nothing.
// - The fakes do not record a callback (see the header of `types/interfaces.rs`), and these
//   tests call the callbacks that the manager registered (`fst.OnCloseArgsForCall(0)(..)`).
//   A fake subscribed track or data down track whose callbacks a test calls is made by
//   `new_fake_subscribed_track` or `new_fake_data_down_track`: their stubs keep the
//   callbacks in a table of this file, under the address of the fake.
// - Settings and options are copied where the original keeps a pointer, so "the same
//   settings" is equality where the original compares pointers.
// - `testResolver.Resolve(nil, ..)` is called with the fake participant: the resolver takes
//   a participant, not an optional one.
// - `require.Eventually` is `eventually_async`, which looks for the first time at once, as
//   testify does at the version the original uses; its message is the comment after the
//   call.
// - The goroutines of `TestConcurrentFirstSubscribe` are tasks that start together.
// - `TestSubscribedTrackCloseDuringInstall` makes its subscribed tracks with the constructor,
//   for a subscriber of the helpers of `wrappedreceiver_test.rs`, where the original fills in
//   the fields it needs; the constructor also makes the down track.
// - `newManualSubscriptionManager` (of subscription_notifier_test.go, which is a module of
//   this file) makes the manager without its worker, and the test manager then holds the
//   receiving halves of its queues; a test that sets `sm.params.Participant` gives the
//   participant when the manager is made. The tests of the data track give their mock
//   participant a data track transport, and read a data down track's close callback with
//   `on_close_for_test`.
// - The tests that fill the subscription budget, or read entries that have only settings,
//   use a manager without a worker (`new_manual_subscription_manager`) where the original
//   holds `notFoundTimeout` at a minute or makes the manager without its worker. The checks
//   of unknown fields are left out: prost keeps none.
// - The two helpers that close a track wait for its close callback by blocking the test's
//   thread (`eventually`), as the helpers are called from stubs too.
// - `TestSubscribeAfterUserErrorStartsNewAttempt` reads no metric yet: see at its place.

use std::sync::LazyLock;

use super::*;
use crate::go::time::HOUR;
use crate::protocol::logger;
use crate::rtc::testutils::new_mock_participant;
use crate::rtc::types;
use crate::rtc::types::{
    DataTrack, FakeDataDownTrack, FakeDataTrack, FakeLocalParticipant, FakeMediaTrack,
    FakeParticipantTelemetryListener, FakeSubscribedTrack, Participant,
};
use crate::rtc::wrappedreceiver::wrappedreceiver_test::{new_participant, opus, receiver, wrapped};
use crate::testutils::fakes;
use crate::testutils::{eventually, eventually_async};
use subscription_notifier_test::{Cleanup, new_manual_subscription_manager};

// func init()
pub(super) const RECONCILE_INTERVAL: Duration = Duration::from_millis(50);
pub(super) const NOT_FOUND_TIMEOUT: Duration = Duration::from_millis(200);
pub(super) const SUBSCRIPTION_TIMEOUT: Duration = Duration::from_millis(200);

const SUB_SETTLE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(600);
const SUB_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe() {
    {
        let name = "track already bound";
        let sm = new_test_subscription_manager();
        let resolver = new_test_resolver(true, true, "pub", "pubID");
        resolver.lock.lock().bound = true;
        sm.set_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });
        let tl = sm.telemetry_listener();

        sm.subscribe_to_track(&"track".into(), false);
        let s = sm.subscription("track");
        eventually_async(
            || s.get_subscribed_track().is_some(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // track was not subscribed
        eventually_async(
            || tl.on_track_subscribed_call_count() == 1,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // success was not recorded
        assert!(!s.needs_bind(), "{name}");
    }

    {
        let name = "happy path subscribe";
        let sm = new_test_subscription_manager();
        let resolver = new_test_resolver(true, true, "pub", "pubID");
        sm.set_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });
        let sub_count = Arc::new(atomic::Int32::default());
        let failed = Arc::new(atomic::Bool::default());
        sm.set_on_track_subscribed({
            let sub_count = sub_count.clone();
            move |_sub_track| {
                sub_count.add(1);
            }
        });
        sm.set_on_subscription_error({
            let failed = failed.clone();
            move |_track_id, _fatal, _err| {
                failed.store(true);
            }
        });
        let num_participant_subscribed = Arc::new(atomic::Int32::default());
        let num_participant_unsubscribed = Arc::new(atomic::Int32::default());
        sm.on_subscribe_status_changed(Box::new({
            let num_participant_subscribed = num_participant_subscribed.clone();
            let num_participant_unsubscribed = num_participant_unsubscribed.clone();
            move |_pub_id, subscribed| {
                if subscribed {
                    num_participant_subscribed.add(1);
                } else {
                    num_participant_unsubscribed.add(1);
                }
            }
        }));

        sm.subscribe_to_track(&"track".into(), false);
        let s = sm.subscription("track");
        assert!(s.is_desired(), "{name}");
        eventually_async(
            || sub_count.load() == 1,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // track was not subscribed

        assert!(s.get_subscribed_track().is_some(), "{name}");
        assert_eq!(1, sm.get_subscribed_tracks().len(), "{name}");

        eventually_async(
            || sm.get_subscribed_participants().len() == 1,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // GetSubscribedParticipants should have returned one item
        assert_eq!(
            "pubID",
            sm.get_subscribed_participants()[0].as_str(),
            "{name}"
        );

        // ensure telemetry events are sent
        let tl = sm.telemetry_listener();
        assert_eq!(1, tl.on_track_subscribe_requested_call_count(), "{name}");

        // ensure bound
        set_test_subscribed_track_bound(s.get_subscribed_track().unwrap());
        eventually_async(|| !s.needs_bind(), SUB_SETTLE_TIMEOUT, SUB_CHECK_INTERVAL).await; // track was not bound

        // telemetry event should have been sent
        assert_eq!(1, tl.on_track_subscribed_call_count(), "{name}");

        time::sleep(NOT_FOUND_TIMEOUT).await;
        assert!(!failed.load(), "{name}");

        resolver.set_pause(true);
        // ensure its resilience after being closed
        set_test_subscribed_track_closed(s.get_subscribed_track().unwrap(), false);
        eventually_async(
            || s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // needs subscribe did not persist across track close
        resolver.set_pause(false);

        eventually_async(
            || s.is_desired() && !s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // track was not resubscribed

        // was subscribed twice, unsubscribed once (due to close)
        eventually_async(
            || num_participant_subscribed.load() == 2,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // participant subscribe status was not updated twice
        eventually_async(
            || num_participant_unsubscribed.load() == 1,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // participant unsubscribe status was not updated
    }

    {
        let name = "no track permission";
        let sm = new_test_subscription_manager();
        let resolver = new_test_resolver(false, true, "pub", "pubID");
        sm.set_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });
        let failed = Arc::new(atomic::Bool::default());
        sm.set_on_subscription_error({
            let failed = failed.clone();
            move |_track_id, _fatal, _err| {
                failed.store(true);
            }
        });

        sm.subscribe_to_track(&"track".into(), false);
        let s = sm.subscription("track");
        eventually_async(
            || !s.get_has_permission(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should not have permission to subscribe

        time::sleep(SUBSCRIPTION_TIMEOUT).await;

        // should not have called failed callbacks, isDesired remains unchanged
        assert!(s.is_desired(), "{name}");
        assert!(!failed.load(), "{name}");
        assert!(s.needs_subscribe(), "{name}");
        assert_eq!(0, sm.get_subscribed_tracks().len(), "{name}");

        // trackSubscribed telemetry not sent
        let tl = sm.telemetry_listener();
        assert_eq!(1, tl.on_track_subscribe_requested_call_count(), "{name}");
        assert_eq!(0, tl.on_track_subscribed_call_count(), "{name}");

        // give permissions now
        resolver.lock.lock().has_permission = true;

        eventually_async(
            || !s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should be subscribed

        assert_eq!(1, sm.get_subscribed_tracks().len(), "{name}");
    }

    {
        // t.Run("publisher left")
        let sm = new_test_subscription_manager();
        let resolver = new_test_resolver(true, true, "pub", "pubID");
        sm.set_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });
        let failed = Arc::new(atomic::Bool::default());
        sm.set_on_subscription_error({
            let failed = failed.clone();
            move |_track_id, _fatal, _err| {
                failed.store(true);
            }
        });

        sm.subscribe_to_track(&"track".into(), false);
        let s = sm.subscription("track");
        eventually_async(
            || !s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should be subscribed

        resolver.lock.lock().has_track = false;

        // publisher triggers close
        set_test_subscribed_track_closed(s.get_subscribed_track().unwrap(), false);

        eventually_async(|| !s.is_desired(), SUB_SETTLE_TIMEOUT, SUB_CHECK_INTERVAL).await; // isDesired not set to false
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unsubscribe() {
    let sm = new_test_subscription_manager();
    let unsub_count = Arc::new(atomic::Int32::default());
    sm.set_on_track_unsubscribed({
        let unsub_count = unsub_count.clone();
        move |_sub_track| {
            unsub_count.add(1);
        }
    });

    let resolver = new_test_resolver(true, true, "pub", "pubID");

    let s = Arc::new(MediaTrackSubscription {
        track_subscription: TrackSubscription {
            track_id: "track".into(),
            subscriber_id: sm.participant.id(),
            logger: logger::get_logger(),
            lock: RwLock::new(TrackSubscriptionInner {
                desired: true,
                publisher_id: "pubID".into(),
                publisher_identity: "pub".into(),
                has_permission: true,
                outer: MediaTrackSubscriptionInner {
                    bound: true,
                    ..Default::default()
                },
                ..Default::default()
            }),
            ..Default::default()
        },
        ..Default::default()
    });
    // a bunch of unfortunate manual wiring
    let res = resolver.resolve(sm.participant.clone(), &s.track_id);
    let track_changed_notifier = res.track_changed_notifier.clone().unwrap();
    track_changed_notifier.add_observer(sm.participant.id().as_str(), Box::new(|| {}));
    s.lock.write().changed_notifier = Some(track_changed_notifier.clone());
    let track = res.track.clone().unwrap();
    let st = track
        .add_subscriber(sm.participant.clone())
        .expect("no error")
        .unwrap();
    s.lock.write().outer.subscribed_track = Some(st.clone());
    st.on_close(Some(Box::new({
        let sm = sm.sm.clone();
        let s = s.clone();
        move |is_expected_to_resume| {
            sm.handle_subscribed_track_close(&s, is_expected_to_resume);
        }
    })));
    fakes::downcast::<FakeMediaTrack>(track).remove_subscriber_calls({
        let st = st.clone();
        move |_p_id, is_expected_to_resume| {
            set_test_subscribed_track_closed(st.clone(), is_expected_to_resume);
        }
    });

    sm.lock
        .write()
        .subscriptions
        .insert("track".into(), s.clone());

    assert!(!s.needs_subscribe());
    assert!(!s.needs_unsubscribe());

    // unsubscribe
    sm.unsubscribe_from_track(&"track".into());
    assert!(!s.is_desired());

    eventually_async(
        || {
            if s.needs_unsubscribe() {
                return false;
            }
            if sm.pending_unsubscribes.load() != 0 {
                return false;
            }
            let sub_len = sm.lock.read().subscriptions.len();
            sub_len == 0
        },
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // Track was not unsubscribed

    // no traces should be left
    assert_eq!(0, sm.get_subscribed_tracks().len());
    // the observer is dropped on a goroutine of its own
    eventually_async(
        || !track_changed_notifier.has_observers(),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // observer was not removed

    let tl = sm.telemetry_listener();
    assert_eq!(1, tl.on_track_unsubscribed_call_count());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribed_track_close_during_install() {
    for close_at in ["add", "recheck", "recheck rejects"] {
        let sm = new_test_subscription_manager();
        let resolver = new_test_resolver(true, true, "pub", "pubID");

        let once = Arc::new(std::sync::Once::new());
        let installing: Arc<Mutex<Option<Arc<crate::rtc::SubscribedTrack>>>> = Arc::default();
        // the down tracks that `t.Cleanup(dt.Close)` closes
        let down_tracks: Arc<Mutex<Vec<Arc<sfu::DownTrack>>>> = Arc::default();
        let close_and_revoke = {
            let (once, resolver) = (once.clone(), resolver.clone());
            move |st: &crate::rtc::SubscribedTrack| {
                once.call_once(|| {
                    resolver.set_has_permission(false);
                    st.close(false);
                });
            }
        };
        sm.set_track_resolver({
            let (installing, down_tracks) = (installing.clone(), down_tracks.clone());
            let close_and_revoke = close_and_revoke.clone();
            let resolver = resolver.clone();
            move |sub, track_id| {
                let res = resolver.resolve(sub, track_id);
                if let Some(track) = &res.track {
                    let mt = fakes::downcast::<FakeMediaTrack>(track.clone());
                    mt.id_returns(track_id.clone());
                    mt.kind_returns(livekit::TrackType::Audio);
                    mt.add_subscriber_calls({
                        // the fake keeps its stubs, and a stub that held the fake would keep
                        // it alive
                        let mt = Arc::downgrade(&mt);
                        let (installing, down_tracks) = (installing.clone(), down_tracks.clone());
                        let close_and_revoke = close_and_revoke.clone();
                        move |_sub| {
                            // `&SubscribedTrack{params: SubscribedTrackParams{MediaTrack: mt}, ..}`
                            // with a down track of its own: here the track is made with its
                            // constructor, for a subscriber of the helpers of
                            // wrappedreceiver_test.rs, and the constructor makes the down track
                            let c = opus();
                            let st = crate::rtc::SubscribedTrack::new(
                                crate::rtc::SubscribedTrackParams {
                                    receiver_config: Default::default(),
                                    subscriber_config: Default::default(),
                                    subscriber: new_participant("PA_sub", false),
                                    media_track: mt.upgrade().unwrap(),
                                    adaptive_stream: false,
                                    enable_start_at_desired_quality: false,
                                    telemetry_listener: Arc::new(
                                        FakeParticipantTelemetryListener::default(),
                                    ),
                                    wrapped_receiver: wrapped(
                                        &[(&receiver(&c), 0)],
                                        "track",
                                        "PA_pub|track",
                                        vec![c],
                                        true,
                                        false,
                                    ),
                                    is_relayed: false,
                                    on_down_track_created: None,
                                    on_down_track_closed: None,
                                    on_subscriber_max_quality_change: None,
                                    on_subscriber_audio_codec_change: None,
                                },
                            )?;
                            down_tracks.lock().push(st.down_track().unwrap());
                            if close_at == "add" {
                                close_and_revoke(&st);
                            }
                            *installing.lock() = Some(st.clone());
                            Ok(Some(st as Arc<dyn SubscribedTrack>))
                        }
                    });
                    // the real track closes the subscribed track it removes
                    mt.remove_subscriber_calls({
                        let installing = installing.clone();
                        move |_p_id, _is_expected_to_resume| {
                            let st = installing.lock().clone();
                            if let Some(st) = st {
                                st.close(false);
                            }
                        }
                    });
                }
                res
            }
        });
        let p = &sm.participant;
        // the recheck after the subscribed track is stored is the first CanSubscribe call that sees it
        p.can_subscribe_calls({
            let (installing, once, resolver) = (installing.clone(), once.clone(), resolver.clone());
            let close_and_revoke = close_and_revoke.clone();
            move || {
                let st = installing.lock().clone();
                let Some(st) = st else {
                    return true;
                };
                match close_at {
                    "recheck" => {
                        close_and_revoke(&st);
                    }
                    "recheck rejects" => {
                        // the rejected install removes the subscriber, which closes the track
                        let mut reject = false;
                        once.call_once(|| {
                            reject = true;
                            resolver.set_has_permission(false);
                        });
                        return !reject;
                    }
                    _ => {}
                }
                true
            }
        });

        sm.subscribe_to_track(&"track".into(), false);

        // a denied permission update comes from the next attempt, after the closed one finished
        let denied_update_sent = || {
            for i in 0..p.send_subscription_permission_update_call_count() {
                let (_, _, allowed) = p.send_subscription_permission_update_args_for_call(i);
                if !allowed {
                    return true;
                }
            }
            false
        };
        eventually_async(
            || {
                denied_update_sent()
                    && sm.get_subscribed_tracks().is_empty()
                    && !sm.is_subscribed_to(&"pubID".into())
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // closed subscribed track must be cleared and must not mark the publisher

        for dt in down_tracks.lock().drain(..) {
            dt.close();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscription_cleanup_removes_observers() {
    for kind in ["media", "data"] {
        let sm = new_manual_subscription_manager(None);
        let (changed, removed) = (
            crate::utils::ChangeNotifier::new(),
            crate::utils::ChangeNotifier::new(),
        );
        let track_id: livekit::TrackId = "unavailable".into();
        let reconcile: Box<dyn Fn()>;
        // Unsubscribe while the resolver is in flight. Its returned notifiers
        // will still be registered before the worker gets to reconcile again.
        let m = Arc::downgrade(&sm.sm);
        let (n_changed, n_removed): (Arc<dyn ChangeNotifier>, Arc<dyn ChangeNotifier>) =
            (changed.clone(), removed.clone());
        if kind == "media" {
            sm.set_track_resolver(move |_sub, track_id| {
                if let Some(sm) = m.upgrade() {
                    sm.unsubscribe_from_track(track_id);
                    sm.update_subscribed_track_settings(
                        track_id,
                        &livekit::UpdateTrackSettings {
                            disabled: true,
                            ..Default::default()
                        },
                    );
                }
                MediaResolverResult {
                    track_changed_notifier: Some(n_changed.clone()),
                    track_removed_notifier: Some(n_removed.clone()),
                    ..Default::default()
                }
            });
            reconcile = Box::new(|| sm.reconcile_subscriptions());
            sm.subscribe_to_track(&track_id, false);
        } else {
            sm.set_data_track_resolver(move |_sub, track_id| {
                if let Some(sm) = m.upgrade() {
                    sm.unsubscribe_from_data_track(track_id);
                    sm.update_data_track_subscription_options(
                        track_id,
                        Some(&livekit::DataTrackSubscriptionOptions::default()),
                    );
                }
                DataResolverResult {
                    track_changed_notifier: Some(n_changed.clone()),
                    track_removed_notifier: Some(n_removed.clone()),
                    ..Default::default()
                }
            });
            reconcile = Box::new(|| sm.reconcile_data_track_subscriptions());
            sm.subscribe_to_data_track(&track_id);
        }
        reconcile();
        assert!(changed.has_observers(), "{kind}");
        assert!(removed.has_observers(), "{kind}");

        // The full pass (also used after queue overflow) must drop interest
        // without discarding the settings for a possible resubscribe.
        reconcile();
        assert!(
            !changed.has_observers(),
            "{kind}: held entry retained change observer"
        );
        assert!(
            !removed.has_observers(),
            "{kind}: held entry retained removal observer"
        );
        let m = sm.lock.read();
        if kind == "media" {
            assert!(m.subscriptions.contains_key(&track_id), "{kind}");
        } else {
            assert!(m.data_track_subscriptions.contains_key(&track_id), "{kind}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_resubscribe_during_close() {
    let p = new_mock_participant(
        "sub".into(),
        types::ProtocolVersion(types::CURRENT_PROTOCOL),
        false,
        false,
        Arc::new(types::NullLocalParticipantListener::default()),
    );
    // nil upstream, where the real data track makes its down track with it
    p.get_data_track_transport_returns(Arc::new(types::FakeDataTrackTransport::default()));
    let sm = new_manual_subscription_manager(Some(p.clone()));
    let track = crate::rtc::datatrack::DataTrack::new(
        crate::rtc::datatrack::DataTrackParams {
            logger: logger::get_logger(),
            participant_identity: "pub".into(),
            participant_id: Box::new(|| "pubID".into()),
            bytes_track_stats: None,
            on_demand_changed: None,
            demand_notify_queue: None,
            dynacast_pause_delay: crate::go::time::Duration::ZERO,
        },
        &livekit::DataTrackInfo {
            sid: "track".to_string(),
            ..Default::default()
        },
    );
    let mut cleanup = Cleanup::default();
    cleanup.add({
        let track = track.clone();
        move || track.close()
    });
    let (changed, removed) = (
        crate::utils::ChangeNotifier::new(),
        crate::utils::ChangeNotifier::new(),
    );
    sm.set_data_track_resolver({
        let track = Arc::downgrade(&track);
        let (changed, removed): (Arc<dyn ChangeNotifier>, Arc<dyn ChangeNotifier>) =
            (changed.clone(), removed.clone());
        move |_sub, _track_id| {
            let Some(track) = track.upgrade() else {
                return DataResolverResult::default();
            };
            DataResolverResult {
                publisher_identity: track.publisher_identity(),
                publisher_id: track.publisher_id(),
                data_track: Some(track),
                has_permission: true,
                track_changed_notifier: Some(changed.clone()),
                track_removed_notifier: Some(removed.clone()),
            }
        }
    });
    sm.subscribe_to_data_track(&track.id());
    sm.reconcile_data_track_subscriptions();
    let tracks = sm.get_subscribed_data_tracks();
    assert_eq!(1, tracks.len());
    let old = fakes::downcast::<crate::rtc::datadowntrack::DataDownTrack>(tracks[0].clone());

    // The publisher has removed its slot when Close calls back. Drive the
    // client unsubscribe and resubscribe before the manager handles that close.
    let on_close = old.on_close_for_test();
    let attached_before_close = Arc::new(atomic::Bool::default());
    old.on_close(Some(Box::new({
        let m = Arc::downgrade(&sm.sm);
        let (track, p) = (Arc::downgrade(&track), p.clone());
        let attached_before_close = attached_before_close.clone();
        move || {
            let (Some(sm), Some(track)) = (m.upgrade(), track.upgrade()) else {
                return;
            };
            sm.unsubscribe_from_data_track(&track.id());
            sm.reconcile_data_track_subscriptions();
            sm.subscribe_to_data_track(&track.id());
            sm.reconcile_data_track_subscriptions();
            attached_before_close.store(track.is_subscriber(&p.id()));
            if let Some(on_close) = &on_close {
                on_close();
            }
        }
    })));
    track.revoke_disallowed_subscribers(&[]);
    sm.reconcile_data_track_subscriptions();
    let tracks = sm.get_subscribed_data_tracks();
    assert_eq!(1, tracks.len());
    assert!(!std::ptr::addr_eq(
        Arc::as_ptr(&old),
        Arc::as_ptr(&tracks[0])
    ));
    let (has_changed, has_removed) = (changed.has_observers(), removed.has_observers());
    assert!(
        has_changed && has_removed,
        "replacement observers: changed={has_changed}, removed={has_removed}"
    );
    assert!(
        !attached_before_close.load(),
        "replacement attached before the old observers retired"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_unsubscribe_keeps_options() {
    let sm = new_manual_subscription_manager(None);
    let resolver = new_test_data_track_resolver(true, true, "pub", "pubID");
    let fps = 5_u32;
    let options = livekit::DataTrackSubscriptionOptions {
        target_fps: Some(fps),
    };
    let once = std::sync::Once::new();
    sm.set_data_track_resolver({
        let m = Arc::downgrade(&sm.sm);
        let resolver = resolver.clone();
        move |p, id| {
            once.call_once(|| {
                if let Some(sm) = m.upgrade() {
                    sm.unsubscribe_from_data_track(id);
                    sm.update_data_track_subscription_options(id, Some(&options));
                }
            });
            resolver.resolve(p, id)
        }
    });
    resolver.data_track.remove_subscriber_calls({
        let m = Arc::downgrade(&sm.sm);
        move |_p_id| {
            if let Some(sm) = m.upgrade() {
                set_test_data_down_track_closed(sm.get_subscribed_data_tracks()[0].clone());
            }
        }
    });
    sm.subscribe_to_data_track(&"track".into());
    sm.reconcile_data_track_subscriptions();
    assert_eq!(
        1,
        sm.get_subscribed_data_tracks().len(),
        "in-flight subscribe should finish installing its track"
    );
    sm.reconcile_data_track_subscriptions();
    assert!(sm.get_subscribed_data_tracks().is_empty());

    sm.subscribe_to_data_track(&"track".into());
    sm.reconcile_data_track_subscriptions();
    let tracks = sm.get_subscribed_data_tracks();
    assert_eq!(1, tracks.len());
    let replacement = fakes::downcast::<FakeDataDownTrack>(tracks[0].clone());
    assert_ne!(0, replacement.update_subscription_options_call_count());
    assert_eq!(
        fps,
        replacement
            .update_subscription_options_args_for_call(0)
            .unwrap_or_default()
            .target_fps(),
        "target FPS lost during unsubscribe"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_status_changed() {
    let sm = new_test_subscription_manager();
    let resolver = new_test_resolver(true, true, "pub", "pubID");
    sm.set_track_resolver({
        let resolver = resolver.clone();
        move |sub, track_id| resolver.resolve(sub, track_id)
    });
    let num_participant_subscribed = Arc::new(atomic::Int32::default());
    let num_participant_unsubscribed = Arc::new(atomic::Int32::default());
    sm.on_subscribe_status_changed(Box::new({
        let num_participant_subscribed = num_participant_subscribed.clone();
        let num_participant_unsubscribed = num_participant_unsubscribed.clone();
        move |_pub_id, subscribed| {
            if subscribed {
                num_participant_subscribed.add(1);
            } else {
                num_participant_unsubscribed.add(1);
            }
        }
    }));

    sm.subscribe_to_track(&"track1".into(), false);
    sm.subscribe_to_track(&"track2".into(), false);
    let s1 = sm.subscription("track1");
    let s2 = sm.subscription("track2");
    eventually_async(
        || !s1.needs_subscribe() && !s2.needs_subscribe(),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // track1 and track2 should be subscribed
    let st1 = s1.get_subscribed_track().unwrap();
    st1.on_close(Some(Box::new({
        let sm = sm.sm.clone();
        let s1 = s1.clone();
        move |is_expected_to_resume| {
            sm.handle_subscribed_track_close(&s1, is_expected_to_resume);
        }
    })));
    let st2 = s2.get_subscribed_track().unwrap();
    st2.on_close(Some(Box::new({
        let sm = sm.sm.clone();
        let s2 = s2.clone();
        move |is_expected_to_resume| {
            sm.handle_subscribed_track_close(&s2, is_expected_to_resume);
        }
    })));
    fakes::downcast::<FakeMediaTrack>(st1.media_track().unwrap()).remove_subscriber_calls({
        let st1 = st1.clone();
        move |_p_id, is_expected_to_resume| {
            set_test_subscribed_track_closed(st1.clone(), is_expected_to_resume);
        }
    });
    fakes::downcast::<FakeMediaTrack>(st2.media_track().unwrap()).remove_subscriber_calls({
        let st2 = st2.clone();
        move |_p_id, is_expected_to_resume| {
            set_test_subscribed_track_closed(st2.clone(), is_expected_to_resume);
        }
    });

    eventually_async(
        || num_participant_subscribed.load() == 1,
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // should be subscribed to publisher
    assert_eq!(0, num_participant_unsubscribed.load());
    assert!(sm.is_subscribed_to(&"pubID".into()));

    // now unsubscribe track2, no event should be fired
    sm.unsubscribe_from_track(&"track2".into());
    eventually_async(
        || !s2.needs_unsubscribe(),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // track2 should be unsubscribed
    assert_eq!(0, num_participant_unsubscribed.load());

    // unsubscribe track1, expect event
    sm.unsubscribe_from_track(&"track1".into());
    eventually_async(
        || !s1.needs_unsubscribe(),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // track1 should be unsubscribed
    eventually_async(
        || num_participant_unsubscribed.load() == 1,
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // should be subscribed to publisher
    assert!(!sm.is_subscribed_to(&"pubID".into()));
}

// clients may send update subscribed settings prior to subscription events coming through
// settings should be persisted and used when the subscription does take place.
#[tokio::test(flavor = "multi_thread")]
async fn test_update_settings_before_subscription() {
    let sm = new_test_subscription_manager();
    let resolver = new_test_resolver(true, true, "pub", "pubID");
    sm.set_track_resolver({
        let resolver = resolver.clone();
        move |sub, track_id| resolver.resolve(sub, track_id)
    });

    let settings = livekit::UpdateTrackSettings {
        disabled: true,
        width: 100,
        height: 100,
        ..Default::default()
    };
    sm.update_subscribed_track_settings(&"track".into(), &settings);

    sm.subscribe_to_track(&"track".into(), false);

    let s = sm.subscription("track");
    eventually_async(
        || !s.needs_subscribe(),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // Track should be subscribed

    let st = fakes::downcast::<FakeSubscribedTrack>(s.get_subscribed_track().unwrap());
    eventually_async(
        || st.update_subscriber_settings_call_count() == 1,
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // UpdateSubscriberSettings should be called once

    let (applied, _) = st.update_subscriber_settings_args_for_call(0);
    assert_eq!(settings.disabled, applied.disabled);
    assert_eq!(settings.width, applied.width);
    assert_eq!(settings.height, applied.height);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_concurrent_first_subscribe() {
    let settings = livekit::UpdateTrackSettings {
        width: 100,
        height: 100,
        ..Default::default()
    };
    for _ in 0..200 {
        let sm = new_test_subscription_manager();

        let lock = Arc::new(Mutex::new(false)); // subscribed
        let mt = Arc::new(FakeMediaTrack::default());
        mt.id_returns("track".into());
        mt.add_subscriber_calls({
            // the fake keeps its stubs, and a stub that held the fake would keep it alive
            let mt = Arc::downgrade(&mt);
            move |_| {
                let mut subscribed = lock.lock();
                if *subscribed {
                    return Err(Error::AlreadySubscribed);
                }
                *subscribed = true;
                let st = Arc::new(FakeSubscribedTrack::default());
                st.id_returns("track".into());
                st.media_track_returns(mt.upgrade().map(|mt| mt as Arc<dyn MediaTrack>));
                Ok(Some(st as Arc<dyn SubscribedTrack>))
            }
        });
        sm.set_track_resolver(move |_, _| MediaResolverResult {
            track: Some(mt.clone()),
            has_permission: true,
            publisher_id: "pubID".into(),
            publisher_identity: "pub".into(),
            track_changed_notifier: Some(crate::utils::ChangeNotifier::new()),
            track_removed_notifier: Some(crate::utils::ChangeNotifier::new()),
        });

        // two first subscribes and a settings update race to create the subscription
        let start = Arc::new(tokio::sync::Barrier::new(3));
        let mut done = Vec::new();
        let fs: [Box<dyn FnOnce() + Send>; 3] = [
            Box::new({
                let sm = sm.sm.clone();
                move || sm.subscribe_to_track(&"track".into(), false)
            }),
            Box::new({
                let sm = sm.sm.clone();
                move || sm.subscribe_to_track(&"track".into(), false)
            }),
            Box::new({
                let sm = sm.sm.clone();
                let settings = settings.clone();
                move || sm.update_subscribed_track_settings(&"track".into(), &settings)
            }),
        ];
        for f in fs {
            let start = start.clone();
            done.push(tokio::spawn(async move {
                start.wait().await;
                f();
            }));
        }
        for d in done {
            d.await.unwrap();
        }

        let s = sm.subscription("track");
        eventually_async(
            || !s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the subscription that is kept should own the down track
        let st = fakes::downcast::<FakeSubscribedTrack>(s.get_subscribed_track().unwrap());
        eventually_async(
            || {
                let n = st.update_subscriber_settings_call_count();
                if n == 0 {
                    return false;
                }
                let (applied, _) = st.update_subscriber_settings_args_for_call(n - 1);
                // Settings are copied so client routing/unknown fields cannot remain pinned.
                applied == settings
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the down track should get the settings

        sm.close(false);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_settings_kept_for_subscribe() {
    {
        // t.Run("media")
        let sm = new_test_subscription_manager();
        let resolver = new_test_resolver(true, true, "pub", "pubID");
        sm.set_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });

        let settings = livekit::UpdateTrackSettings {
            disabled: true,
            ..Default::default()
        };
        sm.update_subscribed_track_settings(&"track".into(), &settings);
        // a cleanup pass between the settings and the subscribe must not drop the settings
        sm.reconcile_subscriptions();
        sm.subscribe_to_track(&"track".into(), false);

        let s = sm.subscription("track");
        eventually_async(
            || !s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // track should be subscribed
        let st = fakes::downcast::<FakeSubscribedTrack>(s.get_subscribed_track().unwrap());
        eventually_async(
            || {
                let n = st.update_subscriber_settings_call_count();
                if n == 0 {
                    return false;
                }
                let (applied, _) = st.update_subscriber_settings_args_for_call(n - 1);
                // Settings are copied so client routing/unknown fields cannot remain pinned.
                applied == settings
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the down track should get the settings

        // settings for a track that is never subscribed are cleaned up after notFoundTimeout
        sm.update_subscribed_track_settings(&"other".into(), &settings);
        eventually_async(
            || {
                let m = sm.lock.read();
                !m.subscriptions
                    .contains_key(&livekit::TrackId::from("other"))
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // unused settings should be cleaned up
    }

    {
        let name = "data";
        let sm = new_test_subscription_manager();
        let resolver = new_test_data_track_resolver(true, true, "pub", "pubID");
        sm.set_data_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });

        let fps = 5u32;
        let options = livekit::DataTrackSubscriptionOptions {
            target_fps: Some(fps),
        };
        sm.update_data_track_subscription_options(&"track".into(), Some(&options));
        // a cleanup pass between the options and the subscribe must not drop the options
        sm.reconcile_data_track_subscriptions();
        sm.subscribe_to_data_track(&"track".into());

        let s = sm.data_track_subscription("track");
        eventually_async(
            || s.get_data_down_track().is_some(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // data track should be subscribed
        let ddt = fakes::downcast::<FakeDataDownTrack>(s.get_data_down_track().unwrap());
        // options are applied after the down track is published, so wait for them
        eventually_async(
            || ddt.update_subscription_options_call_count() > 0,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the data down track should get the options
        let applied = ddt.update_subscription_options_args_for_call(
            ddt.update_subscription_options_call_count() - 1,
        );
        // Not here: `require.NotSame`, the options are a copy (see the header)
        assert_eq!(
            Some(options),
            applied,
            "{name}: all subscription options must be retained"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_burst_overflows_queue() {
    // a dropped reconcile must not wait for the ticker
    // (the original sets `reconcileInterval` for the package while this test runs; here the
    // managers of this test are made with it)
    let reconcile_interval = HOUR;

    {
        // t.Run("media")
        let sm = new_test_subscription_manager_with_params(TestSubscriptionParams {
            reconcile_interval: Some(reconcile_interval),
            ..Default::default()
        });

        // the first subscribe holds the worker until all are queued, so the queue overflows
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(Mutex::new(released));
        let hold_once = Arc::new(std::sync::Once::new());
        sm.set_track_resolver(move |_, track_id| {
            let mt = Arc::new(FakeMediaTrack::default());
            mt.id_returns(track_id.clone());
            mt.add_subscriber_calls({
                // the fake keeps its stubs, and a stub that held the fake would keep it alive
                let mt = Arc::downgrade(&mt);
                let track_id = track_id.clone();
                let released = released.clone();
                let hold_once = hold_once.clone();
                move |_| {
                    // <-release: the channel is closed when its sending half is dropped
                    hold_once.call_once(|| {
                        let _ = released.lock().recv();
                    });
                    let st = Arc::new(FakeSubscribedTrack::default());
                    st.id_returns(track_id.clone());
                    st.media_track_returns(mt.upgrade().map(|mt| mt as Arc<dyn MediaTrack>));
                    Ok(Some(st as Arc<dyn SubscribedTrack>))
                }
            });
            MediaResolverResult {
                track: Some(mt),
                has_permission: true,
                publisher_id: "pubID".into(),
                publisher_identity: "pub".into(),
                track_changed_notifier: Some(crate::utils::ChangeNotifier::new()),
                track_removed_notifier: Some(crate::utils::ChangeNotifier::new()),
            }
        });

        let num_tracks = sm.reconcile_ch.max_capacity() + 10;
        for i in 0..num_tracks {
            sm.subscribe_to_track(&livekit::TrackId::from(format!("TR_{i}")), false);
        }
        drop(release);

        eventually_async(
            || {
                let m = sm.lock.read();
                for s in m.subscriptions.values() {
                    if s.needs_subscribe() {
                        return false;
                    }
                }
                m.subscriptions.len() == num_tracks
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // every track should be subscribed
    }

    {
        // t.Run("data")
        let sm = new_test_subscription_manager_with_params(TestSubscriptionParams {
            reconcile_interval: Some(reconcile_interval),
            ..Default::default()
        });
        let resolver = new_test_data_track_resolver(true, true, "pub", "pubID");
        sm.set_data_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });

        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Mutex::new(released);
        let hold_once = std::sync::Once::new();
        resolver.data_track.add_subscriber_calls({
            // the fake keeps its stubs, and a stub that held the fake would keep it alive
            let data_track = Arc::downgrade(&resolver.data_track);
            move |_| {
                hold_once.call_once(|| {
                    let _ = released.lock().recv();
                });
                let ddt = Arc::new(FakeDataDownTrack::default());
                ddt.publish_data_track_returns(
                    data_track.upgrade().map(|dt| dt as Arc<dyn DataTrack>),
                );
                Ok(Some(ddt as Arc<dyn DataDownTrack>))
            }
        });

        let num_tracks = sm.reconcile_data_track_ch.max_capacity() + 10;
        for i in 0..num_tracks {
            sm.subscribe_to_data_track(&livekit::TrackId::from(format!("DTR_{i}")));
        }
        drop(release);

        eventually_async(
            || {
                let m = sm.lock.read();
                for s in m.data_track_subscriptions.values() {
                    if s.needs_subscribe() {
                        return false;
                    }
                }
                m.data_track_subscriptions.len() == num_tracks
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // every data track should be subscribed
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscription_limits() {
    let sm = new_test_subscription_manager_with_params(TestSubscriptionParams {
        subscription_limit_audio: 1,
        subscription_limit_video: 1,
        ..Default::default()
    });
    let resolver = new_test_resolver(true, true, "pub", "pubID");
    sm.set_track_resolver({
        let resolver = resolver.clone();
        move |sub, track_id| resolver.resolve(sub, track_id)
    });
    let sub_count = Arc::new(atomic::Int32::default());
    let failed = Arc::new(atomic::Bool::default());
    sm.set_on_track_subscribed({
        let sub_count = sub_count.clone();
        move |_sub_track| {
            sub_count.add(1);
        }
    });
    sm.set_on_subscription_error({
        let failed = failed.clone();
        move |_track_id, _fatal, _err| {
            failed.store(true);
        }
    });
    let num_participant_subscribed = Arc::new(atomic::Int32::default());
    let num_participant_unsubscribed = Arc::new(atomic::Int32::default());
    sm.on_subscribe_status_changed(Box::new({
        let num_participant_subscribed = num_participant_subscribed.clone();
        let num_participant_unsubscribed = num_participant_unsubscribed.clone();
        move |_pub_id, subscribed| {
            if subscribed {
                num_participant_subscribed.add(1);
            } else {
                num_participant_unsubscribed.add(1);
            }
        }
    }));

    sm.subscribe_to_track(&"track".into(), false);
    let s = sm.subscription("track");
    assert!(s.is_desired());
    eventually_async(
        || sub_count.load() == 1,
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // track was not subscribed

    assert!(s.get_subscribed_track().is_some());
    assert_eq!(1, sm.get_subscribed_tracks().len());

    eventually_async(
        || sm.get_subscribed_participants().len() == 1,
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // GetSubscribedParticipants should have returned one item
    assert_eq!("pubID", sm.get_subscribed_participants()[0].as_str());

    // ensure telemetry events are sent
    let tl = sm.telemetry_listener();
    assert_eq!(1, tl.on_track_subscribe_requested_call_count());

    // ensure bound
    set_test_subscribed_track_bound(s.get_subscribed_track().unwrap());
    eventually_async(|| !s.needs_bind(), SUB_SETTLE_TIMEOUT, SUB_CHECK_INTERVAL).await; // track was not bound

    // telemetry event should have been sent
    assert_eq!(1, tl.on_track_subscribed_call_count());

    // reach subscription limit, subscribe pending
    sm.subscribe_to_track(&"track2".into(), false);
    let s2 = sm.subscription("track2");
    time::sleep(SUBSCRIPTION_TIMEOUT * 2).await;
    assert!(s2.needs_subscribe());
    assert_eq!(2, tl.on_track_subscribe_requested_call_count());
    assert_eq!(1, tl.on_track_subscribe_failed_call_count());
    assert_eq!(1, sm.get_subscribed_tracks().len());

    // unsubscribe track1, then track2 should be subscribed
    sm.unsubscribe_from_track(&"track".into());
    assert!(!s.is_desired());
    assert!(s.needs_unsubscribe());
    // wait for unsubscribe to take effect
    time::sleep(RECONCILE_INTERVAL).await;
    set_test_subscribed_track_closed(s.get_subscribed_track().unwrap(), false);
    assert!(s.get_subscribed_track().is_none());

    time::sleep(RECONCILE_INTERVAL).await;
    assert!(s2.is_desired());
    assert!(!s2.needs_subscribe());
    assert_eq!(2, sub_count.load());
    assert!(s2.get_subscribed_track().is_some());
    // the subscribe after the limit wait is a new attempt
    assert_eq!(3, tl.on_track_subscribe_requested_call_count());
    assert_eq!(1, sm.get_subscribed_tracks().len());

    // ensure bound
    set_test_subscribed_track_bound(s2.get_subscribed_track().unwrap());
    eventually_async(|| !s2.needs_bind(), SUB_SETTLE_TIMEOUT, SUB_CHECK_INTERVAL).await; // track was not bound

    // subscribe to track1 again, which should pending
    sm.subscribe_to_track(&"track".into(), false);
    let s = sm.subscription("track");
    assert!(s.is_desired());
    time::sleep(SUBSCRIPTION_TIMEOUT * 2).await;
    assert!(s.needs_subscribe());
    assert_eq!(4, tl.on_track_subscribe_requested_call_count());
    assert_eq!(2, tl.on_track_subscribe_failed_call_count());
    assert_eq!(1, sm.get_subscribed_tracks().len());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fail_track_bind() {
    let unsupported_codec = || Error::Webrtc(crate::webrtc::Error::UnsupportedCodec);

    let sm = new_test_subscription_manager();
    let resolver = new_test_resolver(true, true, "pub", "pubID");
    sm.set_track_resolver({
        let resolver = resolver.clone();
        move |sub, track_id| resolver.resolve(sub, track_id)
    });
    let sub_err: Arc<Mutex<Option<Error>>> = Arc::new(Mutex::new(None));
    sm.set_on_subscription_error({
        let sub_err = sub_err.clone();
        move |_track_id, _fatal, err| {
            *sub_err.lock() = Some(err.clone());
        }
    });

    sm.subscribe_to_track(&"track".into(), false);
    let s = sm.subscription("track");
    eventually_async(
        || s.get_subscribed_track().is_some(),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // track was not subscribed

    sm.fail_track_bind(&"track".into(), unsupported_codec());

    let tl = sm.telemetry_listener();
    assert_eq!(1, tl.on_track_subscribe_failed_call_count());
    let (_, track_id, err, is_user_error) = tl.on_track_subscribe_failed_args_for_call(0);
    assert_eq!(livekit::TrackId::from("track"), track_id);
    assert_eq!(unsupported_codec(), err);
    assert!(is_user_error);
    assert_eq!(Some(unsupported_codec()), *sub_err.lock());
    assert!(!s.is_desired());

    // an unknown track is ignored
    sm.fail_track_bind(&"unknown".into(), unsupported_codec());
    assert_eq!(1, tl.on_track_subscribe_failed_call_count());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_failure_after_resubscribe() {
    let sm = new_test_subscription_manager();
    sm.participant.active_at_returns(time::now());
    let resolver = new_test_resolver(true, true, "pub", "pubID");
    sm.set_track_resolver({
        let resolver = resolver.clone();
        move |sub, track_id| resolver.resolve(sub, track_id)
    });

    sm.subscribe_to_track(&"track".into(), false);
    let s = sm.subscription("track");
    eventually_async(
        || s.get_subscribed_track().is_some(),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // track was not subscribed
    set_test_subscribed_track_bound(s.get_subscribed_track().unwrap());
    eventually_async(|| !s.needs_bind(), SUB_SETTLE_TIMEOUT, SUB_CHECK_INTERVAL).await; // track was not bound

    // the subscription works for longer than the timeout, then its track closes
    time::sleep(SUBSCRIPTION_TIMEOUT * 2).await;
    let first = s.get_subscribed_track().unwrap();
    set_test_subscribed_track_closed(first.clone(), false);
    eventually_async(
        || {
            s.get_subscribed_track()
                .is_some_and(|st| !Arc::ptr_eq(&st, &first))
        },
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // track was not subscribed again

    // the new attempt is counted and gets its own timeout
    let tl = sm.telemetry_listener();
    assert_eq!(2, tl.on_track_subscribe_requested_call_count());
    time::sleep(SUBSCRIPTION_TIMEOUT / 2).await;
    assert_eq!(0, tl.on_track_subscribe_failed_call_count());

    // the new track never binds, so the second attempt fails
    eventually_async(
        || tl.on_track_subscribe_failed_call_count() == 1,
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // failure of the second attempt was not recorded
    let (_, track_id, err, is_user_error) = tl.on_track_subscribe_failed_args_for_call(0);
    assert_eq!(livekit::TrackId::from("track"), track_id);
    assert_eq!(Error::TrackNotBound, err);
    assert!(!is_user_error);
}

// `livekit_pubsub_outcome_ms`, which the original reads with `promSum` for the case of a
// bind during the subscribe, is shared by every test of the crate, which run at the same
// time: its count is compared with "at least", as in participant_internal_test.rs. So that
// the check can still fail, the test waits for the success of the new attempt to reach
// telemetry, which happens after the metric, and checks that the request of the new attempt
// was counted by then: that is what makes the metric count the success.
#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_after_user_error_starts_new_attempt() {
    // `promSum(t, "livekit_pubsub_outcome_ms", successLabels)`
    let success_samples = || -> u64 {
        prometheus::PROM_PUB_SUB_OUTCOME
            .children()
            .iter()
            .filter(|(labels, _)| labels[0] == "subscribe" && labels[2] == "success")
            .map(|(_, h)| h.snapshot().count)
            .sum()
    };

    for bind_during_subscribe in [false, true] {
        let name = format!("bindDuringSubscribe={bind_during_subscribe}");
        let sm = new_test_subscription_manager_with_params(TestSubscriptionParams {
            subscription_limit_audio: 1,
            subscription_limit_video: 1,
            ..Default::default()
        });
        let p = sm.participant.clone();
        p.active_at_returns(time::now());
        let resolver = new_test_resolver(true, true, "pub", "pubID");
        sm.set_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });
        let tl = sm.telemetry_listener();

        sm.subscribe_to_track(&"track".into(), false);
        let s = sm.subscription("track");
        eventually_async(
            || s.get_subscribed_track().is_some(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // track was not subscribed
        eventually_async(
            || {
                set_test_subscribed_track_bound(s.get_subscribed_track().unwrap());
                !s.needs_bind()
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // track was not bound

        // the second track waits on the limit and records a user error
        sm.subscribe_to_track(&"track2".into(), false);
        let s2 = sm.subscription("track2");
        eventually_async(
            || tl.on_track_subscribe_failed_call_count() == 1,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // limit failure was not recorded
        let (_, _, err, is_user_error) = tl.on_track_subscribe_failed_args_for_call(0);
        assert_eq!(Error::SubscriptionLimitExceeded, err, "{name}");
        assert!(is_user_error, "{name}");
        assert_eq!(2, tl.on_track_subscribe_requested_call_count(), "{name}");

        if bind_during_subscribe {
            // the permission check runs after the track is set and before subscribe returns
            let bound = Arc::new(atomic::Bool::default());
            // the stub holds the subscription weakly: the fake keeps its stubs
            let s2 = Arc::downgrade(&s2);
            p.can_subscribe_calls(move || {
                if let Some(st) = s2.upgrade().and_then(|s2| s2.get_subscribed_track())
                    && !bound.swap(true)
                {
                    set_test_subscribed_track_bound(st);
                }
                true
            });
        }
        let successes = success_samples();
        let subscribed = tl.on_track_subscribed_call_count();
        // the count of requests when a success reaches telemetry; the stub holds the
        // listener weakly, as the fake keeps its stubs
        let requested_at_success = Arc::new(Mutex::new(Vec::new()));
        {
            let tl_weak = Arc::downgrade(&tl);
            let requested_at_success = requested_at_success.clone();
            tl.on_track_subscribed_calls(move |_, _, _, _| {
                if let Some(tl) = tl_weak.upgrade() {
                    requested_at_success
                        .lock()
                        .push(tl.on_track_subscribe_requested_call_count());
                }
            });
        }

        // a slot opens: the subscribe that follows is a new attempt
        sm.unsubscribe_from_track(&"track".into());
        time::sleep(RECONCILE_INTERVAL).await;
        set_test_subscribed_track_closed(s.get_subscribed_track().unwrap(), false);
        if bind_during_subscribe {
            // the new attempt records its success, after it counts the request
            eventually_async(
                || tl.on_track_subscribed_call_count() == subscribed + 1,
                SUB_SETTLE_TIMEOUT,
                SUB_CHECK_INTERVAL,
            )
            .await; // success of the new attempt was not recorded
            assert!(success_samples() > successes, "{name}");
            assert_eq!(Some(&3), requested_at_success.lock().last(), "{name}");
            assert_eq!(3, tl.on_track_subscribe_requested_call_count(), "{name}");
            assert_eq!(1, tl.on_track_subscribe_failed_call_count(), "{name}");
            continue;
        }
        eventually_async(
            || tl.on_track_subscribe_requested_call_count() == 3,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // new attempt was not counted

        // the new attempt never binds, so it records its own failure
        eventually_async(
            || tl.on_track_subscribe_failed_call_count() == 2,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // bind failure of the new attempt was not recorded
        let (_, _, err, is_user_error) = tl.on_track_subscribe_failed_args_for_call(1);
        assert_eq!(Error::TrackNotBound, err, "{name}");
        assert!(!is_user_error, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_data_track() {
    {
        let name = "no track permission";
        let sm = new_test_subscription_manager();
        let resolver = new_test_data_track_resolver(false, true, "pub", "pubID");
        sm.set_data_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });

        sm.subscribe_to_data_track(&"track".into());
        let s = sm.data_track_subscription("track");
        eventually_async(
            || !s.get_has_permission(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should not have permission to subscribe

        time::sleep(SUBSCRIPTION_TIMEOUT).await;

        // isDesired remains unchanged, no subscriber added to the data track
        assert!(s.is_desired(), "{name}");
        assert!(s.needs_subscribe(), "{name}");
        assert_eq!(0, resolver.data_track.add_subscriber_call_count(), "{name}");

        // subscriber should have been notified that permission was denied
        let p = &sm.participant;
        assert_eq!(
            1,
            p.send_subscription_permission_update_call_count(),
            "{name}"
        );
        let (_, _, allowed) = p.send_subscription_permission_update_args_for_call(0);
        assert!(!allowed, "{name}");

        // give permissions now
        resolver.set_has_permission(true);

        eventually_async(
            || !s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should be subscribed
        assert!(s.get_data_down_track().is_some(), "{name}");
        assert_eq!(1, resolver.data_track.add_subscriber_call_count(), "{name}");
    }

    {
        let name = "permission revoked while subscribed";
        let sm = new_test_subscription_manager();
        let resolver = new_test_data_track_resolver(true, true, "pub", "pubID");
        sm.set_data_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });

        sm.subscribe_to_data_track(&"track".into());
        let s = sm.data_track_subscription("track");
        eventually_async(
            || !s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should be subscribed

        // revoke permission and close the down track like the publisher would
        // (DataTrack.RevokeDisallowedSubscribers -> RemoveSubscriber -> DataDownTrack.Close)
        resolver.set_has_permission(false);
        let ddt = s.get_data_down_track();
        assert!(ddt.is_some(), "{name}");
        set_test_data_down_track_closed(ddt.unwrap());

        // subscription stays desired but is denied on resubscribe attempts
        assert!(s.get_data_down_track().is_none(), "{name}");
        assert!(s.is_desired(), "{name}");
        eventually_async(
            || !s.get_has_permission(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should not have permission to resubscribe
        assert!(s.needs_subscribe(), "{name}");
        assert_eq!(1, resolver.data_track.add_subscriber_call_count(), "{name}");

        // give permission back, should resubscribe
        resolver.set_has_permission(true);

        eventually_async(
            || !s.needs_subscribe() && s.get_data_down_track().is_some(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should be resubscribed
        assert_eq!(2, resolver.data_track.add_subscriber_call_count(), "{name}");
    }

    {
        let name = "subscribe again during unsubscribe";
        let sm = new_test_subscription_manager();
        let resolver = new_test_data_track_resolver(true, true, "pub", "pubID");
        sm.set_data_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });

        sm.subscribe_to_data_track(&"track".into());
        let s = sm.data_track_subscription("track");
        eventually_async(
            || !s.needs_subscribe(),
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should be subscribed

        // the client subscribes again while the removal runs,
        // then the down track closes, as DataTrack.RemoveSubscriber does
        let ddt = fakes::downcast::<FakeDataDownTrack>(s.get_data_down_track().unwrap());
        resolver.data_track.remove_subscriber_calls({
            let sm = sm.sm.clone();
            move |_| {
                sm.subscribe_to_data_track(&"track".into());
                data_down_track_on_close_args_for_call(&ddt, 0).unwrap()();
            }
        });
        sm.unsubscribe_from_data_track(&"track".into());

        eventually_async(
            || {
                resolver.data_track.add_subscriber_call_count() == 2
                    && s.get_data_down_track().is_some()
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // should be subscribed again
        assert!(
            Arc::ptr_eq(&s, &sm.data_track_subscription("track")),
            "{name}"
        );
    }

    {
        // t.Run("unsubscribe before data track resolves")
        let sm = new_test_subscription_manager();
        // no track available, subscribe attempts fail with ErrTrackNotFound
        let resolver = new_test_data_track_resolver(true, false, "pub", "pubID");
        sm.set_data_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });

        sm.subscribe_to_data_track(&"track".into());
        // (the original asserts here that the subscription is there; this one panics if not)
        let s = sm.data_track_subscription("track");

        // let the worker attempt (and fail) the subscribe
        eventually_async(
            || s.get_num_attempts() > 0,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // no subscribe attempt was made

        sm.unsubscribe_from_data_track(&"track".into());
        eventually_async(
            || {
                let m = sm.lock.read();
                !m.data_track_subscriptions
                    .contains_key(&livekit::TrackId::from("track"))
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // data track subscription was not cleaned up
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_pacer_takes_video_tokens_only() {
    struct Tc {
        name: &'static str,
        kind: livekit::TrackType,
        is_sync: bool,
        setup_fails: bool,
        token_is_used: bool,
    }
    for tc in [
        Tc {
            name: "video",
            kind: livekit::TrackType::Video,
            is_sync: false,
            setup_fails: false,
            token_is_used: true,
        },
        Tc {
            name: "audio",
            kind: livekit::TrackType::Audio,
            is_sync: false,
            setup_fails: false,
            token_is_used: false,
        },
        Tc {
            name: "video one-shot",
            kind: livekit::TrackType::Video,
            is_sync: true,
            setup_fails: false,
            token_is_used: false,
        },
        // a failed setup spends its token, like a real pacer that gates before setup
        Tc {
            name: "video setup fails",
            kind: livekit::TrackType::Video,
            is_sync: false,
            setup_fails: true,
            token_is_used: true,
        },
    ] {
        // a rate this low holds one token and takes 1000 s to refill it, so after one
        // take the next subscribe waits however slow the test runs
        let pacer = SubscribePacer::new(&[0.001]).unwrap();
        let sm = new_test_subscription_manager_with_params(TestSubscriptionParams {
            subscribe_pacer: Some(pacer.clone()),
            ..Default::default()
        });
        let attempted = Arc::new(atomic::Bool::default());
        let resolver = new_test_resolver(true, true, "pub", "pubID");
        sm.set_track_resolver({
            let attempted = attempted.clone();
            let (kind, setup_fails) = (tc.kind, tc.setup_fails);
            move |sub, track_id| {
                let res = resolver.resolve(sub, track_id);
                let mt = fakes::downcast::<FakeMediaTrack>(res.track.clone().unwrap());
                mt.kind_returns(kind);
                if setup_fails {
                    let attempted = attempted.clone();
                    mt.add_subscriber_calls(move |_| {
                        attempted.store(true);
                        Err(Error::NoReceiver)
                    });
                }
                res
            }
        });
        sm.set_on_track_subscribed({
            let attempted = attempted.clone();
            move |_sub_track| {
                attempted.store(true);
            }
        });

        sm.subscribe_to_track(&"track".into(), tc.is_sync);
        eventually_async(|| attempted.load(), SUB_SETTLE_TIMEOUT, SUB_CHECK_INTERVAL).await; // subscribe was not attempted

        assert_eq!(
            tc.token_is_used,
            pacer.delays(time::now())["0.001"] > Duration::ZERO,
            "{}",
            tc.name
        );
    }
}

// A canSubscribe revoke that lands while a subscribe is in flight cannot see the subscription
// yet. The participant here allows the subscribe at its start and is revoked by the time the
// subscription is recorded, so the subscribe must undo itself.
#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_revoked_in_flight() {
    let revoke_after_first_check = |sm: &TestSubscriptionManager| {
        let p = &sm.participant;
        p.can_subscribe_returns_on_call(0, true);
        p.can_subscribe_returns(false);
    };

    {
        let name = "media";
        let sm = new_test_subscription_manager();
        revoke_after_first_check(&sm);

        let resolver = new_test_resolver(true, true, "pub", "pubID");
        let tracks: Arc<Mutex<Vec<Arc<FakeMediaTrack>>>> = Arc::default();
        sm.set_track_resolver({
            let tracks = tracks.clone();
            move |sub, track_id| {
                let res = resolver.resolve(sub, track_id);
                tracks.lock().push(fakes::downcast::<FakeMediaTrack>(
                    res.track.clone().unwrap(),
                ));
                res
            }
        });
        let subscribed = Arc::new(atomic::Bool::default());
        sm.set_on_track_subscribed({
            let subscribed = subscribed.clone();
            move |_sub_track| {
                subscribed.store(true);
            }
        });

        sm.subscribe_to_track(&"track".into(), false);
        eventually_async(
            || {
                let tracks = tracks.lock();
                !tracks.is_empty() && tracks[0].remove_subscriber_call_count() == 1
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the subscriber should be removed

        let (sub_id, is_expected_to_resume) = tracks.lock()[0].remove_subscriber_args_for_call(0);
        assert_eq!(sm.participant.id(), sub_id, "{name}");
        assert!(!is_expected_to_resume, "{name}");
        assert!(sm.get_subscribed_participants().is_empty(), "{name}");
        assert!(!subscribed.load(), "{name}");
    }

    {
        let name = "data";
        let sm = new_test_subscription_manager();
        revoke_after_first_check(&sm);

        let resolver = new_test_data_track_resolver(true, true, "pub", "pubID");
        sm.set_data_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });

        sm.subscribe_to_data_track(&"track".into());
        eventually_async(
            || resolver.data_track.remove_subscriber_call_count() == 1,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the subscriber should be removed

        assert_eq!(
            sm.participant.id(),
            resolver.data_track.remove_subscriber_args_for_call(0),
            "{name}"
        );
        assert!(sm.get_subscribed_participants().is_empty(), "{name}");
    }

    // the publisher revoking this track's permission has the same blind spot
    {
        let name = "media track permission";
        let sm = new_test_subscription_manager();

        let resolver = new_test_resolver(true, true, "pub", "pubID");
        let track: Arc<Mutex<Option<Arc<FakeMediaTrack>>>> = Arc::default();
        sm.set_track_resolver({
            let resolver = resolver.clone();
            let track = track.clone();
            move |sub, track_id| {
                let mut res = resolver.resolve(sub, track_id);
                let mut track = track.lock();
                if track.is_none() {
                    // revoked once the subscribe is past its permission check
                    let t = fakes::downcast::<FakeMediaTrack>(res.track.clone().unwrap());
                    t.id_returns(track_id.clone());
                    // `addSubscriber := track.AddSubscriberStub`: a fake has no getter for its
                    // stub, so what the test resolver's stub does is written out again here
                    let add_subscriber = {
                        let st = new_fake_subscribed_track();
                        st.id_returns(track_id.clone());
                        st.publisher_id_returns(resolver.pub_id.clone());
                        st.publisher_identity_returns(resolver.pub_identity.clone());
                        st.media_track_returns(Some(t.clone()));
                        move |sub: Arc<dyn LocalParticipant>| {
                            st.subscriber_returns(sub);
                            Ok(Some(st.clone() as Arc<dyn SubscribedTrack>))
                        }
                    };
                    t.add_subscriber_calls({
                        let resolver = resolver.clone();
                        move |sub| {
                            resolver.lock.lock().has_permission = false;
                            add_subscriber(sub)
                        }
                    });
                    *track = Some(t);
                }
                // the room resolves the same published track every time
                res.track = track.clone().map(|t| t as Arc<dyn MediaTrack>);
                res
            }
        });
        let subscribed = Arc::new(atomic::Bool::default());
        sm.set_on_track_subscribed({
            let subscribed = subscribed.clone();
            move |_sub_track| {
                subscribed.store(true);
            }
        });

        sm.subscribe_to_track(&"track".into(), false);
        eventually_async(
            || {
                let track = track.lock();
                track
                    .as_ref()
                    .is_some_and(|t| t.remove_subscriber_call_count() == 1)
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the subscriber should be removed
        let track = track.lock().clone().unwrap();

        let (sub_id, is_expected_to_resume) = track.remove_subscriber_args_for_call(0);
        assert_eq!(sm.participant.id(), sub_id, "{name}");
        assert!(!is_expected_to_resume, "{name}");
        assert!(sm.get_subscribed_participants().is_empty(), "{name}");
        assert!(!subscribed.load(), "{name}");

        // the real RemoveSubscriber closes the subscribed track; the reconcile that follows
        // records the denial, tells the client and keeps waiting without adding it again
        let s = sm.subscription("track");
        // the close callback is installed when addSubscriber returns
        eventually_async(
            || {
                s.get_subscribed_track()
                    .map(|st| fakes::downcast::<FakeSubscribedTrack>(st))
                    .is_some_and(|st| st.on_close_call_count() == 1)
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the close callback should be installed
        set_test_subscribed_track_closed(s.get_subscribed_track().unwrap(), false);
        // granted by the first subscribe, denied by this one
        let p = &sm.participant;
        eventually_async(
            || p.send_subscription_permission_update_call_count() == 2,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the client should be told about the denial
        let (_, _, allowed) = p.send_subscription_permission_update_args_for_call(1);
        assert!(!allowed, "{name}");
        assert!(!s.get_has_permission(), "{name}");
        assert!(s.is_desired(), "{name}");
        assert!(s.needs_subscribe(), "{name}");
        assert_eq!(1, track.add_subscriber_call_count(), "{name}");
    }

    // the publisher revoking the data track's permission only removes subscribers already
    // recorded on the track, the same blind spot as a canSubscribe revoke
    {
        let name = "data track permission";
        let sm = new_test_subscription_manager();

        let resolver = new_test_data_track_resolver(true, true, "pub", "pubID");
        sm.set_data_track_resolver({
            let resolver = resolver.clone();
            move |sub, track_id| resolver.resolve(sub, track_id)
        });
        // `addSubscriber := resolver.dataTrack.AddSubscriberStub`: a fake has no getter for its
        // stub, so what the test resolver's stub does is written out again here; it keeps the
        // data down track it makes (weakly: the data track keeps the stub, and the data down
        // track holds the data track), which the original gets back from the result
        let ddt: Arc<Mutex<Weak<FakeDataDownTrack>>> = Arc::default();
        resolver.data_track.add_subscriber_calls({
            // the fake keeps its stubs, and a stub that held the resolver would keep it alive
            let resolver = Arc::downgrade(&resolver);
            let ddt = ddt.clone();
            move |_sub| {
                let resolver = resolver.upgrade().unwrap();
                // revoked once the subscribe is past its permission check
                resolver.set_has_permission(false);
                let dt = new_fake_data_down_track();
                dt.publish_data_track_returns(Some(
                    resolver.data_track.clone() as Arc<dyn DataTrack>
                ));
                *ddt.lock() = Arc::downgrade(&dt);
                Ok(Some(dt as Arc<dyn DataDownTrack>))
            }
        });

        sm.subscribe_to_data_track(&"track".into());
        eventually_async(
            || resolver.data_track.remove_subscriber_call_count() == 1,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the subscriber should be removed

        assert_eq!(
            sm.participant.id(),
            resolver.data_track.remove_subscriber_args_for_call(0),
            "{name}"
        );
        assert!(sm.get_subscribed_participants().is_empty(), "{name}");

        // OnClose is installed after RemoveSubscriber returns
        eventually_async(
            || {
                ddt.lock()
                    .upgrade()
                    .is_some_and(|ddt| ddt.on_close_call_count() == 1)
            },
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the close callback should be installed

        // the real RemoveSubscriber closes the data down track; the reconcile that follows
        // records the denial, tells the client and keeps waiting without adding it again
        let on_close = data_down_track_on_close_args_for_call(&ddt.lock().upgrade().unwrap(), 0);
        on_close.unwrap()();
        // granted by the first subscribe, denied by this one
        let p = &sm.participant;
        eventually_async(
            || p.send_subscription_permission_update_call_count() == 2,
            SUB_SETTLE_TIMEOUT,
            SUB_CHECK_INTERVAL,
        )
        .await; // the client should be told about the denial
        let (_, _, allowed) = p.send_subscription_permission_update_args_for_call(1);
        assert!(!allowed, "{name}");

        let s = sm.data_track_subscription("track");
        assert!(!s.get_has_permission(), "{name}");
        assert!(s.is_desired(), "{name}");
        assert!(s.needs_subscribe(), "{name}");
        assert_eq!(1, resolver.data_track.add_subscriber_call_count(), "{name}");
    }
}

#[derive(Default)]
struct TestSubscriptionParams {
    subscription_limit_audio: i32,
    subscription_limit_video: i32,

    // not in the original, which sets them after the manager is made: on its params and
    // for the package
    subscribe_pacer: Option<Arc<SubscribePacer>>,
    reconcile_interval: Option<Duration>,
    // `sm.params.Participant = p`
    participant: Option<Arc<FakeLocalParticipant>>,
    // what `newManualSubscriptionManager` does to the manager after it is made: no worker
    manual: bool,
}

type TrackResolverFn =
    Arc<dyn Fn(Arc<dyn LocalParticipant>, &livekit::TrackId) -> MediaResolverResult + Send + Sync>;
type DataTrackResolverFn =
    Arc<dyn Fn(Arc<dyn LocalParticipant>, &livekit::TrackId) -> DataResolverResult + Send + Sync>;
type OnTrackFn = Arc<dyn Fn(Arc<dyn SubscribedTrack>) + Send + Sync>;
type OnSubscriptionErrorFn = Arc<dyn Fn(&livekit::TrackId, bool, &Error) + Send + Sync>;

// The fields of `sm.params` that the tests replace after the manager is made: the params of
// a test manager pass each call on to what is here.
struct TestParams {
    track_resolver: Mutex<TrackResolverFn>,
    on_track_subscribed: Mutex<OnTrackFn>,
    on_track_unsubscribed: Mutex<OnTrackFn>,
    on_subscription_error: Mutex<OnSubscriptionErrorFn>,
    data_track_resolver: Mutex<DataTrackResolverFn>,
}

// The manager of a test, with what the original's tests reach through `sm.params`.
struct TestSubscriptionManager {
    sm: Arc<SubscriptionManager>,
    // sm.params.Participant.(*typesfakes.FakeLocalParticipant)
    participant: Arc<FakeLocalParticipant>,
    test_params: Arc<TestParams>,
    // `sm.reconcileCh` and `sm.reconcileDataTrackCh` of a manager without a worker, which a
    // test reads
    manual_reconcile_ch: Option<Mutex<mpsc::Receiver<livekit::TrackId>>>,
    manual_reconcile_data_track_ch: Option<Mutex<mpsc::Receiver<livekit::TrackId>>>,
}

impl Deref for TestSubscriptionManager {
    type Target = SubscriptionManager;

    fn deref(&self) -> &SubscriptionManager {
        &self.sm
    }
}

// defer sm.Close(false)
impl Drop for TestSubscriptionManager {
    fn drop(&mut self) {
        self.sm.close(false);
    }
}

impl TestSubscriptionManager {
    // sm.params.TrackResolver = f
    fn set_track_resolver(
        &self,
        f: impl Fn(Arc<dyn LocalParticipant>, &livekit::TrackId) -> MediaResolverResult
        + Send
        + Sync
        + 'static,
    ) {
        *self.test_params.track_resolver.lock() = Arc::new(f);
    }

    // sm.params.OnTrackSubscribed = f
    fn set_on_track_subscribed(
        &self,
        f: impl Fn(Arc<dyn SubscribedTrack>) + Send + Sync + 'static,
    ) {
        *self.test_params.on_track_subscribed.lock() = Arc::new(f);
    }

    // sm.params.OnTrackUnsubscribed = f
    fn set_on_track_unsubscribed(
        &self,
        f: impl Fn(Arc<dyn SubscribedTrack>) + Send + Sync + 'static,
    ) {
        *self.test_params.on_track_unsubscribed.lock() = Arc::new(f);
    }

    // sm.params.OnSubscriptionError = f
    fn set_on_subscription_error(
        &self,
        f: impl Fn(&livekit::TrackId, bool, &Error) + Send + Sync + 'static,
    ) {
        *self.test_params.on_subscription_error.lock() = Arc::new(f);
    }

    // sm.params.DataTrackResolver = f
    fn set_data_track_resolver(
        &self,
        f: impl Fn(Arc<dyn LocalParticipant>, &livekit::TrackId) -> DataResolverResult
        + Send
        + Sync
        + 'static,
    ) {
        *self.test_params.data_track_resolver.lock() = Arc::new(f);
    }

    // sm.params.Participant.GetTelemetryListener().(*typesfakes.FakeParticipantTelemetryListener)
    fn telemetry_listener(&self) -> Arc<FakeParticipantTelemetryListener> {
        fakes::downcast::<FakeParticipantTelemetryListener>(
            self.participant.get_telemetry_listener(),
        )
    }

    // sm.subscriptions[trackID]
    fn subscription(&self, track_id: &str) -> Arc<MediaTrackSubscription> {
        self.sm
            .lock
            .read()
            .subscriptions
            .get(&livekit::TrackId::from(track_id))
            .cloned()
            .unwrap_or_else(|| panic!("no subscription for {track_id}"))
    }

    // sm.dataTrackSubscriptions[trackID]
    fn data_track_subscription(&self, track_id: &str) -> Arc<DataTrackSubscription> {
        self.sm
            .lock
            .read()
            .data_track_subscriptions
            .get(&livekit::TrackId::from(track_id))
            .cloned()
            .unwrap_or_else(|| panic!("no data track subscription for {track_id}"))
    }
}

fn new_test_subscription_manager() -> TestSubscriptionManager {
    new_test_subscription_manager_with_params(TestSubscriptionParams::default())
}

fn new_test_subscription_manager_with_params(
    params: TestSubscriptionParams,
) -> TestSubscriptionManager {
    let p = params.participant.unwrap_or_else(|| {
        let p = Arc::new(FakeLocalParticipant::default());
        p.can_subscribe_returns(true);
        p.id_returns("subID".into());
        p.identity_returns("sub".into());
        p.kind_returns(livekit::participant_info::Kind::Standard);

        let tl = Arc::new(FakeParticipantTelemetryListener::default());
        p.get_telemetry_listener_returns(tl);
        p
    });

    let test_params = Arc::new(TestParams {
        track_resolver: Mutex::new(Arc::new(
            |_sub: Arc<dyn LocalParticipant>, _track_id: &livekit::TrackId| {
                MediaResolverResult::default()
            },
        )),
        on_track_subscribed: Mutex::new(Arc::new(|_sub_track: Arc<dyn SubscribedTrack>| {})),
        on_track_unsubscribed: Mutex::new(Arc::new(|_sub_track: Arc<dyn SubscribedTrack>| {})),
        on_subscription_error: Mutex::new(Arc::new(
            |_track_id: &livekit::TrackId, _fatal: bool, _err: &Error| {},
        )),
        // nil in the original
        data_track_resolver: Mutex::new(Arc::new(
            |_sub: Arc<dyn LocalParticipant>, _track_id: &livekit::TrackId| {
                DataResolverResult::default()
            },
        )),
    });

    let participant: Arc<dyn LocalParticipant> = p.clone();
    let sm_params = SubscriptionManagerParams {
        participant: Arc::downgrade(&participant),
        logger: logger::get_logger(),
        on_track_subscribed: Box::new({
            let test_params = test_params.clone();
            move |sub_track| {
                let f = test_params.on_track_subscribed.lock().clone();
                f(sub_track)
            }
        }),
        on_track_unsubscribed: Box::new({
            let test_params = test_params.clone();
            move |sub_track| {
                let f = test_params.on_track_unsubscribed.lock().clone();
                f(sub_track)
            }
        }),
        on_subscription_error: Box::new({
            let test_params = test_params.clone();
            move |track_id, fatal, err| {
                let f = test_params.on_subscription_error.lock().clone();
                f(track_id, fatal, err)
            }
        }),
        track_resolver: Box::new({
            let test_params = test_params.clone();
            move |sub, track_id| {
                let f = test_params.track_resolver.lock().clone();
                f(sub, track_id)
            }
        }),
        subscription_limit_audio: params.subscription_limit_audio,
        subscription_limit_video: params.subscription_limit_video,
        subscribe_pacer: params.subscribe_pacer,
        data_track_resolver: Box::new({
            let test_params = test_params.clone();
            move |sub, track_id| {
                let f = test_params.data_track_resolver.lock().clone();
                f(sub, track_id)
            }
        }),
        use_one_shot_signalling_mode: false,
    };
    let (sm, reconcile_ch, reconcile_data_track_ch) = if params.manual {
        let (sm, reconcile_ch, reconcile_data_track_ch) =
            SubscriptionManager::new_without_worker(sm_params);
        // `<-sm.doneCh` of the stopped worker
        drop(CloseDoneCh(sm.done_ch.clone()));
        (
            sm,
            Some(Mutex::new(reconcile_ch)),
            Some(Mutex::new(reconcile_data_track_ch)),
        )
    } else {
        let sm = SubscriptionManager::new_with_reconcile_interval(
            sm_params,
            params.reconcile_interval.unwrap_or(RECONCILE_INTERVAL),
        );
        (sm, None, None)
    };

    TestSubscriptionManager {
        sm,
        participant: p,
        test_params,
        manual_reconcile_ch: reconcile_ch,
        manual_reconcile_data_track_ch: reconcile_data_track_ch,
    }
}

struct TestResolver {
    lock: Mutex<TestResolverInner>,
    pub_identity: livekit::ParticipantIdentity,
    pub_id: livekit::ParticipantId,
}

struct TestResolverInner {
    has_permission: bool,
    has_track: bool,

    paused: bool,
    // the subscribed track is already bound, so AddOnBind runs the callback at once
    bound: bool,
}

fn new_test_resolver(
    has_permission: bool,
    has_track: bool,
    pub_identity: &str,
    pub_id: &str,
) -> Arc<TestResolver> {
    Arc::new(TestResolver {
        lock: Mutex::new(TestResolverInner {
            has_permission,
            has_track,
            paused: false,
            bound: false,
        }),
        pub_identity: pub_identity.into(),
        pub_id: pub_id.into(),
    })
}

impl TestResolver {
    fn set_has_permission(&self, has_permission: bool) {
        let mut t = self.lock.lock();
        t.has_permission = has_permission;
    }

    fn set_pause(&self, paused: bool) {
        let mut t = self.lock.lock();
        t.paused = paused;
    }

    fn resolve(
        &self,
        _subscriber: Arc<dyn LocalParticipant>,
        track_id: &livekit::TrackId,
    ) -> MediaResolverResult {
        let t = self.lock.lock();
        let mut res = MediaResolverResult {
            track_changed_notifier: Some(crate::utils::ChangeNotifier::new()),
            track_removed_notifier: Some(crate::utils::ChangeNotifier::new()),
            has_permission: t.has_permission,
            publisher_id: self.pub_id.clone(),
            publisher_identity: self.pub_identity.clone(),
            ..Default::default()
        };
        if t.has_track && !t.paused {
            let mt = Arc::new(FakeMediaTrack::default());
            let st = new_fake_subscribed_track();
            st.id_returns(track_id.clone());
            if t.bound {
                st.add_on_bind_calls(|f| f(Ok(())));
            }
            st.publisher_id_returns(self.pub_id.clone());
            st.publisher_identity_returns(self.pub_identity.clone());
            mt.add_subscriber_calls({
                let st = st.clone();
                move |sub| {
                    st.subscriber_returns(sub);
                    Ok(Some(st.clone() as Arc<dyn SubscribedTrack>))
                }
            });
            st.media_track_returns(Some(mt.clone()));
            res.track = Some(mt);
        }
        res
    }
}

struct TestDataTrackResolver {
    lock: Mutex<TestDataTrackResolverInner>,
    pub_identity: livekit::ParticipantIdentity,
    pub_id: livekit::ParticipantId,

    data_track: Arc<FakeDataTrack>,
}

struct TestDataTrackResolverInner {
    has_permission: bool,
    has_track: bool,
}

fn new_test_data_track_resolver(
    has_permission: bool,
    has_track: bool,
    pub_identity: &str,
    pub_id: &str,
) -> Arc<TestDataTrackResolver> {
    let r = Arc::new(TestDataTrackResolver {
        lock: Mutex::new(TestDataTrackResolverInner {
            has_permission,
            has_track,
        }),
        pub_identity: pub_identity.into(),
        pub_id: pub_id.into(),
        data_track: Arc::new(FakeDataTrack::default()),
    });
    r.data_track.publisher_id_returns(pub_id.into());
    r.data_track.publisher_identity_returns(pub_identity.into());
    r.data_track.add_subscriber_calls({
        // the fake keeps its stubs, and a stub that held the fake would keep it alive
        let data_track = Arc::downgrade(&r.data_track);
        move |_sub| {
            let ddt = new_fake_data_down_track();
            ddt.publish_data_track_returns(data_track.upgrade().map(|dt| dt as Arc<dyn DataTrack>));
            Ok(Some(ddt as Arc<dyn DataDownTrack>))
        }
    });
    r
}

impl TestDataTrackResolver {
    fn set_has_permission(&self, has_permission: bool) {
        let mut t = self.lock.lock();
        t.has_permission = has_permission;
    }

    fn resolve(
        &self,
        _subscriber: Arc<dyn LocalParticipant>,
        track_id: &livekit::TrackId,
    ) -> DataResolverResult {
        let t = self.lock.lock();
        let mut res = DataResolverResult {
            track_changed_notifier: Some(crate::utils::ChangeNotifier::new()),
            track_removed_notifier: Some(crate::utils::ChangeNotifier::new()),
            has_permission: t.has_permission,
            publisher_id: self.pub_id.clone(),
            publisher_identity: self.pub_identity.clone(),
            ..Default::default()
        };
        if t.has_track {
            self.data_track.id_returns(track_id.clone());
            res.data_track = Some(self.data_track.clone());
        }
        res
    }
}

fn set_test_subscribed_track_bound(st: Arc<dyn SubscribedTrack>) {
    let fst = fakes::downcast::<FakeSubscribedTrack>(st);

    for i in 0..fst.add_on_bind_call_count() {
        subscribed_track_add_on_bind_args_for_call(&fst, i)(Ok(()));
    }
}

fn set_test_subscribed_track_closed(st: Arc<dyn SubscribedTrack>, is_expected_to_resume: bool) {
    let fst = fakes::downcast::<FakeSubscribedTrack>(st);

    // the subscription manager registers the close callback when the install returns
    eventually(
        || fst.on_close_call_count() > 0,
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    ); // close callback not registered
    subscribed_track_on_close_args_for_call(&fst, 0).unwrap()(is_expected_to_resume);
}

fn set_test_data_down_track_closed(ddt: Arc<dyn DataDownTrack>) {
    let fddt = fakes::downcast::<FakeDataDownTrack>(ddt);

    // the subscription manager registers the close callback when the install returns
    eventually(
        || fddt.on_close_call_count() > 0,
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    ); // close callback not registered
    data_down_track_on_close_args_for_call(&fddt, 0).unwrap()();
}

// ------------------------------------------------
// The callbacks that a fake was given. New: counterfeiter's fakes record them, the fakes
// here do not (see the header). A table has an entry per fake, under its address; the
// entry holds the fake weakly, which keeps the address from being given to another fake.

type OnClose = Arc<dyn Fn(bool) + Send + Sync>;
type OnBind = Arc<dyn Fn(Result<(), Error>) + Send + Sync>;
type OnDataDownTrackClose = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct SubscribedTrackCallbacks {
    on_close: Vec<Option<OnClose>>,
    add_on_bind: Vec<OnBind>,
}

type CallbackTable<F, C> = LazyLock<Mutex<HashMap<usize, (Weak<F>, C)>>>;

static SUBSCRIBED_TRACK_CALLBACKS: CallbackTable<FakeSubscribedTrack, SubscribedTrackCallbacks> =
    LazyLock::new(Default::default);
static DATA_DOWN_TRACK_CALLBACKS: CallbackTable<
    FakeDataDownTrack,
    Vec<Option<OnDataDownTrackClose>>,
> = LazyLock::new(Default::default);

// &typesfakes.FakeSubscribedTrack{}, for a test that calls what the track was given
fn new_fake_subscribed_track() -> Arc<FakeSubscribedTrack> {
    let st = Arc::new(FakeSubscribedTrack::default());
    let key = Arc::as_ptr(&st) as usize;
    {
        let mut callbacks = SUBSCRIBED_TRACK_CALLBACKS.lock();
        // the entry of a fake that is gone is of no use to anybody
        callbacks.retain(|_, (fake, _)| fake.strong_count() != 0);
        callbacks.insert(key, (Arc::downgrade(&st), Default::default()));
    }
    st.on_close_calls(move |f| {
        if let Some((_, callbacks)) = SUBSCRIBED_TRACK_CALLBACKS.lock().get_mut(&key) {
            callbacks.on_close.push(f.map(Arc::from));
        }
    });
    st.add_on_bind_calls(move |f| {
        if let Some((_, callbacks)) = SUBSCRIBED_TRACK_CALLBACKS.lock().get_mut(&key) {
            callbacks.add_on_bind.push(Arc::from(f));
        }
    });
    st
}

// &typesfakes.FakeDataDownTrack{}, for a test that calls what the track was given
fn new_fake_data_down_track() -> Arc<FakeDataDownTrack> {
    let ddt = Arc::new(FakeDataDownTrack::default());
    let key = Arc::as_ptr(&ddt) as usize;
    {
        let mut callbacks = DATA_DOWN_TRACK_CALLBACKS.lock();
        callbacks.retain(|_, (fake, _)| fake.strong_count() != 0);
        callbacks.insert(key, (Arc::downgrade(&ddt), Default::default()));
    }
    ddt.on_close_calls(move |f| {
        if let Some((_, on_close)) = DATA_DOWN_TRACK_CALLBACKS.lock().get_mut(&key) {
            on_close.push(f.map(Arc::from));
        }
    });
    ddt
}

// fst.OnCloseArgsForCall(i)
fn subscribed_track_on_close_args_for_call(
    fst: &Arc<FakeSubscribedTrack>,
    i: usize,
) -> Option<OnClose> {
    let callbacks = SUBSCRIBED_TRACK_CALLBACKS.lock();
    let (fake, callbacks) = &callbacks[&(Arc::as_ptr(fst) as usize)];
    assert!(Weak::ptr_eq(fake, &Arc::downgrade(fst)));
    callbacks.on_close[i].clone()
}

// fst.AddOnBindArgsForCall(i)
fn subscribed_track_add_on_bind_args_for_call(fst: &Arc<FakeSubscribedTrack>, i: usize) -> OnBind {
    let callbacks = SUBSCRIBED_TRACK_CALLBACKS.lock();
    let (fake, callbacks) = &callbacks[&(Arc::as_ptr(fst) as usize)];
    assert!(Weak::ptr_eq(fake, &Arc::downgrade(fst)));
    callbacks.add_on_bind[i].clone()
}

// fddt.OnCloseArgsForCall(i)
fn data_down_track_on_close_args_for_call(
    fddt: &Arc<FakeDataDownTrack>,
    i: usize,
) -> Option<OnDataDownTrackClose> {
    let callbacks = DATA_DOWN_TRACK_CALLBACKS.lock();
    let (fake, on_close) = &callbacks[&(Arc::as_ptr(fddt) as usize)];
    assert!(Weak::ptr_eq(fake, &Arc::downgrade(fddt)));
    on_close[i].clone()
}

// subscription_notifier_test.go, which has no source file of its own to go with: it tests
// this manager, with the helpers of this file
#[path = "subscription_notifier_test.rs"]
mod subscription_notifier_test;

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribed_track_cleared_close_callback() {
    // `&SubscribedTrack{}`: here the track is made with its constructor, as in
    // test_subscribed_track_close_during_install, and its down track is closed at the end
    let mt = Arc::new(FakeMediaTrack::default());
    mt.id_returns("track".into());
    mt.kind_returns(livekit::TrackType::Audio);
    let c = opus();
    let tr = crate::rtc::SubscribedTrack::new(crate::rtc::SubscribedTrackParams {
        receiver_config: Default::default(),
        subscriber_config: Default::default(),
        subscriber: new_participant("PA_sub", false),
        media_track: mt,
        adaptive_stream: false,
        enable_start_at_desired_quality: false,
        telemetry_listener: Arc::new(FakeParticipantTelemetryListener::default()),
        wrapped_receiver: wrapped(
            &[(&receiver(&c), 0)],
            "track",
            "PA_pub|track",
            vec![c],
            true,
            false,
        ),
        is_relayed: false,
        on_down_track_created: None,
        on_down_track_closed: None,
        on_subscriber_max_quality_change: None,
        on_subscriber_audio_codec_change: None,
    })
    .unwrap();
    tr.close(false);
    let calls = Arc::new(atomic::Int32::default());
    // registration delivers the earlier close, the next close is the second call
    tr.on_close(Some(Box::new({
        let calls = calls.clone();
        move |_| {
            calls.inc();
        }
    })));
    tr.close(false);
    tr.on_close(None);
    tr.close(false);
    assert_eq!(2, calls.load());
    tr.down_track().unwrap().close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscription_input_budgets() {
    // Test admission without the reconciliation worker expiring settings while
    // the budget is being filled. Expiry is covered by TestSettingsKeptForSubscribe.
    let sm = new_manual_subscription_manager(None);
    let oversized = livekit::TrackId::from("x".repeat(limits::MAX_IDENTIFIER_LENGTH + 1));
    sm.subscribe_to_track(&oversized, false);
    sm.subscribe_to_data_track(&oversized);
    sm.update_subscribed_track_settings(&oversized, &livekit::UpdateTrackSettings::default());
    sm.update_data_track_subscription_options(
        &oversized,
        Some(&livekit::DataTrackSubscriptionOptions::default()),
    );
    let count = {
        let m = sm.lock.read();
        m.subscriptions.len() + m.data_track_subscriptions.len()
    };
    assert_eq!(0, count);
    // Settings can precede subscribe, and media/data must share the same budget.
    for i in 0..limits::MAX_SUBSCRIPTION_ENTRIES + 10 {
        let id = livekit::TrackId::from(format!("track-{i}"));
        if i % 2 == 0 {
            sm.update_subscribed_track_settings(&id, &livekit::UpdateTrackSettings::default());
        } else {
            sm.update_data_track_subscription_options(
                &id,
                Some(&livekit::DataTrackSubscriptionOptions::default()),
            );
        }
    }
    let count = {
        let m = sm.lock.read();
        m.subscriptions.len() + m.data_track_subscriptions.len()
    };
    assert_eq!(limits::MAX_SUBSCRIPTION_ENTRIES, count);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscription_settings_retain_only_owned_fields() {
    // the settings-only entries read below must not be reconciled away on a slow run: the
    // manager has no worker, where the original holds notFoundTimeout at a minute
    let sm = new_manual_subscription_manager(None);
    let mut settings = livekit::UpdateTrackSettings {
        track_sids: vec!["x".repeat(1 << 20)],
        quality: livekit::VideoQuality::High as i32,
        fps: 30,
        ..Default::default()
    };
    // Not here: `settings.ProtoReflect().SetUnknown(..)` and the checks that unknown fields
    // are not kept: prost keeps no unknown fields.
    sm.update_subscribed_track_settings(&"track".into(), &settings);
    settings.fps = 99;
    let retained = sm
        .subscription("track")
        .lock
        .read()
        .outer
        .settings
        .clone()
        .unwrap();
    assert!(retained.track_sids.is_empty());
    assert_eq!(30, retained.fps);
    let options = livekit::DataTrackSubscriptionOptions {
        target_fps: Some(10),
    };
    sm.update_data_track_subscription_options(&"data".into(), Some(&options));
    // Not here: `fps = 99`, which changes the value the client's options point to; the
    // options hold a copy of it here.
    assert_eq!(
        10,
        sm.data_track_subscription("data")
            .lock
            .read()
            .outer
            .subscription_options
            .unwrap_or_default()
            .target_fps()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_synchronous_subscription_input_budgets() {
    // the entries filled in below are eligible for cleanup at once; keep the
    // reconcile ticker from freeing capacity before the limit is checked
    let sm = new_test_subscription_manager_with_params(TestSubscriptionParams {
        reconcile_interval: Some(HOUR),
        ..Default::default()
    });
    let participant: Arc<dyn LocalParticipant> = sm.participant.clone();
    let resolved = Arc::new(atomic::Int32::default());
    let track = Arc::new(FakeMediaTrack::default());
    track.id_returns("track".into());
    sm.set_track_resolver({
        let (resolved, track) = (resolved.clone(), track.clone());
        move |_, _| {
            resolved.inc();
            MediaResolverResult {
                track: Some(track.clone()),
                has_permission: true,
                ..Default::default()
            }
        }
    });
    assert_eq!(
        Err(Error::TrackNotFound),
        sm.subscribe_synchronous(
            &participant,
            &livekit::TrackId::from("x".repeat(limits::MAX_IDENTIFIER_LENGTH + 1))
        )
    );
    assert_eq!(
        0,
        resolved.load(),
        "invalid IDs must not reach resolver or logging"
    );
    {
        let mut m = sm.lock.write();
        for i in 0..limits::MAX_SUBSCRIPTION_ENTRIES {
            let id = livekit::TrackId::from(i.to_string());
            let sub = MediaTrackSubscription::new(
                "subscriber".into(),
                id.clone(),
                sm.params.logger.clone(),
            );
            m.subscriptions.insert(id, sub);
        }
    }
    assert_eq!(
        Err(Error::SubscriptionLimitExceeded),
        sm.subscribe_synchronous(&participant, &"track".into())
    );
    assert_eq!(0, track.add_subscriber_call_count());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_synchronous_subscription_permission_and_capacity() {
    // `sm.params.SubscriptionLimitAudio = 1` is given when the manager is made: the first
    // subscribe below fails on the permission, before the capacity is looked at
    let sm = new_test_subscription_manager_with_params(TestSubscriptionParams {
        subscription_limit_audio: 1,
        ..Default::default()
    });
    let participant: Arc<dyn LocalParticipant> = sm.participant.clone();
    let track = Arc::new(FakeMediaTrack::default());
    track.id_returns("track".into());
    track.kind_returns(livekit::TrackType::Audio);
    let allowed = Arc::new(atomic::Bool::new(false));
    sm.set_track_resolver({
        let (allowed, track) = (allowed.clone(), track.clone());
        move |_, _| MediaResolverResult {
            track: Some(track.clone()),
            has_permission: allowed.load(),
            ..Default::default()
        }
    });
    assert_eq!(
        Err(Error::NoTrackPermission),
        sm.subscribe_synchronous(&participant, &"track".into())
    );
    assert_eq!(0, track.add_subscriber_call_count());
    allowed.store(true);
    sm.subscribed_audio_count.store(1);
    assert_eq!(
        Err(Error::SubscriptionLimitExceeded),
        sm.subscribe_synchronous(&participant, &"track".into())
    );
    assert_eq!(0, track.add_subscriber_call_count());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_observer_removal_completes_before_replacement() {
    let sub = MediaTrackSubscription::new("sub".into(), "track".into(), logger::get_logger());
    let notifier = crate::utils::ChangeNotifier::new();
    notifier.add_observer("sub", || {});
    sub.set_changed_notifier(Some(notifier.clone()));
    sub.set_changed_notifier(None);
    assert!(!notifier.has_observers());
    notifier.add_observer("sub", || {});
    assert!(notifier.has_observers());
}

// The removed-notifier observer unsubscribes, which removes that same observer
// from the notifier that is notifying. ChangeNotifier must not hold its lock
// while it runs observers, or this deadlocks.
#[tokio::test(flavor = "multi_thread")]
async fn test_source_removal_observer_does_not_deadlock() {
    // not deferred: Close needs the subscription lock, which a deadlocked observer holds.
    // The test manager closes its manager when it goes, also when the test fails: it is
    // kept from going until the end.
    let sm = std::mem::ManuallyDrop::new(new_test_subscription_manager());
    let (changed, removed) = (
        crate::utils::ChangeNotifier::new(),
        crate::utils::ChangeNotifier::new(),
    );
    let published = Arc::new(atomic::Bool::new(true));
    let resolver = new_test_resolver(true, true, "pub", "pubID");
    sm.set_track_resolver({
        let (changed, removed) = (changed.clone(), removed.clone());
        let published = published.clone();
        move |sub, track_id| {
            let mut res = resolver.resolve(sub, track_id);
            res.track_changed_notifier = Some(changed.clone());
            res.track_removed_notifier = Some(removed.clone());
            if !published.load() {
                res.track = None;
            }
            res
        }
    });

    sm.subscribe_to_track(&"track".into(), false);
    eventually_async(
        || removed.has_observers(),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await;
    let s = sm.subscription("track");

    published.store(false);
    let notified = tokio::task::spawn_blocking({
        let removed = removed.clone();
        move || removed.notify_changed()
    });
    tokio::time::timeout(SUB_SETTLE_TIMEOUT, notified)
        .await
        .expect("NotifyChanged blocked on an observer that removes itself")
        .unwrap();

    eventually_async(
        || !(s.is_desired() || removed.has_observers() || changed.has_observers()),
        SUB_SETTLE_TIMEOUT,
        SUB_CHECK_INTERVAL,
    )
    .await; // source removal did not unsubscribe and remove observers
    sm.close(false);
    drop(std::mem::ManuallyDrop::into_inner(sm));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_publisher_permission_revoked_during_subscription() {
    let sm = new_test_subscription_manager();
    let participant: Arc<dyn LocalParticipant> = sm.participant.clone();
    let track = Arc::new(FakeMediaTrack::default());
    track.id_returns("track".into());
    let subscribed = Arc::new(FakeSubscribedTrack::default());
    subscribed.id_returns("track".into());
    subscribed.media_track_returns(Some(track.clone()));
    let allowed = Arc::new(atomic::Bool::new(true));
    track.add_subscriber_calls({
        let (allowed, subscribed) = (allowed.clone(), subscribed.clone());
        move |_| {
            allowed.store(false);
            Ok(Some(subscribed.clone() as Arc<dyn SubscribedTrack>))
        }
    });
    sm.set_track_resolver({
        let (allowed, track) = (allowed.clone(), track.clone());
        move |_, _| MediaResolverResult {
            track: Some(track.clone()),
            has_permission: allowed.load(),
            ..Default::default()
        }
    });
    assert_eq!(
        Err(Error::NoTrackPermission),
        sm.subscribe_synchronous(&participant, &"track".into())
    );
    assert_eq!(1, track.remove_subscriber_call_count());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_publisher_permission_revoked_during_subscription() {
    let sm = new_test_subscription_manager();
    let participant: Arc<dyn LocalParticipant> = sm.participant.clone();
    let track = Arc::new(FakeDataTrack::default());
    let down = Arc::new(FakeDataDownTrack::default());
    let allowed = Arc::new(atomic::Bool::new(true));
    track.add_subscriber_calls({
        let (allowed, down) = (allowed.clone(), down.clone());
        move |_| {
            allowed.store(false);
            Ok(Some(down.clone() as Arc<dyn DataDownTrack>))
        }
    });
    sm.set_data_track_resolver({
        let (allowed, track) = (allowed.clone(), track.clone());
        move |_, _| DataResolverResult {
            data_track: Some(track.clone()),
            has_permission: allowed.load(),
            ..Default::default()
        }
    });
    let sub = DataTrackSubscription::new("sub".into(), "data".into(), logger::get_logger());
    assert_eq!(
        Err(Error::NoTrackPermission),
        sm.subscribe_data_track(&participant, &sub)
    );
    assert_eq!(1, track.remove_subscriber_call_count());
}
