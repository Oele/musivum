// Ported from LiveKit, pkg/rtc/subscription_notifier_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. It is a module of subscriptionmanager_test.rs, whose
// test manager and helpers it uses. `newManualSubscriptionManager` stops the worker of a
// manager and opens the manager again; here the manager is made without a worker
// (`new_without_worker`), and the test holds the receiving halves of its queues. The
// subscriber that the original sets as `sm.params.Participant` afterwards is given when the
// manager is made. The room is one of room_test.rs, where upstream calls `NewRoom` with
// `telemetry.NullTelemetryService{}`. A channel that is only closed is a `Step`; the
// goroutines are threads of a scope, which enter the runtime, and the waits block the test's
// thread.
// The subscriber fake gives a data track transport, which the real data track needs for the
// down track it makes (nil does there upstream), and a data down track's close callback is
// read with `on_close_for_test`. `getSub` gives either kind of subscription as a
// `TrackSubscriptionView`. `t.Cleanup` and `defer release()` are guards; the one that
// releases the gate is also in the scope, so that a failed wait does not leave a thread
// blocked on it. The stubs hold the manager and the track weakly: the fakes keep their
// stubs.

use std::sync::Once;
use std::time::Duration as StdDuration;

use parking_lot::Condvar;

use super::*;
use crate::rtc::ParticipantOptions;
use crate::rtc::datatrack::{DataTrack as RtcDataTrack, DataTrackParams};
use crate::rtc::room::room_test::{TestRoomOpts, ice_servers_for_room, new_room_with_participants};
use crate::rtc::testutils::{new_mock_participant, new_mock_track};
use crate::rtc::types::{ChangeNotifier, FakeDataTrackTransport};
use crate::testutils::eventually;

// Delay only the first retirement, before it reaches the real observer map.
struct DelayedObserverRemoval {
    change_notifier: Arc<dyn ChangeNotifier>,
    once: Once,
    entered: Arc<Step>,
    release: Arc<Step>,
    done: Arc<Step>,
}

impl ChangeNotifier for DelayedObserverRemoval {
    fn remove_observer(&self, key: &str) {
        let mut first = false;
        self.once.call_once(|| first = true);
        if first {
            self.entered.close();
            self.release.wait();
        }
        self.change_notifier.remove_observer(key);
        if first {
            self.done.close();
        }
    }

    // the methods of the embedded `types.ChangeNotifier`

    fn add_observer(&self, key: &str, on_changed: Box<dyn Fn() + Send + Sync>) {
        self.change_notifier.add_observer(key, on_changed);
    }

    fn has_observers(&self) -> bool {
        self.change_notifier.has_observers()
    }

    fn notify_changed(&self) {
        self.change_notifier.notify_changed();
    }
}

// A channel that is only ever closed: `close(ch)`, `<-ch` and a `select` with a `default`.
#[derive(Default)]
pub(super) struct Step {
    closed: Mutex<bool>,
    cond: Condvar,
}

impl Step {
    pub(super) fn close(&self) {
        *self.closed.lock() = true;
        self.cond.notify_all();
    }

    pub(super) fn is_closed(&self) -> bool {
        *self.closed.lock()
    }

    fn wait(&self) {
        let mut closed = self.closed.lock();
        while !*closed {
            self.cond.wait(&mut closed);
        }
    }
}

// A guard that closes its step: `defer release()`.
struct CloseOnDrop(Arc<Step>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

// What `t.Cleanup` registers, run in reverse order when the guard goes.
#[derive(Default)]
pub(super) struct Cleanup(Vec<Box<dyn FnOnce()>>);

impl Cleanup {
    pub(super) fn add(&mut self, f: impl FnOnce() + 'static) {
        self.0.push(Box::new(f));
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        while let Some(f) = self.0.pop() {
            f();
        }
    }
}

#[track_caller]
fn wait_for_observer_step(ch: &Step) {
    eventually(
        || ch.is_closed(),
        StdDuration::from_secs(2),
        StdDuration::from_millis(1),
    ); // observer lifecycle step did not finish
}

// Drive worker passes explicitly so periodic retries cannot mask a lost notification.
pub(super) fn new_manual_subscription_manager(
    participant: Option<Arc<FakeLocalParticipant>>,
) -> TestSubscriptionManager {
    new_test_subscription_manager_with_params(TestSubscriptionParams {
        participant,
        manual: true,
        ..Default::default()
    })
}

// `*trackSubscription`, the part that both kinds of subscription share
pub(super) trait TrackSubscriptionView: Send + Sync {
    // `s.changedNotifier != nil`, `s.removedNotifier != nil`, under the lock
    fn has_notifiers(&self) -> (bool, bool);
    fn is_desired(&self) -> bool;
}

impl TrackSubscriptionView for MediaTrackSubscription {
    fn has_notifiers(&self) -> (bool, bool) {
        let s = self.lock.read();
        (s.changed_notifier.is_some(), s.removed_notifier.is_some())
    }

    fn is_desired(&self) -> bool {
        self.track_subscription.is_desired()
    }
}

impl TrackSubscriptionView for DataTrackSubscription {
    fn has_notifiers(&self) -> (bool, bool) {
        let s = self.lock.read();
        (s.changed_notifier.is_some(), s.removed_notifier.is_some())
    }

    fn is_desired(&self) -> bool {
        self.track_subscription.is_desired()
    }
}

fn is_notifier(
    n: &Option<Arc<dyn ChangeNotifier>>,
    notifier: &Arc<crate::utils::ChangeNotifier>,
) -> bool {
    n.as_ref()
        .is_some_and(|n| std::ptr::addr_eq(Arc::as_ptr(n), Arc::as_ptr(notifier)))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_resubscribe_notifications() {
    test_resubscribe_notifications(true);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_media_track_resubscribe_notifications() {
    test_resubscribe_notifications(false);
}

type GetSub<'a> =
    Box<dyn Fn() -> (Option<Arc<dyn TrackSubscriptionView>>, bool) + Send + Sync + 'a>;
type Action<'a> = Box<dyn Fn() + Send + Sync + 'a>;
type Detached = Arc<dyn Fn() -> bool + Send + Sync>;

fn test_resubscribe_notifications(data: bool) {
    let runtime = tokio::runtime::Handle::current();
    for kind in ["changed", "removed"] {
        for history in [
            "close while desired",
            "unsubscribe then subscribe",
            "fast toggle",
        ] {
            let name = format!("{kind}/{history}");
            let mut cleanup = Cleanup::default();
            // Exercise the room's notification paths without starting telemetry workers.
            let room = new_room_with_participants(TestRoomOpts::default());
            let listener = room.local_participant_listener();
            let publisher = new_mock_participant(
                "publisher".into(),
                types::ProtocolVersion(types::CURRENT_PROTOCOL),
                false,
                true,
                listener.clone(),
            );
            let sub = new_mock_participant(
                "subscriber".into(),
                types::ProtocolVersion(types::CURRENT_PROTOCOL),
                false,
                false,
                listener.clone(),
            );
            publisher.has_permission_returns(true);
            sub.get_telemetry_listener_returns(Arc::new(
                FakeParticipantTelemetryListener::default(),
            ));
            sub.get_data_track_transport_returns(Arc::new(FakeDataTrackTransport::default()));
            for p in [&publisher, &sub] {
                assert_eq!(
                    Ok(()),
                    room.join(
                        p.clone(),
                        None,
                        Some(ParticipantOptions {
                            auto_subscribe: true,
                            auto_subscribe_data_track: true,
                        }),
                        &ice_servers_for_room(),
                    ),
                    "{name}"
                );
                p.state_returns(livekit::participant_info::State::Active);
            }

            let sm = new_manual_subscription_manager(Some(sub.clone()));
            {
                let m = Arc::downgrade(&sm.sm);
                sub.subscribe_to_track_calls(move |track_id, is_sync| {
                    if let Some(m) = m.upgrade() {
                        m.subscribe_to_track(track_id, is_sync);
                    }
                });
                let m = Arc::downgrade(&sm.sm);
                sub.unsubscribe_from_track_calls(move |track_id| {
                    if let Some(m) = m.upgrade() {
                        m.unsubscribe_from_track(track_id);
                    }
                });
                let m = Arc::downgrade(&sm.sm);
                sub.subscribe_to_data_track_calls(move |track_id| {
                    if let Some(m) = m.upgrade() {
                        m.subscribe_to_data_track(track_id);
                    }
                });
                let m = Arc::downgrade(&sm.sm);
                sub.unsubscribe_from_data_track_calls(move |track_id| {
                    if let Some(m) = m.upgrade() {
                        m.unsubscribe_from_data_track(track_id);
                    }
                });
            }

            let track_id: livekit::TrackId = "track".into();
            let changed = room
                .track_manager
                .get_or_create_track_change_notifier(&track_id);
            let removed = room
                .track_manager
                .get_or_create_track_remove_notifier(&track_id);
            let blocked: Arc<dyn ChangeNotifier> = if kind == "removed" {
                removed.clone()
            } else {
                changed.clone()
            };
            let gate = Arc::new(DelayedObserverRemoval {
                change_notifier: blocked,
                once: Once::new(),
                entered: Arc::default(),
                release: Arc::default(),
                done: Arc::default(),
            });
            let release = || gate.release.close();
            let _release = CloseOnDrop(gate.release.clone());

            let down_track_detached: Arc<Mutex<Option<Detached>>> = Arc::default();
            let get_sub: GetSub;
            let (reconcile, subscribe, unsubscribe, publish, unpublish, close_down_track): (
                Action,
                Action,
                Action,
                Action,
                Action,
                Action,
            );
            if data {
                let track = RtcDataTrack::new(
                    DataTrackParams {
                        logger: logger::get_logger(),
                        participant_id: Box::new({
                            let publisher = publisher.clone();
                            move || publisher.id()
                        }),
                        participant_identity: publisher.identity(),
                        bytes_track_stats: None,
                        on_demand_changed: None,
                        demand_notify_queue: None,
                        dynacast_pause_delay: crate::go::time::Duration::ZERO,
                    },
                    &livekit::DataTrackInfo {
                        sid: track_id.to_string(),
                        pub_handle: 1,
                        ..Default::default()
                    },
                );
                cleanup.add({
                    let track = track.clone();
                    move || track.close()
                });
                sm.set_data_track_resolver({
                    let room = Arc::downgrade(&*room);
                    let (changed, removed) = (changed.clone(), removed.clone());
                    let gate = gate.clone();
                    move |p, id| {
                        let Some(room) = room.upgrade() else {
                            return DataResolverResult::default();
                        };
                        let mut res = room.resolve_data_track_for_subscriber(p, id);
                        if is_notifier(&res.track_changed_notifier, &changed) && kind == "changed" {
                            res.track_changed_notifier = Some(gate.clone());
                        }
                        if is_notifier(&res.track_removed_notifier, &removed) && kind == "removed" {
                            res.track_removed_notifier = Some(gate.clone());
                        }
                        res
                    }
                });
                get_sub = Box::new(|| {
                    let m = sm.lock.read();
                    if let Some(s) = m.data_track_subscriptions.get(&track_id) {
                        return (
                            Some(s.clone() as Arc<dyn TrackSubscriptionView>),
                            s.get_data_down_track().is_some(),
                        );
                    }
                    (None, false)
                });
                close_down_track = Box::new({
                    let (track, down_track_detached) = (track.clone(), down_track_detached.clone());
                    let sm = &sm;
                    let track_id = &track_id;
                    move || {
                        let dt = sm
                            .lock
                            .read()
                            .data_track_subscriptions
                            .get(track_id)
                            .unwrap()
                            .get_data_down_track()
                            .unwrap();
                        let dt = fakes::downcast::<crate::rtc::datadowntrack::DataDownTrack>(dt);
                        *down_track_detached.lock() =
                            Some(Arc::new(move || dt.on_close_for_test().is_none()));
                        track.revoke_disallowed_subscribers(&[]);
                    }
                });
                reconcile = Box::new(|| sm.reconcile_data_track_subscriptions());
                subscribe = Box::new({
                    let (sub, track_id) = (sub.clone(), track_id.clone());
                    move || sub.subscribe_to_data_track(&track_id)
                });
                unsubscribe = Box::new({
                    let (sub, track_id) = (sub.clone(), track_id.clone());
                    move || sub.unsubscribe_from_data_track(&track_id)
                });
                publish = Box::new({
                    let (listener, publisher, track) =
                        (listener.clone(), publisher.clone(), track.clone());
                    move || listener.on_data_track_published(publisher.clone(), track.clone())
                });
                unpublish = Box::new({
                    let (listener, publisher, track) =
                        (listener.clone(), publisher.clone(), track.clone());
                    move || listener.on_data_track_unpublished(publisher.clone(), track.clone())
                });
            } else {
                let track = new_mock_track(livekit::TrackType::Audio, "mic");
                track.id_returns(track_id.clone());
                track.is_open_returns(true);
                let st: Arc<Mutex<Option<Arc<FakeSubscribedTrack>>>> = Arc::default();
                track.add_subscriber_calls({
                    let (st, track) = (st.clone(), Arc::downgrade(&track));
                    let track_id = track_id.clone();
                    move |p| {
                        let new_st = new_fake_subscribed_track();
                        new_st.id_returns(track_id.clone());
                        new_st
                            .media_track_returns(track.upgrade().map(|t| t as Arc<dyn MediaTrack>));
                        new_st.subscriber_returns(p);
                        *st.lock() = Some(new_st.clone());
                        Ok(Some(new_st as Arc<dyn SubscribedTrack>))
                    }
                });
                track.remove_subscriber_calls({
                    let st = st.clone();
                    move |_p_id, resume| {
                        let st = st.lock().clone().unwrap();
                        set_test_subscribed_track_closed(st, resume);
                    }
                });
                sm.set_track_resolver({
                    let room = Arc::downgrade(&*room);
                    let (changed, removed) = (changed.clone(), removed.clone());
                    let gate = gate.clone();
                    move |p, id| {
                        let Some(room) = room.upgrade() else {
                            return MediaResolverResult::default();
                        };
                        let mut res = room.resolve_media_track_for_subscriber(p, id);
                        if is_notifier(&res.track_changed_notifier, &changed) && kind == "changed" {
                            res.track_changed_notifier = Some(gate.clone());
                        }
                        if is_notifier(&res.track_removed_notifier, &removed) && kind == "removed" {
                            res.track_removed_notifier = Some(gate.clone());
                        }
                        res
                    }
                });
                get_sub = Box::new(|| {
                    let m = sm.lock.read();
                    if let Some(s) = m.subscriptions.get(&track_id) {
                        return (
                            Some(s.clone() as Arc<dyn TrackSubscriptionView>),
                            s.get_subscribed_track().is_some(),
                        );
                    }
                    (None, false)
                });
                close_down_track = Box::new({
                    let (track, sub) = (track.clone(), sub.clone());
                    let (st, down_track_detached) = (st.clone(), down_track_detached.clone());
                    move || {
                        let old_track = st.lock().clone().unwrap();
                        *down_track_detached.lock() = Some(Arc::new(move || {
                            let n = old_track.on_close_call_count();
                            n > 0
                                && subscribed_track_on_close_args_for_call(&old_track, n - 1)
                                    .is_none()
                        }));
                        track.remove_subscriber(&sub.id(), false);
                    }
                });
                reconcile = Box::new(|| sm.reconcile_subscriptions());
                subscribe = Box::new({
                    let (sub, track_id) = (sub.clone(), track_id.clone());
                    move || sub.subscribe_to_track(&track_id, false)
                });
                unsubscribe = Box::new({
                    let (sub, track_id) = (sub.clone(), track_id.clone());
                    move || sub.unsubscribe_from_track(&track_id)
                });
                publish = Box::new({
                    let (listener, publisher, track) =
                        (listener.clone(), publisher.clone(), track.clone());
                    move || listener.on_track_published(publisher.clone(), track.clone())
                });
                unpublish = Box::new({
                    let (listener, publisher, track) =
                        (listener.clone(), publisher.clone(), track.clone());
                    move || listener.on_track_unpublished(publisher.clone(), track.clone())
                });
            }

            publish(); // the room auto-subscribes the joined participant
            reconcile();
            let (old, subscribed) = get_sub();
            assert!(old.is_some(), "{name}");
            assert!(subscribed, "{name}");
            let old = old.unwrap();
            if history == "fast toggle" {
                release();
                unsubscribe();
                subscribe();
                reconcile();
                // If toggling retired the registration, finish that retirement
                // before testing notification delivery.
                let (has_changed, has_removed) = old.has_notifiers();
                let retired = !has_changed || !has_removed;
                if retired {
                    wait_for_observer_step(&gate.entered);
                    wait_for_observer_step(&gate.done);
                }
            } else {
                let mut retired_on_unsubscribe = false;
                if history == "unsubscribe then subscribe" {
                    unsubscribe();
                    let (has_changed, has_removed) = old.has_notifiers();
                    retired_on_unsubscribe = !has_changed || !has_removed;
                }
                let finished = Step::default();
                let replaced = Step::default();
                std::thread::scope(|scope| {
                    let _release = CloseOnDrop(gate.release.clone());
                    // Keep the first retirement pending while reconciliation tries to
                    // establish the replacement. Synchronous retirement holds it off.
                    scope.spawn(|| {
                        let _runtime = runtime.enter();
                        if history == "close while desired" {
                            close_down_track();
                        } else {
                            reconcile();
                        }
                        finished.close();
                    });
                    wait_for_observer_step(&gate.entered);
                    scope.spawn(|| {
                        let _runtime = runtime.enter();
                        finished.wait();
                        // Media close completion is asynchronous on unsubscribe.
                        while sm.pending_unsubscribes.load() != 0 {
                            std::thread::sleep(StdDuration::from_millis(1));
                        }
                        reconcile();
                        subscribe();
                        reconcile();
                        replaced.close();
                    });
                    // If teardown already exposed an empty slot (or unsubscribe retired
                    // the observers), let the replacement finish before releasing cleanup.
                    // Otherwise retirement must finish first, so do not wait on a blocked replacement.
                    let detached = down_track_detached.lock().clone();
                    if retired_on_unsubscribe || detached.is_some_and(|detached| detached()) {
                        wait_for_observer_step(&replaced);
                    }
                    release();
                    wait_for_observer_step(&gate.done);
                    wait_for_observer_step(&replaced);
                });
            }
            let (replacement, subscribed) = get_sub();
            assert!(replacement.is_some(), "{name}");
            assert!(subscribed, "{name}");
            let replacement = replacement.unwrap();

            // Drain requests from setup; only the next notification may queue work.
            let reconcile_ch = sm.manual_reconcile_ch.as_ref().unwrap();
            let reconcile_data_track_ch = sm.manual_reconcile_data_track_ch.as_ref().unwrap();
            while reconcile_ch.lock().try_recv().is_ok() {}
            while reconcile_data_track_ch.lock().try_recv().is_ok() {}
            if kind == "changed" {
                room.track_manager.notify_track_changed(&track_id);
                eventually(
                    || reconcile_ch.lock().len() + reconcile_data_track_ch.lock().len() > 0,
                    StdDuration::from_secs(1),
                    StdDuration::from_millis(1),
                ); // replacement lost track-change notification
            } else {
                unpublish();
                eventually(
                    || !replacement.is_desired(),
                    StdDuration::from_secs(1),
                    StdDuration::from_millis(1),
                ); // replacement lost source-removal notification
            }
        }
    }
}
