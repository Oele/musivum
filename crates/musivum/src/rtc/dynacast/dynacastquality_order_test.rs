// Ported from LiveKit, pkg/rtc/dynacast/dynacastquality_order_test.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The tests run on plain threads, a goroutine is a
// thread. A channel that is closed is a `Step` (a flag and a condition variable, as in
// subscription_notifier_test.rs); `t.Cleanup` is a `Cleanup` guard that runs what was
// registered in reverse order when the test ends, also when it fails. The qualities are the
// types themselves, so no type assertion is needed; the listener is kept as an `Arc` and
// handed to the quality as a `Weak`, as a quality does not keep its listener alive.
// Has upstream's fixes after v1.13.11: 578a1e934 (livekit/livekit#5334), which added the file.

use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::*;
use crate::protocol::codecs::mime::MimeType;
use crate::protocol::livekit::{self, VideoQuality};
use crate::protocol::logger;
use crate::testutils::eventually;

// how long a test waits, once the second subscriber's update has started, for its
// notification to reach the listener while the first is held. Computing and delivering
// it takes far less than this; when notifications are serialized it stays blocked behind
// the held one until the wait runs out.
const SECOND_NOTIFY_WAIT: Duration = Duration::from_secs(1);

// how long a test waits for any other step, so a stuck step fails with a message naming
// it instead of hanging until the test binary times out
const STEP_TIMEOUT: Duration = Duration::from_secs(5);

// A `chan struct{}` that is only ever closed.
#[derive(Default)]
struct Step {
    closed: Mutex<bool>,
    cond: Condvar,
}

impl Step {
    fn close(&self) {
        *self.closed.lock() = true;
        self.cond.notify_all();
    }

    fn is_closed(&self) -> bool {
        *self.closed.lock()
    }

    // `<-ch`
    fn wait(&self) {
        let mut closed = self.closed.lock();
        while !*closed {
            self.cond.wait(&mut closed);
        }
    }

    // `select { case <-ch: case <-time.After(d): }`: whether it was closed in time
    fn wait_timeout(&self, d: Duration) -> bool {
        let deadline = Instant::now() + d;
        let mut closed = self.closed.lock();
        while !*closed {
            if self.cond.wait_until(&mut closed, deadline).timed_out() {
                break;
            }
        }
        *closed
    }
}

// What `t.Cleanup` registers, run in reverse order when the guard goes.
#[derive(Default)]
struct Cleanup(Vec<Box<dyn FnOnce()>>);

impl Cleanup {
    fn add(&mut self, f: impl FnOnce() + 'static) {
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

// What `lock` of the listener guards.
#[derive(Default)]
struct GatedQualityListenerInner {
    last_quality: VideoQuality,
    last_enabled: bool,
    armed: bool,
}

// gatedQualityListener records the last value it was told. When armed, the next call
// parks until the test releases it, which lets a test hold one notification between its
// computation and its delivery.
#[derive(Default)]
struct GatedQualityListener {
    lock: Mutex<GatedQualityListenerInner>,
    parked: Step,
    release: Step,
    other_arrived: Step,
}

impl GatedQualityListener {
    fn new() -> Arc<GatedQualityListener> {
        Arc::new(GatedQualityListener::default())
    }

    fn arm(&self) {
        self.lock.lock().armed = true;
    }

    // gate parks the armed call until release is closed; a call made while one is parked
    // records its value and signals otherArrived.
    fn gate(&self, record: impl FnOnce(&mut GatedQualityListenerInner)) {
        let mut inner = self.lock.lock();
        if inner.armed {
            inner.armed = false;
            drop(inner);
            self.parked.close();
            self.release.wait();
            let mut inner = self.lock.lock();
            record(&mut inner);
            return;
        }
        record(&mut inner);
        if self.parked.is_closed() && !self.other_arrived.is_closed() {
            self.other_arrived.close();
        }
    }

    // releaseAfterOther releases the parked call once another call has reached the listener,
    // or once secondNotifyWait has passed. Call it only after the other update has started.
    fn release_after_other(&self) {
        self.other_arrived.wait_timeout(SECOND_NOTIFY_WAIT);
        self.release_now();
    }

    // releaseNow releases the parked call, if any. It is safe to call more than once, so a
    // test can also register it as a cleanup for when it stops early.
    fn release_now(&self) {
        self.release.close();
    }

    fn quality(&self) -> VideoQuality {
        self.lock.lock().last_quality
    }

    fn enabled(&self) -> bool {
        self.lock.lock().last_enabled
    }
}

impl DynacastQualityListener for GatedQualityListener {
    fn on_update_max_quality_for_mime(&self, _mime_type: MimeType, max_quality: VideoQuality) {
        self.gate(|inner| inner.last_quality = max_quality);
    }

    fn on_update_audio_codec_for_mime(&self, _mime_type: MimeType, enabled: bool) {
        self.gate(|inner| inner.last_enabled = enabled);
    }
}

// waitFor fails the test if ch is not closed within stepTimeout.
#[track_caller]
fn wait_for(ch: &Step, what: &str) {
    if !ch.wait_timeout(STEP_TIMEOUT) {
        panic!("timed out waiting for {what}");
    }
}

#[test]
fn test_dynacast_quality_video_concurrent_notify_order() {
    let mut cleanup = Cleanup::default();

    let listener = GatedQualityListener::new();
    let dq = DynacastQualityVideo::new(DynacastQualityVideoParams {
        mime_type: MimeType::Vp8,
        listener: Arc::downgrade(&listener) as _,
        logger: logger::get_logger(),
    });
    dq.start();
    // a cleanup, not a defer: cleanups run last registered first, so the held notification
    // is released before Stop, which takes dq.lock
    cleanup.add({
        let dq = dq.clone();
        move || DynacastQuality::stop(&*dq)
    });
    // the initial forced update is another notifier: keep it from firing into the held sequence
    dq.stop_max_quality_timer();

    DynacastQuality::notify_subscriber_max_quality(&*dq, &"s1".into(), VideoQuality::High);
    assert_eq!(VideoQuality::High, listener.quality());

    // s1 drops to LOW: the max is computed as LOW, and its delivery is held
    listener.arm();
    // if the test stops before releasing it, let the held notification go, so it does not
    // stay parked holding the notify lock and block the updates queued behind it
    cleanup.add({
        let listener = listener.clone();
        move || listener.release_now()
    });
    let first_done = Arc::new(Step::default());
    thread::spawn({
        let dq = dq.clone();
        let first_done = first_done.clone();
        move || {
            DynacastQuality::notify_subscriber_max_quality(&*dq, &"s1".into(), VideoQuality::Low);
            first_done.close();
        }
    });
    wait_for(&listener.parked, "the first notification to be held");

    // meanwhile s2 subscribes at HIGH, so the max is HIGH again
    let second_done = Arc::new(Step::default());
    thread::spawn({
        let dq = dq.clone();
        let second_done = second_done.clone();
        move || {
            DynacastQuality::notify_subscriber_max_quality(&*dq, &"s2".into(), VideoQuality::High);
            second_done.close();
        }
    });
    eventually(
        || {
            dq.lock
                .read()
                .max_subscriber_quality
                .contains_key(&livekit::ParticipantId::from("s2"))
        },
        STEP_TIMEOUT,
        Duration::from_millis(1),
    ); // the second subscriber's update did not start
    listener.release_after_other();
    wait_for(&first_done, "the first notification to be delivered");
    wait_for(&second_done, "the second notification to be delivered");

    // a later change that leaves the max unchanged must not leave the listener stale
    DynacastQuality::notify_subscriber_max_quality(&*dq, &"s3".into(), VideoQuality::Low);

    assert_eq!(
        VideoQuality::High,
        listener.quality(),
        "listener must end at the current max subscribed quality"
    );
}

#[test]
fn test_dynacast_quality_audio_concurrent_notify_order() {
    let mut cleanup = Cleanup::default();

    let listener = GatedQualityListener::new();
    let dq = DynacastQualityAudio::new(DynacastQualityAudioParams {
        mime_type: MimeType::Opus,
        listener: Arc::downgrade(&listener) as _,
        logger: logger::get_logger(),
    });
    dq.start();
    // a cleanup, not a defer: cleanups run last registered first, so the held notification
    // is released before Stop
    cleanup.add({
        let dq = dq.clone();
        move || DynacastQuality::stop(&*dq)
    });

    DynacastQuality::notify_subscription(&*dq, &"s1".into(), true);
    assert!(listener.enabled());

    // the only subscriber unsubscribes: enabled is computed as false, and its delivery is held
    listener.arm();
    // if the test stops before releasing it, let the held notification go, so it does not
    // stay parked holding the notify lock and block the updates queued behind it
    cleanup.add({
        let listener = listener.clone();
        move || listener.release_now()
    });
    let first_done = Arc::new(Step::default());
    thread::spawn({
        let dq = dq.clone();
        let first_done = first_done.clone();
        move || {
            DynacastQuality::notify_subscription(&*dq, &"s1".into(), false);
            first_done.close();
        }
    });
    wait_for(&listener.parked, "the first notification to be held");

    // meanwhile another subscriber subscribes
    let second_done = Arc::new(Step::default());
    thread::spawn({
        let dq = dq.clone();
        let second_done = second_done.clone();
        move || {
            DynacastQuality::notify_subscription(&*dq, &"s2".into(), true);
            second_done.close();
        }
    });
    eventually(
        || {
            dq.lock
                .read()
                .subscriber_enables
                .get(&livekit::ParticipantId::from("s2"))
                .copied()
                .unwrap_or_default()
        },
        STEP_TIMEOUT,
        Duration::from_millis(1),
    ); // the second subscriber's update did not start
    listener.release_after_other();
    wait_for(&first_done, "the first notification to be delivered");
    wait_for(&second_done, "the second notification to be delivered");

    assert!(
        listener.enabled(),
        "listener must end enabled while a subscriber is subscribed"
    );
}
