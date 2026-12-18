// Ported from LiveKit, pkg/rtc/datatrack.go at v1.14.1.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The track is made as an `Arc` and keeps a `Weak` of
// itself, which it gives to the down tracks it makes. What `lock` guards is in the lock
// (`DataTrackInner`), and the functions upstream calls with it held take it; the track's
// info, which the original lists under the lock but never changes and reads without it, is
// outside and is a copy of what `new` is given. The fuse is a cancellation token. The set of
// subscriber nodes, a map to empty structs, is a `HashSet`. The demand-off timer is
// `go::time::after_func`'s; its check that it is still the current timer compares a number
// (`demand_off_timer_seq`), as its closure cannot hold the timer. The demand notify queue of
// the params, shared by the participant's data tracks, is an `Arc`; the notification it runs
// holds the track, as the original's closure does. The spreader holds `Arc<dyn DataTrackSender>`s, for which the two
// lines after the track say that a data track sender is a sender of `sfu/utils`.
// `errAlreadySubscribed` and `errReceiverClosed` are `Error::AlreadySubscribed` and
// `Error::ReceiverClosed`, and the error `add_subscriber` makes when the subscriber has no
// handle left is `Error::DataTrackSubscriberHandlesExhausted`. The `BytesTrackStats` of the
// params, a pointer that may be nil, is an `Option`; the one `add_subscriber` makes for a
// down track, in the subscriber's stats reporter group, is made without the track's name and
// the subscriber's `Kind()`, `KindDetails()` and reporter, and `handle_packet` counts no frames (`AddFrame`): those are for LiveKit's
// observability (see signalanddatastats.rs). The stats are made with a function that asks
// the subscriber for its telemetry listener through a `Weak` (the stats would otherwise hold
// the subscriber, which holds its down tracks); once the subscriber is gone it gives a
// listener that does nothing.
// Who holds whom: the track holds its subscribers (the participants) and their down tracks
// strongly, the down tracks a second time in the spreader, until `remove_subscriber` or a
// down track's `close` takes them out; `close` of the track itself takes nothing out, as
// upstream. A down track holds the track weakly. The callbacks `participant_id` and
// `on_demand_changed` of the params are held for as long as the track: the publisher hands
// in ones that do not hold the publisher strongly. The byte statistics of a down track hold
// its subscriber weakly. The demand-off timer holds the track weakly: a track that nobody
// holds any more reports nothing when it fires.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

use super::datadowntrack::{DataDownTrack, DataDownTrackParams};
use super::datatrack_stats::{DataTrackStats, DataTrackStatsParams};
use super::room::{
    build_allowed_subscriber_set, is_participant_exempt_from_track_permissions_restrictions,
    is_subscriber_allowed,
};
use super::signalanddatastats::BytesTrackStats;
use crate::go::time::{self, Duration, Timer};
use crate::protocol::datatrack;
use crate::protocol::livekit;
use crate::protocol::logger::Logger;
use crate::rtc::Error;
use crate::rtc::types;
use crate::sfu::utils as sfuutils;
use crate::utils;
use crate::{debugw, infow};

pub struct DataTrackParams {
    pub logger: Logger,
    pub participant_id: Box<dyn Fn() -> livekit::ParticipantId + Send + Sync>,
    pub participant_identity: livekit::ParticipantIdentity,
    pub bytes_track_stats: Option<Arc<BytesTrackStats>>,
    pub on_demand_changed: Option<Box<dyn Fn(bool) + Send + Sync>>,
    // runs OnDemandChanged, shared by the participant's data tracks
    pub demand_notify_queue: Option<Arc<utils::OpsQueue>>,
    pub dynacast_pause_delay: Duration,
}

struct SubscribedDataTrack {
    subscriber: Arc<dyn types::LocalParticipant>,
    data_down_track: Arc<dyn types::DataDownTrack>,
}

pub struct DataTrack {
    params: DataTrackParams,

    logger: Logger,

    dti: livekit::DataTrackInfo,
    // what `lock sync.Mutex` guards upstream
    inner: Mutex<DataTrackInner>,

    down_track_spreader: sfuutils::DownTrackSpreader<Arc<dyn types::DataTrackSender>>,

    stats: DataTrackStats,

    closed: CancellationToken,

    this: Weak<DataTrack>,
}

struct DataTrackInner {
    subscribed_tracks: HashMap<livekit::ParticipantId, SubscribedDataTrack>,
    subscriber_node_enables: HashSet<livekit::NodeId>,
    demand_started: bool,
    has_subscribers: bool, // last reported to the publisher
    demand_off_timer: Option<Timer>,
    // New: which arming of the demand-off timer is current (see the header)
    demand_off_timer_seq: u64,
}

// What the down track spreader (`sfu/utils`) asks of the down tracks it holds: upstream any
// type with the method will do, here a data track sender is one by these lines.
impl sfuutils::Sender for dyn types::DataTrackSender {
    fn subscriber_id(&self) -> livekit::ParticipantId {
        types::DataTrackSender::subscriber_id(self)
    }
}

impl DataTrack {
    pub fn new(params: DataTrackParams, dti: &livekit::DataTrackInfo) -> Arc<Self> {
        let logger = params
            .logger
            .with_values(&[("name", &dti.name), ("handle", &dti.pub_handle)]);
        let d = Arc::new_cyclic(|this: &Weak<DataTrack>| DataTrack {
            params,
            dti: dti.clone(),
            inner: Mutex::new(DataTrackInner {
                subscribed_tracks: HashMap::new(),
                subscriber_node_enables: HashSet::new(),
                demand_started: false,
                has_subscribers: false,
                demand_off_timer: None,
                demand_off_timer_seq: 0,
            }),
            down_track_spreader: sfuutils::DownTrackSpreader::new(
                sfuutils::DownTrackSpreaderParams {
                    threshold: 20,
                    logger: logger.clone(),
                },
            ),
            stats: DataTrackStats::new(DataTrackStatsParams {
                logger: logger.clone(),
            }),
            logger,
            closed: CancellationToken::new(),
            this: this.clone(),
        });
        infow!(d.logger, "created data track", "dataTrackInfo" => d.dti);
        d
    }

    pub fn close(&self) {
        infow!(self.logger, "closing data track");
        self.closed.cancel();
        {
            let mut inner = self.inner.lock();
            self.stop_demand_off_timer_locked(&mut inner);
        }

        self.stats.close();
        if let Some(bytes_track_stats) = &self.params.bytes_track_stats {
            bytes_track_stats.stop();
        }
    }

    pub fn publisher_id(&self) -> livekit::ParticipantId {
        (self.params.participant_id)()
    }

    pub fn publisher_identity(&self) -> livekit::ParticipantIdentity {
        self.params.participant_identity.clone()
    }

    pub fn to_proto(&self) -> livekit::DataTrackInfo {
        self.dti.clone()
    }

    pub fn pub_handle(&self) -> u16 {
        self.dti.pub_handle as u16
    }

    pub fn id(&self) -> livekit::TrackId {
        livekit::TrackId::from(&self.dti.sid)
    }

    pub fn name(&self) -> String {
        self.dti.name.clone()
    }

    pub fn add_subscriber(
        &self,
        sub: Arc<dyn types::LocalParticipant>,
    ) -> Result<Option<Arc<dyn types::DataDownTrack>>, Error> {
        let mut inner = self.inner.lock();

        if inner.subscribed_tracks.contains_key(&sub.id()) {
            return Err(Error::AlreadySubscribed);
        }

        let handle = sub.get_next_subscribed_data_track_handle();
        if handle == 0 {
            return Err(Error::DataTrackSubscriberHandlesExhausted);
        }
        let bytes_stats = BytesTrackStats::new(
            &sub.get_country(),
            &self.id(),
            &sub.id(),
            {
                // `sub.GetTelemetryListener`: see the header
                let sub = Arc::downgrade(&sub);
                move || -> Arc<dyn types::ParticipantTelemetryListener> {
                    match sub.upgrade() {
                        Some(sub) => sub.get_telemetry_listener(),
                        None => Arc::new(types::NullParticipantTelemetryListener {}),
                    }
                }
            },
            sub.get_stats_reporter_group(),
        );
        let data_down_track = match DataDownTrack::new(DataDownTrackParams {
            logger: sub.get_logger().with_values(&[("trackID", &self.id())]),
            subscriber_id: sub.id(),
            publish_data_track: self.this.clone(),
            handle,
            transport: sub.get_data_track_transport(),
            bytes_track_stats: Some(bytes_stats.clone()),
        }) {
            Ok(data_down_track) => data_down_track,
            Err(err) => {
                bytes_stats.stop();
                return Err(err);
            }
        };

        inner.subscribed_tracks.insert(
            sub.id(),
            SubscribedDataTrack {
                subscriber: sub,
                data_down_track: data_down_track.clone(),
            },
        );
        self.update_demand_locked(&mut inner);
        Ok(Some(data_down_track))
    }

    pub fn remove_subscriber(&self, sub_id: &livekit::ParticipantId) {
        let subscribed_track = {
            let mut inner = self.inner.lock();
            let subscribed_track = inner.subscribed_tracks.remove(sub_id);
            self.update_demand_locked(&mut inner);
            subscribed_track
        };

        if let Some(subscribed_track) = subscribed_track {
            subscribed_track.data_down_track.close();
        }
    }

    pub fn notify_subscription_node(&self, node_id: &livekit::NodeId, enabled: bool) {
        let mut inner = self.inner.lock();

        if !enabled {
            inner.subscriber_node_enables.remove(node_id);
        } else {
            inner.subscriber_node_enables.insert(node_id.clone());
        }
        self.update_demand_locked(&mut inner);
    }

    pub fn clear_subscriber_nodes(&self) {
        let mut inner = self.inner.lock();

        inner.subscriber_node_enables.clear();
        self.update_demand_locked(&mut inner);
    }

    pub fn start_demand_updates(&self) {
        let mut inner = self.inner.lock();

        inner.demand_started = true;
        let wants_data = self.wants_data_locked(&inner);
        self.report_demand_locked(&mut inner, wants_data);
    }

    // StartDemandUpdatesDeferred starts deferred demand updates for a track. Used for cases like whose publisher
    // migrated to this node. The nodes that subscribed to it on the previous node report their demand
    // again once they see the publisher here. Until one does, or until wait passes, the publisher is
    // told the track has subscribers, so it does not stop sending in between.
    pub fn start_demand_updates_deferred(&self, wait: Duration) {
        let mut inner = self.inner.lock();

        inner.demand_started = true;
        self.report_demand_locked(&mut inner, true);
        if !self.wants_data_locked(&inner) {
            self.start_demand_off_timer_locked(
                &mut inner,
                wait.max(self.params.dynacast_pause_delay),
            );
        }
    }

    // ResendDemand repeats the last reported demand, which may have been dropped while the signal connection was down.
    pub fn resend_demand(&self) {
        let mut inner = self.inner.lock();

        if !inner.demand_started {
            return;
        }
        let has_subscribers = inner.has_subscribers;
        self.report_demand_locked(&mut inner, has_subscribers);
    }

    fn wants_data_locked(&self, inner: &DataTrackInner) -> bool {
        !inner.subscribed_tracks.is_empty() || !inner.subscriber_node_enables.is_empty()
    }

    fn update_demand_locked(&self, inner: &mut DataTrackInner) {
        if !inner.demand_started {
            return;
        }

        if self.wants_data_locked(inner) {
            self.stop_demand_off_timer_locked(inner);
            if !inner.has_subscribers {
                self.report_demand_locked(inner, true);
            }
            return;
        }

        if !inner.has_subscribers || inner.demand_off_timer.is_some() {
            return;
        }
        let delay = self.params.dynacast_pause_delay;
        if delay <= Duration::ZERO {
            self.report_demand_locked(inner, false);
            return;
        }
        self.start_demand_off_timer_locked(inner, delay);
    }

    // startDemandOffTimerLocked tells the publisher the track has no subscribers once delay passes,
    // unless it gets one before then.
    fn start_demand_off_timer_locked(&self, inner: &mut DataTrackInner, delay: Duration) {
        self.stop_demand_off_timer_locked(inner);

        // which timer this is (see the header)
        inner.demand_off_timer_seq += 1;
        let seq = inner.demand_off_timer_seq;
        let weak = self.this.clone();
        let timer = time::after_func(delay, move || {
            let Some(d) = weak.upgrade() else {
                return;
            };
            let mut inner = d.inner.lock();

            if inner.demand_off_timer.is_none() || inner.demand_off_timer_seq != seq {
                return;
            }
            inner.demand_off_timer = None;
            if !d.wants_data_locked(&inner) && !d.closed.is_cancelled() {
                d.report_demand_locked(&mut inner, false);
            }
        });
        inner.demand_off_timer = Some(timer);
    }

    fn stop_demand_off_timer_locked(&self, inner: &mut DataTrackInner) {
        if let Some(demand_off_timer) = inner.demand_off_timer.take() {
            demand_off_timer.stop();
        }
    }

    fn report_demand_locked(&self, inner: &mut DataTrackInner, has_subscribers: bool) {
        inner.has_subscribers = has_subscribers;
        debugw!(self.logger, "reporting data track demand", "hasSubscribers" => has_subscribers);
        if self.params.on_demand_changed.is_none() {
            return;
        }
        // the closure holds the track, as the original's does
        let Some(d) = self.this.upgrade() else {
            return;
        };
        let notify = move || {
            if let Some(on_demand_changed) = &d.params.on_demand_changed {
                on_demand_changed(has_subscribers);
            }
        };
        if let Some(demand_notify_queue) = &self.params.demand_notify_queue {
            demand_notify_queue.enqueue(notify);
        } else {
            notify();
        }
    }

    pub fn is_subscriber(&self, sub_id: &livekit::ParticipantId) -> bool {
        let inner = self.inner.lock();

        inner.subscribed_tracks.contains_key(sub_id)
    }

    pub fn get_all_subscribers(&self) -> Vec<livekit::ParticipantId> {
        let inner = self.inner.lock();

        let mut subs = Vec::with_capacity(inner.subscribed_tracks.len());
        for id in inner.subscribed_tracks.keys() {
            subs.push(id.clone());
        }
        subs
    }

    pub fn revoke_disallowed_subscribers(
        &self,
        allowed_subscriber_identities: &[livekit::ParticipantIdentity],
    ) -> Vec<livekit::ParticipantIdentity> {
        let inner = self.inner.lock();
        if inner.subscribed_tracks.is_empty() {
            drop(inner);
            return Vec::new();
        }

        let allowed_set = build_allowed_subscriber_set(
            inner.subscribed_tracks.len(),
            allowed_subscriber_identities,
        );

        let mut disallowed: Option<HashMap<livekit::ParticipantId, livekit::ParticipantIdentity>> =
            None;
        for (sub_id, subscribed_track) in inner.subscribed_tracks.iter() {
            if is_participant_exempt_from_track_permissions_restrictions(
                subscribed_track.subscriber.as_ref(),
            ) {
                continue;
            }

            let sub_identity = subscribed_track.subscriber.identity();
            if !is_subscriber_allowed(
                allowed_subscriber_identities,
                allowed_set.as_ref(),
                &sub_identity,
            ) {
                disallowed
                    .get_or_insert_with(HashMap::new)
                    .insert(sub_id.clone(), sub_identity);
            }
        }
        drop(inner);

        let mut revoked_subscriber_identities = Vec::new();
        for (sub_id, sub_identity) in disallowed.into_iter().flatten() {
            infow!(
                self.logger,
                "revoking data track subscription",
                "subscriber" => sub_identity,
                "subscriberID" => sub_id,
            );
            self.remove_subscriber(&sub_id);
            revoked_subscriber_identities.push(sub_identity);
        }

        revoked_subscriber_identities
    }

    pub fn add_data_down_track(&self, dts: Arc<dyn types::DataTrackSender>) -> Result<(), Error> {
        if self.closed.is_cancelled() {
            return Err(Error::ReceiverClosed);
        }

        if self
            .down_track_spreader
            .has_down_track(&dts.subscriber_id())
        {
            infow!(
                self.logger,
                "subscriberID already exists, replacing data downtrack",
                "subscriberID" => dts.subscriber_id(),
            );
        }

        self.down_track_spreader.store(dts.clone());
        infow!(self.logger, "data downtrack added", "subscriberID" => dts.subscriber_id());
        Ok(())
    }

    pub fn delete_data_down_track(&self, subscriber_id: &livekit::ParticipantId) {
        self.down_track_spreader.free(subscriber_id);
        infow!(self.logger, "data downtrack deleted", "subscriberID" => subscriber_id);
    }

    pub fn handle_packet(&self, data: &[u8], packet: &datatrack::Packet, arrival_time: i64) {
        self.stats.update(packet, arrival_time, data.len());
        if let Some(bytes_track_stats) = &self.params.bytes_track_stats {
            bytes_track_stats.add_bytes(data.len() as u64, false);
            // Not here: AddFrame for the packet that ends a frame (see the header).
        }

        self.down_track_spreader.broadcast(|dts| {
            dts.write_packet(data, packet, arrival_time);
        });
    }
}

impl types::DataTrack for DataTrack {
    fn id(&self) -> livekit::TrackId {
        DataTrack::id(self)
    }

    fn pub_handle(&self) -> u16 {
        DataTrack::pub_handle(self)
    }

    fn name(&self) -> String {
        DataTrack::name(self)
    }

    fn to_proto(&self) -> livekit::DataTrackInfo {
        DataTrack::to_proto(self)
    }

    fn publisher_id(&self) -> livekit::ParticipantId {
        DataTrack::publisher_id(self)
    }

    fn publisher_identity(&self) -> livekit::ParticipantIdentity {
        DataTrack::publisher_identity(self)
    }

    fn add_subscriber(
        &self,
        sub: Arc<dyn types::LocalParticipant>,
    ) -> Result<Option<Arc<dyn types::DataDownTrack>>, Error> {
        DataTrack::add_subscriber(self, sub)
    }

    fn remove_subscriber(&self, participant_id: &livekit::ParticipantId) {
        DataTrack::remove_subscriber(self, participant_id);
    }

    fn is_subscriber(&self, sub_id: &livekit::ParticipantId) -> bool {
        DataTrack::is_subscriber(self, sub_id)
    }

    fn get_all_subscribers(&self) -> Vec<livekit::ParticipantId> {
        DataTrack::get_all_subscribers(self)
    }

    fn revoke_disallowed_subscribers(
        &self,
        allowed_subscriber_identities: &[livekit::ParticipantIdentity],
    ) -> Vec<livekit::ParticipantIdentity> {
        DataTrack::revoke_disallowed_subscribers(self, allowed_subscriber_identities)
    }

    fn notify_subscription_node(&self, node_id: &livekit::NodeId, enabled: bool) {
        DataTrack::notify_subscription_node(self, node_id, enabled);
    }

    fn clear_subscriber_nodes(&self) {
        DataTrack::clear_subscriber_nodes(self);
    }

    fn resend_demand(&self) {
        DataTrack::resend_demand(self);
    }

    fn add_data_down_track(&self, sender: Arc<dyn types::DataTrackSender>) -> Result<(), Error> {
        DataTrack::add_data_down_track(self, sender)
    }

    fn delete_data_down_track(&self, subscriber_id: &livekit::ParticipantId) {
        DataTrack::delete_data_down_track(self, subscriber_id);
    }

    fn handle_packet(&self, data: &[u8], packet: &datatrack::Packet, arrival_time: i64) {
        DataTrack::handle_packet(self, data, packet, arrival_time);
    }

    fn close(&self) {
        DataTrack::close(self);
    }
}

#[cfg(test)]
#[path = "datatrack_test.rs"]
mod datatrack_test;
