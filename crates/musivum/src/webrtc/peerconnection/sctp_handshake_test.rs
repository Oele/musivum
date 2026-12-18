// New for Musivum: a data channel made while the SCTP association is still handshaking opens,
// on either side (the change to `RTCPeerConnection::create_data_channel` in
// third_party/rtc/MUSIVUM.md). The two connections are `rtc`'s own, driven by hand on a clock
// of the test's: what one writes is read by the other at once, so that the channel can be
// made after any datagram of the handshake. It fails on the published crate.

use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use rtc::data_channel::RTCDataChannelId;
use rtc::peer_connection::configuration::RTCConfigurationBuilder;
use rtc::peer_connection::event::{RTCDataChannelEvent, RTCPeerConnectionEvent};
use rtc::peer_connection::state::RTCPeerConnectionState;
use rtc::peer_connection::transport::{CandidateConfig, CandidateHostConfig, RTCIceCandidate};
use rtc::peer_connection::{RTCPeerConnection, RTCPeerConnectionBuilder};
use rtc::sansio::Protocol;
use rtc::shared::{TaggedBytesMut, TransportContext, TransportProtocol};

struct Side {
    pc: RTCPeerConnection,
    addr: SocketAddr,
    connected: bool,
    // the channels this side saw open, its own and the other's, by label
    opened: HashSet<String>,
}

impl Side {
    fn new(port: u16, now: Instant) -> Side {
        let pc = RTCPeerConnectionBuilder::new()
            .with_configuration(RTCConfigurationBuilder::new().build())
            .build(now)
            .unwrap();
        Side {
            pc,
            addr: SocketAddr::from(([127, 0, 0, 1], port)),
            connected: false,
            opened: HashSet::new(),
        }
    }

    fn candidate(&self) -> rtc::peer_connection::transport::RTCIceCandidateInit {
        let candidate = CandidateHostConfig {
            base_config: CandidateConfig {
                network: "udp".to_owned(),
                address: self.addr.ip().to_string(),
                port: self.addr.port(),
                component: 1,
                ..Default::default()
            },
            ..Default::default()
        }
        .new_candidate_host()
        .unwrap();
        RTCIceCandidate::from(&candidate).to_json().unwrap()
    }

    fn events(&mut self) {
        while let Some(event) = self.pc.poll_event() {
            match event {
                RTCPeerConnectionEvent::OnConnectionStateChangeEvent(state) => {
                    if state == RTCPeerConnectionState::Connected {
                        self.connected = true;
                    }
                }
                RTCPeerConnectionEvent::OnDataChannel(RTCDataChannelEvent::OnOpen(id)) => {
                    let label = self.label(id);
                    self.opened.insert(label);
                }
                _ => {}
            }
        }
        while self.pc.poll_read().is_some() {}
    }

    fn label(&mut self, id: RTCDataChannelId) -> String {
        self.pc.data_channel(id).unwrap().label().to_owned()
    }
}

/// Moves one datagram, the oldest, from one side to the other, and gives both what they
/// have to say. Whether there was one to move.
fn deliver_one(
    queue: &mut VecDeque<(bool, BytesMut)>,
    a: &mut Side,
    b: &mut Side,
    now: Instant,
) -> bool {
    collect(queue, a, b);
    let Some((to_b, message)) = queue.pop_front() else {
        return false;
    };
    let (from, to) = if to_b { (&*a, &mut *b) } else { (&*b, &mut *a) };
    to.pc
        .handle_read(TaggedBytesMut {
            now,
            transport: TransportContext {
                local_addr: to.addr,
                peer_addr: from.addr,
                ecn: None,
                transport_protocol: TransportProtocol::UDP,
            },
            message,
        })
        .unwrap();
    a.events();
    b.events();
    collect(queue, a, b);
    true
}

fn collect(queue: &mut VecDeque<(bool, BytesMut)>, a: &mut Side, b: &mut Side) {
    while let Some(msg) = a.pc.poll_write() {
        queue.push_back((true, msg.message));
    }
    while let Some(msg) = b.pc.poll_write() {
        queue.push_back((false, msg.message));
    }
}

/// Lets time pass to the next timer of either side.
fn tick(a: &mut Side, b: &mut Side, now: &mut Instant) {
    let next = [a.pc.poll_timeout(), b.pc.poll_timeout()]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(*now + Duration::from_millis(10));
    *now = next.max(*now + Duration::from_millis(1));
    a.pc.handle_timeout(*now).unwrap();
    b.pc.handle_timeout(*now).unwrap();
    a.events();
    b.events();
}

/// The offerer (`a`) and the answerer (`b`) with a channel made before the offer, connected
/// as far as ICE and DTLS; the SCTP association is not up yet on either side.
fn connected_pair(now: &mut Instant) -> (Side, Side, VecDeque<(bool, BytesMut)>) {
    let mut a = Side::new(39_591, *now);
    let mut b = Side::new(39_592, *now);
    a.pc.create_data_channel("before", None).unwrap();
    let offer = a.pc.create_offer(None).unwrap();
    a.pc.set_local_description(*now, offer.clone()).unwrap();
    b.pc.set_remote_description(*now, offer).unwrap();
    let answer = b.pc.create_answer(None).unwrap();
    b.pc.set_local_description(*now, answer.clone()).unwrap();
    a.pc.set_remote_description(*now, answer).unwrap();
    let (candidate_a, candidate_b) = (a.candidate(), b.candidate());
    a.pc.add_local_candidate(candidate_a.clone()).unwrap();
    b.pc.add_local_candidate(candidate_b.clone()).unwrap();
    a.pc.add_remote_candidate(candidate_b).unwrap();
    b.pc.add_remote_candidate(candidate_a).unwrap();
    a.events();
    b.events();

    let mut queue = VecDeque::new();
    let deadline = *now + Duration::from_secs(30);
    while !(a.connected && b.connected) {
        assert!(*now < deadline, "the two sides did not connect");
        if !deliver_one(&mut queue, &mut a, &mut b, *now) {
            tick(&mut a, &mut b, now);
        }
    }
    (a, b, queue)
}

/// Makes a channel on one side after the `k`-th datagram that crosses once both sides are
/// connected, then runs until it is open on both sides.
fn channel_made_after(k: usize, on_offerer: bool) {
    let mut now = Instant::now();
    let (mut a, mut b, mut queue) = connected_pair(&mut now);
    for _ in 0..k {
        if !deliver_one(&mut queue, &mut a, &mut b, now) {
            tick(&mut a, &mut b, &mut now);
        }
    }
    let maker = if on_offerer { &mut a } else { &mut b };
    maker.pc.create_data_channel("after", None).unwrap();

    let deadline = now + Duration::from_secs(30);
    while !(a.opened.contains("after") && b.opened.contains("after")) {
        assert!(
            now < deadline,
            "a channel made by the {} after datagram {k} of the handshake did not open \
             (offerer saw {:?}, answerer saw {:?})",
            if on_offerer { "offerer" } else { "answerer" },
            a.opened,
            b.opened
        );
        if !deliver_one(&mut queue, &mut a, &mut b, now) {
            tick(&mut a, &mut b, &mut now);
        }
    }
    assert!(a.opened.contains("before") && b.opened.contains("before"));
}

#[test]
fn test_a_data_channel_made_during_the_sctp_handshake_opens() {
    // The SCTP handshake takes four datagrams (INIT, INIT ACK, COOKIE ECHO, COOKIE ACK), the
    // first of which may still be on its way when both sides report connected; a few more
    // cover the "before" channel's DCEP handshake after it.
    for k in 0..10 {
        channel_made_after(k, true);
        channel_made_after(k, false);
    }
}
