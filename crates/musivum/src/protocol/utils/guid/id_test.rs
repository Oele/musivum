// Ported from LiveKit's protocol, utils/guid/id_test.go at
// v1.56.1-0.20261208141146-21c02abf2b6c.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. `TestHash` is not ported, because `Hash` is not (see
// `id.rs`). `BenchmarkNew` is left out. `FuzzUnmarshal` and `FuzzMarshal` run their seed
// corpus, which is what `go test` does with them without `-fuzz`. The tests after
// `test_is_valid_with_prefix` are new and say so.

use std::collections::VecDeque;
use std::convert::Infallible;

use rand::TryRng;

use super::*;

#[test]
fn test_marshal_unmarshal() {
    let id0 = livekit::TrackId::from(new(TRACK_PREFIX));
    let b0 = marshal(&id0);
    let id1 = unmarshal::<livekit::TrackId>(b0);
    let b1 = marshal(&id1);
    assert_eq!(id0, id1);
    assert_eq!(b0, b1);
}

#[test]
fn test_marshal_append() {
    let id0 = livekit::RoomId::from(new(ROOM_PREFIX));
    let id1 = livekit::RoomId::from(new(ROOM_PREFIX));
    let mut b = Vec::new();
    b = marshal_append(b, &id0);
    b = marshal_append(b, &id1);
    assert_eq!(
        id0,
        unmarshal::<livekit::RoomId>(b[0..9].try_into().unwrap())
    );
    assert_eq!(
        id1,
        unmarshal::<livekit::RoomId>(b[9..18].try_into().unwrap())
    );
}

#[test]
fn test_marshal_invalid_id() {
    for id in [
        "".to_string(),
        TRACK_PREFIX.to_string(),
        TRACK_PREFIX.to_string() + "abc",
        TRACK_PREFIX.to_string() + "01IOl01IOl01",
        "TR_ABCDEFGHIJ".to_string(),
    ] {
        let id = livekit::TrackId::from(id.as_str());
        assert_eq!(invalid_block(), marshal(&id), "{id:?}");
        assert_eq!(
            vec![0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            marshal_append(vec![0], &id),
            "{id:?}"
        );
        assert_eq!(
            livekit::TrackId::from(""),
            unmarshal::<livekit::TrackId>(marshal(&id)),
            "{id:?}"
        );
    }
}

#[test]
fn test_unmarshal_invalid_block() {
    // a block that is shorter is padded with zeros, as a Go array literal is
    fn block(b: &[u8]) -> GuidBlock {
        let mut block = GuidBlock::default();
        block[..b.len()].copy_from_slice(b);
        block
    }

    for b in [
        block(&[0xff]),
        block(&[0x03, 0x90]),
        block(&[0, 0, 57]),
        block(&[0, 0, 0, 0, 0, 0, 0xe4]),
        block(&[0, 0, 0, 0, 0, 0, 0, 0, 0x39]),
        invalid_block(),
    ] {
        assert_eq!(
            livekit::TrackId::from(""),
            unmarshal::<livekit::TrackId>(b),
            "{b:?}"
        );
    }
    assert_eq!(
        livekit::TrackId::from((TRACK_PREFIX.to_string() + "22222222222z").as_str()),
        unmarshal::<livekit::TrackId>(block(&[0, 0, 0, 0, 0, 0, 0, 0, 0x38]))
    );
    assert_eq!(
        livekit::TrackId::from((TRACK_PREFIX.to_string() + "222222222222").as_str()),
        unmarshal::<livekit::TrackId>(GuidBlock::default())
    );
}

#[test]
fn fuzz_unmarshal() {
    let seeds: [Vec<u8>; 3] = [
        vec![0; 9],
        vec![0xff; 9],
        vec![0, 0, 0, 0, 0, 0, 0, 0, 0x38],
    ];
    for data in seeds {
        let mut b = GuidBlock::default();
        let n = b.len().min(data.len());
        b[..n].copy_from_slice(&data[..n]);
        let id = unmarshal::<livekit::ParticipantId>(b);
        if !id.is_empty() {
            assert_eq!(b, marshal(&id));
        }
    }
}

#[test]
fn fuzz_marshal() {
    for s in [String::new(), "RM_abc".to_string(), new(ROOM_PREFIX)] {
        let b = marshal(&livekit::RoomId::from(s.as_str()));
        if b == invalid_block() {
            continue;
        }
        assert_eq!(
            livekit::RoomId::from((ROOM_PREFIX.to_string() + &s[s.len() - SIZE..]).as_str()),
            unmarshal::<livekit::RoomId>(b)
        );
    }
}

// `TestHash` is not ported: it expects the id that Go's `math/rand/v2.ChaCha8` gives when it
// is seeded with the SHA-256 of "test", and `Hash` is left out together with that generator.

#[test]
fn test_is_valid_id() {
    assert!(is_valid_id("A_SFo4igEG5Dg5"));
    assert!(is_valid_id("NM_OJOHANNESBURG1A_K6SMQw2ZCZyB"));
    assert!(!is_valid_id("A_A_A_SFo4igEG5Dg5"));
    assert!(!is_valid_id("_A_SFo4igEG5Dg5"));
    assert!(!is_valid_id("_SFo4igEG5Dg5"));
    assert!(!is_valid_id("SFo4igEG5Dg5"));
}

#[test]
fn test_is_valid_with_prefix() {
    assert!(is_valid_with_prefix(
        AGENT_THREAD_PREFIX,
        &new(AGENT_THREAD_PREFIX)
    ));

    let body = new("");
    let mut invalid: Vec<(String, String)> = vec![
        ("wrong prefix".into(), ROOM_PREFIX.to_string() + &body),
        ("missing prefix".into(), body.clone()),
        (
            "11 chars".into(),
            AGENT_THREAD_PREFIX.to_string() + &body[..SIZE - 1],
        ),
        (
            "13 chars".into(),
            AGENT_THREAD_PREFIX.to_string() + &body + "A",
        ),
        ("empty".into(), String::new()),
        ("prefix only".into(), AGENT_THREAD_PREFIX.to_string()),
        (
            "hex".into(),
            AGENT_THREAD_PREFIX.to_string() + "0123456789ab",
        ),
    ];
    for c in "01lIO_".chars() {
        invalid.push((
            format!("char {c}"),
            AGENT_THREAD_PREFIX.to_string() + &body[..SIZE - 1] + &c.to_string(),
        ));
    }
    for (name, id) in invalid {
        assert!(!is_valid_with_prefix(AGENT_THREAD_PREFIX, &id), "{name}");
    }
}

// New for musivum: the edges of the pattern, which the original leaves to the regular
// expression.
#[test]
fn the_pattern_of_an_id_is_matched_to_its_ends() {
    // a group has 1 to 16 characters, the last part 0 to 12
    assert!(is_valid_id("A_"));
    assert!(is_valid_id("1234567890123456_123456789012"));
    assert!(!is_valid_id("12345678901234567_123456789012"));
    assert!(!is_valid_id("1234567890123456_1234567890123"));
    assert!(!is_valid_id(""));
    assert!(!is_valid_id("_"));
    assert!(!is_valid_id("A_B_C_"));
    assert!(!is_valid_id("A-B_abc"));
    assert!(!is_valid_id("A_abc\n"));
    assert!(!is_valid_id("A_äbc"));
}

// New for musivum: an id is its prefix and twelve characters of the alphabet, and no two are
// the same.
#[test]
fn a_new_id_is_a_prefix_and_twelve_characters() {
    let mut seen = std::collections::HashSet::new();
    for prefix in [TRACK_PREFIX, PARTICIPANT_PREFIX, DATA_TRACK_PREFIX, ""] {
        for _ in 0..1000 {
            let id = new(prefix);
            assert_eq!(prefix.len() + SIZE, id.len());
            assert!(id.starts_with(prefix));
            assert!(
                id[prefix.len()..].bytes().all(|c| B57_CHARS.contains(&c)),
                "{id}"
            );
            assert!(seen.insert(id));
        }
    }
    // another thread has a generator of its own
    let other = std::thread::spawn(|| new(TRACK_PREFIX)).join().unwrap();
    assert!(seen.insert(other));
}

// New for musivum: a generator that gives the numbers the test chooses.
struct Numbers(VecDeque<u64>);

impl TryRng for Numbers {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Infallible> {
        unreachable!("an id is made of 64 bit numbers")
    }

    fn try_next_u64(&mut self) -> Result<u64, Infallible> {
        Ok(self.0.pop_front().expect("a number is left"))
    }

    fn try_fill_bytes(&mut self, _dst: &mut [u8]) -> Result<(), Infallible> {
        unreachable!("an id is made of 64 bit numbers")
    }
}

// Ten groups of six bits, the first in the lowest bits, with the four bits that are left set.
fn number(groups: [u64; 10]) -> u64 {
    let mut r = 0xf << 60;
    for (i, group) in groups.into_iter().enumerate() {
        assert!(group < 64);
        r |= group << (6 * i);
    }
    r
}

// New for musivum: how the characters of an id are taken from the random numbers: six bits
// at a time from the low end, ten times for each number, and a value that the alphabet has no
// character for is passed over.
#[test]
fn the_characters_of_an_id_are_six_bits_each_of_the_random_numbers() {
    let mut g = GuidGenerator {
        rng: Numbers(VecDeque::from([
            number([0, 1, 56, 57, 63, 2, 58, 3, 4, 5]),
            number([60, 6, 7, 8, 9, 10, 11, 12, 13, 14]),
            number([15; 10]),
            number([16; 10]),
        ])),
    };
    assert_eq!("TR_23z456789ABC", g.new(TRACK_PREFIX));
    // what is left of the second number is not used for the next id
    assert_eq!(2, g.rng.0.len());
    assert_eq!("HHHHHHHHHHJJ", g.new(""));
    assert_eq!(0, g.rng.0.len());
}

// New for musivum: values the original gives (run at the pin).
#[test]
fn hashed_ids_and_blocks_are_the_ones_the_original_gives() {
    assert_eq!("JcA2vCJGgV57ftKZaYp18y9RzRb", hashed_id(""));
    assert_eq!("Tv7LYew0jc65QgJOMdzYZu8HVKV", hashed_id("test"));
    assert_eq!("lVdzxQBzHYHofEd5YyJiyXEbd3C", hashed_id("livekit"));
    assert_eq!(
        "OAIYW2mAr97Gt1yYPILkPZmc8HD",
        hashed_id("a-somewhat-longer-identifier@example.org")
    );

    let id = livekit::TrackId::from("TR_SFo4igEG5Dg5");
    let block = marshal(&id);
    assert_eq!(
        [0x60, 0xdb, 0x42, 0xa2, 0x63, 0x0e, 0x0c, 0xb9, 0x83],
        block
    );
    assert_eq!(id, unmarshal::<livekit::TrackId>(block));
    assert_eq!(
        livekit::ParticipantId::from("PA_SFo4igEG5Dg5"),
        unmarshal::<livekit::ParticipantId>(block)
    );
}
