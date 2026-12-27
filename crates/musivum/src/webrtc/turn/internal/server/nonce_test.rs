// Ported from pion/turn, internal/server/nonce_test.go at v5.1.3.
// Copyright (c) The Pion community <https://pion.ly>. Licensed under the MIT License.
// Changes: translated from Go to Rust. The test of a nonce that is too long is new.

use super::*;
use crate::webrtc::turn::internal::server::new_short_nonce_hash;

#[test]
fn test_nonce_hash() {
    // generated hashes validate
    {
        let h = new_nonce_hash().unwrap();
        let nonce = h.generate().unwrap();
        assert!(h.validate(&nonce).is_ok(), "generated hashes validate");
    }

    // generated short hashes validate
    for i in 1..=8 {
        let h = new_short_nonce_hash(i * 4)
            .unwrap_or_else(|e| panic!("nonce init at size {}: {e}", i * 4));
        let nonce = h
            .generate()
            .unwrap_or_else(|e| panic!("generate at size {}: {e}", i * 4));
        assert!(h.validate(&nonce).is_ok(), "decode at size {}", i * 4);
    }
}

// Musivum: a nonce longer than any the server makes is refused without decoding it (see
// short_nonce.rs). The zeros in front do not change the number, so only the length is wrong.
#[test]
fn a_nonce_that_is_too_long_is_not_decoded() {
    for hmac_len in [2, 12, 32] {
        let h = new_short_nonce_hash(hmac_len).unwrap();
        let nonce = h.generate().unwrap();
        assert!(h.validate(&nonce).is_ok(), "{hmac_len}");
        assert!(h.validate(&format!("0{nonce}")).is_ok(), "{hmac_len}");

        let long = format!("{}{nonce}", "0".repeat(1500));
        assert!(
            matches!(h.validate(&long), Err(Error::InvalidNonce)),
            "{hmac_len}"
        );
    }
}
