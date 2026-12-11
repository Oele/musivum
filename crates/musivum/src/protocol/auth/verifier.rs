// Ported from LiveKit's protocol, auth/verifier.go at v1.56.1-0.20261208141146-21c02abf2b6c.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The JWT library of the original is `jwt.rs`. The key
// is bytes or text where the original takes `interface{}`: an empty key of either kind is
// `Error::KeysMissing` (the original says that of nil and of the empty string only, and
// finds the signature invalid for empty bytes). `VerifyWithKey` takes the key by reference;
// its version is an `i64`, Go's `int`.

use serde_json::Value;

use super::accesstoken::TokenClaims;
use super::grants::ClaimGrants;
use super::interfaces::Error;
use super::jwt::{self, RegisteredClaims};
use crate::go::time::{self, Duration};

// matches go-jose's previous DefaultLeeway for validation tolerance.
const TOKEN_LEEWAY: Duration = time::MINUTE;

// TokenTypeV2 is the typ header of a token signed with a version 2 key.
pub const TOKEN_TYPE_V2: &str = "livekit-v2+jwt";

// Parsing runs before the key is known, so it allows both. The key picks one.
// (allowedSigningMethods of the original: unverifiedParser of the original is
// jwt::parse_unverified, and a parser looks at the methods it was told are valid only when it
// also verifies.)

// VerificationKey is what a key record gives the verifier.
//
// Do not use version 2 keys yet: no LiveKit server or SDK supports them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VerificationKey {
    pub version: i64,        // 1: HS256 with Secret, 2: EdDSA with PublicKey
    pub secret: String,      // version 1
    pub public_key: Vec<u8>, // version 2
}

pub struct ApiKeyTokenVerifier {
    raw: String,
    identity: String,
    api_key: String,
    alg: String,
    key_id: String, // kid header
    typ: String,    // typ header
}

// ParseAPIToken parses an encoded JWT token without verifying its signature.
// The signature is verified later by Verify or VerifyWithKey, which require the key.
pub fn parse_api_token(raw: &str) -> Result<ApiKeyTokenVerifier, Error> {
    let token = jwt::parse_unverified::<RegisteredClaims>(raw)?;
    let claims = token.claims;

    let header_string = |name: &str| {
        token
            .header
            .get(name)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let mut v = ApiKeyTokenVerifier {
        raw: raw.to_string(),
        api_key: claims.issuer,
        identity: claims.subject,
        alg: token.method.clone(),
        key_id: String::new(),
        typ: String::new(),
    };
    v.key_id = header_string("kid");
    v.typ = header_string("typ");
    if v.identity.is_empty() {
        v.identity = claims.id;
    }
    Ok(v)
}

impl ApiKeyTokenVerifier {
    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    pub fn identity(&self) -> &str {
        &self.identity
    }

    // Verify verifies a token of a version 1 key: HS256 with the API secret.
    pub fn verify(&self, key: impl AsRef<[u8]>) -> Result<(RegisteredClaims, ClaimGrants), Error> {
        let key = key.as_ref();
        if key.is_empty() {
            return Err(Error::KeysMissing);
        }
        self.verify_method(jwt::SIGNING_METHOD_HS256, key)
    }

    // VerifyWithKey picks the algorithm from the key, never from the token header:
    // HS256 with the secret for version 1, EdDSA with the public key for version 2.
    // A version 2 token must also name the API key in its kid header and have the
    // type TokenTypeV2.
    pub fn verify_with_key(
        &self,
        k: &VerificationKey,
    ) -> Result<(RegisteredClaims, ClaimGrants), Error> {
        match k.version {
            1 => {
                if k.secret.is_empty() {
                    return Err(Error::KeysMissing);
                }
                self.verify_method(jwt::SIGNING_METHOD_HS256, k.secret.as_bytes())
            }
            2 => {
                if k.public_key.is_empty() {
                    return Err(Error::KeysMissing);
                }
                if k.public_key.len() != jwt::ED25519_PUBLIC_KEY_SIZE {
                    return Err(Error::InvalidPublicKey);
                }
                let (claims, grants) =
                    self.verify_method(jwt::SIGNING_METHOD_ED_DSA, &k.public_key)?;
                if self.key_id != self.api_key {
                    return Err(Error::KeyIdMismatch);
                }
                if self.typ != TOKEN_TYPE_V2 {
                    return Err(Error::TokenTypeMismatch);
                }
                Ok((claims, grants))
            }
            version => Err(Error::UnsupportedKeyVersion(version)),
        }
    }

    // verify of the original, which Go tells from Verify by its case.
    fn verify_method(
        &self,
        method: &str,
        key: &[u8],
    ) -> Result<(RegisteredClaims, ClaimGrants), Error> {
        if self.alg != method {
            return Err(Error::KeyAlgorithmMismatch(
                method.to_string(),
                self.alg.clone(),
            ));
        }

        let parser = jwt::Parser {
            valid_methods: &[method],
            issuer: &self.api_key,
            leeway: TOKEN_LEEWAY,
            // Without this, a token carrying no exp claim passes validation and
            // never expires. First-party SDKs always set exp, but any hand-rolled
            // or third-party minter that forgets it silently mints a permanent
            // credential.
            expiration_required: true,
        };
        let mut claims = parser.parse_with_claims::<TokenClaims>(&self.raw, key)?;

        claims.claim_grants.identity = self.identity.clone();
        Ok((claims.registered_claims, claims.claim_grants))
    }
}

#[cfg(test)]
#[path = "verifier_test.rs"]
mod verifier_test;
