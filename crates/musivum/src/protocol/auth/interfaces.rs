// Ported from LiveKit's protocol, auth/interfaces.go at v1.56.1-0.20261208141146-21c02abf2b6c.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the errors of the package are one enum, which also
// carries what the original passes on from its JWT and YAML libraries, and the two errors
// that `verifier.go` wraps with what it found (`fmt.Errorf("%w: ...")`) carry that; a key is
// bytes where the original takes `interface{}`. The generated fakes (`authfakes`) are not
// ported.

use super::grants::ClaimGrants;
use super::jwt;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("missing API key or secret key")]
    KeysMissing,

    /// ErrKeyAlgorithmMismatch, with the algorithm the key requires and the one the token
    /// uses.
    #[error("token signing algorithm does not match the API key: key requires {0}, token uses {1}")]
    KeyAlgorithmMismatch(String, String),
    /// ErrUnsupportedKeyVersion, with the version.
    #[error("unsupported API key version: {0}")]
    UnsupportedKeyVersion(i64),
    #[error("invalid API key public key")]
    InvalidPublicKey,
    #[error("token kid header does not match its issuer")]
    KeyIdMismatch,
    #[error("token typ header does not match the API key version")]
    TokenTypeMismatch,

    // ErrSensitiveCredentials of grants.go
    #[error("room configuration should not contain sensitive credentials")]
    SensitiveCredentials,
    /// What the JWT library says of a token it does not take: `jwt.ErrTokenMalformed` and
    /// the others, which the original returns as they are.
    #[error(transparent)]
    Jwt(#[from] jwt::Error),
    /// The claims could not be written as JSON.
    #[error("{0}")]
    Json(String),
    /// What the YAML decoder says of a key file.
    #[error("yaml: {0}")]
    Yaml(String),
    /// A key file without a document in it, for which the YAML decoder of the original
    /// returns `io.EOF`.
    #[error("EOF")]
    Eof,
}

// As in the original, nothing in this package is a TokenVerifier: `Verify` of
// `APIKeyTokenVerifier` gives the registered claims too, which this one does not. The
// original has a generated fake of it.
pub trait TokenVerifier: Send + Sync {
    fn identity(&self) -> String;
    fn verify(&self, key: &[u8]) -> Result<ClaimGrants, Error>;
}

pub trait KeyProvider: Send + Sync {
    fn get_secret(&self, key: &str) -> String;
    fn num_keys(&self) -> usize;
}
