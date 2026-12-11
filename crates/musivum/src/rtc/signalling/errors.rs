// Ported from LiveKit, pkg/rtc/signalling/errors.go at v1.14.0.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the errors are one enum, the one of the package. Those
// that are psrpc errors upstream say their code with `psrpc_code`, which the service's
// `psrpc_error` takes (as Go's `errors.As` finds the psrpc error). `LkAttributesExceedsLimits`
// is participant.go's `errLKAttributesExceedsLimits`, which wraps `ErrAttributesExceedsLimits`
// (`fmt.Errorf("%w: lk. attributes", ...)`): a variant of its own here, with the text and the
// psrpc code of the wrapped error, which `is` takes for the one it wraps, as `errors.Is` does.

use crate::routing::PsrpcErrorCode;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid message type")]
    InvalidMessageType,
    #[error("name length exceeds limits")]
    NameExceedsLimits,
    #[error("metadata size exceeds limits")]
    MetadataExceedsLimits,
    #[error("attributes size exceeds limits")]
    AttributesExceedsLimits,
    // participant.go: errLKAttributesExceedsLimits (see the header)
    #[error("attributes size exceeds limits: lk. attributes")]
    LkAttributesExceedsLimits,
    #[error("update own metadata not allowed")]
    UpdateOwnMetadataNotAllowed,
}

impl Error {
    /// The code of the psrpc error the error is upstream (`psrpc.NewErrorf`); `None` for an
    /// error that is not one (`errors.New`).
    pub fn psrpc_code(&self) -> Option<PsrpcErrorCode> {
        match self {
            Error::NameExceedsLimits
            | Error::MetadataExceedsLimits
            | Error::AttributesExceedsLimits
            | Error::LkAttributesExceedsLimits => Some(PsrpcErrorCode::InvalidArgument),
            Error::InvalidMessageType | Error::UpdateOwnMetadataNotAllowed => None,
        }
    }

    /// Go's `errors.Is(err, target)`: the error is the target, or wraps it.
    pub fn is(&self, target: &Error) -> bool {
        self == target
            || matches!(
                (self, target),
                (
                    Error::LkAttributesExceedsLimits,
                    Error::AttributesExceedsLimits
                )
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // New for musivum: the limits a participant's update exceeds are invalid arguments, which
    // psrpc carries to the room service (and its client) as such.
    #[test]
    fn exceeded_limits_are_invalid_arguments() {
        for err in [
            Error::NameExceedsLimits,
            Error::MetadataExceedsLimits,
            Error::AttributesExceedsLimits,
            Error::LkAttributesExceedsLimits,
        ] {
            assert_eq!(Some(PsrpcErrorCode::InvalidArgument), err.psrpc_code());
            // as the room manager returns it
            let service_err = crate::service::Error::from(crate::rtc::Error::from(err.clone()));
            assert_eq!(
                crate::routing::PsrpcError::new(PsrpcErrorCode::InvalidArgument, err.to_string()),
                crate::routing::PsrpcError::from(service_err)
            );
        }
        assert_eq!(None, Error::UpdateOwnMetadataNotAllowed.psrpc_code());
    }
}
