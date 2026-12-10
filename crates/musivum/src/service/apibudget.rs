// Ported from LiveKit, pkg/service/apibudget.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust, for any HTTP server, as the rest of the package. The
// guard (`ApiDecodeGuard`) is not a middleware that reads the body itself: `checks` says
// whether it reads a request's body, and `serve_http` takes the body the server read and
// gives the response to a body over the budget (`twirp.WriteError`), or `None` to pass the
// request on as it came. A server runs it after the body limiter and the authentication, as
// upstream (`musivum_server`'s `new_http_handler`); a body it cannot read is passed on with
// that error, which Twirp reports. The methods are those of the protocol's descriptors
// (`livekit::descriptor_pool`, Go's `protoregistry.GlobalFiles`).
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

use http::request::Parts;
use http::{HeaderValue, Method, Response};
use prost_reflect::MessageDescriptor;

use super::{TwirpErrorCode, marshal_error_to_json, new_error, server_http_status_from_error_code};
use crate::protocol::livekit;
use crate::utils as sutils;

// newAPIDecodeGuard checks a Twirp request body against the decode budget
// before Twirp decodes it. Only a body over the budget is rejected. Every other
// request, including a malformed or unauthenticated one, reaches Twirp
// unchanged, so its response does not change.
pub fn new_api_decode_guard(size_limit: i64) -> ApiDecodeGuard {
    ApiDecodeGuard { size_limit }
}

pub struct ApiDecodeGuard {
    size_limit: i64,
}

// How a body is checked: Twirp selects the decoder by media type, so the check does too.
enum Decoder {
    Protobuf,
    Json,
}

impl ApiDecodeGuard {
    fn decoder(&self, r: &Parts) -> Option<(MessageDescriptor, Decoder)> {
        let input = twirp_method_input(r)?;

        // Twirp selects the decoder by media type, so the check does too.
        let mut header = r
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if let Some(i) = header.find(';') {
            header = &header[..i];
        }
        match header.trim().to_lowercase().as_str() {
            "application/protobuf" => Some((input, Decoder::Protobuf)),
            "application/json" => Some((input, Decoder::Json)),
            _ => None,
        }
    }

    /// Whether the guard checks the request, and so reads its body.
    pub fn checks(&self, r: &Parts) -> bool {
        self.decoder(r).is_some()
    }

    /// The guard's answer to a request whose body was read: the Twirp error of a body over the
    /// budget, or `None` to pass the request on.
    pub fn serve_http(&self, r: &Parts, data: &[u8]) -> Option<Response<Vec<u8>>> {
        let (input, decoder) = self.decoder(r)?;
        let res = match decoder {
            Decoder::Protobuf => sutils::decode_budget(self.size_limit).validate(data, &input),
            Decoder::Json => sutils::validate_proto_json_bounded(data, &input, self.size_limit),
        };
        match res {
            Err(err) if err == sutils::ERR_MESSAGE_COMPLEXITY => {
                Some(write_error(TwirpErrorCode::Malformed, &err.to_string()))
            }
            _ => None,
        }
    }
}

// twirp.WriteError(w, twirp.NewError(code, msg)): the status of the code and the error in
// JSON.
fn write_error(code: TwirpErrorCode, msg: &str) -> Response<Vec<u8>> {
    let twerr = new_error(code, msg);
    let body = marshal_error_to_json(&twerr);
    let mut resp = Response::new(Vec::new());
    *resp.status_mut() = server_http_status_from_error_code(twerr.code());
    let headers = resp.headers_mut();
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(http::header::CONTENT_LENGTH, HeaderValue::from(body.len()));
    *resp.body_mut() = body;
    resp
}

// twirpMethodInput returns the input message of the Twirp method that r calls,
// or nil when r does not call a known method. Like Twirp, it takes the service
// and method from the last two path segments, so every path that Twirp serves
// is checked.
pub fn twirp_method_input(r: &Parts) -> Option<MessageDescriptor> {
    if r.method != Method::POST || !r.uri.path().starts_with("/twirp/") {
        return None;
    }
    let parts: Vec<&str> = r.uri.path().split('/').collect();
    let service = livekit::descriptor_pool().get_service_by_name(parts[parts.len() - 2])?;
    let method = service
        .methods()
        .find(|m| m.name() == parts[parts.len() - 1])?;
    Some(method.input())
}

#[cfg(test)]
#[path = "apibudget_test.rs"]
mod apibudget_test;
