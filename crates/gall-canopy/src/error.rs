#![forbid(unsafe_code)]

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

/// Wraps `gall::error::Error` and maps it to an HTTP response.
pub struct CanopyError(pub gall::error::Error);

impl From<gall::error::Error> for CanopyError {
    fn from(e: gall::error::Error) -> Self {
        Self(e)
    }
}

impl IntoResponse for CanopyError {
    fn into_response(self) -> Response {
        let (status, msg) = match &self.0 {
            gall::error::Error::InvalidArgument(m) => (StatusCode::BAD_REQUEST, m.clone()),
            gall::error::Error::Policy(m) => (StatusCode::FORBIDDEN, m.clone()),
            gall::error::Error::Unsupported(m) => (StatusCode::NOT_IMPLEMENTED, m.clone()),
            gall::error::Error::Index(m) => (StatusCode::CONFLICT, m.clone()),
            other => (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
        };
        let body = serde_json::json!({ "error": msg });
        (status, axum::Json(body)).into_response()
    }
}
