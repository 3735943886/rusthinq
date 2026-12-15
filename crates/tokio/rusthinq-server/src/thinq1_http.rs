//! ThinQ1 XML endpoints. Metadata is an observation for L6, never a local device registry.
use crate::{
    mqtt::Clock,
    tls::{LocalFuture, LocalService, Transport},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use rusthinq_protocol::{
    provisioning::Unread,
    thinq1_http::{self, Head, Reply},
};
use std::{convert::Infallible, io, sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};
#[derive(Clone, Debug)]
pub struct Config {
    pub max_body: usize,
    pub metadata_capacity: usize,
    pub request_timeout: Duration,
    pub connection_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            max_body: thinq1_http::MAX_BODY,
            metadata_capacity: 64,
            request_timeout: Duration::from_secs(10),
            connection_timeout: Duration::from_secs(30),
        }
    }
}
pub use rusthinq_broker::Metadata;
#[derive(Clone)]
pub struct Service {
    config: Config,
    clock: Arc<dyn Clock>,
    metadata: mpsc::Sender<Metadata>,
}
impl Service {
    pub fn new(
        config: Config,
        clock: Arc<dyn Clock>,
    ) -> io::Result<(Self, mpsc::Receiver<Metadata>)> {
        if config.max_body == 0
            || config.max_body > thinq1_http::MAX_BODY
            || config.metadata_capacity == 0
            || config.request_timeout.is_zero()
            || config.connection_timeout.is_zero()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid ThinQ1 HTTP configuration",
            ));
        }
        let (metadata, receive) = mpsc::channel(config.metadata_capacity);
        Ok((
            Self {
                config,
                clock,
                metadata,
            },
            receive,
        ))
    }
    pub(crate) async fn request(&self, request: Request<Incoming>) -> Response<Full<Bytes>> {
        let header = |name| {
            request
                .headers()
                .get(name)
                .map(|value: &hyper::header::HeaderValue| value.to_str().unwrap_or(""))
        };
        let length = header(hyper::header::CONTENT_LENGTH.as_str()).and_then(|v| v.parse().ok());
        let head = thinq1_http::head(
            request.method().as_str(),
            request.uri().path(),
            header("x-lgedm-deviceid"),
            header("x-lgedm-devicetype"),
            length,
            self.config.max_body,
        );
        let pending = match head {
            Head::Reply(reply) => return response(reply),
            Head::Body(pending) => pending,
        };
        let read = timeout(
            self.config.request_timeout,
            Limited::new(request.into_body(), self.config.max_body).collect(),
        )
        .await;
        let bytes = match read {
            Ok(Ok(body)) => Ok(body.to_bytes()),
            Ok(Err(error)) if error.is::<http_body_util::LengthLimitError>() => {
                Err(Unread::TooLarge)
            }
            Ok(Err(_)) => Err(Unread::Malformed),
            Err(_) => Err(Unread::TimedOut),
        };
        let now = self.clock.sample().ok().map(|sample| sample.mid);
        let (reply, metadata) = thinq1_http::body(pending, bytes.as_deref().map_err(|e| *e), now);
        if let Some(metadata) = metadata
            && self.metadata.try_send(metadata).is_err()
        {
            return response(thinq1_http::unavailable());
        }
        response(reply)
    }
}
impl LocalService for Service {
    fn serve(&self, stream: Transport) -> LocalFuture {
        let service = self.clone();
        let config = self.config.clone();
        Box::pin(async move {
            let mut builder = http1::Builder::new();
            builder
                .timer(TokioTimer::new())
                .header_read_timeout(config.request_timeout)
                .max_headers(32)
                .max_buf_size(8192)
                .keep_alive(false);
            let handler = service_fn(move |request| {
                let service = service.clone();
                async move { Ok::<_, Infallible>(service.request(request).await) }
            });
            timeout(
                config.connection_timeout,
                builder.serve_connection(TokioIo::new(stream), handler),
            )
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "ThinQ1 HTTP connection timeout"))?
            .map_err(io::Error::other)
        })
    }
}
fn response(reply: Reply) -> Response<Full<Bytes>> {
    Response::builder()
        .status(reply.status)
        .header(hyper::header::CONTENT_TYPE, reply.content_type)
        .body(Full::new(Bytes::from(reply.body)))
        .expect("static response")
}
