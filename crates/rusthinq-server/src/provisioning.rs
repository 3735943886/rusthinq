//! ThinQ2 HTTPS provisioning. Configuration and CA/signer ownership are caller supplied.
use crate::{
    certificates::{Authority, SignError, SigningHandle},
    tls::{LocalFuture, LocalService, Transport},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use rusthinq_protocol::provisioning::{
    self, Body, Head, MAX_BODY, Reply, Routes, Unread, Unsigned,
};
use std::{convert::Infallible, io, sync::Arc, time::Duration};
use tokio::{sync::broadcast, time::timeout};

#[derive(Clone, Debug)]
pub struct Config {
    pub hostname: String,
    pub https_port: u16,
    pub mqtts_port: u16,
    pub advertise_requested_host: bool,
    /// Verbatim `/route` endpoints (0.1 `advertise = "<url>"`), e.g. a reverse proxy.
    pub api_server: Option<String>,
    pub mqtt_server: Option<String>,
    pub max_body: usize,
    pub request_timeout: Duration,
    pub connection_timeout: Duration,
}
impl Config {
    pub fn new(hostname: String) -> Self {
        Self {
            hostname,
            https_port: 443,
            mqtts_port: 8883,
            advertise_requested_host: false,
            api_server: None,
            mqtt_server: None,
            max_body: MAX_BODY,
            request_timeout: Duration::from_secs(10),
            connection_timeout: Duration::from_secs(30),
        }
    }
}
/// A request answered with the empty fallback, so an appliance's unknown calls are visible.
/// The query string is left out; `path` is cut to [`MAX_REPORTED_PATH`] bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnhandledRequest {
    pub method: String,
    pub path: String,
    pub host: Option<String>,
}
pub use rusthinq_protocol::provisioning::MAX_REPORTED_PATH;
#[derive(Clone)]
pub struct Service {
    state: Arc<State>,
}
struct State {
    config: Config,
    routes: Routes,
    signer: SigningHandle,
    unhandled: broadcast::Sender<UnhandledRequest>,
}
impl Service {
    /// Custom root only changes the trust material served by /route/certificate.
    /// Device certificates continue to use the supplied signing worker's CA.
    pub fn new(
        config: Config,
        authority: &Authority,
        signer: SigningHandle,
        custom_root: Option<&[u8]>,
    ) -> io::Result<Self> {
        let invalid = |message| io::Error::new(io::ErrorKind::InvalidInput, message);
        let root = match custom_root {
            Some(root) => {
                if root.len() > 262144
                    || openssl::x509::X509::stack_from_pem(root)
                        .map_err(io::Error::other)?
                        .is_empty()
                {
                    return Err(invalid("invalid custom root"));
                }
                std::str::from_utf8(root)
                    .map_err(io::Error::other)?
                    .to_owned()
            }
            None => authority.certificate_pem().to_owned(),
        };
        let routes = Routes {
            hostname: config.hostname.clone(),
            https_port: config.https_port,
            mqtts_port: config.mqtts_port,
            advertise_requested_host: config.advertise_requested_host,
            api_server: config.api_server.clone(),
            mqtt_server: config.mqtt_server.clone(),
            root,
        };
        if !routes.valid()
            || config.max_body == 0
            || config.max_body > MAX_BODY
            || config.request_timeout.is_zero()
            || config.connection_timeout.is_zero()
        {
            return Err(invalid("invalid provisioning configuration"));
        }
        Ok(Self {
            state: Arc::new(State {
                config,
                routes,
                signer,
                unhandled: broadcast::channel(64).0,
            }),
        })
    }
    pub fn unhandled_requests(&self) -> broadcast::Receiver<UnhandledRequest> {
        self.state.unhandled.subscribe()
    }
    pub(crate) async fn request(&self, request: Request<Incoming>) -> Response<Full<Bytes>> {
        let header = |name| {
            request
                .headers()
                .get(name)
                .and_then(|value: &hyper::header::HeaderValue| value.to_str().ok())
        };
        let length = header(hyper::header::CONTENT_LENGTH).and_then(|value| value.parse().ok());
        let head = self.state.routes.head(
            request.method().as_str(),
            request.uri().path(),
            request.uri().query(),
            header(hyper::header::HOST),
            header(hyper::header::CONTENT_TYPE),
            length,
            self.state.config.max_body,
        );
        let device = match head {
            Head::Reply(reply) => return response(reply),
            Head::Unhandled { path, host } => {
                let method = request.method().to_string();
                let _ = self
                    .state
                    .unhandled
                    .send(UnhandledRequest { method, path, host });
                return fallback();
            }
            Head::Body { device } => device,
        };
        let config = &self.state.config;
        let read = timeout(
            config.request_timeout,
            Limited::new(request.into_body(), config.max_body).collect(),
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
        let (device, csr) = match provisioning::body(device, bytes.as_deref().map_err(|e| *e)) {
            Body::Reply(reply) => return response(reply),
            Body::Sign { device, csr } => (device, csr),
        };
        let result = timeout(
            config.request_timeout,
            self.state.signer.sign(&device, csr.as_bytes()),
        )
        .await;
        response(provisioning::signed(match result {
            Ok(Ok(pem)) => Ok(pem),
            Ok(Err(SignError::Busy | SignError::Stopped)) => Err(Unsigned::Busy),
            _ => Err(Unsigned::Refused),
        }))
    }
}
fn fallback() -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::OK)
        .header(hyper::header::CONTENT_TYPE, "text/xml;charset=utf-8")
        .body(Full::new(Bytes::new()))
        .expect("static response")
}
impl LocalService for Service {
    fn serve(&self, stream: Transport) -> LocalFuture {
        let service = self.clone();
        let config = self.state.config.clone();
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
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "HTTP connection timeout"))?
            .map_err(io::Error::other)
        })
    }
}
fn response(reply: Reply) -> Response<Full<Bytes>> {
    let builder = Response::builder().status(reply.status);
    match reply.json {
        Some(value) => builder
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(value.to_string()))),
        None => builder.body(Full::new(Bytes::new())),
    }
    .expect("static response")
}
