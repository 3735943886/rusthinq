//! How a multi-request LG flow runs without a runtime. A flow is an `async fn` that awaits
//! [`Io::effect`]; [`Task::resume`] polls it once with a no-op waker and hands the host the
//! [`Effect`] it is waiting on. The host carries it out (an HTTP request, a sleep, random bytes,
//! the time, key generation, encryption, a certificate check) and resumes with the [`Answer`].
//! Nothing else ever wakes a flow, so a flow only makes progress inside `resume`.
use crate::api::{Error, Request, Response};
use crate::pairing::Check;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

/// What a flow waits on.
#[derive(Debug)]
pub enum Effect {
    /// Make the request. The host enforces HTTPS, its own timeouts and the response size limit,
    /// and answers with [`Answer::Response`]; a failure to send or read is `Error::Network`, an
    /// oversized successful body `Error::ResponseExceeded`.
    Send(Request),
    Sleep(Duration),
    /// This many random bytes, from a cryptographic source.
    Random(usize),
    /// The host's clock and the wall clock.
    Now,
    /// A new private key, as PKCS#8 PEM, and its public key (SubjectPublicKeyInfo, DER).
    Key(KeyKind),
    /// A SHA-256 signature of `data` with `private` (PEM from [`Effect::Key`]): ECDSA in DER
    /// for P-256, PKCS#1 v1.5 for RSA. The certificate request around it is built here.
    Sign {
        private: String,
        data: Vec<u8>,
    },
    /// RSA PKCS#1 v1.5 encryption of `plain` with LG's OTP public key (PEM or base64 DER; 2048,
    /// 3072 or 4096 bits). A key over 8 KB or of another size is `Error::InvalidInput`.
    Encrypt {
        key: String,
        plain: Vec<u8>,
    },
    /// A check that needs X.509 and key parsing.
    Verify(Check),
    /// What only the embedding [`Bridge`](crate::link::Bridge) knows; it answers this itself.
    Link(crate::link::Query),
    /// Write a log line, then answer [`Answer::Logged`]. The core decides what is logged and at
    /// which level; the host only writes it, so every host logs the same lines.
    Log(Log),
}
/// The host's answer to an [`Effect`], of the same kind.
#[derive(Debug)]
pub enum Answer {
    Response(Result<Response, Error>),
    Slept,
    Random(Vec<u8>),
    Now { clock: Duration, unix_ms: u64 },
    Key(Result<Key, Error>),
    Signed(Result<Vec<u8>, Error>),
    Encrypted(Result<Vec<u8>, Error>),
    Verified(Result<(), Error>),
    Link(crate::link::Reply),
    Logged,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Debug,
    Info,
    Warn,
}
/// A log line of the core's: `fields` (a JSON object) carry the values that decide it.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct Log {
    pub level: Level,
    pub device: Option<String>,
    pub message: String,
    pub fields: serde_json::Value,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyKind {
    /// For an appliance's LG certificate.
    P256,
    /// For the account observer's certificate.
    Rsa2048,
}
/// A key from the host: PKCS#8 PEM, and the public key as SubjectPublicKeyInfo DER.
#[derive(Clone)]
pub struct Key {
    pub private: String,
    pub public: Vec<u8>,
}
impl std::fmt::Debug for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Key(<redacted>)")
    }
}
/// PEM text: PKCS#8 private key, SubjectPublicKeyInfo public key, PKCS#10 request.
#[derive(Clone)]
pub struct KeyPair {
    pub private: String,
    pub public: String,
    pub csr: String,
}
impl std::fmt::Debug for KeyPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeyPair(<redacted>)")
    }
}

#[derive(Default)]
enum Slot {
    #[default]
    Empty,
    Waiting(Effect),
    Answered(Answer),
}
/// A flow's side of the exchange with its host.
#[derive(Clone, Default)]
pub struct Io(Arc<Mutex<Slot>>);
impl Io {
    fn slot(&self) -> std::sync::MutexGuard<'_, Slot> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub async fn effect(&self, effect: Effect) -> Answer {
        *self.slot() = Slot::Waiting(effect);
        std::future::poll_fn(|_| {
            let mut slot = self.slot();
            match std::mem::take(&mut *slot) {
                Slot::Answered(answer) => Poll::Ready(answer),
                other => {
                    *slot = other;
                    Poll::Pending
                }
            }
        })
        .await
    }
    /// Every host's limits, decided here once: HTTPS only, a body of at most
    /// [`LIMIT`](crate::api::LIMIT) (the host stops reading a response there too) and a
    /// deadline of at most [`TIMEOUT`](crate::api::TIMEOUT).
    pub(crate) async fn send(&self, mut request: Request) -> Result<Response, Error> {
        if request.url.scheme() != "https"
            || request
                .body
                .as_ref()
                .is_some_and(|body| body.len() > crate::api::LIMIT)
        {
            return Err(Error::InvalidInput);
        }
        let most = crate::api::TIMEOUT;
        request.timeout = Some(request.timeout.map_or(most, |timeout| timeout.min(most)));
        match self.effect(Effect::Send(request)).await {
            Answer::Response(result) => result,
            _ => Err(Error::Crypto),
        }
    }
    pub(crate) async fn sleep(&self, duration: Duration) {
        self.effect(Effect::Sleep(duration)).await;
    }
    pub(crate) async fn random(&self, count: usize) -> Result<Vec<u8>, Error> {
        match self.effect(Effect::Random(count)).await {
            Answer::Random(bytes) if bytes.len() == count => Ok(bytes),
            _ => Err(Error::Crypto),
        }
    }
    /// 16 random bytes as 32 hex digits.
    pub(crate) async fn nonce(&self) -> Result<String, Error> {
        Ok(self
            .random(16)
            .await?
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect())
    }
    pub(crate) async fn now(&self) -> Result<(Duration, u64), Error> {
        match self.effect(Effect::Now).await {
            Answer::Now { clock, unix_ms } => Ok((clock, unix_ms)),
            _ => Err(Error::Crypto),
        }
    }
    /// A new key of `kind` and its certificate request for `subject`: the host makes the key
    /// and the signature, the request is built here.
    pub(crate) async fn generate(
        &self,
        kind: KeyKind,
        subject: &[(&str, &str)],
    ) -> Result<KeyPair, Error> {
        let key = match self.effect(Effect::Key(kind)).await {
            Answer::Key(result) => result?,
            _ => return Err(Error::Crypto),
        };
        let info =
            rusthinq_certificates::request_info(subject, &key.public).map_err(|_| Error::Crypto)?;
        let effect = Effect::Sign {
            private: key.private.clone(),
            data: info.clone(),
        };
        let signature = match self.effect(effect).await {
            Answer::Signed(result) => result?,
            _ => return Err(Error::Crypto),
        };
        Ok(KeyPair {
            csr: rusthinq_certificates::request_pem(&info, &signature)
                .map_err(|_| Error::Crypto)?,
            public: rusthinq_certificates::public_pem(&key.public).map_err(|_| Error::Crypto)?,
            private: key.private,
        })
    }
    pub(crate) async fn encrypt(&self, key: &str, plain: Vec<u8>) -> Result<Vec<u8>, Error> {
        crate::pairing::encryption_key(key)?;
        let effect = Effect::Encrypt {
            key: key.into(),
            plain,
        };
        match self.effect(effect).await {
            Answer::Encrypted(result) => {
                let ciphertext = result?;
                crate::pairing::encrypted(&ciphertext)?;
                Ok(ciphertext)
            }
            _ => Err(Error::Crypto),
        }
    }
    pub(crate) async fn log(
        &self,
        level: Level,
        device: Option<&str>,
        message: &str,
        fields: serde_json::Value,
    ) {
        let log = Log {
            level,
            device: device.map(str::to_owned),
            message: message.into(),
            fields,
        };
        self.effect(Effect::Log(log)).await;
    }
    pub(crate) async fn verify(&self, check: Check) -> Result<(), Error> {
        check.limits()?;
        match self.effect(Effect::Verify(check)).await {
            Answer::Verified(result) => result,
            _ => Err(Error::Crypto),
        }
    }
}

/// Where a [`Task`] stopped. Short-lived: matched once per resume, so its size does not matter.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum Step<T> {
    Effect(Effect),
    Done(T),
    /// The flow waited on something no answer can satisfy: a defect. Drop the task.
    Stalled,
}
/// A flow in progress. `Send`, so a tokio host can hold it across its own awaits.
pub struct Task<T> {
    io: Io,
    flow: Pin<Box<dyn Future<Output = T> + Send>>,
}
impl<T> Task<T> {
    pub fn new<F, Fut>(flow: F) -> Self
    where
        F: FnOnce(Io) -> Fut,
        Fut: Future<Output = T> + Send + 'static,
    {
        let io = Io::default();
        Self {
            flow: Box::pin(flow(io.clone())),
            io,
        }
    }
    /// Start with `None`; then pass the answer to the effect the last step returned.
    pub fn resume(&mut self, answer: Option<Answer>) -> Step<T> {
        if let Some(answer) = answer {
            *self.io.slot() = Slot::Answered(answer);
        }
        let mut context = Context::from_waker(Waker::noop());
        match self.flow.as_mut().poll(&mut context) {
            Poll::Ready(value) => Step::Done(value),
            Poll::Pending => match std::mem::take(&mut *self.io.slot()) {
                Slot::Waiting(effect) => Step::Effect(effect),
                // A flow only awaits its Io; anything else would never be woken.
                _ => Step::Stalled,
            },
        }
    }
}
impl<T: Send + 'static> Task<T> {
    /// The same flow, its result passed through `f`: a host that keeps flows of different
    /// results side by side gives them one type.
    pub fn map<U>(self, f: impl FnOnce(T) -> U + Send + 'static) -> Task<U> {
        let flow = self.flow;
        Task {
            io: self.io,
            flow: Box::pin(async move { f(flow.await) }),
        }
    }
}
/// Runs `task` inside another flow, passing its effects through to that flow's host. `None` if
/// it stalled.
pub async fn run_inline<T>(io: &Io, mut task: Task<T>) -> Option<T> {
    let mut answer = None;
    loop {
        match task.resume(answer.take()) {
            Step::Done(value) => return Some(value),
            Step::Stalled => return None,
            Step::Effect(effect) => answer = Some(io.effect(effect).await),
        }
    }
}
