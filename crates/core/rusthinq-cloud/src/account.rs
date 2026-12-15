//! The LG account's decisions: which callback carries the sign-in code, how a failure is
//! classified, when the token is renewed, and the sign-in completion flow. Commands, their
//! admission and cancellation, and the credential store are the host's.
use crate::{
    api::{self, Client, Token},
    effects::Task,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    pub country: String,
    pub refresh: String,
}
impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("country", &self.country)
            .field("refresh", &"<redacted>")
            .finish()
    }
}
#[derive(Debug)]
pub enum Error {
    Busy,
    Stopped,
    InvalidInput,
    Unavailable,
    /// The LG error behind each remote outcome, so status and logs can say what LG answered.
    Remote(api::Error),
    Storage,
    Cancelled,
    Authentication(api::Error),
    Rejected(api::Error),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cloud account: {self:?}")
    }
}
impl std::error::Error for Error {}

/// The sign-in code from LG's callback URL, which the user pastes back. Exactly one `code`, on
/// LG's own HTTPS callback.
pub fn code(url: &str) -> Result<String, Error> {
    if url.len() > 16384 {
        return Err(Error::InvalidInput);
    }
    let url = url::Url::parse(url).map_err(|_| Error::InvalidInput)?;
    if url.scheme() != "https"
        || url.host_str() != Some("kr.m.lgaccount.com")
        || url.path() != "/login/iabClose"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::InvalidInput);
    }
    let mut codes = url.query_pairs().filter(|(key, _)| key == "code");
    let value = codes.next().ok_or(Error::InvalidInput)?.1.into_owned();
    if codes.next().is_some()
        || value.is_empty()
        || value.len() > 8192
        || value.chars().any(char::is_control)
    {
        return Err(Error::InvalidInput);
    }
    Ok(value)
}
/// LG refusing the credentials, LG or the network failing, or LG refusing the request.
pub fn classify(error: api::Error) -> Error {
    use api::Error as Cloud;
    match error {
        Cloud::Http(401 | 403) => Error::Authentication(error),
        Cloud::Network | Cloud::InvalidResponse | Cloud::Http(408 | 429 | 500..=599) => {
            Error::Remote(error)
        }
        _ => Error::Rejected(error),
    }
}
/// A country code LG knows accounts by: two capital letters.
pub fn country(value: &str) -> Result<(), Error> {
    if value.len() != 2 || !value.bytes().all(|b| b.is_ascii_uppercase()) {
        return Err(Error::InvalidInput);
    }
    Ok(())
}

/// Seconds between renewal retries after a transient failure, at most; a refusal starts here.
pub const RETRY_CAP: u64 = 300;
/// When to renew the token, on the host's clock.
#[derive(Debug)]
pub struct Renewal {
    pub next: Option<Duration>,
    delay: u64,
    /// The lifetime of the last token, the normal renewal period.
    period: Option<Duration>,
}
impl Renewal {
    /// Stored credentials are renewed at once.
    pub fn new(stored: bool, now: Duration) -> Self {
        Self {
            next: stored.then_some(now),
            delay: 1,
            period: None,
        }
    }
    /// The token is valid for `remaining`: renew a tenth before, at most a minute before.
    pub fn succeeded(&mut self, remaining: Duration, now: Duration) {
        let margin = (remaining / 10).min(Duration::from_secs(60));
        self.next = Some(now + remaining - margin);
        self.delay = 1;
        self.period = Some(remaining);
    }
    /// A network or server failure retries within seconds. LG refusing the token, which it
    /// also does transiently, retries from RETRY_CAP and backs off to the token's lifetime, so
    /// one refusal does not end the account until someone logs in again. Local errors stop.
    pub fn failed(&mut self, error: &Error, now: Duration) {
        let (delay, cap) = match error {
            Error::Remote(_) => (self.delay.min(RETRY_CAP), RETRY_CAP),
            Error::Authentication(_) | Error::Rejected(_) => (
                self.delay.max(RETRY_CAP),
                self.period
                    .map_or(RETRY_CAP, |p| p.as_secs().max(RETRY_CAP)),
            ),
            _ => {
                self.next = None;
                return;
            }
        };
        self.next = Some(now + Duration::from_secs(delay));
        self.delay = (delay * 2).min(cap);
    }
}

/// Exchange the sign-in code for a token, then sign in with it. `now_ms` is the wall clock.
pub fn complete(client: Client, code: String, now_ms: u64) -> Task<(Client, Result<Token, Error>)> {
    Task::new(move |io| async move {
        let mut client = client;
        let (exchanged, token) =
            match crate::effects::run_inline(&io, client.exchange_code(code, now_ms)).await {
                Some(done) => done,
                None => return (client, Err(Error::Remote(api::Error::Crypto))),
            };
        client = exchanged;
        let token = match token {
            Ok(token) => token,
            Err(error) => return (client, Err(classify(error))),
        };
        let (signed_in, result) = match crate::effects::run_inline(
            &io,
            client.authenticate(token.refresh_token().into()),
        )
        .await
        {
            Some(done) => done,
            None => return (client, Err(Error::Remote(api::Error::Crypto))),
        };
        (signed_in, result.map(|()| token).map_err(classify))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn callback_validation_rejects_ambiguous_and_foreign_codes() {
        assert_eq!(
            code("https://kr.m.lgaccount.com/login/iabClose?code=a%26b").unwrap(),
            "a&b"
        );
        for url in [
            "https://evil.example/login/iabClose?code=secret",
            "https://kr.m.lgaccount.com/login/iabClose?code=a&code=b",
            "http://kr.m.lgaccount.com/login/iabClose?code=a",
            "https://kr.m.lgaccount.com/login/iabClose?code=",
            "https://kr.m.lgaccount.com/login/iabClose?code=a#fragment",
        ] {
            assert!(code(url).is_err());
        }
    }
    #[test]
    fn renewal_precedes_expiry_and_refusals_retry_slowly_while_local_errors_stop() {
        let s = Duration::from_secs;
        let now = s(1000);
        let mut renewal = Renewal::new(true, now);
        assert_eq!(renewal.next, Some(now));
        renewal.succeeded(s(3600), now);
        assert_eq!(renewal.next, Some(now + s(3540)));
        renewal.succeeded(s(30), now);
        assert_eq!(renewal.next, Some(now + s(27)));
        let remote = || Error::Remote(api::Error::Network);
        for delay in [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300] {
            renewal.failed(&remote(), now);
            assert_eq!(renewal.next, Some(now + s(delay)));
        }
        // A refusal retries from five minutes, backing off to the token's lifetime.
        renewal.succeeded(s(3600), now);
        for delay in [300, 600, 1200, 2400, 3600, 3600] {
            renewal.failed(&Error::Rejected(api::Error::Http(400)), now);
            assert_eq!(renewal.next, Some(now + s(delay)));
        }
        renewal.failed(&Error::Authentication(api::Error::Http(401)), now);
        assert_eq!(renewal.next, Some(now + s(3600)));
        // A network failure after refusals retries within RETRY_CAP again.
        renewal.failed(&remote(), now);
        assert_eq!(renewal.next, Some(now + s(300)));
        renewal.failed(&Error::Storage, now);
        assert!(renewal.next.is_none());
        renewal.succeeded(s(600), now);
        renewal.failed(&remote(), now);
        assert_eq!(renewal.next, Some(now + s(1)));
        // Without a token lifetime yet, a refusal retries every five minutes.
        let mut fresh = Renewal::new(true, now);
        for _ in 0..3 {
            fresh.failed(&Error::Rejected(api::Error::Api("0110".into())), now);
            assert_eq!(fresh.next, Some(now + s(300)));
        }
    }
    #[test]
    fn failures_are_classified_by_who_can_fix_them() {
        assert!(matches!(
            classify(api::Error::Http(401)),
            Error::Authentication(_)
        ));
        assert!(matches!(classify(api::Error::Http(503)), Error::Remote(_)));
        assert!(matches!(classify(api::Error::Network), Error::Remote(_)));
        assert!(matches!(
            classify(api::Error::Api("0110".into())),
            Error::Rejected(_)
        ));
    }
}
