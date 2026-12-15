//! The account: sign-in, renewal and logout, one command at a time, and its stored
//! credentials.
use super::*;

pub(super) enum AccountAction {
    Login(String),
    Complete(String),
    Refresh,
    Logout,
}
/// The account command being carried out: its task runs in [`Slot::Account`], then it may
/// wait for its credentials to be stored.
pub(super) struct AccountJob {
    /// None for the renewal timer.
    pub(super) request: Option<u64>,
    pub(super) refreshing: bool,
    /// The store it waits for, the client to use once stored, and its answer.
    pub(super) saving: Option<(u64, Option<Box<Client>>, Value)>,
}
/// Account commands waiting, as the daemon's queue.
pub(super) const ACCOUNT_QUEUE: usize = 8;

impl Bridge {
    pub(super) fn signed_in(&self) -> Option<&Client> {
        self.active
            .as_ref()
            .filter(|c| c.authenticated(self.now.mono) && c.account_identity().is_some())
    }
    pub(super) fn identity(&self) -> Option<String> {
        self.signed_in()
            .and_then(|c| c.account_identity())
            .map(str::to_owned)
    }
    pub(super) fn fresh_client(&self, country: &str) -> Result<Client, account::Error> {
        let client =
            Client::new(country, &self.client_id).map_err(|_| account::Error::InvalidInput)?;
        match &self.gateway {
            Some(gateway) => client
                .with_gateway(gateway)
                .map_err(|_| account::Error::InvalidInput),
            None => Ok(client),
        }
    }
    pub(super) fn account_refused(&mut self, request: u64, error: account::Error) {
        self.out.push(Output::AccountReply {
            request,
            result: Err(error),
        });
    }
    pub(super) fn save_credentials(&mut self, credentials: Option<Credentials>) -> u64 {
        let id = self.next_id();
        self.saves.push_back((id, credentials.clone()));
        self.out.push(Output::Credentials { id, credentials });
        id
    }
    /// The account in use changed: reconcile again, and when it is another account (or none),
    /// what ran for the old one ends.
    pub(super) fn set_active(&mut self, client: Option<Client>) {
        let before = self.identity();
        self.active = client;
        self.absent.clear();
        self.reconcile_at = self.now.mono;
        if self.identity() != before {
            self.account_changed();
        }
    }
    pub(super) fn logout(&mut self, request: u64) {
        self.epoch += 1;
        // A logout already on its way finishes; anything else admitted before is cancelled.
        if self
            .account_job
            .as_ref()
            .is_some_and(|job| job.saving.as_ref().is_none_or(|s| s.1.is_some()))
        {
            // What it asked and the host has not taken yet is never carried out.
            if let Some(Running {
                wait: Wait::External(id),
                ..
            }) = self.account_task.take()
            {
                self.out
                    .retain(|output| !matches!(output, Output::Effect { id: i, .. } if *i == id));
            }
            if let Some(request) = self.account_job.take().and_then(|job| job.request) {
                self.account_refused(request, account::Error::Cancelled);
            }
        }
        for (request, _, _) in std::mem::take(&mut self.account_queue) {
            if let Some(request) = request {
                self.account_refused(request, account::Error::Cancelled);
            }
        }
        self.pending = None;
        self.renewal.next = None;
        self.set_active(None);
        if let Some(operation) = self.operation.take() {
            self.finish_operation(operation.requester, Err(Failure::stale()));
        }
        self.account_queue
            .push_back((Some(request), AccountAction::Logout, self.epoch));
        self.out.push(Output::Account);
    }
    pub(super) fn account_changed(&mut self) {
        if let Some(operation) = self.operation.take() {
            self.finish_operation(operation.requester, Err(Failure::stale()));
        }
        let devices: Vec<String> = self.links.keys().cloned().collect();
        for device in devices {
            if self
                .links
                .get(&device)
                .is_some_and(|l| !matches!(l.state, State::Stopped))
            {
                self.end(&device, Ok(()), Cause::Changed);
            }
            self.evaluate(&device);
        }
    }
    pub(super) fn start_account(&mut self) {
        if self.account_job.is_some() {
            return;
        }
        let (request, action, epoch) = match self.account_queue.pop_front() {
            Some(next) => next,
            None if self.renewal.next.is_some_and(|at| at <= self.now.mono) => {
                (None, AccountAction::Refresh, self.epoch)
            }
            None => return,
        };
        if epoch != self.epoch {
            if let Some(request) = request {
                self.account_refused(request, account::Error::Cancelled);
            }
            return self.start_account();
        }
        let refreshing = matches!(action, AccountAction::Refresh);
        self.account_job = Some(AccountJob {
            request,
            refreshing,
            saving: None,
        });
        // An attempt in progress shows no error.
        self.account_error = None;
        self.out.push(Output::Account);
        let task = match action {
            AccountAction::Login(country) => match self.fresh_client(&country) {
                Ok(client) => client
                    .sign_in_url()
                    .map(|(client, result)| Done::Url(client, result)),
                Err(error) => return self.account_finished(Err(error)),
            },
            AccountAction::Complete(url) => {
                let code = match account::code(&url) {
                    Ok(code) => code,
                    Err(error) => return self.account_finished(Err(error)),
                };
                let Some(client) = self.pending.take() else {
                    return self.account_finished(Err(account::Error::Unavailable));
                };
                account::complete(client, code, self.now.unix_ms)
                    .map(|(client, result)| Done::SignedIn(client, result))
            }
            AccountAction::Refresh => {
                let Some(credentials) = self.credentials.clone() else {
                    return self.account_finished(Err(account::Error::Unavailable));
                };
                // The account in use renews in place; otherwise a new client signs in, and
                // is used once its credentials are stored again.
                let (client, store) = match &self.active {
                    Some(client) => (client.clone(), None),
                    None => match self.fresh_client(&credentials.country) {
                        Ok(client) => (client, Some(credentials.clone())),
                        Err(error) => return self.account_finished(Err(error)),
                    },
                };
                client
                    .authenticate(credentials.refresh)
                    .map(move |(client, result)| Done::Renewed(client, store, result))
            }
            AccountAction::Logout => {
                let id = self.save_credentials(None);
                if let Some(job) = self.account_job.as_mut() {
                    job.saving = Some((id, None, json!({ "ok": true })));
                }
                return;
            }
        };
        self.account_task = Some(Running {
            task,
            wait: Wait::Running,
        });
        self.drive(Slot::Account, None);
    }
    pub(super) fn account_done(&mut self, done: Done) {
        let ok = json!({ "ok": true });
        let (client, credentials) = match done {
            Done::Url(client, result) => {
                let result = result.map_err(account::classify).map(|url| {
                    self.pending = Some(client);
                    json!({ "url": url })
                });
                return self.account_finished(result);
            }
            Done::SignedIn(client, Ok(token)) => {
                let credentials = Credentials {
                    country: client.country().to_owned(),
                    refresh: token.refresh_token().to_owned(),
                };
                (client, credentials)
            }
            Done::Renewed(client, None, Ok(())) => {
                self.set_active(Some(client));
                return self.account_finished(Ok(ok));
            }
            Done::Renewed(client, Some(credentials), Ok(())) => (client, credentials),
            Done::SignedIn(_, Err(error)) | Done::AccountFailed(error) => {
                return self.account_finished(Err(error));
            }
            Done::Renewed(_, _, Err(error)) => {
                return self.account_finished(Err(account::classify(error)));
            }
            _ => return,
        };
        // Stored first, so a restart signs in to the account in use.
        let id = self.save_credentials(Some(credentials));
        if let Some(job) = self.account_job.as_mut() {
            job.saving = Some((id, Some(Box::new(client)), ok));
        }
    }
    pub(super) fn account_finished(&mut self, result: Result<Value, account::Error>) {
        self.account_task = None;
        let Some(job) = self.account_job.take() else {
            return;
        };
        if job.refreshing {
            match &result {
                Ok(_) => self.renewed(),
                Err(error) => {
                    self.renewal.failed(error, self.now.mono);
                    if matches!(error, account::Error::Authentication(_)) {
                        self.set_active(None);
                    }
                }
            }
        }
        self.account_error = result.as_ref().err().map(ToString::to_string);
        if self.account_error != self.logged_error {
            let logged_in = self.signed_in().is_some();
            match &self.account_error {
                Some(error) => self.log(
                    Level::Warn,
                    None,
                    "cloud account failed",
                    json!({ "error": error, "logged_in": logged_in }),
                ),
                None => self.log(
                    Level::Info,
                    None,
                    "cloud account recovered",
                    json!({ "logged_in": logged_in }),
                ),
            }
            self.logged_error = self.account_error.clone();
        }
        if let Some(request) = job.request {
            self.out.push(Output::AccountReply { request, result });
        }
        self.out.push(Output::Account);
    }
    pub(super) fn renewed(&mut self) {
        if let Some(expires) = self.active.as_ref().and_then(Client::expires_at) {
            let remaining = expires.saturating_sub(self.now.mono);
            self.renewal.succeeded(remaining, self.now.mono);
        }
    }
    /// The credentials asked for by [`Output::Credentials`] `id` were stored, or not.
    pub fn credentials_stored(&mut self, id: u64, result: Result<(), String>, now: Now) {
        self.now = now;
        let Some(position) = self.saves.iter().position(|(i, _)| *i == id) else {
            return;
        };
        let Some((_, credentials)) = self.saves.remove(position) else {
            return;
        };
        if result.is_ok() {
            self.credentials = credentials;
        }
        let waiting = self
            .account_job
            .as_ref()
            .and_then(|job| job.saving.as_ref())
            .is_some_and(|(i, _, _)| *i == id);
        if waiting {
            let saving = self.account_job.as_mut().and_then(|job| job.saving.take());
            let outcome = match (result, saving) {
                (Ok(()), Some((_, client, reply))) => {
                    if let Some(client) = client {
                        self.set_active(Some(*client));
                    }
                    Ok(reply)
                }
                _ => Err(account::Error::Storage),
            };
            self.account_finished(outcome);
        }
        self.advance();
    }

    // Operations.
}
