//! One appliance's ThinQ1 connection, without I/O. The host follows the rules of
//! [`crate::Connection`]: run a batch's actions in order (its one [`Action::Write`] last),
//! poll after each successful write until `None`, and call [`Thinq1Connection::finish`] on
//! [`Action::Close`], a failed write, a read error, a stop or a close signal.
//!
//! `now` is the time since the connection started, on the host's monotonic clock.
use crate::{
    Action, Delivery, Disconnect, Event, Protocol, Receipt, Registry, SessionId, Settings,
};
use rusthinq_protocol::thinq1::{self, Input, Session};
use std::{collections::VecDeque, time::Duration};

enum Step {
    Thinq1(thinq1::Action),
    Publish(Event),
    Resolve(Receipt, Delivery),
    Close(Disconnect),
}

pub struct Thinq1Connection {
    settings: Settings,
    generation: u64,
    id: Option<SessionId>,
    model: Session,
    buffer: Vec<u8>,
    steps: VecDeque<Step>,
    deadline: Duration,
    finished: bool,
}

impl Thinq1Connection {
    /// A connection admitted at `generation` (see [`Registry::admit`]), starting at `now` 0.
    pub fn new(generation: u64, settings: Settings) -> Self {
        Self {
            model: Session::new(settings.max_payload, settings.idle_timeout, Duration::ZERO),
            deadline: settings.idle_timeout,
            settings,
            generation,
            id: None,
            buffer: Vec::new(),
            steps: VecDeque::new(),
            finished: false,
        }
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn session(&self) -> Option<&SessionId> {
        self.id.as_ref()
    }
    /// The bound a command frame is encoded with ([`thinq1::encode`]).
    pub fn max_payload(&self) -> usize {
        self.settings.max_payload
    }
    /// When [`Thinq1Connection::tick`] closes an idle connection.
    pub fn next_deadline(&self) -> Duration {
        self.deadline
    }
    /// Bytes read from the appliance. They are handled by [`Thinq1Connection::poll`].
    pub fn feed(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }
    /// The appliance closed its side: a clean end between frames, truncation inside one.
    pub fn eof(&mut self, now: Duration) -> Disconnect {
        let mut outcome = self
            .model
            .input(Input::Bytes(&std::mem::take(&mut self.buffer)), now);
        if outcome.error.is_none() {
            outcome = self.model.input(Input::End, now);
        }
        outcome.error.map_or(Disconnect::Eof, Disconnect::Protocol)
    }

    fn publish<H>(&self, registry: &Registry<H>, event: Event, out: &mut Vec<Action<H>>) -> bool {
        if self.id.as_ref().is_some_and(|id| registry.owns(id)) {
            out.push(Action::Event(event));
            true
        } else {
            false
        }
    }
    fn outcome(&mut self, outcome: thinq1::Outcome) {
        self.steps
            .extend(outcome.actions.into_iter().map(Step::Thinq1));
        if let Some(error) = outcome.error {
            self.steps
                .push_back(Step::Close(Disconnect::Protocol(error)));
        } else if let Some(next) = outcome.next_deadline {
            self.deadline = next;
        } else {
            self.steps.push_back(Step::Close(Disconnect::Eof));
        }
    }

    /// The next batch: queued work first, then the buffered bytes. `None` when there is
    /// nothing to do until the next input.
    pub fn poll<H: Clone>(
        &mut self,
        registry: &mut Registry<H>,
        handle: &H,
        now: Duration,
    ) -> Option<Vec<Action<H>>> {
        if self.finished {
            return None;
        }
        if self.steps.is_empty() && !self.buffer.is_empty() {
            let bytes = std::mem::take(&mut self.buffer);
            let outcome = self.model.input(Input::Bytes(&bytes), now);
            self.outcome(outcome);
        }
        let step = self.steps.pop_front()?;
        let mut out = Vec::new();
        match step {
            Step::Publish(event) => {
                self.publish(registry, event, &mut out);
            }
            Step::Resolve(receipt, delivery) => out.push(Action::Resolve(receipt, delivery)),
            Step::Close(reason) => out.push(Action::Close(reason)),
            Step::Thinq1(_) if !registry.is_current(self.id.as_ref()) => {
                out.push(Action::Close(Disconnect::Closed));
            }
            Step::Thinq1(thinq1::Action::Identified(device)) => {
                let id = SessionId {
                    device,
                    generation: self.generation,
                };
                // Admission order fences a slow older connection, too.
                match registry.identify(id.clone(), Protocol::ThinQ1, true, handle.clone()) {
                    Ok(Some(mut old)) => {
                        // ThinQ1 has never reported the session it replaces Down.
                        old.ready = false;
                        out.push(Action::Replaced(old));
                    }
                    Ok(None) => {}
                    Err(reason) => {
                        out.push(Action::Close(reason));
                        return Some(out);
                    }
                }
                self.id = Some(id.clone());
                out.push(Action::Event(Event::Up(id)));
            }
            Step::Thinq1(thinq1::Action::Send(frame)) => {
                if let Some(id) = self.id.clone() {
                    let payload = frame[4..].to_vec();
                    self.steps
                        .push_front(Step::Publish(Event::Sent(id, payload)));
                }
                out.push(Action::Write {
                    frame,
                    receipt: None,
                });
            }
            Step::Thinq1(thinq1::Action::Data(payload)) => {
                let id = self.id.clone().expect("identified data");
                if !self.publish(registry, Event::Data(id, payload), &mut out) {
                    out.push(Action::Close(Disconnect::Closed));
                }
            }
            Step::Thinq1(thinq1::Action::Response(body)) => {
                let id = self.id.clone().expect("identified response");
                if !self.publish(registry, Event::Response(id, body), &mut out) {
                    out.push(Action::Close(Disconnect::Closed));
                }
            }
        }
        Some(out)
    }

    /// The idle deadline passed, perhaps.
    pub fn tick<H>(&mut self, now: Duration) -> Vec<Action<H>> {
        let outcome = self.model.input(Input::Tick, now);
        match outcome.error {
            Some(error) => vec![Action::Close(Disconnect::Protocol(error))],
            None => {
                self.outcome(outcome);
                Vec::new()
            }
        }
    }

    /// A command for the appliance: `frame` is `payload` encoded ([`thinq1::encode`]).
    pub fn command<H>(
        &mut self,
        registry: &Registry<H>,
        frame: Vec<u8>,
        payload: Vec<u8>,
        receipt: Receipt,
    ) -> Vec<Action<H>> {
        let Some(id) = self.id.clone().filter(|id| registry.is_current(Some(id))) else {
            return vec![
                Action::Resolve(receipt, Delivery::Failed),
                Action::Close(Disconnect::Closed),
            ];
        };
        self.steps
            .push_front(Step::Resolve(receipt, Delivery::Sent));
        self.steps
            .push_front(Step::Publish(Event::Sent(id, payload)));
        vec![Action::Write {
            frame,
            receipt: Some(receipt),
        }]
    }

    /// End the connection: the registry's release of it. The host then fails whatever
    /// commands are still queued.
    pub fn finish<H>(&mut self, registry: &mut Registry<H>, reason: Disconnect) -> Vec<Action<H>> {
        if self.finished {
            return Vec::new();
        }
        self.finished = true;
        self.steps.clear();
        self.buffer.clear();
        match registry.finish(self.id.as_ref(), self.generation) {
            Some(down) => vec![Action::Event(Event::Down(down, reason))],
            None => Vec::new(),
        }
    }
}
