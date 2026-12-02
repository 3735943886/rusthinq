//! Which script belongs to which device session, and whose results still count. The host
//! runs the scripts; this owns no engine, thread or sink.
use crate::Context;
use rusthinq_lifecycle::{Device, SessionKey};
use rusthinq_scripting::{Error, Outcome};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

struct Bound {
    binding: u64,
    session: SessionKey,
    generation: u64,
    lost: bool,
}
impl Bound {
    fn context(&self, device: &str) -> Context {
        Context {
            device: device.into(),
            session: self.session,
            generation: self.generation,
        }
    }
}
/// Permission to start one script; nothing is bound until [`Bindings::attached`].
#[must_use]
#[derive(Debug)]
pub struct Attachment {
    binding: u64,
    device: String,
    session: SessionKey,
}
impl Attachment {
    pub fn binding(&self) -> u64 {
        self.binding
    }
}
/// The fence of one admitted call. Its result counts only through [`Bindings::accept`].
#[derive(Clone, Debug)]
pub struct Ticket {
    owner: Arc<()>,
    binding: u64,
    context: Context,
}
impl Ticket {
    pub fn binding(&self) -> u64 {
        self.binding
    }
    pub fn context(&self) -> &Context {
        &self.context
    }
}
/// A script the host must stop now, join later, and then report with
/// [`Bindings::retired`]. It occupies a slot until then.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retirement {
    pub binding: u64,
    pub context: Context,
}
pub struct Bindings {
    identity: Arc<()>,
    next: u64,
    capacity: usize,
    bound: BTreeMap<String, Bound>,
    retiring: BTreeSet<u64>,
    unstopped: Vec<Retirement>,
    stopped: bool,
}
impl Bindings {
    pub fn new(capacity: usize) -> Result<Self, Error> {
        if capacity == 0 {
            return Err(Error::InvalidConfig);
        }
        Ok(Self {
            identity: Arc::new(()),
            next: 1,
            capacity,
            bound: BTreeMap::new(),
            retiring: BTreeSet::new(),
            unstopped: Vec::new(),
            stopped: false,
        })
    }
    fn current(devices: &[Device], id: &str, session: SessionKey) -> bool {
        devices.iter().any(|device| {
            device.entry.id == id
                && device.entry.incarnation == session.incarnation
                && device.session == Some(session)
                && device.removal.is_none()
        })
    }
    fn retire(&mut self, device: &str) {
        let bound = self.bound.remove(device).expect("bound script");
        self.retiring.insert(bound.binding);
        self.unstopped.push(Retirement {
            binding: bound.binding,
            context: bound.context(device),
        });
    }
    /// Scripts to stop, each returned once. Take them after every call below.
    pub fn take_retirements(&mut self) -> Vec<Retirement> {
        std::mem::take(&mut self.unstopped)
    }
    /// The host joined a retired script; its slot is free.
    pub fn retired(&mut self, binding: u64) {
        self.retiring.remove(&binding);
    }
    pub fn retirement_pending(&self) -> bool {
        !self.retiring.is_empty()
    }
    pub fn capacity(&self) -> usize {
        self.capacity
    }
    pub fn has_slot(&self) -> bool {
        self.bound.len() + self.retiring.len() < self.capacity
    }
    /// The generation the script runs or faulted in; none once its host lost it.
    pub fn generation(&self, device: &str) -> Option<u64> {
        self.bound
            .get(device)
            .filter(|bound| !bound.lost)
            .map(|bound| bound.generation)
    }
    /// The current binding of a device, for the host's own lookup.
    pub fn binding(&self, device: &str) -> Option<u64> {
        self.bound.get(device).map(|bound| bound.binding)
    }
    /// What the host sees of a script: its generation, and whether it ended without being
    /// retired. A fault keeps the generation, so a faulted script can still be reloaded.
    pub fn observed(&mut self, device: &str, binding: u64, generation: u64, lost: bool) {
        if let Some(bound) = self
            .bound
            .get_mut(device)
            .filter(|bound| bound.binding == binding)
        {
            bound.generation = generation;
            bound.lost = lost;
        }
    }
    /// Invalidate before waiting: accepted calls can finish but cannot dispatch.
    pub fn reconcile(&mut self, devices: &[Device]) {
        let stale: Vec<_> = self
            .bound
            .iter()
            .filter(|(id, bound)| !Self::current(devices, id, bound.session))
            .map(|(id, _)| id.clone())
            .collect();
        for id in stale {
            self.retire(&id);
        }
    }
    /// Refuse everything from here on and retire every script.
    pub fn stop(&mut self) {
        self.stopped = true;
        for id in self.bound.keys().cloned().collect::<Vec<_>>() {
            self.retire(&id);
        }
    }
    /// `written_for` is the device a compiled script's context names; `slot` is whether the
    /// host itself can start another.
    pub fn attach(
        &mut self,
        devices: &[Device],
        device: String,
        session: SessionKey,
        written_for: Option<&str>,
        slot: bool,
    ) -> Result<Attachment, Error> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        self.reconcile(devices);
        if !Self::current(devices, &device, session) {
            return Err(Error::Stale);
        }
        if written_for.is_some_and(|other| other != device) {
            return Err(Error::InvalidConfig);
        }
        if self.bound.contains_key(&device) || !self.has_slot() || !slot {
            return Err(Error::Busy);
        }
        self.next.checked_add(1).ok_or(Error::GenerationExhausted)?;
        Ok(Attachment {
            binding: self.next,
            device,
            session,
        })
    }
    /// The host started the script. Call in the same turn as [`Bindings::attach`].
    pub fn attached(&mut self, attachment: Attachment) {
        self.next = attachment.binding + 1;
        self.bound.insert(
            attachment.device,
            Bound {
                binding: attachment.binding,
                session: attachment.session,
                generation: 1,
                lost: false,
            },
        );
    }
    pub fn invoke(
        &mut self,
        devices: &[Device],
        device: &str,
        generation: u64,
    ) -> Result<Ticket, Error> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        self.reconcile(devices);
        let bound = self.bound.get(device).ok_or(Error::Stale)?;
        if generation != bound.generation {
            return Err(Error::Stale);
        }
        Ok(Ticket {
            owner: self.identity.clone(),
            binding: bound.binding,
            context: bound.context(device),
        })
    }
    /// The binding to reload. Its generation is checked where the replacement happens, after
    /// the work queued before it.
    pub fn reload(
        &mut self,
        devices: &[Device],
        device: &str,
        written_for: Option<&str>,
    ) -> Result<u64, Error> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        if written_for.is_some_and(|other| other != device) {
            return Err(Error::InvalidConfig);
        }
        self.reconcile(devices);
        self.binding(device).ok_or(Error::Stale)
    }
    /// Check immediately before effects, in the same turn.
    pub fn accept(
        &mut self,
        devices: &[Device],
        ticket: &Ticket,
        outcome: &Outcome,
    ) -> Result<(), Error> {
        if !Arc::ptr_eq(&self.identity, &ticket.owner) {
            return Err(Error::Stale);
        }
        if self.stopped {
            return Err(Error::Stopped);
        }
        self.reconcile(devices);
        let bound = self.bound.get(&ticket.context.device).ok_or(Error::Stale)?;
        if bound.lost {
            return Err(Error::Stopped);
        }
        if bound.binding != ticket.binding
            || bound.context(&ticket.context.device) != ticket.context
            || outcome.generation != bound.generation
        {
            return Err(Error::Stale);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusthinq_lifecycle::{Input, Ledger, Model};
    use std::time::Duration;

    fn model() -> Model {
        Model::new(Ledger::default(), Duration::ZERO, Duration::ZERO).unwrap()
    }
    fn up(model: &mut Model, id: &str, generation: u64) -> SessionKey {
        model.input(
            Input::SessionUp {
                id: id.into(),
                generation,
            },
            Duration::ZERO,
        );
        let devices = model.devices();
        let device = devices.iter().find(|d| d.entry.id == id).unwrap();
        device.session.unwrap()
    }
    fn bind(bindings: &mut Bindings, model: &Model, id: &str, session: SessionKey) -> u64 {
        let attachment = bindings
            .attach(&model.devices(), id.into(), session, None, true)
            .unwrap();
        let binding = attachment.binding();
        bindings.attached(attachment);
        binding
    }
    fn outcome(generation: u64) -> Outcome {
        Outcome {
            generation,
            outputs: Vec::new(),
            error: None,
        }
    }

    #[test]
    fn a_result_counts_only_for_its_binding_session_and_generation() {
        let mut model = model();
        let session = up(&mut model, "d", 1);
        let mut bindings = Bindings::new(2).unwrap();
        let binding = bind(&mut bindings, &model, "d", session);
        let ticket = bindings.invoke(&model.devices(), "d", 1).unwrap();
        assert_eq!(
            bindings.accept(&model.devices(), &ticket, &outcome(1)),
            Ok(())
        );
        // The engine ran it in another generation.
        assert_eq!(
            bindings.accept(&model.devices(), &ticket, &outcome(2)),
            Err(Error::Stale)
        );
        // Reloaded after the call was admitted.
        bindings.observed("d", binding, 2, false);
        for generation in [1, 2] {
            assert_eq!(
                bindings.accept(&model.devices(), &ticket, &outcome(generation)),
                Err(Error::Stale)
            );
        }
        assert_eq!(
            bindings.invoke(&model.devices(), "d", 1).unwrap_err(),
            Error::Stale
        );
        // A new session and a new script, even with the same script generation.
        let ticket = bindings.invoke(&model.devices(), "d", 2).unwrap();
        let session = up(&mut model, "d", 2);
        let successor = {
            bindings.reconcile(&model.devices());
            bindings.retired(binding);
            bind(&mut bindings, &model, "d", session)
        };
        assert_ne!(successor, binding);
        bindings.observed("d", successor, 2, false);
        assert_eq!(
            bindings.accept(&model.devices(), &ticket, &outcome(2)),
            Err(Error::Stale)
        );
    }
    #[test]
    fn a_stale_session_is_retired_once_and_keeps_its_slot_until_joined() {
        let mut model = model();
        let session = up(&mut model, "d", 1);
        let mut bindings = Bindings::new(1).unwrap();
        let binding = bind(&mut bindings, &model, "d", session);
        bindings.observed("d", binding, 3, false);
        let next = up(&mut model, "d", 2);
        assert_eq!(
            bindings
                .attach(&model.devices(), "d".into(), next, None, true)
                .unwrap_err(),
            Error::Busy
        );
        assert_eq!(
            bindings.take_retirements(),
            [Retirement {
                binding,
                context: Context {
                    device: "d".into(),
                    session,
                    generation: 3
                }
            }]
        );
        bindings.reconcile(&model.devices());
        assert!(bindings.take_retirements().is_empty());
        assert!(bindings.retirement_pending() && !bindings.has_slot());
        bindings.retired(binding);
        assert!(!bindings.retirement_pending());
        bind(&mut bindings, &model, "d", next);
    }
    #[test]
    fn a_reattachment_to_the_same_session_refuses_the_previous_scripts_result() {
        let mut model = model();
        let session = up(&mut model, "d", 1);
        let mut bindings = Bindings::new(1).unwrap();
        let binding = bind(&mut bindings, &model, "d", session);
        let ticket = bindings.invoke(&model.devices(), "d", 1).unwrap();
        bindings.reconcile(&[]);
        bindings.retired(binding);
        bind(&mut bindings, &model, "d", session);
        assert_eq!(
            bindings.accept(&model.devices(), &ticket, &outcome(1)),
            Err(Error::Stale)
        );
    }
    #[test]
    fn a_removal_invalidates_results_and_an_ended_session_cannot_attach() {
        let mut model = model();
        let session = up(&mut model, "d", 1);
        let mut bindings = Bindings::new(1).unwrap();
        let binding = bind(&mut bindings, &model, "d", session);
        let ticket = bindings.invoke(&model.devices(), "d", 1).unwrap();
        let mut devices = model.devices();
        devices[0].removal = Some(rusthinq_lifecycle::Removal::Active {
            operation: 1,
            step: rusthinq_lifecycle::Step::Close,
        });
        assert_eq!(
            bindings.accept(&devices, &ticket, &outcome(1)),
            Err(Error::Stale)
        );
        bindings.retired(binding);
        devices[0].removal = None;
        devices[0].session = None;
        assert_eq!(
            bindings
                .attach(&devices, "d".into(), session, None, true)
                .unwrap_err(),
            Error::Stale
        );
    }
    #[test]
    fn an_unused_attachment_binds_nothing() {
        let mut model = model();
        let session = up(&mut model, "d", 1);
        let mut bindings = Bindings::new(1).unwrap();
        let attachment = bindings
            .attach(&model.devices(), "d".into(), session, None, true)
            .unwrap();
        drop(attachment);
        assert_eq!(bindings.generation("d"), None);
        assert!(bindings.has_slot());
        assert_eq!(bind(&mut bindings, &model, "d", session), 1);
    }
    #[test]
    fn attachment_is_refused_for_the_wrong_device_session_or_slot() {
        let mut model = model();
        let session = up(&mut model, "d", 1);
        let mut bindings = Bindings::new(1).unwrap();
        let devices = model.devices();
        let mut attach = |written_for, slot, session| {
            bindings
                .attach(&devices, "d".into(), session, written_for, slot)
                .map(drop)
        };
        assert_eq!(
            attach(Some("other"), true, session),
            Err(Error::InvalidConfig)
        );
        assert_eq!(attach(Some("d"), false, session), Err(Error::Busy));
        let stale = SessionKey {
            generation: 9,
            ..session
        };
        assert_eq!(attach(None, true, stale), Err(Error::Stale));
        assert_eq!(attach(Some("d"), true, session), Ok(()));
    }
    #[test]
    fn a_lost_script_has_no_generation_and_its_results_are_refused() {
        let mut model = model();
        let session = up(&mut model, "d", 1);
        let mut bindings = Bindings::new(1).unwrap();
        let binding = bind(&mut bindings, &model, "d", session);
        let ticket = bindings.invoke(&model.devices(), "d", 1).unwrap();
        bindings.observed("d", binding + 1, 7, true);
        assert_eq!(bindings.generation("d"), Some(1));
        bindings.observed("d", binding, 1, true);
        assert_eq!(bindings.generation("d"), None);
        assert_eq!(
            bindings.accept(&model.devices(), &ticket, &outcome(1)),
            Err(Error::Stopped)
        );
        assert!(!bindings.has_slot());
    }
    #[test]
    fn stop_retires_all_and_refuses_the_rest() {
        let mut model = model();
        let mut bindings = Bindings::new(2).unwrap();
        for id in ["a", "b"] {
            let session = up(&mut model, id, if id == "a" { 1 } else { 2 });
            bind(&mut bindings, &model, id, session);
        }
        let devices = model.devices();
        let ticket = bindings.invoke(&devices, "a", 1).unwrap();
        bindings.stop();
        assert_eq!(bindings.take_retirements().len(), 2);
        assert_eq!(
            bindings.accept(&devices, &ticket, &outcome(1)),
            Err(Error::Stopped)
        );
        assert_eq!(
            bindings.invoke(&devices, "a", 1).unwrap_err(),
            Error::Stopped
        );
        assert_eq!(bindings.reload(&devices, "a", None), Err(Error::Stopped));
    }
    #[test]
    fn a_ticket_of_another_owner_is_stale() {
        let mut model = model();
        let session = up(&mut model, "d", 1);
        let mut one = Bindings::new(1).unwrap();
        let mut two = Bindings::new(1).unwrap();
        bind(&mut one, &model, "d", session);
        bind(&mut two, &model, "d", session);
        let ticket = one.invoke(&model.devices(), "d", 1).unwrap();
        assert_eq!(
            two.accept(&model.devices(), &ticket, &outcome(1)),
            Err(Error::Stale)
        );
    }
}
