//! Which connection owns which device, and the generation numbers that order them.
//!
//! One registry serves every appliance connection, ThinQ1 and ThinQ2. The host keeps it
//! behind its own lock and acts on what each call returns: it broadcasts events and signals
//! the connection behind a replaced or closed entry through that entry's handle `H`.
use crate::{Disconnect, Protocol, Reject, SessionId};
use std::collections::{BTreeSet, HashMap};

/// The current session of one device.
#[derive(Debug, PartialEq)]
pub struct Entry<H> {
    pub protocol: Protocol,
    pub id: SessionId,
    pub ready: bool,
    /// The host's way to reach the connection: its command queues and close signal.
    pub handle: H,
}

pub struct Registry<H> {
    entries: HashMap<String, Entry<H>>,
    generation: u64,
    generation_ceiling: u64,
    /// Generations of live connections, identified or not.
    active: BTreeSet<u64>,
    /// The newest generation each device was identified at, kept while an older connection
    /// is still active, so a slow older handshake cannot take a device back.
    identified: HashMap<String, u64>,
    stopped: bool,
    max_connections: usize,
}

impl<H> Registry<H> {
    pub fn new(generation_floor: u64, generation_ceiling: u64, max_connections: usize) -> Self {
        Self {
            entries: HashMap::new(),
            generation: generation_floor,
            generation_ceiling,
            active: BTreeSet::new(),
            identified: HashMap::new(),
            stopped: false,
            max_connections,
        }
    }
    pub fn stop(&mut self) {
        self.stopped = true;
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped
    }

    /// A new connection's generation. It counts against `max_connections` until `finish`.
    pub fn admit(&mut self) -> Result<u64, Reject> {
        if self.stopped {
            return Err(Reject::Stopped);
        }
        if self.active.len() >= self.max_connections {
            return Err(Reject::Busy);
        }
        self.generation = self.next_generation().ok_or(Reject::GenerationExhausted)?;
        self.active.insert(self.generation);
        Ok(self.generation)
    }
    fn next_generation(&self) -> Option<u64> {
        self.generation
            .checked_add(1)
            .filter(|next| *next <= self.generation_ceiling)
    }
    pub fn is_active(&self, generation: u64) -> bool {
        self.active.contains(&generation)
    }
    /// `(last allocated, ceiling)`.
    pub fn generation_budget(&self) -> (u64, u64) {
        (self.generation, self.generation_ceiling)
    }
    /// Apply only a durably committed contiguous extension from the owner.
    pub fn extend_generations(&mut self, floor: u64, ceiling: u64) -> Result<(), Reject> {
        if self.stopped {
            return Err(Reject::Stopped);
        }
        if floor != self.generation_ceiling || ceiling <= floor {
            return Err(Reject::InvalidConfig);
        }
        self.generation_ceiling = ceiling;
        Ok(())
    }

    fn owned(&self, id: &SessionId) -> Option<&Entry<H>> {
        self.entries.get(&id.device).filter(|entry| entry.id == *id)
    }
    /// The connection may go on: not stopped, and still the owner of its device if it has one.
    pub fn is_current(&self, id: Option<&SessionId>) -> bool {
        !self.stopped && id.is_none_or(|id| self.owned(id).is_some())
    }
    /// Events of this session may be published: not stopped, and it owns its device.
    pub fn owns(&self, id: &SessionId) -> bool {
        !self.stopped && self.owned(id).is_some()
    }
    /// The ready entry of exactly this session.
    pub fn ready(&self, id: &SessionId) -> Option<&Entry<H>> {
        self.owned(id).filter(|entry| entry.ready)
    }
    /// The ready entry a command for this session goes to.
    pub fn route(&self, id: &SessionId) -> Result<&Entry<H>, Reject> {
        if self.stopped {
            return Err(Reject::Stopped);
        }
        self.ready(id).ok_or(Reject::StaleSession)
    }
    pub fn snapshot(&self) -> Vec<SessionId> {
        self.entries
            .values()
            .filter(|entry| entry.ready)
            .map(|entry| entry.id.clone())
            .collect()
    }

    /// Bind `id.device` to this connection. On success returns the entry it replaced, whose
    /// connection the host must close. `Closed` refuses: stopped, a newer generation already
    /// identified this device, or too many identities are pinned by older connections.
    pub fn identify(
        &mut self,
        id: SessionId,
        protocol: Protocol,
        ready: bool,
        handle: H,
    ) -> Result<Option<Entry<H>>, Disconnect> {
        if self.stopped
            || self
                .identified
                .get(&id.device)
                .is_some_and(|latest| *latest >= id.generation)
        {
            return Err(Disconnect::Closed);
        }
        // An older unidentified peer can pin history; refuse new identities rather than
        // retaining unbounded generation tombstones.
        if !self.identified.contains_key(&id.device)
            && self.identified.len() >= self.max_connections
        {
            return Err(Disconnect::Closed);
        }
        self.identified.insert(id.device.clone(), id.generation);
        Ok(self.entries.insert(
            id.device.clone(),
            Entry {
                protocol,
                id,
                ready,
                handle,
            },
        ))
    }

    /// A connection that already owns `previous` provisions again: it moves to a fresh
    /// generation and gives up its entry. Returns the new generation and the removed entry
    /// (the host reports it Down if it was ready). The caller then `identify`s again.
    pub fn reidentify(
        &mut self,
        previous: &SessionId,
        generation: u64,
    ) -> Result<(u64, Option<Entry<H>>), Disconnect> {
        if self.stopped || self.owned(previous).is_none() {
            return Err(Disconnect::Closed);
        }
        let next = self.next_generation().ok_or(Disconnect::ThinQ2(
            rusthinq_protocol::thinq2::Error::CounterExhausted,
        ))?;
        self.generation = next;
        self.active.remove(&generation);
        self.active.insert(next);
        Ok((next, self.entries.remove(&previous.device)))
    }

    /// The session completed provisioning. False if it no longer owns its device.
    pub fn mark_ready(&mut self, id: &SessionId) -> bool {
        if self.stopped {
            return false;
        }
        match self
            .entries
            .get_mut(&id.device)
            .filter(|entry| entry.id == *id)
        {
            Some(entry) => {
                entry.ready = true;
                true
            }
            None => false,
        }
    }

    /// Close exactly this ready session. Returns its entry; the host signals its connection
    /// and reports it Down.
    pub fn close(&mut self, id: &SessionId) -> Result<Entry<H>, Reject> {
        if self.ready(id).is_none() {
            return Err(Reject::StaleSession);
        }
        Ok(self.entries.remove(&id.device).expect("ready entry"))
    }

    /// The connection of `generation` ended. Removes its entry if it still owns one and
    /// returns that session when it was ready (the host reports it Down).
    pub fn finish(&mut self, id: Option<&SessionId>, generation: u64) -> Option<SessionId> {
        let down = id
            .filter(|id| self.owned(id).is_some())
            .and_then(|id| self.entries.remove(&id.device))
            .filter(|entry| entry.ready)
            .map(|entry| entry.id);
        self.active.remove(&generation);
        let oldest = self.active.first().copied();
        self.identified
            .retain(|_, latest| oldest.is_some_and(|oldest| oldest <= *latest));
        down
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(device: &str, generation: u64) -> SessionId {
        SessionId {
            device: device.into(),
            generation,
        }
    }

    #[test]
    fn admission_is_bounded_by_connections_and_the_generation_ceiling() {
        let mut registry = Registry::<()>::new(10, 12, 2);
        assert_eq!(registry.admit(), Ok(11));
        assert_eq!(registry.admit(), Ok(12));
        assert_eq!(registry.admit(), Err(Reject::Busy));
        registry.finish(None, 11);
        assert_eq!(registry.admit(), Err(Reject::GenerationExhausted));
        assert_eq!(
            registry.extend_generations(11, 20),
            Err(Reject::InvalidConfig)
        );
        registry.extend_generations(12, 20).unwrap();
        assert_eq!(registry.admit(), Ok(13));
        assert_eq!(registry.generation_budget(), (13, 20));
        registry.stop();
        assert_eq!(registry.admit(), Err(Reject::Stopped));
    }

    #[test]
    fn a_newer_identity_replaces_and_an_older_one_is_fenced() {
        let mut registry = Registry::new(0, u64::MAX, 8);
        let (old, new) = (registry.admit().unwrap(), registry.admit().unwrap());
        let replaced = registry
            .identify(id("d", new), Protocol::ThinQ1, true, "new")
            .unwrap();
        assert!(replaced.is_none());
        // The slower, older handshake finishes later and must not take the device back.
        assert!(matches!(
            registry.identify(id("d", old), Protocol::ThinQ1, true, "old"),
            Err(Disconnect::Closed)
        ));
        assert!(registry.owns(&id("d", new)));
        assert!(!registry.is_current(Some(&id("d", old))));
        assert!(registry.is_current(None));
        assert_eq!(registry.route(&id("d", new)).unwrap().handle, "new");
        assert_eq!(
            registry.route(&id("d", old)).err(),
            Some(Reject::StaleSession)
        );
    }

    #[test]
    fn identities_pinned_by_an_old_connection_are_bounded_then_pruned() {
        let mut registry = Registry::new(0, u64::MAX, 2);
        let pinning = registry.admit().unwrap();
        let first = registry.admit().unwrap();
        registry
            .identify(id("a", first), Protocol::ThinQ2, false, ())
            .unwrap();
        registry.finish(Some(&id("a", first)), first);
        let second = registry.admit().unwrap();
        registry
            .identify(id("b", second), Protocol::ThinQ2, false, ())
            .unwrap();
        let third = registry.admit();
        assert_eq!(third, Err(Reject::Busy), "pinning + second are active");
        registry.finish(Some(&id("b", second)), second);
        let third = registry.admit().unwrap();
        // `a` and `b` are still remembered while the older connection lives.
        assert!(matches!(
            registry.identify(id("c", third), Protocol::ThinQ2, false, ()),
            Err(Disconnect::Closed)
        ));
        registry.finish(None, pinning);
        registry.finish(None, third);
        let fourth = registry.admit().unwrap();
        assert!(
            registry
                .identify(id("c", fourth), Protocol::ThinQ2, false, ())
                .is_ok()
        );
    }

    #[test]
    fn readiness_close_and_finish_report_down_only_for_ready_sessions() {
        let mut registry = Registry::new(0, u64::MAX, 4);
        let generation = registry.admit().unwrap();
        let session = id("d", generation);
        registry
            .identify(session.clone(), Protocol::ThinQ2, false, ())
            .unwrap();
        assert!(registry.snapshot().is_empty());
        assert_eq!(registry.close(&session).err(), Some(Reject::StaleSession));
        assert!(registry.mark_ready(&session));
        assert_eq!(registry.snapshot(), std::slice::from_ref(&session));
        assert_eq!(
            registry.finish(Some(&session), generation),
            Some(session.clone())
        );
        assert!(!registry.is_active(generation));
        assert!(!registry.mark_ready(&session));

        let generation = registry.admit().unwrap();
        let session = id("d", generation);
        registry
            .identify(session.clone(), Protocol::ThinQ1, true, ())
            .unwrap();
        assert_eq!(registry.close(&session).unwrap().id, session);
        assert_eq!(
            registry.finish(Some(&session), generation),
            None,
            "already closed"
        );
    }

    #[test]
    fn reidentification_moves_to_a_new_generation_within_the_ceiling() {
        let mut registry = Registry::new(0, 3, 4);
        let generation = registry.admit().unwrap();
        let first = id("d", generation);
        registry
            .identify(first.clone(), Protocol::ThinQ2, false, 1)
            .unwrap();
        registry.mark_ready(&first);
        let (next, removed) = registry.reidentify(&first, generation).unwrap();
        assert_eq!(next, 2);
        assert!(removed.is_some_and(|entry| entry.ready && entry.handle == 1));
        assert!(!registry.is_active(generation) && registry.is_active(next));
        registry
            .identify(id("d", next), Protocol::ThinQ2, false, 2)
            .unwrap();
        // A stale identity, or one past the ceiling, cannot move.
        assert!(matches!(
            registry.reidentify(&first, next),
            Err(Disconnect::Closed)
        ));
        let (last, _) = registry.reidentify(&id("d", next), next).unwrap();
        registry
            .identify(id("d", last), Protocol::ThinQ2, false, 3)
            .unwrap();
        assert!(matches!(
            registry.reidentify(&id("d", last), last),
            Err(Disconnect::ThinQ2(
                rusthinq_protocol::thinq2::Error::CounterExhausted
            ))
        ));
    }
}
