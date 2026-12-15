//! Which appliance is bridged and how its traffic is routed: the registration registry fenced
//! by incarnation and local session generation, the reconnect policy, and which messages go
//! which way. Tasks, the appliance broker and delivery are the host's.
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};

/// A local appliance session: the device and the generation of its connection.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Local {
    pub device: String,
    pub generation: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Registration {
    pub device: String,
    pub incarnation: u64,
    pub generation: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub registration: Registration,
    pub enabled: bool,
    pub local: Option<Local>,
    pub last_local_generation: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Changed(Status),
    Deregistered(Registration),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    InvalidConfig,
    InvalidIdentity,
    Capacity,
    GenerationExhausted,
    Stale,
    Disabled,
    IncarnationConflict,
    InvalidPayload,
}
/// Registrations the cloud adapter established, and the local session each is bound to.
pub struct Registry {
    entries: BTreeMap<String, Status>,
    next: u64,
    capacity: usize,
    max_payload: usize,
}
impl Registry {
    pub fn new(capacity: usize, max_payload: usize) -> Result<Self, Error> {
        if capacity == 0 || max_payload == 0 || max_payload > i32::MAX as usize {
            return Err(Error::InvalidConfig);
        }
        Ok(Self {
            entries: BTreeMap::new(),
            next: 0,
            capacity,
            max_payload,
        })
    }
    pub fn snapshot(&self) -> Vec<Status> {
        self.entries.values().cloned().collect()
    }
    /// Record a registration established by the cloud adapter. Re-enabling the same
    /// incarnation preserves its registration; local reconnect never dials.
    pub fn registered(
        &mut self,
        device: String,
        incarnation: u64,
    ) -> Result<(Registration, Change), Error> {
        if device.is_empty()
            || device.len() > 256
            || device.chars().any(char::is_control)
            || incarnation == 0
        {
            return Err(Error::InvalidIdentity);
        }
        if let Some(status) = self.entries.get_mut(&device) {
            if status.registration.incarnation != incarnation {
                return Err(Error::IncarnationConflict);
            }
            status.enabled = true;
            return Ok((status.registration.clone(), Change::Changed(status.clone())));
        }
        if self.entries.len() >= self.capacity {
            return Err(Error::Capacity);
        }
        self.next = self.next.checked_add(1).ok_or(Error::GenerationExhausted)?;
        let registration = Registration {
            device: device.clone(),
            incarnation,
            generation: self.next,
        };
        let status = Status {
            registration: registration.clone(),
            enabled: true,
            local: None,
            last_local_generation: 0,
        };
        self.entries.insert(device, status.clone());
        Ok((registration, Change::Changed(status)))
    }
    fn update(
        &mut self,
        registration: &Registration,
        update: impl FnOnce(&mut Status) -> Result<(), Error>,
    ) -> Result<Change, Error> {
        let status = self
            .entries
            .get_mut(&registration.device)
            .filter(|status| status.registration == *registration)
            .ok_or(Error::Stale)?;
        update(status)?;
        Ok(Change::Changed(status.clone()))
    }
    /// Bind the registration to a local session. An older or a different session of the same
    /// generation is stale: a binding never moves backwards.
    pub fn bind(&mut self, registration: &Registration, local: Local) -> Result<Change, Error> {
        if local.device != registration.device || local.generation == 0 {
            return Err(Error::InvalidIdentity);
        }
        self.update(registration, |status| {
            if local.generation < status.last_local_generation
                || (local.generation == status.last_local_generation
                    && status.local.as_ref() != Some(&local))
            {
                return Err(Error::Stale);
            }
            status.last_local_generation = local.generation;
            status.local = Some(local);
            Ok(())
        })
    }
    pub fn unbind(&mut self, registration: &Registration, local: &Local) -> Result<Change, Error> {
        self.update(registration, |status| {
            if status.local.as_ref() != Some(local) {
                return Err(Error::Stale);
            }
            status.local = None;
            Ok(())
        })
    }
    pub fn disable(&mut self, registration: &Registration) -> Result<Change, Error> {
        self.update(registration, |status| {
            status.enabled = false;
            Ok(())
        })
    }
    /// Call only after the cloud adapter confirms deregistration. Failure leaves the
    /// registration intact; delayed results cannot remove a successor.
    pub fn deregistered(&mut self, registration: &Registration) -> Result<Change, Error> {
        if !self
            .entries
            .get(&registration.device)
            .is_some_and(|status| status.registration == *registration)
        {
            return Err(Error::Stale);
        }
        self.entries.remove(&registration.device);
        Ok(Change::Deregistered(registration.clone()))
    }
    /// A ThinQ1 command from LG for `local`: the registration must be current, enabled and
    /// bound to exactly that session, and the payload this appliance's JSON object. Returns
    /// the parsed command. Token and local target come from the cloud connection's captured
    /// context: a delayed command never reaches a newer session.
    /// A downlink may go to `local` only: the registration is current and enabled, and that
    /// exact appliance session is bound to it.
    pub fn bound(&self, registration: &Registration, local: &Local) -> Result<(), Error> {
        let status = self
            .entries
            .get(&registration.device)
            .filter(|status| status.registration == *registration)
            .ok_or(Error::Stale)?;
        if !status.enabled {
            return Err(Error::Disabled);
        }
        if status.local.as_ref() != Some(local) {
            return Err(Error::Stale);
        }
        Ok(())
    }
    /// A ThinQ1 downlink's payload: bounded, a JSON object, and addressed to this device if it
    /// names one.
    pub fn thinq1_payload(
        &self,
        registration: &Registration,
        payload: &[u8],
    ) -> Result<serde_json::Value, Error> {
        if payload.len() > self.max_payload {
            return Err(Error::InvalidPayload);
        }
        let json: serde_json::Value =
            serde_json::from_slice(payload).map_err(|_| Error::InvalidPayload)?;
        if !json.is_object()
            || json
                .get("Header")
                .and_then(|header| header.get("x-lgedm-deviceId"))
                .is_some_and(|id| id.as_str() != Some(registration.device.as_str()))
        {
            return Err(Error::InvalidPayload);
        }
        Ok(json)
    }
    /// Both checks, for a host whose appliance session is known to be live and ThinQ1.
    pub fn thinq1_downlink(
        &self,
        registration: &Registration,
        local: &Local,
        payload: &[u8],
    ) -> Result<serde_json::Value, Error> {
        self.bound(registration, local)?;
        self.thinq1_payload(registration, payload)
    }
}

/// Reconnecting a bridged appliance: 1 s doubling to a minute, back to 1 s after a session that
/// reached Ready, and a failure logged only when it differs from the last one logged.
#[derive(Debug)]
pub struct Reconnect {
    delay: u64,
    logged: Option<String>,
}
impl Default for Reconnect {
    fn default() -> Self {
        Self {
            delay: 1,
            logged: None,
        }
    }
}
impl Reconnect {
    /// The session ended; `ready` if it had reached Ready. Returns the error to log, if it is
    /// news.
    pub fn ended(&mut self, ready: bool, error: Option<&str>) -> Option<String> {
        if ready {
            self.delay = 1;
            self.logged = None;
        }
        let error = error.map(str::to_owned);
        if error == self.logged {
            return None;
        }
        self.logged = error.clone();
        error
    }
    /// The delay before the next attempt; the one after doubles, to a minute.
    pub fn delay(&mut self) -> Duration {
        let delay = self.delay;
        self.delay = (self.delay * 2).min(60);
        Duration::from_secs(delay)
    }
}

/// The two LG platforms, as routing sees them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Platform {
    ThinQ1,
    ThinQ2,
}
/// Where a command from LG goes.
#[derive(Debug, PartialEq, Eq)]
pub enum Downlink {
    /// An `ack` for a ThinQ2 appliance whose driver acks for itself (aabb_common's ack), as
    /// upstream rethink does: report it delivered without sending.
    Withheld,
    /// To the ThinQ1 appliance through the registry's checks.
    Thinq1,
    /// To the ThinQ2 appliance as cloud traffic of this bridge generation, after the firmware
    /// relay learned from it.
    Thinq2(serde_json::Value),
    /// The session is not Ready: not delivered.
    NotReady,
    /// Not JSON: ends the session.
    Invalid,
}
fn json(payload: &[u8]) -> Option<serde_json::Value> {
    serde_json::from_slice(payload.strip_suffix(&[0]).unwrap_or(payload)).ok()
}
pub fn downlink(platform: Platform, ready: bool, driver: bool, payload: &[u8]) -> Downlink {
    if !ready {
        return Downlink::NotReady;
    }
    match platform {
        Platform::ThinQ1 => Downlink::Thinq1,
        Platform::ThinQ2 => match json(payload) {
            Some(value) if driver && value["cmd"] == "ack" => Downlink::Withheld,
            Some(value) => Downlink::Thinq2(value),
            None => Downlink::Invalid,
        },
    }
}
/// The command name of an undelivered LG message, for its warning: 64 characters at most.
pub fn command_name(payload: &[u8]) -> Option<String> {
    json(payload).and_then(|value| {
        value["cmd"]
            .as_str()
            .map(|cmd| cmd.chars().take(64).collect())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn local(generation: u64) -> Local {
        Local {
            device: "d".into(),
            generation,
        }
    }
    #[test]
    fn registrations_are_fenced_by_incarnation_and_local_generation() {
        let mut registry = Registry::new(1, 1024).unwrap();
        let (first, _) = registry.registered("d".into(), 1).unwrap();
        assert_eq!(
            registry.registered("d".into(), 2),
            Err(Error::IncarnationConflict)
        );
        assert_eq!(registry.registered("e".into(), 1), Err(Error::Capacity));
        registry.bind(&first, local(5)).unwrap();
        assert_eq!(registry.bind(&first, local(4)), Err(Error::Stale));
        registry.bind(&first, local(5)).unwrap();
        assert_eq!(registry.unbind(&first, &local(4)), Err(Error::Stale));
        registry.unbind(&first, &local(5)).unwrap();
        assert_eq!(registry.bind(&first, local(5)), Err(Error::Stale));
        registry.bind(&first, local(6)).unwrap();
        let command = br#"{"Header":{"x-lgedm-deviceId":"d"},"Body":{}}"#;
        assert!(registry.thinq1_downlink(&first, &local(6), command).is_ok());
        assert_eq!(
            registry.thinq1_downlink(&first, &local(5), command),
            Err(Error::Stale)
        );
        let other = br#"{"Header":{"x-lgedm-deviceId":"e"}}"#;
        assert_eq!(
            registry.thinq1_downlink(&first, &local(6), other),
            Err(Error::InvalidPayload)
        );
        registry.disable(&first).unwrap();
        assert_eq!(
            registry.thinq1_downlink(&first, &local(6), command),
            Err(Error::Disabled)
        );
        // Re-enabling the same incarnation keeps the registration.
        let (again, _) = registry.registered("d".into(), 1).unwrap();
        assert_eq!(again, first);
        registry.deregistered(&first).unwrap();
        assert_eq!(registry.deregistered(&first), Err(Error::Stale));
        let (next, _) = registry.registered("d".into(), 2).unwrap();
        assert_eq!(next.generation, 2);
    }
    #[test]
    fn reconnects_back_off_to_a_minute_and_reset_after_a_healthy_session() {
        let mut reconnect = Reconnect::default();
        assert_eq!(
            reconnect.ended(false, Some("refused")),
            Some("refused".into())
        );
        let delays: Vec<_> = (0..8).map(|_| reconnect.delay().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60]);
        // The same failure again is not news.
        assert_eq!(reconnect.ended(false, Some("refused")), None);
        assert_eq!(
            reconnect.ended(false, Some("closed")),
            Some("closed".into())
        );
        assert_eq!(reconnect.ended(true, Some("closed")), Some("closed".into()));
        assert_eq!(reconnect.delay().as_secs(), 1);
    }
    #[test]
    fn commands_route_by_platform_readiness_and_driver_acks() {
        let ack = br#"{"cmd":"ack"}"#;
        assert_eq!(
            downlink(Platform::ThinQ2, false, true, ack),
            Downlink::NotReady
        );
        assert_eq!(
            downlink(Platform::ThinQ2, true, true, ack),
            Downlink::Withheld
        );
        assert!(matches!(
            downlink(Platform::ThinQ2, true, false, b"{\"cmd\":\"ack\"}\0"),
            Downlink::Thinq2(_)
        ));
        assert_eq!(
            downlink(Platform::ThinQ1, true, true, ack),
            Downlink::Thinq1
        );
        assert_eq!(
            downlink(Platform::ThinQ2, true, false, b"x"),
            Downlink::Invalid
        );
        assert_eq!(
            command_name(br#"{"cmd":"Control"}"#).as_deref(),
            Some("Control")
        );
    }
}
