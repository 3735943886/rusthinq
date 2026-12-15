//! Which appliance is paired with which LG account: the durable pairing intent inventory and
//! its stored format. A change is computed here as a [`Commit`]; the host writes its bytes
//! durably and only then [`Pairings::apply`]s it, so what the host holds is always what is
//! stored. The host checks keys and certificates of the material ([`Check`](crate::pairing::Check)).
use crate::pairing::Material;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Owner {
    pub device: String,
    pub incarnation: u64,
    pub account: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attempt {
    pub owner: Owner,
    pub sequence: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub attempt: Attempt,
    pub material: Option<Material>,
    #[serde(default)]
    pub enabled: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    schema: u8,
    next: u64,
    records: BTreeMap<String, Record>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// Not a valid inventory, owner or attempt.
    Invalid,
    /// The device already has a pairing intent; it must be reconciled, never replaced.
    AlreadyOwned,
    AlreadyCompleted,
    /// Removal before LG confirmed it.
    Unconfirmed,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid => "invalid pairing ownership checkpoint",
            Self::AlreadyOwned => "pairing intent already owned",
            Self::AlreadyCompleted => "pairing attempt already completed",
            Self::Unconfirmed => "remote pairing removal unconfirmed",
        })
    }
}
impl std::error::Error for Error {}

/// At most 256 records of at most 256 KB each.
pub const CAPACITY: usize = 256;
/// The largest stored inventory for `capacity` records.
pub fn max_bytes(capacity: usize) -> usize {
    capacity * 262144 + 1024
}

/// A change to store before it takes effect.
#[derive(Debug)]
pub struct Commit {
    next: Checkpoint,
    bytes: Vec<u8>,
}
impl Commit {
    /// What to store, replacing the previous bytes atomically.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pairings {
    checkpoint: Checkpoint,
    capacity: usize,
}
fn owner(owner: &Owner) -> Result<(), Error> {
    if owner.incarnation == 0
        || [&owner.device, &owner.account].iter().any(|value| {
            value.is_empty() || value.len() > 256 || value.chars().any(char::is_control)
        })
    {
        return Err(Error::Invalid);
    }
    Ok(())
}
impl Pairings {
    pub fn new(capacity: usize) -> Result<Self, Error> {
        if capacity == 0 || capacity > CAPACITY {
            return Err(Error::Invalid);
        }
        Ok(Self {
            checkpoint: Checkpoint {
                schema: 1,
                next: 0,
                records: BTreeMap::new(),
            },
            capacity,
        })
    }
    /// The stored inventory, structure checked. The host checks each material's keys and
    /// certificates as well.
    pub fn load(bytes: &[u8], capacity: usize) -> Result<Self, Error> {
        let empty = Self::new(capacity)?;
        if bytes.len() > max_bytes(capacity) {
            return Err(Error::Invalid);
        }
        let saved: Checkpoint = serde_json::from_slice(bytes).map_err(|_| Error::Invalid)?;
        if saved.schema != 1 || saved.records.len() > capacity {
            return Err(Error::Invalid);
        }
        for (id, record) in &saved.records {
            owner(&record.attempt.owner)?;
            if id != &record.attempt.owner.device
                || record.attempt.sequence == 0
                || record.attempt.sequence > saved.next
            {
                return Err(Error::Invalid);
            }
            if let Some(material) = &record.material {
                material.check_structure().map_err(|_| Error::Invalid)?;
            }
        }
        Ok(Self {
            checkpoint: saved,
            ..empty
        })
    }
    pub fn records(&self) -> Vec<Record> {
        self.checkpoint.records.values().cloned().collect()
    }
    pub fn record(&self, device: &str) -> Option<&Record> {
        self.checkpoint.records.get(device)
    }
    /// Persist before the first remote pairing mutation. Unknown outcomes remain owned.
    /// An existing intent must be reconciled explicitly; it is never retried implicitly.
    pub fn begin(&self, ownership: Owner) -> Result<(Commit, Attempt), Error> {
        let (next, attempt) = self.insert(ownership, None)?;
        Ok((self.commit(next)?, attempt))
    }
    /// Account inventory has confirmed this registration. Import in one durable
    /// write, always disabled; an existing intent must never be overwritten.
    pub fn adopt(&self, ownership: Owner, material: Material) -> Result<Commit, Error> {
        material.check_structure().map_err(|_| Error::Invalid)?;
        let (next, _) = self.insert(ownership, Some(material))?;
        self.commit(next)
    }
    fn insert(
        &self,
        ownership: Owner,
        material: Option<Material>,
    ) -> Result<(Checkpoint, Attempt), Error> {
        owner(&ownership)?;
        if self.checkpoint.records.contains_key(&ownership.device) {
            return Err(Error::AlreadyOwned);
        }
        if self.checkpoint.records.len() == self.capacity {
            return Err(Error::Invalid);
        }
        let mut next = self.checkpoint.clone();
        next.next = next.next.checked_add(1).ok_or(Error::Invalid)?;
        let attempt = Attempt {
            owner: ownership,
            sequence: next.next,
        };
        next.records.insert(
            attempt.owner.device.clone(),
            Record {
                attempt: attempt.clone(),
                material,
                enabled: false,
            },
        );
        Ok((next, attempt))
    }
    pub fn complete(&self, attempt: &Attempt, material: Material) -> Result<Commit, Error> {
        material.check_structure().map_err(|_| Error::Invalid)?;
        let record = self.current(attempt)?;
        if record.material.is_some() {
            return Err(Error::AlreadyCompleted);
        }
        let mut next = self.checkpoint.clone();
        next.records
            .get_mut(&attempt.owner.device)
            .ok_or(Error::Invalid)?
            .material = Some(material);
        self.commit(next)
    }
    /// Durable enable intent is separate from remote registration ownership.
    pub fn set_enabled(&self, attempt: &Attempt, enabled: bool) -> Result<Commit, Error> {
        if enabled && self.current(attempt)?.material.is_none() {
            return Err(Error::Invalid);
        }
        self.current(attempt)?;
        let mut next = self.checkpoint.clone();
        next.records
            .get_mut(&attempt.owner.device)
            .ok_or(Error::Invalid)?
            .enabled = enabled;
        self.commit(next)
    }
    /// Call only once the cloud no longer has the device; failure preserves cleanup ownership.
    pub fn remove_confirmed(&self, attempt: &Attempt, confirmed: bool) -> Result<Commit, Error> {
        self.current(attempt)?;
        if !confirmed {
            return Err(Error::Unconfirmed);
        }
        let mut next = self.checkpoint.clone();
        next.records.remove(&attempt.owner.device);
        self.commit(next)
    }
    /// The commit was stored durably: it takes effect.
    pub fn apply(&mut self, commit: Commit) {
        self.checkpoint = commit.next;
    }
    /// The most records it holds.
    pub fn capacity(&self) -> usize {
        self.capacity
    }
    /// The stored form of the current inventory.
    pub fn bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&self.checkpoint).unwrap_or_default()
    }
    fn current(&self, attempt: &Attempt) -> Result<&Record, Error> {
        self.checkpoint
            .records
            .get(&attempt.owner.device)
            .filter(|record| record.attempt == *attempt)
            .ok_or(Error::Invalid)
    }
    fn commit(&self, next: Checkpoint) -> Result<Commit, Error> {
        let bytes = serde_json::to_vec(&next).map_err(|_| Error::Invalid)?;
        if bytes.len() > max_bytes(self.capacity) {
            return Err(Error::Invalid);
        }
        Ok(Commit { next, bytes })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn ownership(incarnation: u64) -> Owner {
        Owner {
            device: "d".into(),
            incarnation,
            account: "account".into(),
        }
    }
    fn material() -> Material {
        Material::ThinQ1 {
            http_server: "https://cloud.example".into(),
            rti_server: "rti.example:5222".into(),
        }
    }
    fn stored(pairings: &mut Pairings, commit: Commit) -> Pairings {
        let bytes = commit.bytes().to_vec();
        pairings.apply(commit);
        let restored = Pairings::load(&bytes, 4).unwrap();
        assert_eq!(&restored, pairings);
        restored
    }
    #[test]
    fn intents_are_owned_until_removal_is_confirmed() {
        let mut pairings = Pairings::new(4).unwrap();
        let (commit, first) = pairings.begin(ownership(1)).unwrap();
        // Nothing changes before the commit is applied.
        assert!(pairings.records().is_empty());
        let mut pairings = stored(&mut pairings, commit);
        assert!(pairings.records()[0].material.is_none());
        assert_eq!(
            pairings.begin(ownership(2)).unwrap_err(),
            Error::AlreadyOwned
        );
        let commit = pairings.complete(&first, material()).unwrap();
        let mut pairings = stored(&mut pairings, commit);
        assert_eq!(
            pairings.complete(&first, material()).unwrap_err(),
            Error::AlreadyCompleted
        );
        assert_eq!(
            pairings.remove_confirmed(&first, false).unwrap_err(),
            Error::Unconfirmed
        );
        let commit = pairings.remove_confirmed(&first, true).unwrap();
        let mut pairings = stored(&mut pairings, commit);
        let (commit, second) = pairings.begin(ownership(2)).unwrap();
        let pairings = stored(&mut pairings, commit);
        assert!(second.sequence > first.sequence);
        assert!(pairings.complete(&first, material()).is_err());
    }
    #[test]
    fn adoption_is_disabled_and_enabling_needs_material() {
        let mut pairings = Pairings::new(4).unwrap();
        let commit = pairings.adopt(ownership(1), material()).unwrap();
        let mut pairings = stored(&mut pairings, commit);
        let record = pairings.records().remove(0);
        assert!(!record.enabled && record.material.is_some());
        let commit = pairings.set_enabled(&record.attempt, true).unwrap();
        let pairings = stored(&mut pairings, commit);
        assert!(pairings.records()[0].enabled);
        let mut wrong = record.attempt.clone();
        wrong.owner.account = "other".into();
        assert!(pairings.set_enabled(&wrong, false).is_err());
        let mut fresh = Pairings::new(4).unwrap();
        let (commit, attempt) = fresh.begin(ownership(1)).unwrap();
        fresh.apply(commit);
        assert!(fresh.set_enabled(&attempt, true).is_err());
    }
    #[test]
    fn malformed_inventories_are_refused() {
        for bytes in [
            &b"unknown"[..],
            br#"{"schema":2,"next":0,"records":{}}"#,
            br#"{"schema":1,"next":0,"records":{"x":{"attempt":{"owner":{"device":"d","incarnation":1,"account":"a"},"sequence":1},"material":null}}}"#,
        ] {
            assert_eq!(Pairings::load(bytes, 4).unwrap_err(), Error::Invalid);
        }
        assert!(Pairings::load(br#"{"schema":1,"next":0,"records":{}}"#, 4).is_ok());
    }
}
