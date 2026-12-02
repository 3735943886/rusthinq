//! Durable L2 device ledger and process-wide L3 generation high-water mark: what is written,
//! in which format, and what may follow a failed write. The host replaces the stored bytes.
use rusthinq_lifecycle::{Entry, Ledger, Model};
use serde_json::{Value, json};
use std::{collections::BTreeMap, io, time::Duration};

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceMetadata {
    pub incarnation: u64,
    pub model_name: String,
    pub device_type: String,
    pub thinq2: bool,
    #[serde(default)]
    pub model_id: String,
    #[serde(default)]
    pub sw_version: String,
    #[serde(default)]
    pub last_seen_unix: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct State {
    pub metadata: BTreeMap<String, DeviceMetadata>,
    pub ledger: Ledger,
    /// Persisted high-water mark, including unused reservations. Without a new
    /// reservation use it as L3's floor; a new block supplies its own floor/ceiling.
    pub generation_floor: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenerationBlock {
    pub floor: u64,
    pub ceiling: u64,
}

/// One replacement of the stored bytes. Give it back to [`Store::finished`] with its result;
/// until then the store refuses every other write.
#[must_use = "the store stays busy until `finished`"]
#[derive(Debug)]
pub struct Write {
    candidate: State,
    bytes: Vec<u8>,
}
impl Write {
    /// The host must replace the previous bytes atomically, and report success only once the
    /// replacement is durable.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}
#[derive(Debug)]
pub struct Store {
    capacity: usize,
    state: State,
    writing: bool,
    uncertain: bool,
}
impl Store {
    /// The most bytes a valid state of `capacity` devices may take; a host refuses larger.
    pub fn maximum(capacity: usize) -> io::Result<usize> {
        if capacity == 0 {
            return Err(invalid("invalid lifecycle storage configuration"));
        }
        capacity
            .checked_mul(8192)
            .and_then(|n| n.checked_add(256))
            .ok_or_else(|| invalid("lifecycle capacity overflow"))
    }
    /// Nothing stored initializes empty state. Corrupt or incompatible bytes fail explicitly;
    /// no automatic migration from 0.1 is attempted.
    pub fn open(bytes: Option<&[u8]>, capacity: usize) -> io::Result<Self> {
        let maximum = Self::maximum(capacity)?;
        let state = match bytes {
            Some(bytes) if bytes.len() > maximum => {
                return Err(invalid("checkpoint capacity exceeded"));
            }
            Some(bytes) => decode(bytes, capacity)?,
            None => State {
                ledger: Ledger::default(),
                generation_floor: 0,
                metadata: Default::default(),
            },
        };
        Ok(Self {
            capacity,
            state,
            writing: false,
            uncertain: false,
        })
    }
    /// The last state known to be durable.
    pub fn state(&self) -> &State {
        &self.state
    }
    pub fn capacity(&self) -> usize {
        self.capacity
    }
    /// A write failed: the stored bytes may be the old or the new ones. Nothing is written
    /// until the host opens a new store from what is stored.
    pub fn requires_reopen(&self) -> bool {
        self.uncertain
    }
    fn ready(&self, message: &'static str) -> io::Result<()> {
        if self.uncertain {
            Err(io::Error::other(message))
        } else if self.writing {
            Err(io::Error::other("lifecycle checkpoint write in progress"))
        } else {
            Ok(())
        }
    }
    fn begin(&mut self, candidate: State) -> Write {
        self.writing = true;
        let bytes = encode(&candidate);
        Write { candidate, bytes }
    }
    /// The host's result for `write`. State changes only on success; a failure blocks every
    /// later write until reopened.
    pub fn finished(&mut self, write: Write, result: io::Result<()>) -> io::Result<()> {
        self.writing = false;
        match result {
            Ok(()) => {
                self.state = write.candidate;
                Ok(())
            }
            Err(error) => {
                self.uncertain = true;
                Err(error)
            }
        }
    }
    /// Reserve before transport admission; the block is usable once the write succeeded.
    /// Unused numbers are intentionally lost after restart; no generation in this range is
    /// issued by a later process.
    pub fn reserve_generations(&mut self, count: u64) -> io::Result<(GenerationBlock, Write)> {
        self.ready("lifecycle checkpoint uncertain; reopen before reservation")?;
        if count == 0 {
            return Err(invalid("zero generation reservation"));
        }
        let floor = self.state.generation_floor;
        let ceiling = floor
            .checked_add(count)
            .ok_or_else(|| invalid("generation reservation exhausted"))?;
        let candidate = State {
            generation_floor: ceiling,
            ..self.state.clone()
        };
        Ok((GenerationBlock { floor, ceiling }, self.begin(candidate)))
    }
    /// Acknowledge L2 persistence effects only after this returns success.
    /// Same-revision identical retries are permitted; conflicting/stale writes fail.
    pub fn save(&mut self, ledger: &Ledger) -> io::Result<Write> {
        self.ready("lifecycle checkpoint uncertain; reopen before retry")?;
        validate(ledger, self.capacity)?;
        if ledger.revision < self.state.ledger.revision
            || ledger.next_incarnation < self.state.ledger.next_incarnation
            || ledger.revision == self.state.ledger.revision && ledger != &self.state.ledger
        {
            return Err(invalid("stale or conflicting lifecycle checkpoint"));
        }
        let floor = ledger
            .entries
            .iter()
            .map(|entry| entry.last_generation)
            .max()
            .unwrap_or(0)
            .max(self.state.generation_floor);
        let candidate = State {
            ledger: ledger.clone(),
            generation_floor: floor,
            metadata: self
                .state
                .metadata
                .iter()
                .filter(|(id, meta)| {
                    ledger
                        .entries
                        .iter()
                        .any(|entry| entry.id == **id && entry.incarnation == meta.incarnation)
                })
                .map(|(id, meta)| (id.clone(), meta.clone()))
                .collect(),
        };
        Ok(self.begin(candidate))
    }
    /// Model data shares the ledger's exclusive serialized writer and incarnation fence.
    pub fn save_metadata(
        &mut self,
        updates: &BTreeMap<String, DeviceMetadata>,
    ) -> io::Result<Write> {
        self.ready("lifecycle checkpoint uncertain; reopen before metadata write")?;
        let mut candidate = self.state.clone();
        for (id, meta) in updates {
            if !candidate
                .ledger
                .entries
                .iter()
                .any(|entry| entry.id == *id && entry.incarnation == meta.incarnation)
            {
                return Err(invalid("stale model incarnation"));
            }
            candidate.metadata.insert(id.clone(), meta.clone());
        }
        validate_metadata(&candidate)?;
        Ok(self.begin(candidate))
    }
}

fn validate(ledger: &Ledger, capacity: usize) -> io::Result<()> {
    if ledger.entries.len() > capacity || ledger.entries.iter().any(|entry| entry.id.len() > 256) {
        return Err(invalid("lifecycle device capacity or identity exceeded"));
    }
    Model::new(ledger.clone(), Duration::ZERO, Duration::ZERO)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(())
}
fn encode(state: &State) -> Vec<u8> {
    serde_json::to_vec(&json!({"version":2,"metadata":state.metadata,"generation_floor":state.generation_floor,"revision":state.ledger.revision,"next_incarnation":state.ledger.next_incarnation,
        "entries":state.ledger.entries.iter().map(|entry| json!({"id":entry.id,"incarnation":entry.incarnation,"last_generation":entry.last_generation})).collect::<Vec<_>>()})).expect("JSON values")
}
fn decode(bytes: &[u8], capacity: usize) -> io::Result<State> {
    let value: Value =
        serde_json::from_slice(bytes).map_err(|_| invalid("invalid lifecycle JSON"))?;
    if !matches!(value["version"].as_u64(), Some(1 | 2)) {
        return Err(invalid("unsupported lifecycle version"));
    }
    let entries = value["entries"]
        .as_array()
        .ok_or_else(|| invalid("missing lifecycle entries"))?;
    if entries.len() > capacity {
        return Err(invalid("lifecycle capacity exceeded"));
    }
    let mut ledger = Ledger {
        revision: number(&value, "revision")?,
        next_incarnation: number(&value, "next_incarnation")?,
        entries: Vec::with_capacity(entries.len()),
    };
    for entry in entries {
        let id = entry["id"]
            .as_str()
            .ok_or_else(|| invalid("invalid lifecycle identity"))?;
        ledger.entries.push(Entry {
            id: id.into(),
            incarnation: number(entry, "incarnation")?,
            last_generation: number(entry, "last_generation")?,
        });
    }
    validate(&ledger, capacity)?;
    let generation_floor = number(&value, "generation_floor")?;
    if ledger
        .entries
        .iter()
        .any(|entry| entry.last_generation > generation_floor)
    {
        return Err(invalid("generation floor below saved session"));
    }
    let metadata = if value["version"].as_u64() == Some(2) {
        serde_json::from_value(value["metadata"].clone())
            .map_err(|_| invalid("invalid model metadata"))?
    } else {
        Default::default()
    };
    let state = State {
        ledger,
        generation_floor,
        metadata,
    };
    validate_metadata(&state)?;
    Ok(state)
}
fn validate_metadata(state: &State) -> io::Result<()> {
    if state.metadata.len() > state.ledger.entries.len() {
        return Err(invalid("more model metadata than devices"));
    }
    for (id, meta) in &state.metadata {
        if meta.model_name.is_empty()
            || meta.model_name.len() > 256
            || meta.model_name.chars().any(char::is_control)
            || meta.model_id.len() > 256
            || meta.model_id.chars().any(char::is_control)
            || meta.sw_version.len() > 256
            || meta.sw_version.chars().any(char::is_control)
            || meta.device_type.len() > 128
            || meta.device_type.chars().any(char::is_control)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid model metadata for device {id:?}"),
            ));
        }
        if !state
            .ledger
            .entries
            .iter()
            .any(|entry| entry.id == *id && entry.incarnation == meta.incarnation)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "model metadata for device {id:?} incarnation {} matches no device entry",
                    meta.incarnation
                ),
            ));
        }
    }
    Ok(())
}
fn number(value: &Value, field: &str) -> io::Result<u64> {
    value[field]
        .as_u64()
        .ok_or_else(|| invalid("missing or invalid lifecycle counter"))
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn entry(id: &str, last_generation: u64) -> Entry {
        Entry {
            id: id.into(),
            incarnation: 1,
            last_generation,
        }
    }
    fn ledger(revision: u64, entries: Vec<Entry>) -> Ledger {
        Ledger {
            revision,
            next_incarnation: 2,
            entries,
        }
    }
    fn metadata() -> BTreeMap<String, DeviceMetadata> {
        BTreeMap::from([(
            "d".into(),
            DeviceMetadata {
                incarnation: 1,
                model_name: "M".into(),
                ..Default::default()
            },
        )])
    }
    #[test]
    fn state_moves_only_after_the_host_confirmed() {
        let mut store = Store::open(None, 2).unwrap();
        let (block, write) = store.reserve_generations(10).unwrap();
        assert_eq!((block.floor, block.ceiling), (0, 10));
        assert_eq!(store.state().generation_floor, 0);
        let bytes = write.bytes().to_vec();
        store.finished(write, Ok(())).unwrap();
        assert_eq!(store.state().generation_floor, 10);
        let mut reopened = Store::open(Some(&bytes), 2).unwrap();
        assert_eq!(reopened.state(), store.state());
        let (block, _) = reopened.reserve_generations(5).unwrap();
        assert_eq!((block.floor, block.ceiling), (10, 15));
    }
    #[test]
    fn one_write_at_a_time() {
        let mut store = Store::open(None, 2).unwrap();
        let (_, write) = store.reserve_generations(1).unwrap();
        assert!(store.reserve_generations(1).is_err());
        assert!(store.save(&ledger(1, vec![entry("d", 1)])).is_err());
        assert!(store.save_metadata(&metadata()).is_err());
        assert!(!store.requires_reopen());
        store.finished(write, Ok(())).unwrap();
        assert!(store.save(&ledger(1, vec![entry("d", 1)])).is_ok());
    }
    #[test]
    fn a_failed_write_blocks_every_later_one() {
        let mut store = Store::open(None, 2).unwrap();
        let (_, write) = store.reserve_generations(10).unwrap();
        assert!(
            store
                .finished(write, Err(io::Error::other("disk")))
                .is_err()
        );
        assert!(store.requires_reopen());
        assert_eq!(store.state().generation_floor, 0);
        assert!(store.reserve_generations(1).is_err());
        assert!(store.save(&ledger(1, vec![entry("d", 1)])).is_err());
        assert!(store.save_metadata(&metadata()).is_err());
    }
    #[test]
    fn a_refused_write_changes_nothing() {
        let mut store = Store::open(None, 1).unwrap();
        assert!(store.reserve_generations(0).is_err());
        assert!(store.save_metadata(&metadata()).is_err());
        let full = ledger(1, vec![entry("a", 1), entry("b", 2)]);
        assert!(store.save(&full).is_err());
        let write = store.save(&ledger(2, vec![entry("d", 7)])).unwrap();
        store.finished(write, Ok(())).unwrap();
        assert_eq!(store.state().generation_floor, 7);
        assert!(store.save(&ledger(1, vec![entry("d", 7)])).is_err());
        assert!(store.save(&ledger(2, vec![entry("d", 8)])).is_err());
        let write = store.save(&ledger(2, vec![entry("d", 7)])).unwrap();
        store.finished(write, Ok(())).unwrap();
    }
    #[test]
    fn metadata_follows_its_device() {
        let mut store = Store::open(None, 1).unwrap();
        let write = store.save(&ledger(1, vec![entry("d", 1)])).unwrap();
        store.finished(write, Ok(())).unwrap();
        let write = store.save_metadata(&metadata()).unwrap();
        store.finished(write, Ok(())).unwrap();
        assert_eq!(store.state().metadata, metadata());
        let write = store.save(&ledger(2, vec![])).unwrap();
        store.finished(write, Ok(())).unwrap();
        assert!(store.state().metadata.is_empty());
        assert_eq!(store.state().generation_floor, 1);
    }
    #[test]
    fn oversized_and_foreign_bytes_are_refused() {
        let maximum = Store::maximum(1).unwrap();
        assert!(Store::open(Some(&vec![b' '; maximum + 1]), 1).is_err());
        assert!(Store::open(Some(br#"{"version":3}"#), 1).is_err());
        assert!(Store::open(None, 0).is_err());
    }
}
