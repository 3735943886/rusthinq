//! Durable pairing intent inventory: `rusthinq_cloud::pairings` in a checkpoint file, with the
//! material's keys and certificates checked by OpenSSL. Callers run filesystem operations off
//! I/O tasks.
use rusthinq_bridge::pairing::{Material, Validate};
use rusthinq_cloud::pairings::{self as core, Pairings};
pub use rusthinq_cloud::pairings::{Attempt, Owner, Record};
use std::{io, path::Path};
pub struct Store {
    file: crate::checkpoint::Checkpoint,
    pairings: Pairings,
}
fn invalid() -> io::Error {
    error(core::Error::Invalid)
}
fn error(error: core::Error) -> io::Error {
    let kind = match error {
        core::Error::Invalid => io::ErrorKind::InvalidData,
        core::Error::AlreadyOwned | core::Error::AlreadyCompleted => io::ErrorKind::AlreadyExists,
        core::Error::Unconfirmed => io::ErrorKind::Other,
    };
    io::Error::new(kind, error.to_string())
}
impl Store {
    pub fn open(path: &Path, capacity: usize) -> io::Result<Self> {
        if capacity == 0 || capacity > core::CAPACITY || path.file_name().is_none() {
            return Err(invalid());
        }
        let file = crate::checkpoint::Checkpoint::open(path)?;
        let pairings = match file.read(core::max_bytes(capacity))? {
            Some(bytes) => {
                let pairings = Pairings::load(&bytes, capacity).map_err(error)?;
                for record in pairings.records() {
                    if let Some(material) = &record.material {
                        material.validate_stored().map_err(|_| invalid())?;
                    }
                }
                pairings
            }
            None => Pairings::new(capacity).map_err(error)?,
        };
        Ok(Self { file, pairings })
    }
    pub fn snapshot(&self) -> Vec<Record> {
        self.pairings.records()
    }
    /// What is stored, as the bridge loads it.
    pub fn bytes(&self) -> Vec<u8> {
        self.pairings.bytes()
    }
    /// Replace what is stored with what the bridge decided, atomically and durably.
    pub fn replace(&mut self, bytes: &[u8]) -> io::Result<()> {
        let pairings = Pairings::load(bytes, self.pairings.capacity()).map_err(error)?;
        self.file
            .ensure_ready("pairing checkpoint uncertain; reopen required")?;
        self.file.replace(
            bytes,
            ".pairing-",
            "pairing checkpoint uncertain; reopen required",
        )?;
        self.pairings = pairings;
        Ok(())
    }
    /// Persist before the first remote pairing mutation. Unknown outcomes remain owned.
    /// An existing intent must be reconciled explicitly; it is never retried implicitly.
    pub fn begin(&mut self, ownership: Owner) -> io::Result<Attempt> {
        let (commit, attempt) = self.pairings.begin(ownership).map_err(error)?;
        self.commit(commit)?;
        Ok(attempt)
    }
    /// Account inventory has confirmed this registration. Import in one durable
    /// write, always disabled; an existing intent must never be overwritten.
    pub fn adopt(&mut self, ownership: Owner, material: Material) -> io::Result<()> {
        material.validate_stored().map_err(|_| invalid())?;
        let commit = self.pairings.adopt(ownership, material).map_err(error)?;
        self.commit(commit)
    }
    pub fn complete(&mut self, attempt: &Attempt, material: Material) -> io::Result<()> {
        material.validate().map_err(|_| invalid())?;
        let commit = self.pairings.complete(attempt, material).map_err(error)?;
        self.commit(commit)
    }
    /// Durable enable intent is separate from remote registration ownership.
    pub fn set_enabled(&mut self, attempt: &Attempt, enabled: bool) -> io::Result<()> {
        let commit = self.pairings.set_enabled(attempt, enabled).map_err(error)?;
        self.commit(commit)
    }
    /// Call only once the cloud no longer has the device; failure preserves cleanup ownership.
    pub fn remove_confirmed(&mut self, attempt: &Attempt, confirmed: bool) -> io::Result<()> {
        let commit = self
            .pairings
            .remove_confirmed(attempt, confirmed)
            .map_err(error)?;
        self.commit(commit)
    }
    fn commit(&mut self, commit: core::Commit) -> io::Result<()> {
        self.file
            .ensure_ready("pairing checkpoint uncertain; reopen required")?;
        self.file.replace(
            commit.bytes(),
            ".pairing-",
            "pairing checkpoint uncertain; reopen required",
        )?;
        self.pairings.apply(commit);
        Ok(())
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
    #[test]
    fn pending_intents_survive_restart_and_removal_requires_exact_confirmation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pairing.json");
        let mut store = Store::open(&path, 4).unwrap();
        assert!(Store::open(&path, 4).is_err());
        let first = store.begin(ownership(1)).unwrap();
        drop(store);
        let mut store = Store::open(&path, 4).unwrap();
        assert!(store.snapshot()[0].material.is_none());
        assert!(store.begin(ownership(2)).is_err());
        store.complete(&first, material()).unwrap();
        assert!(store.complete(&first, material()).is_err());
        assert!(store.remove_confirmed(&first, false).is_err());
        drop(store);
        let mut store = Store::open(&path, 4).unwrap();
        assert!(store.snapshot()[0].material.is_some());
        store.remove_confirmed(&first, true).unwrap();
        let second = store.begin(ownership(2)).unwrap();
        assert!(second.sequence > first.sequence);
        assert!(store.complete(&first, material()).is_err());
        assert!(store.remove_confirmed(&first, true).is_err());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
    #[test]
    fn adopted_registration_is_atomic_disabled_and_never_replaces_existing_owner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("adopted.json");
        let mut store = Store::open(&path, 4).unwrap();
        store.adopt(ownership(1), material()).unwrap();
        let record = store.snapshot().remove(0);
        assert!(!record.enabled);
        assert!(record.material.is_some());
        assert!(store.adopt(ownership(2), material()).is_err());
        drop(store);
        let mut restored = Store::open(&path, 4).unwrap();
        assert_eq!(restored.snapshot()[0].attempt, record.attempt);
        assert!(!restored.snapshot()[0].enabled);
        restored.set_enabled(&record.attempt, true).unwrap();
        drop(restored);
        let mut restored = Store::open(&path, 4).unwrap();
        assert!(restored.snapshot()[0].enabled);
        let mut wrong = record.attempt.clone();
        wrong.owner.account = "different-account".into();
        assert!(restored.set_enabled(&wrong, false).is_err());
        assert!(restored.snapshot()[0].enabled);
    }
    #[test]
    fn corrupt_checkpoints_are_preserved_and_write_failure_blocks_retries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pairing.json");
        std::fs::write(&path, b"unknown").unwrap();
        assert!(Store::open(&path, 1).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"unknown");
        std::fs::remove_file(&path).unwrap();
        let mut store = Store::open(&path, 1).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(store.begin(ownership(1)).is_err());
        std::fs::remove_dir(&path).unwrap();
        assert!(store.begin(ownership(1)).is_err());
        assert!(!path.exists());
    }
}
