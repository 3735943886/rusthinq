//! The durable device state's filesystem host; `rusthinq_runtime::state` decides what is
//! written and what may follow a failure.
use rusthinq_lifecycle::{Action, Input, Ledger, Step};
pub use rusthinq_runtime::state::{DeviceMetadata, GenerationBlock, State};
use rusthinq_runtime::state::{Store, Write};
use std::{io, path::Path};

pub struct Storage {
    file: crate::checkpoint::Checkpoint,
    store: Store,
}
impl Storage {
    /// A missing file initializes empty state. Corrupt or incompatible files fail
    /// explicitly and are preserved; no automatic migration from 0.1 is attempted.
    pub fn open(path: &Path, capacity: usize) -> io::Result<Self> {
        if path.file_name().is_none() {
            return Err(invalid("invalid lifecycle storage configuration"));
        }
        let maximum = Store::maximum(capacity)?;
        let file = crate::checkpoint::Checkpoint::open(path)?;
        let store = Store::open(file.read(maximum)?.as_deref(), capacity)?;
        Ok(Self { file, store })
    }
    #[cfg(feature = "sans-io-runtime")]
    pub(crate) fn into_parts(self) -> (crate::checkpoint::Checkpoint, Store) {
        (self.file, self.store)
    }
    pub fn state(&self) -> &State {
        self.store.state()
    }
    pub fn capacity(&self) -> usize {
        self.store.capacity()
    }
    pub fn requires_reopen(&self) -> bool {
        self.store.requires_reopen()
    }
    /// Reserve before transport admission. Unused numbers are intentionally lost
    /// after restart; no generation in this range is issued by a later process.
    /// Run on the application-owned blocking worker.
    pub fn reserve_generations(&mut self, count: u64) -> io::Result<GenerationBlock> {
        let (block, write) = self.store.reserve_generations(count)?;
        self.commit(write)?;
        Ok(block)
    }

    /// Execute only L2 storage effects. Caller feeds the result back to its model.
    /// Run on the application-owned blocking worker; other effects have other owners.
    pub fn execute(&mut self, action: &Action) -> Option<Input> {
        match action {
            Action::PersistLedger(ledger) => Some(Input::LedgerResult {
                revision: ledger.revision,
                result: self.save(ledger).map_err(|error| error.to_string()),
            }),
            Action::ForgetStep {
                id,
                incarnation,
                operation,
                step: Step::PersistRemoval,
                ledger,
                ..
            } => Some(Input::StepResult {
                id: id.clone(),
                incarnation: *incarnation,
                operation: *operation,
                step: Step::PersistRemoval,
                result: ledger
                    .as_ref()
                    .ok_or_else(|| invalid("removal ledger missing"))
                    .and_then(|ledger| self.save(ledger))
                    .map_err(|error| error.to_string()),
            }),
            _ => None,
        }
    }

    /// Acknowledge L2 persistence effects only after this returns success.
    /// Same-revision identical retries are permitted; conflicting/stale writes fail.
    pub fn save(&mut self, ledger: &Ledger) -> io::Result<()> {
        let write = self.store.save(ledger)?;
        self.commit(write)
    }
    /// Model data shares the ledger's exclusive serialized writer and incarnation fence.
    pub fn save_metadata(
        &mut self,
        updates: &std::collections::BTreeMap<String, DeviceMetadata>,
    ) -> io::Result<()> {
        let write = self.store.save_metadata(updates)?;
        self.commit(write)
    }
    fn commit(&mut self, write: Write) -> io::Result<()> {
        let result = self.file.replace(
            write.bytes(),
            ".lifecycle-",
            "lifecycle checkpoint uncertain; reopen before retry",
        );
        self.store.finished(write, result)
    }
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
