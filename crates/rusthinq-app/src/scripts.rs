//! The worker budget for device scripts. The runtime core decides which run.
pub use crate::script_types::{Context, PublishSink};
pub use rusthinq_runtime::{Callbacks, DataEncoding};
use rusthinq_scripting::Error;

/// A finite worker budget for one runtime. Retired workers occupy a slot until joined.
pub struct Owner {
    capacity: usize,
    tasks: rusthinq_task::Supervisor,
}
impl Owner {
    pub fn new(capacity: usize) -> Result<Self, Error> {
        if capacity == 0 || capacity > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::InvalidConfig);
        }
        Ok(Self {
            capacity,
            tasks: rusthinq_task::Supervisor::new(capacity),
        })
    }
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }
    pub fn background_tasks(&self) -> rusthinq_task::Supervisor {
        self.tasks.clone()
    }
}
