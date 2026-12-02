//! The filesystem host for driver preparation: a driver directory as [`Sources`], and
//! [`Config`], which prepares from it with the system clock as message seed. The rest of
//! the engine reads no files and no clock (see `clippy.toml`).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]
use super::{Kind, Request, Settings, Sources, model, not_found, prepare, source_revision};
use crate::{Compiled, Error};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Debug)]
pub struct Config {
    pub limits: rusthinq_driver_config::Limits,
    pub watch: bool,
    pub directory: PathBuf,
    pub topic_prefix: String,
    pub bindings: BTreeMap<String, String>,
}
/// Where `name.rhai` lives: the root itself, which holds local overrides and flat
/// installs, else its `drivers/` or `modules/` subdirectory, a scripts checkout as is.
fn locate(root: &Path, subdirectory: &str, name: &str) -> PathBuf {
    let flat = root.join(format!("{name}.rhai"));
    if flat.exists() {
        flat
    } else {
        root.join(subdirectory).join(format!("{name}.rhai"))
    }
}
/// A driver directory: a flat install, or a scripts checkout with `drivers/` and `modules/`,
/// where a file in the root overrides the shipped one.
#[derive(Clone, Debug)]
pub struct Directory {
    root: PathBuf,
}
impl Directory {
    pub fn open(directory: &Path) -> io::Result<Self> {
        Ok(Self {
            root: directory.canonicalize()?,
        })
    }
}
impl Sources for Directory {
    fn read(&self, kind: Kind, name: &str, max_source: usize) -> io::Result<(PathBuf, String)> {
        let subdirectory = match kind {
            Kind::Driver => "drivers",
            Kind::Module => "modules",
        };
        let root = &self.root;
        let path = locate(root, subdirectory, name)
            .canonicalize()
            .map_err(|error| match error.kind() {
                io::ErrorKind::NotFound => not_found(kind, name),
                _ => error,
            })?;
        if !path.starts_with(root) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "driver escapes configured directory",
            ));
        }
        let mut bytes = Vec::new();
        File::open(&path)?
            .take(max_source as u64 + 1)
            .read_to_end(&mut bytes)?;
        let source = String::from_utf8(bytes).map_err(io::Error::other)?;
        let relative = path
            .strip_prefix(root)
            .map_err(io::Error::other)?
            .to_owned();
        Ok((relative, source))
    }
}
impl Config {
    #[cfg(feature = "worker")]
    pub fn worker_config(&self) -> crate::worker::Config {
        crate::worker::Config {
            capacity: self.limits.worker_capacity,
            input_bytes: self.limits.input_bytes,
            source_bytes: self.limits.source_bytes,
        }
    }
    /// The settings preparation uses; `directory` and `watch` belong to this host.
    pub fn settings(&self) -> Settings {
        Settings {
            limits: self.limits.clone(),
            topic_prefix: self.topic_prefix.clone(),
            bindings: self.bindings.clone(),
        }
    }
    pub fn validate(&self) -> io::Result<()> {
        self.settings().validate()?;
        if !self.directory.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid driver configuration",
            ));
        }
        Ok(())
    }
    /// A driver file exists for this model (bindings are per device and do not apply).
    pub fn has_driver(&self, model: &str) -> bool {
        self::model(model)
            && self.directory.canonicalize().is_ok_and(|root| {
                locate(&root, "drivers", model)
                    .canonicalize()
                    .is_ok_and(|path| path.starts_with(&root) && path.is_file())
            })
    }
    /// Fingerprint only this model and its static module dependencies.
    pub fn source_revision(&self, id: &str, model: &str) -> io::Result<u64> {
        source_revision(
            &Directory::open(&self.directory)?,
            &self.settings(),
            id,
            model,
        )
    }
    pub fn prepare(
        &self,
        id: &str,
        model: &str,
        thinq2: bool,
        consumer: bool,
    ) -> Result<Compiled, Error> {
        self.prepare_with_metadata(id, model, thinq2, consumer, None)
    }
    pub fn prepare_with_metadata(
        &self,
        id: &str,
        model: &str,
        thinq2: bool,
        consumer: bool,
        metadata: Option<(&str, &str)>,
    ) -> Result<Compiled, Error> {
        let sources =
            Directory::open(&self.directory).map_err(|e| Error::Compile(e.to_string()))?;
        let message_seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| Error::Compile(e.to_string()))?
            .as_millis()
            .try_into()
            .map_err(|_| Error::GenerationExhausted)?;
        prepare(
            &sources,
            &self.settings(),
            Request {
                id,
                model,
                thinq2,
                consumer,
                metadata,
                message_seed,
            },
        )
    }
}
