//! Bounded off-thread driver/module preparation. Preparation itself reads no files and no
//! clock: a [`Sources`] answers for one driver or module name at a time, and the caller passes
//! the message seed. [`Config`] is the filesystem host: a [`Directory`] and the system clock.
//! Only `directory` (and tests) may touch the filesystem or a clock; clippy enforces it.
use crate::{Compiled, Error, Limits, context, modules::Source};
use rhai::{ASTNode, Engine, Expr, OptimizationLevel, Stmt};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
};

mod directory;
pub use directory::{Config, Directory};
/// Preparation settings that do not depend on where sources live.
#[derive(Clone, Debug)]
pub struct Settings {
    pub limits: rusthinq_driver_config::Limits,
    pub topic_prefix: String,
    pub bindings: BTreeMap<String, String>,
}
impl Settings {
    pub fn validate(&self) -> io::Result<()> {
        self.limits.validate()?;
        if self.topic_prefix.is_empty()
            || self.topic_prefix.len() > 256
            || self.topic_prefix.contains(['#', '+', '\0'])
            || self.bindings.len() > 256
            || self.bindings.iter().any(|(id, model)| {
                id.is_empty()
                    || id.len() > 256
                    || id.chars().any(char::is_control)
                    || !self::model(model)
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid driver configuration",
            ));
        }
        Ok(())
    }
}
/// One preparation: the device, the model it reports, and what the host decides for it.
#[derive(Clone, Copy, Debug)]
pub struct Request<'a> {
    pub id: &'a str,
    pub model: &'a str,
    pub thinq2: bool,
    pub consumer: bool,
    /// `(model_name, sw_version)` as the appliance reported them.
    pub metadata: Option<(&'a str, &'a str)>,
    /// Seeds the driver's message ids; the filesystem host uses the wall clock in ms.
    pub message_seed: i64,
}
fn name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}
/// LG model ids may contain `.` (`F_V8_Y___W.B_2QEUK`); modules stay plain names.
/// Every dot-separated part is a valid name, so `.`, `..` and hidden files are rejected.
fn model(model: &str) -> bool {
    model.len() <= 128 && model.split('.').all(name)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Driver,
    Module,
}

/// Where driver and module sources come from. Names reach it validated; preparation enforces
/// the size budgets, resolves imports and inheritance, and fingerprints the bundle itself.
pub trait Sources {
    /// The source of `name` and its path relative to the source root, for display and
    /// [`Identity`]. A missing name is `NotFound`. A source may stop reading past
    /// `max_source` bytes: anything longer is rejected either way.
    fn read(&self, kind: Kind, name: &str, max_source: usize) -> io::Result<(PathBuf, String)>;
}
fn not_found(kind: Kind, name: &str) -> io::Error {
    let subdirectory = match kind {
        Kind::Driver => "drivers",
        Kind::Module => "modules",
    };
    io::Error::new(
        io::ErrorKind::NotFound,
        format!("{name}.rhai not found in {subdirectory}"),
    )
}
/// Validate the name, read it, and hold it to the source budget.
fn read_located(
    sources: &dyn Sources,
    name: &str,
    kind: Kind,
    max_source: usize,
) -> io::Result<(PathBuf, String)> {
    let valid = match kind {
        Kind::Driver => self::model(name),
        Kind::Module => self::name(name),
    };
    if !valid {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid driver/module name",
        ));
    }
    let (path, source) = sources.read(kind, name, max_source)?;
    if source.len() > max_source {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "driver source exceeded",
        ));
    }
    Ok((path, source))
}
/// Sources a host already holds, such as a bundle shipped inside an app. Paths follow the
/// scripts checkout layout (`drivers/NAME.rhai`, `modules/NAME.rhai`).
#[derive(Clone, Debug, Default)]
pub struct Memory {
    drivers: BTreeMap<String, String>,
    modules: BTreeMap<String, String>,
}
impl Memory {
    pub fn insert(&mut self, kind: Kind, name: impl Into<String>, source: impl Into<String>) {
        let files = match kind {
            Kind::Driver => &mut self.drivers,
            Kind::Module => &mut self.modules,
        };
        files.insert(name.into(), source.into());
    }
    pub fn contains(&self, kind: Kind, name: &str) -> bool {
        match kind {
            Kind::Driver => self.drivers.contains_key(name),
            Kind::Module => self.modules.contains_key(name),
        }
    }
}
impl Sources for Memory {
    fn read(&self, kind: Kind, name: &str, _: usize) -> io::Result<(PathBuf, String)> {
        let (files, subdirectory) = match kind {
            Kind::Driver => (&self.drivers, "drivers"),
            Kind::Module => (&self.modules, "modules"),
        };
        let source = files.get(name).ok_or_else(|| not_found(kind, name))?;
        Ok((
            Path::new(subdirectory).join(format!("{name}.rhai")),
            source.clone(),
        ))
    }
}
fn modules(
    sources: &dyn Sources,
    source: &str,
    seen: &mut BTreeSet<String>,
    visiting: &mut BTreeSet<String>,
    bundle: &mut Vec<(Source, PathBuf)>,
    total: &mut usize,
    max_source: usize,
) -> io::Result<()> {
    // Use Rhai's parser so whitespace, comments, escaped strings and multiple
    // imports per line have the same meaning as the source we later execute.
    let mut engine = Engine::new();
    engine
        .set_optimization_level(OptimizationLevel::None)
        .set_max_expr_depths(200, 100);
    let ast = engine
        .compile(source)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    let mut imports = Vec::new();
    let static_imports = ast.walk(&mut |path| {
        if let Some(ASTNode::Stmt(Stmt::Import(import, _))) = path.last() {
            let Expr::StringConstant(module, _) = &import.0 else {
                return false;
            };
            imports.push(module.to_string());
        }
        true
    });
    if !static_imports {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "only static named imports are supported",
        ));
    }
    for module in &imports {
        let module = module.as_str();
        if seen.contains(module) {
            continue;
        }
        if visiting.len() + seen.len() >= 16 || !visiting.insert(module.into()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "cyclic/oversized driver module bundle",
            ));
        }
        let (path, source) = read_located(sources, module, Kind::Module, max_source)?;
        *total = total
            .checked_add(source.len() + module.len())
            .filter(|total| *total <= max_source)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "module source budget exceeded")
            })?;
        modules(sources, &source, seen, visiting, bundle, total, max_source)?;
        visiting.remove(module);
        seen.insert(module.into());
        bundle.push((
            Source {
                name: module.into(),
                source,
            },
            path,
        ));
    }
    Ok(())
}
/// Top-level `import "name";` without `as`: the driver inherits that module's functions.
fn bases(source: &str) -> io::Result<Vec<String>> {
    // The same expression depth as the executing engine: Rhai's default is lower in
    // debug builds, which would reject sources the driver engine accepts.
    let mut engine = Engine::new();
    engine.set_max_expr_depths(200, 100);
    let ast = engine
        .compile(source)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    Ok(ast
        .statements()
        .iter()
        .filter_map(|stmt| match stmt {
            Stmt::Import(import, _) if import.1.name.is_empty() => match &import.0 {
                Expr::StringConstant(module, _) => Some(module.to_string()),
                _ => None,
            },
            _ => None,
        })
        .collect())
}
/// Inherited modules, nearest first: a later entry's functions yield to every earlier one.
fn inheritance(bundle: &[Source], source: &str, chain: &mut Vec<String>) -> io::Result<()> {
    for base in bases(source)?.into_iter().rev() {
        if chain.contains(&base) {
            continue;
        }
        let module = bundle
            .iter()
            .find(|module| module.name == base)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "inherited module"))?;
        chain.push(base);
        inheritance(bundle, &module.source, chain)?;
    }
    Ok(())
}
fn fingerprint(model: &str, source: &str, bundle: &[Source]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    model.hash(&mut hash);
    source.hash(&mut hash);
    for module in bundle {
        module.name.hash(&mut hash);
        module.source.hash(&mut hash);
    }
    hash.finish()
}
/// One file of a prepared bundle: its path relative to the driver directory and the
/// SHA-256 of its content, as `sha256sum` prints it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceFile {
    pub path: String,
    pub sha256: String,
}
/// What a prepared driver was read from. `digest` is the SHA-256 of `sha256sum`'s output
/// for the driver followed by its modules in path order, so from the driver directory
/// `sha256sum DRIVER MODULES... | sha256sum` reproduces it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub driver: SourceFile,
    pub modules: Vec<SourceFile>,
    pub digest: String,
}
fn sha256(bytes: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
impl Identity {
    fn new(driver: &Path, source: &str, bundle: &[Source], paths: &[PathBuf]) -> Self {
        let file = |path: &Path, source: &str| SourceFile {
            path: path.to_string_lossy().into_owned(),
            sha256: sha256(source.as_bytes()),
        };
        let driver = file(driver, source);
        let mut modules: Vec<_> = bundle
            .iter()
            .zip(paths)
            .map(|(module, path)| file(path, &module.source))
            .collect();
        modules.sort_by(|a, b| a.path.cmp(&b.path));
        let listing: String = std::iter::once(&driver)
            .chain(&modules)
            .map(|file| format!("{}  {}\n", file.sha256, file.path))
            .collect();
        let digest = sha256(listing.as_bytes());
        Self {
            driver,
            modules,
            digest,
        }
    }
}
/// Fingerprint only this model and its static module dependencies.
pub fn source_revision(
    sources: &dyn Sources,
    settings: &Settings,
    id: &str,
    model: &str,
) -> io::Result<u64> {
    settings.limits.validate()?;
    let model = settings
        .bindings
        .get(id)
        .map(String::as_str)
        .unwrap_or(model);
    let (_, source) = read_located(sources, model, Kind::Driver, settings.limits.source_bytes)?;
    let mut bundle = Vec::new();
    let mut total = source.len();
    modules(
        sources,
        &source,
        &mut BTreeSet::new(),
        &mut BTreeSet::new(),
        &mut bundle,
        &mut total,
        settings.limits.source_bytes,
    )?;
    let bundle: Vec<_> = bundle.into_iter().map(|(module, _)| module).collect();
    Ok(fingerprint(model, &source, &bundle))
}
/// Compile a device's driver with its modules, inheritance chain and entry points.
pub fn prepare(
    sources: &dyn Sources,
    settings: &Settings,
    request: Request<'_>,
) -> Result<Compiled, Error> {
    let Request {
        id,
        model,
        thinq2,
        consumer,
        metadata,
        message_seed,
    } = request;
    settings
        .limits
        .validate()
        .map_err(|e| Error::Compile(e.to_string()))?;
    let model = settings
        .bindings
        .get(id)
        .map(String::as_str)
        .unwrap_or(model);
    let (path, source) = read_located(sources, model, Kind::Driver, settings.limits.source_bytes)
        .map_err(|e| Error::Compile(e.to_string()))?;
    let mut located = Vec::new();
    let mut total = source.len();
    modules(
        sources,
        &source,
        &mut BTreeSet::new(),
        &mut BTreeSet::new(),
        &mut located,
        &mut total,
        settings.limits.source_bytes,
    )
    .map_err(|e| Error::Compile(e.to_string()))?;
    let (bundle, paths): (Vec<_>, Vec<_>) = located.into_iter().unzip();
    let mut ctx = context::Config::new(id.into(), model.into());
    if let Some((name, version)) = metadata {
        ctx.model_name = name.into();
        ctx.sw_version = version.into();
    }
    ctx.topic_prefix = settings.topic_prefix.clone();
    ctx.thinq2 = thinq2;
    ctx.driver_api = true;
    ctx.message_seed = message_seed;
    ctx.state_keys = settings.limits.state_keys;
    ctx.state_bytes = settings.limits.state_bytes;
    let limits = Limits {
        source_bytes: settings.limits.source_bytes,
        string_bytes: settings.limits.string_bytes,
        operations: settings.limits.operations,
        outputs: settings.limits.outputs,
        output_bytes: settings.limits.output_bytes,
    };
    let mut chain = Vec::new();
    inheritance(&bundle, &source, &mut chain).map_err(|e| Error::Compile(e.to_string()))?;
    let mut compiled = Compiled::with_context(&source, limits, consumer, ctx)?;
    for base in &chain {
        let module = bundle.iter().find(|module| &module.name == base);
        compiled = compiled.with_base(module.map_or("", |module| module.source.as_str()))?;
    }
    let mut entry = String::new();
    entry.push_str("fn __init(ctx,text) {");
    if compiled.has_function("publish_config", 1) {
        entry.push_str("publish_config(ctx);");
    }
    if compiled.has_function("start", 1) {
        entry.push_str("start(ctx);");
    }
    entry.push_str("}\n");
    entry.push_str("fn __data(ctx,text) {");
    if compiled.has_function("on_data", 2) {
        if thinq2 {
            entry.push_str("on_data(ctx,hex_decode(text));");
        } else {
            entry.push_str("let body=json_parse(bytes_utf8(hex_decode(text))).Body; if body.Format==\"B64\" && body.Data!=() {on_data(ctx,base64_decode(body.Data));}");
        }
    }
    entry.push_str("}\nfn __response(ctx,text) {");
    if compiled.has_function("on_response", 2) {
        entry.push_str("on_response(ctx,json_parse(text));");
    }
    entry.push_str("}\nfn __cloud(ctx,text) {");
    if compiled.has_function("on_cloud_event", 2) {
        entry.push_str("on_cloud_event(ctx,json_parse(text));");
    }
    entry.push_str("}\nfn __timer(ctx,text) {");
    if compiled.has_function("on_timer", 2) {
        entry.push_str("on_timer(ctx,text);");
    }
    entry.push_str("}\nfn __drop(ctx,text) {");
    if compiled.has_function("on_drop", 1) {
        entry.push_str("on_drop(ctx);");
    }
    // Commands reach the driver unvalidated; any semantic check is the script's.
    entry.push_str("}\nfn __command(ctx,text) {");
    if compiled.has_function("on_set_property", 3) {
        entry.push_str(
            "let command=json_parse(text);on_set_property(ctx,command.prop,command.value);",
        );
    }
    entry.push_str("}\n");
    let revision = fingerprint(model, &source, &bundle);
    let identity = Identity::new(&path, &source, &bundle, &paths);
    let mut compiled = compiled.with_entry(&entry)?.with_modules(bundle)?;
    compiled.driver_revision = Some(revision);
    compiled.driver_identity = Some(std::sync::Arc::new(identity));
    Ok(compiled)
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, clippy::disallowed_types)]
mod tests {
    use super::*;

    fn read(root: &Path, name: &str, kind: Kind, max_source: usize) -> io::Result<String> {
        read_located(&Directory::open(root)?, name, kind, max_source).map(|(_, source)| source)
    }

    #[test]
    fn model_ids_may_contain_dots_but_not_empty_parts() {
        for valid in ["DHUM_056905_WW", "F_V8_Y___W.B_2QEUK", "a.b.c", "x-1"] {
            assert!(model(valid), "{valid}");
        }
        for invalid in ["", ".", "..", ".hidden", "a.", "a..b", "../x", "a/b", "a b"] {
            assert!(!model(invalid), "{invalid}");
        }
        assert!(!model(&"a".repeat(129)));
        assert!(!name("a.b"), "module names stay plain");
    }

    #[test]
    fn a_thinq1_status_larger_than_the_array_limit_reaches_on_data() {
        use base64::Engine as _;
        // A split AC's ThinQ1 status is a ~2 KB JSON document (anszom/rethink#70).
        let root = tempfile_dir("large-thinq1");
        std::fs::write(
            root.join("Big.rhai"),
            "fn on_data(ctx, data) { ctx.publish_raw(ctx.device_topic() + \"/len\", data.len().to_string(), true); }",
        )
        .unwrap();
        let config = Config {
            watch: false,
            directory: root.clone(),
            topic_prefix: "p".into(),
            limits: Default::default(),
            bindings: BTreeMap::new(),
        };
        let mut host = crate::Host::new(config.prepare("d", "Big", false, true).unwrap());
        let data = base64::engine::general_purpose::STANDARD.encode(vec![b'x'; 4096]);
        let envelope = serde_json::json!({"Header":{"x-lgedm-deviceId":"d"},"Body":{"Format":"B64","Data":data}});
        let outcome = host.invoke(
            1,
            "__data",
            &rusthinq_protocol::hex::encode(envelope.to_string().as_bytes()),
        );
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(outcome.error, None);
        assert!(
            matches!(&outcome.outputs[..], [crate::Output::Publish(text)] if text.contains("\"4096\""))
        );
    }

    #[test]
    fn inheritance_scan_accepts_what_the_driver_engine_accepts() {
        // Deeper than Rhai's debug-build default expression depth, within the engine's 200.
        let deep = format!("fn f() {{ {}1{} }}", "(".repeat(30), ")".repeat(30));
        assert!(bases(&deep).unwrap().is_empty());
        assert_eq!(bases("import \"base\";\nfn f() {}").unwrap(), ["base"]);
    }

    #[test]
    fn dotted_model_loads_while_dotted_module_does_not() {
        let root = std::env::temp_dir().join(format!("rusthinq-drivers-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("F_V8_Y___W.B_2QEUK.rhai"), "fn start(ctx) {}").unwrap();
        let root = root.canonicalize().unwrap();
        let read_model = read(&root, "F_V8_Y___W.B_2QEUK", Kind::Driver, 524288);
        let read_module = read(&root, "F_V8_Y___W.B_2QEUK", Kind::Module, 524288);
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(read_model.unwrap(), "fn start(ctx) {}");
        assert_eq!(read_module.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn checkout_layout_resolves_and_root_files_override() {
        let root = tempfile_dir("layout");
        std::fs::create_dir_all(root.join("drivers")).unwrap();
        std::fs::create_dir_all(root.join("modules")).unwrap();
        std::fs::write(root.join("drivers/M.rhai"), "import \"c\" as c;").unwrap();
        std::fs::write(root.join("modules/c.rhai"), "fn shipped() {}").unwrap();
        let root = root.canonicalize().unwrap();
        let driver = read(&root, "M", Kind::Driver, 524288).unwrap();
        let shipped = read(&root, "c", Kind::Module, 524288).unwrap();
        std::fs::write(root.join("c.rhai"), "fn local() {}").unwrap();
        let local = read(&root, "c", Kind::Module, 524288).unwrap();
        let module_as_driver = read(&root, "c", Kind::Driver, 524288).unwrap();
        let missing = read(&root, "M", Kind::Module, 524288);
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(driver, "import \"c\" as c;");
        assert_eq!(shipped, "fn shipped() {}");
        assert_eq!(
            local, "fn local() {}",
            "a root file overrides the shipped one"
        );
        assert_eq!(
            module_as_driver, "fn local() {}",
            "the root stays flat for both"
        );
        assert_eq!(missing.unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn identity_names_each_file_and_reproduces_with_sha256sum() {
        let root = tempfile_dir("identity");
        std::fs::create_dir_all(root.join("drivers")).unwrap();
        std::fs::create_dir_all(root.join("modules")).unwrap();
        std::fs::write(
            root.join("drivers/M.rhai"),
            "import \"z\" as z; import \"a\" as a;",
        )
        .unwrap();
        std::fs::write(root.join("modules/z.rhai"), "fn z() {}").unwrap();
        // A root file overrides the shipped module and is named as such.
        std::fs::write(root.join("a.rhai"), "fn a() {}").unwrap();
        let config = Config {
            watch: false,
            directory: root.clone(),
            topic_prefix: "t".into(),
            limits: Default::default(),
            bindings: Default::default(),
        };
        let identity = config
            .prepare("d", "M", true, true)
            .unwrap()
            .driver_identity()
            .unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        assert_eq!(sha256(b""), empty);
        assert_eq!(identity.driver.path, "drivers/M.rhai");
        assert_eq!(
            identity.driver.sha256,
            sha256(b"import \"z\" as z; import \"a\" as a;")
        );
        let paths: Vec<_> = identity.modules.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(paths, ["a.rhai", "modules/z.rhai"], "modules in path order");
        assert_eq!(identity.modules[0].sha256, sha256(b"fn a() {}"));
        let listing = format!(
            "{}  drivers/M.rhai\n{}  a.rhai\n{}  modules/z.rhai\n",
            identity.driver.sha256, identity.modules[0].sha256, identity.modules[1].sha256
        );
        assert_eq!(identity.digest, sha256(listing.as_bytes()));
    }

    fn tempfile_dir(tag: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("rusthinq-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    #[test]
    fn unaliased_import_inherits_hooks_nearest_first() {
        let root = tempfile_dir("inherit");
        std::fs::create_dir_all(root.join("drivers")).unwrap();
        std::fs::create_dir_all(root.join("modules")).unwrap();
        std::fs::write(root.join("modules/base.rhai"), "fn on_data(ctx, data) {}").unwrap();
        std::fs::write(root.join("modules/mid.rhai"), "import \"base\";").unwrap();
        std::fs::write(
            root.join("drivers/M.rhai"),
            "import \"mid\"; import \"x\" as x;",
        )
        .unwrap();
        std::fs::write(root.join("modules/x.rhai"), "fn f() {}").unwrap();
        let config = Config {
            watch: false,
            directory: root.clone(),
            topic_prefix: "t".into(),
            limits: Default::default(),
            bindings: Default::default(),
        };
        let compiled = config.prepare("d", "M", true, true);
        let source = std::fs::read_to_string(root.join("drivers/M.rhai")).unwrap();
        let bundle = vec![
            Source {
                name: "base".into(),
                source: "fn on_data(ctx, data) {}".into(),
            },
            Source {
                name: "mid".into(),
                source: "import \"base\";".into(),
            },
        ];
        let mut chain = Vec::new();
        inheritance(&bundle, &source, &mut chain).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(chain, ["mid", "base"], "aliased imports are not inherited");
        assert!(compiled.unwrap().has_function("on_data", 2));
    }
    #[test]
    fn memory_sources_prepare_like_a_checkout() {
        let settings = Settings {
            limits: Default::default(),
            topic_prefix: "t".into(),
            bindings: [("bound".to_owned(), "M".to_owned())].into(),
        };
        let mut sources = Memory::default();
        sources.insert(Kind::Driver, "M", "import \"mid\"; fn start(ctx) {}");
        sources.insert(Kind::Module, "mid", "import \"base\";");
        sources.insert(Kind::Module, "base", "fn on_data(ctx, data) {}");
        let request = |id, message_seed| Request {
            id,
            model: "Other",
            thinq2: true,
            consumer: true,
            metadata: None,
            message_seed,
        };
        // A binding picks the driver.
        let compiled = prepare(&sources, &settings, request("bound", 41)).unwrap();
        assert!(compiled.has_function("on_data", 2), "inherited through mid");
        let identity = compiled.driver_identity().unwrap();
        assert_eq!(identity.driver.path, "drivers/M.rhai");
        let paths: Vec<_> = identity.modules.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(paths, ["modules/base.rhai", "modules/mid.rhai"]);
        assert_eq!(
            source_revision(&sources, &settings, "bound", "Other").unwrap(),
            compiled.driver_revision().unwrap()
        );
        let missing = prepare(&sources, &settings, request("unbound", 0)).err();
        assert!(
            matches!(missing, Some(Error::Compile(ref e)) if e.contains("Other.rhai not found")),
            "{missing:?}"
        );
        // The source budget holds for sources a host hands over, too.
        let mut small = settings.clone();
        small.limits.source_bytes = 16;
        assert!(prepare(&sources, &small, request("bound", 0)).is_err());
        // Names are validated before a source is asked.
        assert_eq!(
            read_located(&sources, "../M", Kind::Driver, 1024)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
