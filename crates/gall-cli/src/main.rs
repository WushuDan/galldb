use clap::{Parser, Subcommand, ValueEnum};
use gall::prelude::*;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Debug, Clone, ValueEnum)]
enum Backend {
    Memory,
    File,
    Docstore,
    Btree,
    Nursery,
    #[cfg(feature = "git")]
    Git,
}

#[derive(Debug, Clone, ValueEnum)]
enum DefaultProfileArg {
    Legacy,
    DurableLocal,
}

#[derive(Debug, Clone, ValueEnum)]
enum OutputFormat {
    Text,
    Json,
}

#[derive(Debug, Clone, ValueEnum)]
enum SyncDirection {
    Bidirectional,
    PushOnly,
    PullOnly,
}

impl From<SyncDirection> for SyncMode {
    fn from(value: SyncDirection) -> Self {
        match value {
            SyncDirection::Bidirectional => SyncMode::Bidirectional,
            SyncDirection::PushOnly => SyncMode::PushOnly,
            SyncDirection::PullOnly => SyncMode::PullOnly,
        }
    }
}

fn parse_key_val(s: &str) -> std::result::Result<(String, String), String> {
    let pos = s
        .find('=')
        .ok_or_else(|| format!("invalid KEY=VALUE: no '=' found in `{s}`"))?;
    Ok((s[..pos].to_string(), s[pos + 1..].to_string()))
}

#[derive(Debug, Clone, Parser)]
#[command(name = "gall", about = "GallDB CLI — embeddable reactive object store")]
struct Args {
    #[arg(long, default_value = ".gall-data")]
    data_dir: PathBuf,

    #[arg(long, default_value = "default")]
    collection: String,

    #[arg(long)]
    backend: Option<Backend>,

    /// Default profile used when backend/cache are not explicitly selected.
    #[arg(long, default_value = "durable-local")]
    profile: DefaultProfileArg,

    /// Compatibility toggle for legacy defaults (in-memory + no LRU).
    #[arg(long, default_value_t = false)]
    legacy_defaults: bool,

    #[arg(long, default_value = "text")]
    format: OutputFormat,

    /// Git commit author name (git backend only)
    #[arg(long, default_value = "gall-cli")]
    git_author: String,

    /// Git commit author email (git backend only)
    #[arg(long, default_value = "gall-cli@localhost")]
    git_email: String,

    /// Trunk type ID for nursery backend (e.g. "memory", "file", "btree-persistent")
    #[arg(long)]
    trunk_id: Option<String>,

    /// Trunk configuration key=value pairs (repeatable, for nursery backend)
    #[arg(long = "trunk-config", value_parser = parse_key_val, num_args = 1)]
    trunk_config: Vec<(String, String)>,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Clone, Subcommand)]
enum Cmd {
    /// Stash a JSON value under an explicit id
    Stash {
        id: String,
        /// JSON payload (object/array/etc)
        json: String,
    },
    /// Crack (retrieve) a value by id
    Crack { id: String },
    /// Toss (delete) a value by id
    Toss { id: String },
    /// List all document IDs
    List,
    /// Inspect full Nut envelope (version, timestamp, payload)
    Inspect { id: String },
    /// Show version history for a document (oldest first)
    History { id: String },
    /// Show tree statistics
    Stats,
    /// List collections in data directory
    Collections,
    /// Export all documents to a JSON file
    Export {
        /// Output file path
        output: PathBuf,
    },
    /// Import documents from a JSON file
    Import {
        /// Input file path
        input: PathBuf,
    },
    /// Migrate all documents to a different backend/directory
    Migrate {
        /// Target backend
        #[arg(long)]
        target_backend: Backend,
        /// Target data directory
        #[arg(long)]
        target_dir: PathBuf,
    },
    /// Sync this collection with another collection/tree.
    Sync {
        /// Remote collection name.
        #[arg(long)]
        remote_collection: String,
        /// Optional override for remote backend.
        #[arg(long)]
        remote_backend: Option<Backend>,
        /// Optional override for remote data directory.
        #[arg(long)]
        remote_data_dir: Option<PathBuf>,
        /// Sync direction.
        #[arg(long, default_value = "bidirectional")]
        mode: SyncDirection,
        #[cfg(feature = "discovery")]
        /// Include one-shot discovery scan output to help bootstrap remote selection.
        #[arg(long, default_value_t = false)]
        bootstrap_discovery: bool,
        #[cfg(feature = "discovery")]
        #[arg(long, default_value = "9410")]
        discover_port: u16,
        #[cfg(feature = "discovery")]
        #[arg(long, default_value = "2")]
        discover_duration: u64,
    },
    /// Mesh orchestration commands backed by a local mesh state file.
    Mesh {
        #[command(subcommand)]
        cmd: MeshCmd,
    },
    /// Clean up expired TTL documents
    Cleanup,
    /// List available trunk types from the nursery registry
    Catalog,
    /// Show detailed metadata for a specific trunk type
    CatalogInfo {
        /// Trunk type ID (e.g. "memory", "file")
        trunk_id: String,
    },
    /// Validate configuration for a specific trunk type
    CatalogValidate {
        /// Trunk type ID (e.g. "memory", "file")
        trunk_id: String,
        /// Configuration key=value pairs
        #[arg(value_parser = parse_key_val, num_args = 1)]
        config: Vec<(String, String)>,
    },
    /// Initialize a new grove directory with a manifest
    Init {
        /// Path to create the grove in (default: current directory)
        path: Option<PathBuf>,
        /// Comma-separated list of collections to create
        #[arg(long, value_delimiter = ',')]
        collections: Vec<String>,
        /// Default backend type
        #[arg(long, default_value = "file")]
        init_backend: String,
    },
    #[cfg(feature = "discovery")]
    /// Listen for (or broadcast) peer announcements on the LAN
    Discover {
        #[arg(long, default_value = "9410")]
        port: u16,
        #[arg(long, default_value = "10")]
        duration: u64,
        /// Node ID to broadcast (enables broadcast mode)
        #[arg(long)]
        node_id: Option<String>,
        /// Endpoint URL to advertise (enables broadcast mode)
        #[arg(long)]
        endpoint: Option<String>,
        /// Collections to advertise (comma-separated)
        #[arg(long, value_delimiter = ',')]
        collections: Vec<String>,
        /// Broadcast interval in seconds
        #[arg(long, default_value = "5")]
        broadcast_interval: u64,
    },
}

#[derive(Debug, Clone, Subcommand)]
enum MeshCmd {
    /// Add a sync link between two collections.
    Entangle {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
    },
    /// Run sync across all configured links.
    Sync {
        #[arg(long, default_value = "1")]
        rounds: usize,
    },
    /// List configured mesh links.
    List,
    /// Remove all configured links.
    Clear,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct MeshLink {
    source: String,
    target: String,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct MeshState {
    links: Vec<MeshLink>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct GroveManifest {
    version: u32,
    created_at: String,
    default_backend: String,
    collections: Vec<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Doc {
    id: String,
    json: serde_json::Value,
}

impl gall::model::Nutment for Doc {
    fn id(&self) -> &str {
        &self.id
    }
}

fn make_tree(args: &Args) -> anyhow::Result<Tree<Doc>> {
    let col = &args.collection;
    let profile = if args.legacy_defaults {
        DefaultProfile::Legacy
    } else {
        match args.profile {
            DefaultProfileArg::Legacy => DefaultProfile::Legacy,
            DefaultProfileArg::DurableLocal => DefaultProfile::DurableLocal,
        }
    };
    let backend = args.backend.clone().unwrap_or(match profile {
        DefaultProfile::Legacy => Backend::Memory,
        DefaultProfile::DurableLocal => Backend::File,
    });

    if !matches!(backend, Backend::Memory) {
        std::fs::create_dir_all(&args.data_dir)?;
    }

    match backend {
        Backend::Memory => Ok(TreeBuilder::<Doc>::new(col)
            .with_default_profile(profile)
            .in_memory()
            .sprout()?),
        Backend::File => Ok(TreeBuilder::<Doc>::new(col)
            .with_default_profile(profile)
            .with_trunk(FileTrunk::new(&args.data_dir, col)?)
            .sprout()?),
        Backend::Docstore => Ok(TreeBuilder::<Doc>::new(col)
            .with_default_profile(profile)
            .with_trunk(DocStoreTrunk::new(&args.data_dir, col)?)
            .sprout()?),
        Backend::Btree => {
            let path = args.data_dir.join(format!("{col}.btree.json"));
            Ok(TreeBuilder::<Doc>::new(col)
                .with_default_profile(profile)
                .with_trunk(BTreeTrunk::persistent(path)?)
                .sprout()?)
        }
        Backend::Nursery => {
            let trunk_id = args
                .trunk_id
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("--trunk-id is required when --backend=nursery"))?;
            let config: HashMap<String, String> = args.trunk_config.iter().cloned().collect();
            let nursery = Nursery::with_builtins();
            let trunk = nursery.create(trunk_id, col, &config)?;
            Ok(TreeBuilder::<Doc>::new(col)
                .with_default_profile(profile)
                .with_boxed_trunk(trunk)
                .sprout()?)
        }
        #[cfg(feature = "git")]
        Backend::Git => Ok(TreeBuilder::<Doc>::new(col)
            .with_default_profile(profile)
            .with_trunk(GitTrunk::new(
                &args.data_dir,
                col,
                &args.git_author,
                &args.git_email,
            )?)
            .sprout()?),
    }
}

fn make_tree_for(
    args: &Args,
    collection: impl Into<String>,
    backend_override: Option<Backend>,
    data_dir_override: Option<PathBuf>,
) -> anyhow::Result<Tree<Doc>> {
    let mut overridden = args.clone();
    overridden.collection = collection.into();
    if let Some(backend) = backend_override {
        overridden.backend = Some(backend);
    }
    if let Some(dir) = data_dir_override {
        overridden.data_dir = dir;
    }
    make_tree(&overridden)
}

fn mesh_state_path(args: &Args) -> PathBuf {
    args.data_dir.join(".gall-mesh.json")
}

fn load_mesh_state(args: &Args) -> anyhow::Result<MeshState> {
    let path = mesh_state_path(args);
    if !path.exists() {
        return Ok(MeshState::default());
    }
    let raw = std::fs::read_to_string(path)?;
    let state: MeshState = serde_json::from_str(&raw)?;
    Ok(state)
}

fn save_mesh_state(args: &Args, state: &MeshState) -> anyhow::Result<()> {
    std::fs::create_dir_all(&args.data_dir)?;
    let path = mesh_state_path(args);
    let json = serde_json::to_string_pretty(state)?;
    std::fs::write(path, json)?;
    Ok(())
}

#[cfg(feature = "discovery")]
fn bootstrap_discovery_scan(
    collection: &str,
    port: u16,
    duration_secs: u64,
) -> anyhow::Result<Vec<DiscoveryNode>> {
    let config = DiscoveryConfig::new("cli-bootstrap", "passive")
        .port(port)
        .collections(vec![collection.to_string()]);
    let peers = discover_peers_for(config, std::time::Duration::from_secs(duration_secs))?;
    Ok(peers)
}

fn discover_collections(args: &Args) -> anyhow::Result<Vec<String>> {
    let dir = &args.data_dir;
    if !dir.exists() {
        return Ok(Vec::new());
    }

    let mut collections = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();

        if path.is_dir() {
            // file and git backends use subdirectories
            collections.push(name_str.into_owned());
        } else if let Some(stem) = name_str.strip_suffix(".ndjson") {
            // docstore backend
            collections.push(stem.to_string());
        } else if let Some(stem) = name_str.strip_suffix(".btree.json") {
            // btree backend
            collections.push(stem.to_string());
        }
    }
    collections.sort();
    collections.dedup();
    Ok(collections)
}

fn format_nut(nut: &Nut<Doc>, fmt: &OutputFormat) -> anyhow::Result<String> {
    match fmt {
        OutputFormat::Json => Ok(serde_json::to_string_pretty(nut)?),
        OutputFormat::Text => {
            let mut out = String::new();
            out.push_str(&format!("id:        {}\n", nut.id));
            out.push_str(&format!("version:   {}\n", nut.version));
            out.push_str(&format!("timestamp: {}\n", nut.timestamp));
            if let Some(exp) = nut.expires_at {
                out.push_str(&format!("expires:   {}\n", exp));
            }
            out.push_str(&format!(
                "payload:   {}",
                serde_json::to_string_pretty(&nut.payload.json)?
            ));
            Ok(out)
        }
    }
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // `catalog` doesn't need a tree
    if matches!(args.cmd, Cmd::Catalog) {
        let nursery = Nursery::with_builtins();
        let catalog = nursery.catalog();
        match args.format {
            OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&catalog).unwrap()),
            OutputFormat::Text => {
                if catalog.is_empty() {
                    println!("(no trunk types registered)");
                } else {
                    for meta in &catalog {
                        println!("{:<20} {}", meta.id, meta.description);
                        if !meta.required_config.is_empty() {
                            println!("  required: {}", meta.required_config.join(", "));
                        }
                        if !meta.optional_config.is_empty() {
                            let opts: Vec<&str> =
                                meta.optional_config.iter().map(|c| c.key).collect();
                            println!("  optional: {}", opts.join(", "));
                        }
                    }
                }
            }
        }
        return Ok(());
    }

    // `catalog-info` doesn't need a tree
    if let Cmd::CatalogInfo { ref trunk_id } = args.cmd {
        let nursery = Nursery::with_builtins();
        match nursery.get_metadata(trunk_id) {
            Some(meta) => match args.format {
                OutputFormat::Json => {
                    println!("{}", serde_json::to_string_pretty(&meta)?);
                }
                OutputFormat::Text => {
                    println!("id:          {}", meta.id);
                    println!("name:        {}", meta.name);
                    println!("description: {}", meta.description);
                    if meta.required_config.is_empty() {
                        println!("required:    (none)");
                    } else {
                        println!("required:    {}", meta.required_config.join(", "));
                    }
                    if meta.optional_config.is_empty() {
                        println!("optional:    (none)");
                    } else {
                        println!("optional:");
                        for opt in meta.optional_config {
                            println!(
                                "  {:<16} default={:<12} {}",
                                opt.key, opt.default, opt.description
                            );
                        }
                    }
                    println!("capabilities:");
                    println!("  trunk_type:          {}", meta.capabilities.trunk_type);
                    println!("  is_durable:          {}", meta.capabilities.is_durable);
                    println!(
                        "  supports_history:    {}",
                        meta.capabilities.supports_history
                    );
                    println!("  supports_sync:       {}", meta.capabilities.supports_sync);
                    println!(
                        "  supports_async:      {}",
                        meta.capabilities.supports_async
                    );
                    println!(
                        "  native_indexes:      {}",
                        meta.capabilities.supports_native_indexes
                    );
                    println!(
                        "  full_text_search:    {}",
                        meta.capabilities.supports_full_text_search
                    );
                }
            },
            None => {
                eprintln!("unknown trunk type: {trunk_id}");
                std::process::exit(1);
            }
        }
        return Ok(());
    }

    // `catalog-validate` doesn't need a tree
    if let Cmd::CatalogValidate {
        ref trunk_id,
        ref config,
    } = args.cmd
    {
        let nursery = Nursery::with_builtins();
        let config_map: HashMap<String, String> = config.iter().cloned().collect();
        match nursery.validate(trunk_id, &config_map) {
            Ok(errors) => {
                if errors.is_empty() {
                    match args.format {
                        OutputFormat::Json => {
                            println!(
                                "{}",
                                serde_json::json!({ "valid": true, "trunk_id": trunk_id })
                            );
                        }
                        OutputFormat::Text => println!("valid"),
                    }
                } else {
                    match args.format {
                        OutputFormat::Json => {
                            println!(
                                "{}",
                                serde_json::json!({ "valid": false, "trunk_id": trunk_id, "errors": errors })
                            );
                        }
                        OutputFormat::Text => {
                            eprintln!("invalid configuration for '{trunk_id}':");
                            for e in &errors {
                                eprintln!("  - {e}");
                            }
                        }
                    }
                    std::process::exit(1);
                }
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
        return Ok(());
    }

    // `init` creates a grove directory
    if let Cmd::Init {
        ref path,
        ref collections,
        ref init_backend,
    } = args.cmd
    {
        let grove_dir = path.clone().unwrap_or_else(|| PathBuf::from("."));
        let manifest_path = grove_dir.join("grove.json");
        if manifest_path.exists() {
            anyhow::bail!("grove.json already exists at {}", manifest_path.display());
        }
        std::fs::create_dir_all(&grove_dir)?;
        for col in collections {
            let col_dir = grove_dir.join(col);
            std::fs::create_dir_all(&col_dir)?;
        }
        let manifest = GroveManifest {
            version: 1,
            created_at: chrono::Utc::now().to_rfc3339(),
            default_backend: init_backend.clone(),
            collections: collections.clone(),
        };
        let json = serde_json::to_string_pretty(&manifest)?;
        std::fs::write(&manifest_path, json)?;
        match args.format {
            OutputFormat::Json => {
                println!(
                    "{}",
                    serde_json::json!({
                        "initialized": grove_dir.display().to_string(),
                        "collections": collections,
                        "default_backend": init_backend,
                    })
                );
            }
            OutputFormat::Text => {
                println!("initialized grove at {}", grove_dir.display());
                if !collections.is_empty() {
                    println!("collections: {}", collections.join(", "));
                }
                println!("default backend: {init_backend}");
            }
        }
        return Ok(());
    }

    // `collections` doesn't need a tree
    if matches!(args.cmd, Cmd::Collections) {
        let cols = discover_collections(&args)?;
        match args.format {
            OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&cols)?),
            OutputFormat::Text => {
                if cols.is_empty() {
                    println!("(no collections found)");
                } else {
                    for c in &cols {
                        println!("{c}");
                    }
                }
            }
        }
        return Ok(());
    }

    // `migrate` needs source + target trees
    if let Cmd::Migrate {
        ref target_backend,
        ref target_dir,
    } = args.cmd
    {
        let source = make_tree(&args)?;
        let changeset = source.export()?;
        std::fs::create_dir_all(target_dir)?;
        let target_args = Args {
            data_dir: target_dir.clone(),
            collection: args.collection.clone(),
            backend: Some(target_backend.clone()),
            profile: args.profile.clone(),
            legacy_defaults: args.legacy_defaults,
            format: args.format.clone(),
            git_author: args.git_author.clone(),
            git_email: args.git_email.clone(),
            trunk_id: args.trunk_id.clone(),
            trunk_config: args.trunk_config.clone(),
            cmd: Cmd::List, // dummy — only used for make_tree
        };
        let target = make_tree(&target_args)?;
        let count = target.import(&changeset)?;
        match args.format {
            OutputFormat::Json => {
                println!(
                    "{}",
                    serde_json::json!({ "migrated": count, "target_dir": target_dir.display().to_string() })
                );
            }
            OutputFormat::Text => println!("migrated {count} records to {}", target_dir.display()),
        }
        return Ok(());
    }

    if let Cmd::Sync {
        remote_collection,
        remote_backend,
        remote_data_dir,
        mode,
        ..
    } = &args.cmd
    {
        let local = make_tree(&args)?;
        let remote = Arc::new(make_tree_for(
            &args,
            remote_collection.clone(),
            remote_backend.clone(),
            remote_data_dir.clone(),
        )?);
        let tangle = Tangle::new(InProcessBranch::new(remote)).with_mode(mode.clone().into());
        let result = tangle.sync(&local)?;

        #[cfg(feature = "discovery")]
        let discovered = match &args.cmd {
            Cmd::Sync {
                bootstrap_discovery: true,
                discover_port,
                discover_duration,
                ..
            } => bootstrap_discovery_scan(&args.collection, *discover_port, *discover_duration)?,
            _ => Vec::new(),
        };

        match args.format {
            OutputFormat::Json => {
                #[cfg(feature = "discovery")]
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "collection": args.collection,
                        "remote_collection": remote_collection,
                        "mode": format!("{:?}", mode),
                        "pulled": result.pulled,
                        "pushed": result.pushed,
                        "delta": result.delta,
                        "squabbles": result.squabbles.len(),
                        "discovered_peers": discovered,
                    }))?
                );
                #[cfg(not(feature = "discovery"))]
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "collection": args.collection,
                        "remote_collection": remote_collection,
                        "mode": format!("{:?}", mode),
                        "pulled": result.pulled,
                        "pushed": result.pushed,
                        "delta": result.delta,
                        "squabbles": result.squabbles.len(),
                    }))?
                );
            }
            OutputFormat::Text => {
                println!("collection:        {}", args.collection);
                println!("remote_collection: {}", remote_collection);
                println!("mode:              {:?}", mode);
                println!("pulled:            {}", result.pulled);
                println!("pushed:            {}", result.pushed);
                println!("delta:             {}", result.delta);
                println!("squabbles:         {}", result.squabbles.len());
                #[cfg(feature = "discovery")]
                if !discovered.is_empty() {
                    println!("discovered_peers:  {}", discovered.len());
                }
            }
        }
        return Ok(());
    }

    if let Cmd::Mesh { cmd } = &args.cmd {
        match cmd {
            MeshCmd::Entangle { source, target } => {
                if source == target {
                    anyhow::bail!("source and target must be different");
                }
                let mut state = load_mesh_state(&args)?;
                let (a, b) = if source <= target {
                    (source.clone(), target.clone())
                } else {
                    (target.clone(), source.clone())
                };
                let exists = state.links.iter().any(|l| l.source == a && l.target == b);
                if !exists {
                    state.links.push(MeshLink {
                        source: a.clone(),
                        target: b.clone(),
                    });
                }
                save_mesh_state(&args, &state)?;
                match args.format {
                    OutputFormat::Json => {
                        println!("{}", serde_json::to_string_pretty(&state)?);
                    }
                    OutputFormat::Text => {
                        println!("entangled {} <-> {}", a, b);
                        println!("links: {}", state.links.len());
                    }
                }
            }
            MeshCmd::Sync { rounds } => {
                let state = load_mesh_state(&args)?;
                if state.links.is_empty() {
                    match args.format {
                        OutputFormat::Json => {
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&serde_json::json!({
                                    "rounds": rounds,
                                    "links": 0,
                                    "results": []
                                }))?
                            );
                        }
                        OutputFormat::Text => println!("(no mesh links configured)"),
                    }
                    return Ok(());
                }

                let mut collections: HashSet<String> = HashSet::new();
                for link in &state.links {
                    collections.insert(link.source.clone());
                    collections.insert(link.target.clone());
                }
                let mut names: Vec<String> = collections.into_iter().collect();
                names.sort();

                let mut grove = Grove::new();
                for name in &names {
                    let tree = Arc::new(make_tree_for(&args, name.clone(), None, None)?);
                    grove.plant(name, tree);
                }
                let link_pairs: Vec<(String, String)> = state
                    .links
                    .iter()
                    .map(|l| (l.source.clone(), l.target.clone()))
                    .collect();
                grove.entangle_links::<Doc>(&link_pairs)?;
                let results = grove.sync_rounds(*rounds)?;
                let total_pulled: usize = results.iter().map(|r| r.pulled).sum();
                let total_pushed: usize = results.iter().map(|r| r.pushed).sum();

                match args.format {
                    OutputFormat::Json => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "rounds": rounds,
                                "links": state.links,
                                "results_count": results.len(),
                                "total_pulled": total_pulled,
                                "total_pushed": total_pushed
                            }))?
                        );
                    }
                    OutputFormat::Text => {
                        println!("rounds:       {}", rounds);
                        println!("links:        {}", link_pairs.len());
                        println!("results:      {}", results.len());
                        println!("total_pulled: {}", total_pulled);
                        println!("total_pushed: {}", total_pushed);
                    }
                }
            }
            MeshCmd::List => {
                let state = load_mesh_state(&args)?;
                match args.format {
                    OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&state)?),
                    OutputFormat::Text => {
                        if state.links.is_empty() {
                            println!("(no mesh links configured)");
                        } else {
                            for link in &state.links {
                                println!("{} <-> {}", link.source, link.target);
                            }
                        }
                    }
                }
            }
            MeshCmd::Clear => {
                let state = MeshState::default();
                save_mesh_state(&args, &state)?;
                match args.format {
                    OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&state)?),
                    OutputFormat::Text => println!("cleared mesh links"),
                }
            }
        }
        return Ok(());
    }

    #[cfg(feature = "discovery")]
    if let Cmd::Discover {
        port,
        duration,
        ref node_id,
        ref endpoint,
        ref collections,
        broadcast_interval,
    } = args.cmd
    {
        let handle = if let Some(ep) = endpoint {
            // Broadcast + listen mode
            let nid = node_id.as_deref().unwrap_or("cli-node");
            let mut config = DiscoveryConfig::new(nid, ep)
                .port(port)
                .broadcast_interval(std::time::Duration::from_secs(broadcast_interval))
                .stale_timeout(std::time::Duration::from_secs(15));
            if !collections.is_empty() {
                config = config.collections(collections.clone());
            }
            start_discovery(config)?
        } else {
            // Listen-only mode (original behavior)
            let nid = node_id.as_deref().unwrap_or("cli-listener");
            let config = DiscoveryConfig::new(nid, "passive")
                .port(port)
                .stale_timeout(std::time::Duration::from_secs(15));
            start_discovery_listener(config)?
        };

        let deadline = if duration == 0 {
            None
        } else {
            Some(std::time::Instant::now() + std::time::Duration::from_secs(duration))
        };
        loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
            let peers = handle.registry().peers();
            if !peers.is_empty() {
                match args.format {
                    OutputFormat::Json => {
                        println!("{}", serde_json::to_string_pretty(&peers)?);
                    }
                    OutputFormat::Text => {
                        for p in &peers {
                            println!(
                                "{} @ {} collections=[{}]",
                                p.message.node_id,
                                p.message.endpoint,
                                p.message.collections.join(", ")
                            );
                        }
                    }
                }
            }
            if let Some(d) = deadline {
                if std::time::Instant::now() >= d {
                    break;
                }
            }
        }
        handle.stop();
        return Ok(());
    }

    let tree = make_tree(&args)?;

    match args.cmd {
        Cmd::Stash { id, json } => {
            let v: serde_json::Value = serde_json::from_str(&json)?;
            let doc = Doc {
                id: id.clone(),
                json: v,
            };
            tree.stash(&doc)?;
            match args.format {
                OutputFormat::Json => {
                    println!("{}", serde_json::json!({ "stashed": id }));
                }
                OutputFormat::Text => println!("stashed {id}"),
            }
        }
        Cmd::Crack { id } => {
            let got = tree.crack(&id)?;
            match got {
                Some(doc) => match args.format {
                    OutputFormat::Json => {
                        println!("{}", serde_json::to_string_pretty(&doc.json)?);
                    }
                    OutputFormat::Text => {
                        println!("{}", serde_json::to_string_pretty(&doc.json)?);
                    }
                },
                None => match args.format {
                    OutputFormat::Json => println!("null"),
                    OutputFormat::Text => println!("(not found)"),
                },
            }
        }
        Cmd::Toss { id } => {
            tree.toss(&id)?;
            match args.format {
                OutputFormat::Json => {
                    println!("{}", serde_json::json!({ "tossed": id }));
                }
                OutputFormat::Text => println!("tossed {id}"),
            }
        }
        Cmd::List => {
            let ids = tree.list_ids()?;
            match args.format {
                OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&ids)?),
                OutputFormat::Text => {
                    if ids.is_empty() {
                        println!("(no documents)");
                    } else {
                        for id in &ids {
                            println!("{id}");
                        }
                    }
                }
            }
        }
        Cmd::Inspect { id } => {
            let nut = tree.crack_nut(&id)?;
            match nut {
                Some(n) => println!("{}", format_nut(&n, &args.format)?),
                None => match args.format {
                    OutputFormat::Json => println!("null"),
                    OutputFormat::Text => println!("(not found)"),
                },
            }
        }
        Cmd::History { id } => {
            let versions = tree.crack_history(&id)?;
            match args.format {
                OutputFormat::Json => {
                    println!("{}", serde_json::to_string_pretty(&versions)?);
                }
                OutputFormat::Text => {
                    if versions.is_empty() {
                        println!("(no history)");
                    } else {
                        for (i, nut) in versions.iter().enumerate() {
                            if i > 0 {
                                println!("---");
                            }
                            println!("{}", format_nut(nut, &args.format)?);
                        }
                    }
                }
            }
        }
        Cmd::Stats => {
            let s = tree.stats();
            let val = serde_json::json!({
                "stashed": s.stashed,
                "tossed": s.tossed,
                "cache_hits": s.cache_hits,
                "cache_misses": s.cache_misses,
            });
            match args.format {
                OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&val)?),
                OutputFormat::Text => {
                    println!("stashed:      {}", s.stashed);
                    println!("tossed:       {}", s.tossed);
                    println!("cache_hits:   {}", s.cache_hits);
                    println!("cache_misses: {}", s.cache_misses);
                }
            }
        }
        Cmd::Export { output } => {
            let changeset = tree.export()?;
            let json = serde_json::to_string_pretty(&changeset)?;
            std::fs::write(&output, json)?;
            match args.format {
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "exported": changeset.records.len(),
                            "file": output.display().to_string()
                        })
                    );
                }
                OutputFormat::Text => {
                    println!(
                        "exported {} records to {}",
                        changeset.records.len(),
                        output.display()
                    );
                }
            }
        }
        Cmd::Import { input } => {
            let json = std::fs::read_to_string(&input)?;
            let changeset: ChangeSet = serde_json::from_str(&json)?;
            let count = tree.import(&changeset)?;
            match args.format {
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "imported": count,
                            "file": input.display().to_string()
                        })
                    );
                }
                OutputFormat::Text => {
                    println!("imported {count} records from {}", input.display());
                }
            }
        }
        Cmd::Cleanup => {
            let removed = tree.cleanup_expired_nuts()?;
            match args.format {
                OutputFormat::Json => {
                    println!("{}", serde_json::json!({ "cleaned_up": removed }));
                }
                OutputFormat::Text => println!("cleaned up {removed} expired documents"),
            }
        }
        Cmd::Catalog
        | Cmd::CatalogInfo { .. }
        | Cmd::CatalogValidate { .. }
        | Cmd::Collections
        | Cmd::Init { .. }
        | Cmd::Migrate { .. }
        | Cmd::Sync { .. }
        | Cmd::Mesh { .. } => unreachable!(),
        #[cfg(feature = "discovery")]
        Cmd::Discover { .. } => unreachable!(),
    }

    Ok(())
}
