use super::{Result, require};
use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf};
use weft_core::items::ItemSpaceKey;

const HELP: &str = "metadata_transfer serve|receive
  --database ABSOLUTE_SQLITE_PATH --app-id APP --workspace-id WORKSPACE
  --token-file PRIVATE_FILE --stop-file ABSENT_PATH --output NEW_JSON_FILE
serve:   --listen LOOPBACK_IP:PORT --ready-file NEW_JSON_FILE
receive: --source http://LOOPBACK_IP:PORT [--resume] [--page-size 4]

The source always uses open_existing. Receive creates a new database, or --resume
opens a database bound by this tool to the identical source snapshot and space.
The binding is DATABASE.metadata-transfer.json; never copy it to another database.
Use a different --output for every run. Detailed evidence is streamed to
OUTPUT.events.jsonl. All new files are private and created without overwriting.
Only final result JSON is printed on stdout. Read source readiness from --ready-file.
The token file must contain 32..512 token characters (an ending newline is allowed).
Create --stop-file to cancel receive or normally stop serve after receive finishes.
Cancellation is cooperative between bounded calls; in-flight writes are drained.
Signals/forced termination are not a normal-close protocol. Stop files and ready
files are not deleted by this tool. The supervisor must collect BOTH final results.
Pages hold 1..4 manifests, chunks are at most 256 KiB, transfer concurrency is one.
No bodies, CAS bytes, import markers, or full properties/relationship audit are
transferred or claimed. This is Connect wall time, not in-process Store throughput.";

pub(super) struct Options {
    pub phase: String,
    pub database: PathBuf,
    pub space: ItemSpaceKey,
    pub token_file: PathBuf,
    pub stop_file: PathBuf,
    pub output: PathBuf,
    pub listen: Option<SocketAddr>,
    pub ready_file: Option<PathBuf>,
    pub source: Option<String>,
    pub resume: bool,
    pub page_size: u32,
}

impl Options {
    pub fn parse() -> Result<Option<Self>> {
        let mut args = std::env::args().skip(1);
        let phase = args.next().ok_or("missing_phase_use_help")?;
        if matches!(phase.as_str(), "--help" | "-h") {
            eprintln!("{HELP}");
            return Ok(None);
        }
        require(
            matches!(phase.as_str(), "serve" | "receive"),
            "invalid_phase",
        )?;
        let mut values = BTreeMap::new();
        let mut resume = false;
        while let Some(flag) = args.next() {
            if flag == "--resume" {
                require(!resume, "duplicate_option")?;
                resume = true;
            } else {
                let value = args.next().ok_or("missing_option_value")?;
                require(values.insert(flag, value).is_none(), "duplicate_option")?;
            }
        }
        let mut take = |key: &str| values.remove(key).ok_or("missing_required_option");
        let database = path(take("--database")?)?;
        let space = ItemSpaceKey {
            app_id: take("--app-id")?,
            workspace_id: take("--workspace-id")?,
        };
        require(
            [&space.app_id, &space.workspace_id]
                .iter()
                .all(|id| !id.is_empty() && id.len() <= 128),
            "invalid_space",
        )?;
        let token_file = path(take("--token-file")?)?;
        let stop_file = path(take("--stop-file")?)?;
        let output = path(take("--output")?)?;
        let (listen, ready_file, source) = if phase == "serve" {
            require(!resume, "resume_requires_receive")?;
            let listen: SocketAddr = take("--listen")?.parse().map_err(|_| "invalid_listener")?;
            require(listen.ip().is_loopback(), "listener_must_be_loopback")?;
            (Some(listen), Some(path(take("--ready-file")?)?), None)
        } else {
            (None, None, Some(take("--source")?))
        };
        let page_size = values
            .remove("--page-size")
            .map(|value| value.parse::<u32>().map_err(|_| "invalid_page_size"))
            .transpose()?
            .unwrap_or(4);
        require((1..=4).contains(&page_size), "invalid_page_size")?;
        require(values.is_empty(), "unknown_option")?;
        // Keep SQLite URI options outside the database path. No URL is logged.
        require(
            database
                .to_str()
                .is_some_and(|value| !value.contains(['?', '#', '%'])),
            "unsupported_database_path",
        )?;
        Ok(Some(Self {
            phase,
            database,
            space,
            token_file,
            stop_file,
            output,
            listen,
            ready_file,
            source,
            resume,
            page_size,
        }))
    }

    pub fn database_url(&self) -> String {
        format!("sqlite://{}", self.database.display())
    }
}

fn path(value: String) -> Result<PathBuf> {
    let path = PathBuf::from(value);
    require(path.is_absolute(), "paths_must_be_absolute")?;
    let parent = path.parent().ok_or("invalid_path")?;
    let name = path.file_name().ok_or("invalid_path")?;
    Ok(parent
        .canonicalize()
        .map_err(|_| "path_parent_unavailable")?
        .join(name))
}
