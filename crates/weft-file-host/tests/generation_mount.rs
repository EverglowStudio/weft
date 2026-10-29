//! Opt-in central FSKit gate. Real host, transport, extension, callbacks and OS
//! syscalls; frozen synthetic input only, not a DerivedPlan/million-scale result.
#![cfg(target_os = "macos")]

#[path = "generation_mount/syscalls.rs"]
mod syscalls;

use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use weft_file_host::{
    Config, FileHost,
    mount::{MountHost, MountOptions},
};
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::{
    CatalogStore, EntryStamp, FrozenGeneration, FrozenNode, FrozenNodeKind, GenerationPublication,
    GenerationPublicationPhase, GenerationRootRef, GenerationSwitch, MountConfig, OccurrenceId,
};
use weft_storage::items::{ItemContentKind, ItemFile, ItemMutation, ItemSpaceKey};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const G0: &[u8] = b"immutable synthetic generation zero bytes";
const G1: &[u8] = b"immutable synthetic generation one replacement bytes";
fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        .try_into()
        .unwrap()
}
fn check(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}
fn record(run: &Path, event: &str, value: Value) -> Result<()> {
    let value = json!({"event":event,"utc_ns":now(),"value":value});
    let mut output = OpenOptions::new()
        .create(true)
        .append(true)
        .open(run.join("events.jsonl"))?;
    writeln!(output, "{value}")?;
    output.sync_data()?;
    eprintln!("[generation-mount] {event}");
    Ok(())
}
fn config(root: &Path) -> Config {
    Config {
        data_root: root.into(),
        log_filter: "off".into(),
        ingest: weft_ingest::Config {
            lease_ms: 3000,
            call_timeout: Duration::from_secs(30),
            max_staging_bytes: 8 * 1024 * 1024,
        },
    }
}

async fn startup<T>(host: &FileHost, result: Result<T>) -> Result<T> {
    match result {
        Ok(value) => Ok(value),
        Err(primary) => match host.close().await {
            Ok(()) => Err(primary),
            Err(cleanup) => Err(std::io::Error::other(format!(
                "startup: {primary}; host close: {cleanup}"
            ))
            .into()),
        },
    }
}

struct Native {
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    path: PathBuf,
    resource: String,
    filesystem_type: wire::FileSystemType,
    stop: weft_core::CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    info: Option<wire::MountInfo>,
}

async fn command(program: &'static str, arguments: Vec<String>) -> Result<()> {
    // The argument vector may contain the private resource token. Never include
    // output/arguments in diagnostics. Join this exact child; no global kills.
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(program)
            .args(arguments)
            .env("LC_ALL", "C")
            .output()
    })
    .await??;
    check(
        output.status.success(),
        "owned native command failed; private output not logged",
    )
}
async fn mount_table() -> Result<String> {
    let output = tokio::task::spawn_blocking(|| {
        std::process::Command::new("/sbin/mount")
            .env("LC_ALL", "C")
            .output()
    })
    .await??;
    check(output.status.success(), "mount table failed")?;
    Ok(String::from_utf8(output.stdout)?)
}
fn owned(
    table: &str,
    path: &Path,
    resource: &str,
    filesystem_type: &wire::FileSystemType,
) -> Result<bool> {
    let marker = format!(" on {} (", path.display());
    let matches: Vec<_> = table
        .lines()
        .filter(|line| line.contains(&marker))
        .collect();
    if matches.is_empty() {
        return Ok(false);
    }
    check(
        matches.len() == 1
            && matches[0].starts_with(&format!("{resource}{marker}{},", filesystem_type.as_str())),
        "mount identity mismatch",
    )?;
    Ok(true)
}

impl Native {
    async fn new(
        host: Arc<FileHost>,
        options: MountOptions,
        path: PathBuf,
        initialize: bool,
    ) -> Result<Self> {
        let result: Result<Self> = async {
            check(
                !mount_table()
                    .await?
                    .lines()
                    .any(|line| line.contains(&format!(" on {} (", path.display()))),
                "fixture path already mounted",
            )?;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let token = format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            );
            let expected = format!("Bearer {token}");
            let authorizer: wire::rpc::Authorizer = Arc::new(move |context| {
                if context
                    .header("authorization")
                    .is_some_and(|value| value.as_bytes() == expected.as_bytes())
                {
                    Ok(())
                } else {
                    Err(weft_core::ConnectError::unauthenticated(
                        "fixture credential required",
                    ))
                }
            });
            let mount = if initialize {
                host.initialize_mount(options.clone()).await?
            } else {
                host.open_mount(options.clone()).await?
            };
            let router = wire::rpc::register(mount.clone(), authorizer, connectrpc::Router::new());
            let service = weft_core::rpc::configured_service(router);
            let stop = weft_core::CancellationToken::new();
            let stopped = stop.clone();
            let server = tokio::spawn(async move {
                weft_core::server::serve_tcp_service(listener, service, stopped).await
            });
            Ok(Self {
                host: host.clone(),
                mount,
                path,
                resource: format!(
                    "{}://{address}/?mount={}&token={token}",
                    options.filesystem_type.as_str(),
                    options.catalog.mount_id
                ),
                filesystem_type: options.filesystem_type,
                stop,
                server,
                info: None,
            })
        }
        .await;
        startup(&host, result).await
    }
    async fn attach(&mut self) -> Result<()> {
        command(
            "/sbin/mount",
            vec![
                "-F".into(),
                "-t".into(),
                self.filesystem_type.as_str().into(),
                self.resource.clone(),
                self.path.display().to_string(),
            ],
        )
        .await?;
        check(
            owned(
                &mount_table().await?,
                &self.path,
                &self.resource,
                &self.filesystem_type,
            )?,
            "native command did not mount",
        )?;
        self.info = Some(self.mount.attach_mounted(self.path.clone()).await?);
        check(
            nix::sys::statfs::statfs(&self.path)?.filesystem_type_name()
                == self.filesystem_type.as_str(),
            "not a real FSKit filesystem",
        )
    }
    async fn close(self, run: &Path) -> Result<()> {
        let prepared = self.mount.prepare_unmount().await;
        let prepare_evidence = record(run, "prepare-unmount", json!({"ok":prepared.is_ok()}));
        let unmounted = async {
            if owned(
                &mount_table().await?,
                &self.path,
                &self.resource,
                &self.filesystem_type,
            )? {
                command("/sbin/umount", vec![self.path.display().to_string()]).await?;
            }
            check(
                !owned(
                    &mount_table().await?,
                    &self.path,
                    &self.resource,
                    &self.filesystem_type,
                )?,
                "owned mount still active",
            )
        }
        .await;
        let unmount_evidence = record(run, "unmount", json!({"ok":unmounted.is_ok()}));
        let mut held_evidence = Ok(());
        if unmounted.is_err() {
            // Preserve the listener and host while the exact owned OS mount is
            // unresolved. No force-unmount or state deletion makes this pass.
            held_evidence = record(
                run,
                "cleanup-held",
                json!({"mount_path":self.path,"action":"central operator must normally unmount this exact owned path; keep this process alive"}),
            );
            loop {
                let state = mount_table().await.and_then(|table| {
                    owned(&table, &self.path, &self.resource, &self.filesystem_type)
                });
                if matches!(state, Ok(false)) {
                    break;
                }
                // Unknown identity or unavailable mount table is held too.
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
        let closed = self.mount.close().await;
        let close_evidence = record(run, "mount-close", json!({"ok":closed.is_ok()}));
        self.stop.cancel();
        let server = self.server.await;
        let host = self.host.close().await;
        let repeated = self.host.close().await;
        let host_evidence = record(
            run,
            "host-close",
            json!({"ok":host.is_ok(),"repeated_ok":repeated.is_ok(),"listener_ok":matches!(&server,Ok(Ok(())))}),
        );
        // Record all close outcomes before returning any primary failure.
        prepared?;
        unmounted?;
        closed?;
        server??;
        host?;
        repeated?;
        prepare_evidence?;
        unmount_evidence?;
        held_evidence?;
        close_evidence?;
        host_evidence?;
        Ok(())
    }
}

async fn publish(
    native: &Native,
    next: &GenerationRootRef,
    expected: Option<EntryStamp>,
    run: &Path,
) -> Result<GenerationPublication> {
    record(
        run,
        "publication-admit",
        json!({"generation":next.generation_id,"nodes":next.nodes}),
    )?;
    let value = native
        .mount
        .publish_generation(GenerationSwitch {
            operation_id: id(),
            next: next.clone(),
            expected,
        })
        .await?;
    record(run, "publication-settled", serde_json::to_value(&value)?)?;
    check(
        value.phase == GenerationPublicationPhase::Settled
            && value.receipt.is_some()
            && value.execution.is_some()
            && !value.recovered,
        "publication lacks real joined execution",
    )?;
    let execution = value.execution.as_ref().unwrap();
    let callback = value
        .callback_transaction_ns
        .ok_or("callback time absent")?;
    let settled = value.settled_ns.ok_or("settlement time absent")?;
    check(
        execution.syscall_started_ns <= callback
            && callback <= execution.syscall_returned_ns
            && execution.syscall_returned_ns <= execution.callbacks_drained_ns
            && execution.callbacks_drained_ns <= settled,
        "publication time order",
    )?;
    Ok(value)
}
async fn stamp(native: &Native) -> Result<EntryStamp> {
    Ok(CatalogStore::open(&native.host.platform())
        .await?
        .applied_lookup(
            &native.info.as_ref().ok_or("not attached")?.session.mount_id,
            OccurrenceId::ROOT,
            "adaptive",
        )
        .await?
        .ok_or("boundary absent")?
        .stamp())
}
fn target(native: &Native, root: &GenerationRootRef) -> wire::ItemRequest {
    wire::ItemRequest {
        session: native.info.as_ref().unwrap().session.clone(),
        item: wire::ItemIdentity {
            occurrence_id: root.root.occurrence_id.0,
            file_id: root.root.file_id.0,
        },
        native_incarnation: root.root.native_incarnation,
    }
}
async fn typed_stale(native: &Native, root: &GenerationRootRef, run: &Path) -> Result<()> {
    let lease_id = id();
    let result = native
        .mount
        .begin_directory(wire::BeginDirectoryRequest {
            target: target(native, root),
            lease_id: lease_id.clone(),
        })
        .await;
    // Even an unexpected admission is ended before recording the failed gate.
    let cleanup = native
        .mount
        .end_directory(wire::EndDirectoryRequest {
            session: native.info.as_ref().unwrap().session.clone(),
            lease_id,
        })
        .await;
    record(
        run,
        "old-directory-admission",
        json!({"typed_stale":matches!(&result,Err(wire::MountError::Failure{code:wire::FailureCode::InvalidDirectoryCookie,..}))}),
    )?;
    cleanup?;
    check(
        matches!(
            result,
            Err(wire::MountError::Failure {
                code: wire::FailureCode::InvalidDirectoryCookie,
                ..
            })
        ),
        "old directory did not return typed stale",
    )
}

async fn transition(
    native: &Native,
    old: &GenerationRootRef,
    next: &GenerationRootRef,
    old_count: usize,
    run: &Path,
) -> Result<()> {
    let live = native.path.join("adaptive");
    let directory_path = if old_count == 800 {
        live.clone()
    } else {
        live.join("provider")
    };
    let held = tokio::task::spawn_blocking(move || -> Result<File> {
        let held = File::open(directory_path)?;
        let first = syscalls::chunk(&held)?.ok_or("old directory unexpectedly empty")?;
        check(
            !first.is_empty() && first.len() < old_count,
            "small buffer did not produce a partial page",
        )?;
        Ok(held)
    })
    .await??;
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    let observed_path = live.clone();
    let (ready, received) = tokio::sync::oneshot::channel();
    let observing = tokio::task::spawn_blocking(move || -> Result<Vec<Value>> {
        let mut ready = Some(ready);
        let mut events = std::collections::VecDeque::new();
        while !stopped.load(Ordering::Acquire) {
            let start = now();
            let result = syscalls::layout(&observed_path);
            let end = now();
            let value = match result {
                Ok(layout) => json!({"started_ns":start,"ended_ns":end,"layout":layout}),
                Err(error) if syscalls::stale(&error) => {
                    json!({"started_ns":start,"ended_ns":end,"stale_errno":error.raw_os_error()})
                }
                Err(error) => return Err(error.into()),
            };
            if events.len() == 4096 {
                return Err(
                    std::io::Error::other("concurrent observation budget exhausted").into(),
                );
            }
            events.push_back(value);
            if let Some(ready) = ready.take() {
                let _ = ready.send(());
            }
        }
        Ok(events.into_iter().collect())
    });
    let switching = async {
        received.await?;
        publish(native, next, Some(stamp(native).await?), run).await
    }
    .await;
    stop.store(true, Ordering::Release);
    let observed = observing.await?;
    record(
        run,
        "concurrent-traversals",
        json!({"ok":observed.is_ok(),"observations":observed.as_ref().ok()}),
    )?;
    let publication = switching?;
    let observations = observed?;
    let timing = publication.execution.as_ref().unwrap();
    check(
        observations.iter().any(|v| {
            v["started_ns"].as_u64().unwrap() <= timing.syscall_returned_ns
                && v["ended_ns"].as_u64().unwrap() >= timing.syscall_started_ns
        }),
        "no traversal overlapped the actual rename",
    )?;
    typed_stale(native, old, run).await?;
    let stale = tokio::task::spawn_blocking(move || {
        syscalls::require_stale(&held, &syscalls::expected(old_count))
    })
    .await?;
    record(
        run,
        "old-os-cursor",
        json!({"errno":stale.as_ref().ok(),"passed":stale.is_ok()}),
    )?;
    stale?;
    let expected_layout = if old_count == 800 {
        "grouped801"
    } else {
        "flat800"
    };
    let target_name = next.root.name.clone();
    let observed = tokio::task::spawn_blocking(move || -> Result<_> {
        check(
            std::fs::symlink_metadata(&live)?.file_type().is_symlink(),
            "boundary is not a symlink",
        )?;
        check(
            std::fs::read_link(&live)? == Path::new(&target_name),
            "OS link did not select the exact prepared root",
        )?;
        check(
            syscalls::layout(&live)? == expected_layout,
            "new successful traversal has wrong generation",
        )?;
        if old_count == 800 {
            check(
                std::fs::read(live.join("provider/unit-0000.bin"))? == G1,
                "negative provider lookup stayed cached",
            )?;
            check(
                std::fs::metadata(live.join("unit-0000.bin"))
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
                "old flat positive lookup survived",
            )?;
        } else {
            check(
                std::fs::read(live.join("unit-0000.bin"))? == G0,
                "flat generation did not return",
            )?;
            check(
                std::fs::metadata(live.join("provider"))
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
                "old grouped positive lookup survived",
            )?;
        }
        Ok(())
    })
    .await?;
    observed
}

async fn exercise(
    native: &Native,
    g0: &GenerationRootRef,
    g1: &GenerationRootRef,
    run: &Path,
) -> Result<()> {
    publish(native, g0, None, run).await?;
    let live = native.path.join("adaptive");
    let mut old_file = tokio::task::spawn_blocking(move || -> Result<File> {
        check(
            syscalls::layout(&live)? == "flat800",
            "initial flat generation",
        )?;
        check(
            std::fs::metadata(live.join("provider"))
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
            "initial negative group lookup",
        )?;
        let held = File::open(live.join("unit-0000.bin"))?;
        check(
            held.metadata()?.len() == G0.len() as u64,
            "initial positive file lookup",
        )?;
        Ok(held)
    })
    .await??;
    let held_identity = old_file.metadata()?.ino();
    transition(native, g0, g1, 800, run).await?;
    old_file = check_old_file(old_file, held_identity).await?;
    transition(native, g1, g0, 801, run).await?;
    old_file = check_old_file(old_file, held_identity).await?;
    drop(old_file);
    record(run, "old-file-close", json!({"bytes_preserved":true}))
}

async fn check_old_file(mut file: File, identity: u64) -> Result<File> {
    tokio::task::spawn_blocking(move || {
        file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        check(
            bytes == G0 && file.metadata()?.ino() == identity,
            "old file descriptor changed after cutover",
        )?;
        Ok(file)
    })
    .await?
}

fn gate_type(value: Option<&str>) -> Result<wire::FileSystemType> {
    let value = value.ok_or_else(|| {
        std::io::Error::other("WEFT_FSKIT_GATE_TYPE=weftvq3 is required before library creation")
    })?;
    let filesystem_type = wire::FileSystemType::parse(value.into())?;
    check(
        filesystem_type.as_str() == "weftvq3",
        "this gate requires the isolated weftvq3 package",
    )?;
    Ok(filesystem_type)
}

#[test]
fn isolated_type_selection_is_explicit() {
    for value in [
        None,
        Some(""),
        Some("weftfs"),
        Some("apfs"),
        Some("WeftVQ3"),
        Some("weftvq3/"),
    ] {
        assert!(gate_type(value).is_err());
    }
    assert_eq!(gate_type(Some("weftvq3")).unwrap().as_str(), "weftvq3");
}

#[test]
fn mount_ownership_requires_the_same_path_resource_and_type() {
    let filesystem_type = gate_type(Some("weftvq3")).unwrap();
    let path = Path::new("/fixture/generation mount");
    let resource = "weftvq3://127.0.0.1:32123/?mount=fixture&token=synthetic";
    let line = format!("{resource} on {} (weftvq3, local)\n", path.display());
    assert!(owned(&line, path, resource, &filesystem_type).unwrap());
    assert!(!owned("", path, resource, &filesystem_type).unwrap());
    assert!(
        !owned(
            &line,
            Path::new("/fixture/other"),
            resource,
            &filesystem_type
        )
        .unwrap()
    );
    for table in [
        line.replace("(weftvq3,", "(weftfs,"),
        line.replace("token=synthetic", "token=another"),
        line.replace("mount=fixture", "mount=another"),
        line.replace("weftvq3://", "weftfs://"),
        format!("{line}{line}"),
    ] {
        assert!(owned(&table, path, resource, &filesystem_type).is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central only: matching signed/enabled FSKit bridge; fresh owned mount; never replace a daily mount"]
async fn actual_fskit_generation_800_801_800() {
    // Reject missing/production selection before creating any run or library.
    let selected = std::env::var("WEFT_FSKIT_GATE_TYPE").ok();
    let filesystem_type =
        gate_type(selected.as_deref()).expect("explicit isolated FSKit gate type");
    let run = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../.artifacts/generation-mount")
        .join(id());
    std::fs::create_dir_all(&run).unwrap();
    let run = std::fs::canonicalize(run).unwrap();
    record(&run,"source",json!({"filesystem_type":filesystem_type.as_str(),"synthetic_only":true,"derived_plan":false,"million_scale":false,"fixture_blake3":blake3::hash(include_bytes!("generation_mount.rs")).to_hex().to_string(),"syscalls_blake3":blake3::hash(include_bytes!("generation_mount/syscalls.rs")).to_hex().to_string()})).unwrap();
    let result = gate(&run, filesystem_type).await;
    record(
        &run,
        "verdict",
        json!({"passed":result.is_ok(),"error":result.as_ref().err().map(|e|e.to_string())}),
    )
    .unwrap();
    assert!(
        result.is_ok(),
        "generation gate failed; see {}: {result:?}",
        run.display()
    );
}

async fn gate(run: &Path, filesystem_type: wire::FileSystemType) -> Result<()> {
    let path = run.join("mount");
    std::fs::create_dir(&path)?;
    let ownership = std::fs::metadata(&path)?;
    let library = run.join("library");
    let host = FileHost::initialize(config(&library)).await?;
    let space = ItemSpaceKey {
        app_id: "weft-generation-gate".into(),
        workspace_id: id(),
    };
    let root = host
        .platform()
        .item_mutate(
            &space,
            &id(),
            None,
            &[ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                title: "Synthetic generation gate".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .map_err(Into::into);
    let root = startup(&host, root).await?;
    let options = MountOptions {
        derived_namespace: None,
        filesystem_type,
        catalog: MountConfig {
            mount_id: id(),
            space,
            root_item_id: root.created_items["root"].clone(),
            max_realized_entries: 8192,
        },
        cache: Default::default(),
        writeback: weft_writeback::Limits {
            max_dirty_bytes: 8 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 1024,
        },
        uid: ownership.uid(),
        gid: ownership.gid(),
        volume_name: "Weft synthetic generation gate".into(),
        remote: None,
    };
    let mut native = Native::new(host.clone(), options.clone(), path.clone(), true).await?;
    let prepared = async {
        let boundary = id();
        let mut roots = Vec::new();
        for (count, bytes) in [(800,G0),(801,G1)] {
            let source = run.join(format!("synthetic-{count}.bin")); std::fs::write(&source,bytes)?;
            let manifest = host.files().import_file(&source).await?;
            let file = ItemFile{hash:manifest.hash,size:manifest.size,media_type:"application/octet-stream".into()};
            let mut nodes = Vec::new();
            if count == 801 { nodes.push(FrozenNode{parent:0,id:id(),name:"provider".into(),kind:FrozenNodeKind::Directory}); }
            for i in 0..count { nodes.push(FrozenNode{parent:if count==801{1}else{0},id:id(),name:format!("unit-{i:04}.bin"),kind:FrozenNodeKind::File(file.clone())}); }
            roots.push(native.mount.prepare_generation(FrozenGeneration{mount_id:options.catalog.mount_id.clone(),boundary_id:boundary.clone(),generation_id:id(),parent:OccurrenceId::ROOT,name:"adaptive".into(),nodes}).await?);
        }
        native.attach().await?;
        record(run,"mounted",json!({"filesystem_type":native.filesystem_type.as_str(),"path":path,"mount_id":options.catalog.mount_id,"session":native.info.as_ref().unwrap().session.session_id}))?;
        exercise(&native,&roots[0],&roots[1],run).await?;
        Ok::<_,Box<dyn std::error::Error+Send+Sync>>(roots)
    }.await;
    let cleanup = native.close(run).await;
    record(
        run,
        "first-session-result",
        json!({"business_ok":prepared.is_ok(),"business_error":prepared.as_ref().err().map(|e|e.to_string()),"cleanup_ok":cleanup.is_ok(),"cleanup_error":cleanup.as_ref().err().map(|e|e.to_string())}),
    )?;
    let roots = prepared?;
    cleanup?;
    let reopened_host = FileHost::open(config(&library)).await?;
    let verified = async {
        let catalog = CatalogStore::open(&reopened_host.platform()).await?;
        check(
            catalog
                .generation_root(&options.catalog.mount_id, &roots[0].generation_id)
                .await?
                == roots[0],
            "frozen identity changed on reopen",
        )
    }
    .await;
    startup(&reopened_host, verified).await?;
    let mut reopened = Native::new(reopened_host, options, path.clone(), false).await?;
    let business = async {
        reopened.attach().await?;
        tokio::task::spawn_blocking(move || -> Result<()> {
            check(
                syscalls::layout(&path.join("adaptive"))? == "flat800",
                "strict reopen layout",
            )?;
            check(
                std::fs::read(path.join("adaptive/unit-0000.bin"))? == G0,
                "strict reopen bytes",
            )
        })
        .await??;
        record(
            run,
            "reopen",
            json!({"passed":true,"filesystem_type":reopened.filesystem_type.as_str()}),
        )
    }
    .await;
    let cleanup = reopened.close(run).await;
    record(
        run,
        "reopen-result",
        json!({"business_ok":business.is_ok(),"business_error":business.as_ref().err().map(|e|e.to_string()),"cleanup_ok":cleanup.is_ok(),"cleanup_error":cleanup.as_ref().err().map(|e|e.to_string())}),
    )?;
    business?;
    cleanup?;
    Ok(())
}
