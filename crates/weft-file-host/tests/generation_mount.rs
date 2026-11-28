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
    CatalogStore, Entry, EntryKind, EntryStamp, FrozenGeneration, FrozenNode, FrozenNodeKind,
    GenerationExecution, GenerationPublication, GenerationPublicationPhase, GenerationRootRef,
    GenerationSwitch, MountConfig, OccurrenceId, PublicationCallback, PublicationReceipt,
    TemporarySlot, temporary_name,
};
use weft_storage::{
    items::{ItemContentKind, ItemFile, ItemMutation, ItemSpaceKey},
    sea_orm::{ConnectionTrait, DbBackend, Statement},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const G0: &[u8] = b"immutable synthetic generation zero bytes";
const G1: &[u8] = b"immutable synthetic generation one replacement bytes";
fn id() -> String {
    uuid::Uuid::now_v7().to_string()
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
            provider_capacity: Default::default(),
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
                uuid::Uuid::now_v7().simple(),
                uuid::Uuid::now_v7().simple()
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
) -> Result<(GenerationExecution, PublicationReceipt)> {
    record(
        run,
        "publication-admit",
        json!({"generation":next.generation_id,"nodes":next.nodes}),
    )?;
    let request = GenerationSwitch {
        operation_id: id(),
        next: next.clone(),
        expected,
    };
    let value = native.mount.publish_generation(request.clone()).await?;
    record(run, "publication-settled", serde_json::to_value(&value)?)?;
    check(
        value.phase == GenerationPublicationPhase::Settled && !value.recovered,
        "publication lacks real joined execution",
    )?;
    let execution = value.execution.ok_or("publication execution absent")?;
    let receipt = value.receipt.ok_or("publication receipt absent")?;
    let slot = temporary_name(&receipt.operation_id, TemporarySlot::Single)?;
    check(
        value.request == request
            && value.previous.as_ref().map(Entry::stamp) == expected
            && receipt.operation_id == request.operation_id
            && native
                .info
                .as_ref()
                .is_some_and(|i| i.session.mount_id == next.mount_id),
        "settled publication did not match the frozen switch",
    )?;
    let (file_id, native_incarnation, source_name, destination_name) = match &value.previous {
        Some(old) => {
            check(
                old.file_id != receipt.file_id && old.occurrence_id != receipt.occurrence_id,
                "refresh reused the previous public directory",
            )?;
            (old.file_id, old.native_incarnation, old.name.clone(), slot)
        }
        None => (
            receipt.file_id,
            receipt.native_incarnation,
            slot,
            next.name.clone(),
        ),
    };
    // First install moves the slot to public; refresh moves old/public to an
    // absent parking name. That callback installs the new public inode.
    let rename = PublicationCallback::Rename {
        file_id,
        native_incarnation,
        source_parent: next.parent,
        source_name,
        destination_parent: next.parent,
        destination_name,
        over_file_id: None,
        over_native_incarnation: None,
    };
    check(
        value.settled_session.as_ref() == Some(&execution.session_id)
            && value.issued.as_ref().is_some_and(|issued| {
                issued.callback == rename
                    && issued.session_id == execution.session_id
                    && issued.step == execution.step
            }),
        "settled rename did not match the actual step and absent destination",
    )?;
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
    Ok((execution, receipt))
}
async fn installed_boundary(native: &Native) -> Result<Entry> {
    Ok(CatalogStore::open(&native.host.platform())
        .await?
        .applied_lookup(
            &native.info.as_ref().ok_or("not attached")?.session.mount_id,
            OccurrenceId::ROOT,
            "adaptive",
        )
        .await?
        .ok_or("boundary absent")?)
}
async fn check_public_directory(
    native: &Native,
    receipt: &PublicationReceipt,
    expected_layout: &'static str,
    checkpoint: &'static str,
    run: &Path,
) -> Result<()> {
    let applied = installed_boundary(native).await?;
    check(
        applied.kind == EntryKind::Directory
            && applied.occurrence_id == receipt.occurrence_id
            && applied.file_id == receipt.file_id
            && applied.native_incarnation == receipt.native_incarnation,
        "public catalog entry does not match the installation receipt",
    )?;
    let parent = native.path.clone();
    let file_id = receipt.file_id.0;
    let layout = tokio::task::spawn_blocking(move || {
        let directory = syscalls::open_installed_directory(&parent, "adaptive", file_id)?;
        syscalls::layout(&directory)
    })
    .await??;
    check(layout == expected_layout, "wrong public directory layout")?;
    record(
        run,
        "public-directory",
        json!({"checkpoint":checkpoint,"operation_id":receipt.operation_id,"occurrence_id":applied.occurrence_id,"file_id":file_id,"layout":layout}),
    )?;
    // Only this explicit synthetic gate calls the optional observer. Wait at
    // the verified mount before admitting another switch or closing the mount.
    if let Some(helper) = std::env::var_os("WEFT_FSKIT_GATE_FOUNDATION_PROBE") {
        let mount = native.path.clone();
        let probed = tokio::task::spawn_blocking(move || -> Result<()> {
            check(
                Path::new(&helper).is_absolute(),
                "Foundation probe path must be absolute",
            )?;
            check(
                mount.is_absolute(),
                "Foundation probe mount path must be absolute",
            )?;
            let status = std::process::Command::new(helper)
                .arg(mount)
                .arg(layout)
                .arg(file_id.to_string())
                .status()?;
            if !status.success() {
                return Err(std::io::Error::other(format!(
                    "Foundation probe at {checkpoint}: {status}"
                ))
                .into());
            }
            Ok(())
        })
        .await;
        record(
            run,
            "foundation-probe",
            json!({
                "checkpoint":checkpoint,"layout":layout,"file_id":file_id,"ok":matches!(&probed,Ok(Ok(())))
            }),
        )?;
        probed??;
    }
    Ok(())
}
fn target(native: &Native, entry: &Entry) -> wire::ItemRequest {
    wire::ItemRequest {
        session: native.info.as_ref().unwrap().session.clone(),
        item: wire::ItemIdentity {
            occurrence_id: entry.occurrence_id.0,
            file_id: entry.file_id.0,
        },
        native_incarnation: entry.native_incarnation,
    }
}
async fn typed_stale(native: &Native, previous: &Entry, run: &Path) -> Result<()> {
    let lease_id = id();
    let result = native
        .mount
        .begin_directory(wire::BeginDirectoryRequest {
            target: target(native, previous),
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

/// Observe only the owned synthetic mount. An open directory's Darwin st_nlink
/// need not fall after rmdir; the actual remove callback and namespace links
/// establish which object was unlinked. Never replay a callback for evidence.
async fn check_retirement(
    native: &Native,
    old: &Entry,
    held: File,
    timing: &GenerationExecution,
    receipt: &PublicationReceipt,
    checkpoint: &str,
    run: &Path,
) -> Result<()> {
    let session = &native.info.as_ref().ok_or("not attached")?.session;
    let platform = native.host.platform();
    let catalog = CatalogStore::open(&platform).await?;
    let parking_name = temporary_name(&receipt.operation_id, TemporarySlot::Single)?;
    // The terminal operands are written only by the exact retirement callback.
    // Do not reconstruct them from the expected operands or a stage phase.
    let row = platform
        .connection()
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "SELECT s.phase,s.active,json_extract(s.state,'$.terminal') AS terminal,
                json_extract(s.state,'$.installation') AS installation,
                json_extract(s.state,'$.parked_activation') AS parked,
                p.state AS publication,e.bound_entry_id IS NOT NULL AS bound
           FROM weft_mount_stage s JOIN weft_mount_generation_publication p
             ON p.mount_id=s.mount_id AND p.operation_id=s.operation_id
           JOIN weft_mount_entry e ON e.mount_id=s.mount_id
          WHERE s.mount_id=? AND s.operation_id=? AND s.occurrence_id=?
            AND e.occurrence_id=? AND e.file_id=? AND e.native_incarnation=?",
            [
                session.mount_id.as_str().into(),
                receipt.operation_id.as_str().into(),
                i64::try_from(receipt.occurrence_id.0)?.into(),
                i64::try_from(old.occurrence_id.0)?.into(),
                i64::try_from(old.file_id.0)?.into(),
                i64::try_from(old.native_incarnation)?.into(),
            ],
        ))
        .await?
        .ok_or("missing retirement stage or old inode")?;
    let terminal: PublicationCallback =
        serde_json::from_str(&row.try_get::<String>("", "terminal")?)?;
    let parked: Entry = serde_json::from_str(&row.try_get::<String>("", "parked")?)?;
    let bound: bool = row.try_get("", "bound")?;
    let installation: PublicationCallback =
        serde_json::from_str(&row.try_get::<String>("", "installation")?)?;
    let publication: GenerationPublication =
        serde_json::from_str(&row.try_get::<String>("", "publication")?)?;
    let issued = publication
        .issued
        .as_ref()
        .ok_or("missing durable publisher ticket")?;
    // MountSession authorizes the host request; the publisher independently
    // allocated the session that issued the rename and joined the rmdir.
    // settle_generation admits only the next quiescent step in THAT session.
    let publisher_session = publication
        .settled_session
        .as_deref()
        .ok_or("missing settled publisher session")?;
    let remove_step = issued.step.checked_add(1).ok_or("remove step overflow")?;
    let joined = row.try_get::<String>("", "phase")? == "applied"
        && !row.try_get::<bool>("", "active")?
        && publication.phase == GenerationPublicationPhase::Settled
        && !publication.recovered
        && publication.request.operation_id == receipt.operation_id
        && publication.request.next.mount_id == session.mount_id
        && publication.previous.as_ref() == Some(old)
        && publication.receipt.as_ref() == Some(receipt)
        && publication.execution.as_ref() == Some(timing)
        && issued.session_id == publisher_session
        && issued.session_id == timing.session_id
        && issued.step == timing.step
        && issued.callback == installation
        && parked.kind == EntryKind::Directory
        && parked.present
        && parked.occurrence_id == old.occurrence_id
        && parked.file_id == old.file_id
        && parked.native_incarnation == old.native_incarnation
        && parked.parent == old.parent
        && parked.name == parking_name
        && terminal
            == (PublicationCallback::Remove {
                file_id: old.file_id,
                native_incarnation: old.native_incarnation,
                parent: old.parent,
                name: parking_name.clone(),
            });
    let retired = catalog
        .attributes_native(&session.mount_id, old.occurrence_id, old.native_incarnation)
        .await?;
    let host = native.mount.get(target(native, old)).await?;
    let parking = native.path.join(&parking_name);
    let public = native.path.join(&old.name);
    let (old_public_ino, old_public_nlink, new_public_ino, parking_absent) =
        tokio::task::spawn_blocking(move || -> Result<_> {
            let old = held.metadata()?;
            let fresh = syscalls::open_directory(&public)?;
            // lstat: a dangling symlink at the parking name is not absence.
            let absent = match parking.symlink_metadata() {
                Ok(_) => false,
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => true,
                Err(e) => return Err(e.into()),
            };
            Ok((old.ino(), old.nlink(), fresh.metadata()?.ino(), absent))
        })
        .await??;
    record(
        run,
        "refresh-parking",
        json!({
            "checkpoint":checkpoint,"operation_id":receipt.operation_id,
            "old_public_ino":old_public_ino,"old_public_nlink":old_public_nlink,
            "new_public_ino":new_public_ino,"parking_name":parking_name,"parking_absent":parking_absent,
            "old_occurrence_id":old.occurrence_id,"old_native_incarnation":old.native_incarnation,
            "remove_session_id":publisher_session,"rename_step":issued.step,"remove_step":remove_step,
            "remove_callback":terminal,"rmdir_joined":joined,"catalog_present":retired.entry.present,
            "catalog_bound":bound,"catalog_link_count":retired.attributes.link_count,
            "host_present":host.entry.present,"host_link_count":host.attributes.link_count
        }),
    )?;
    check(
        joined,
        "publisher did not finish the exact parking remove callback",
    )?;
    check(
        retired.entry.occurrence_id == old.occurrence_id
            && retired.entry.file_id == old.file_id
            && retired.entry.native_incarnation == old.native_incarnation
            && retired.entry.kind == EntryKind::Directory
            && retired.entry.parent == old.parent
            && retired.entry.name == parking_name
            && !retired.entry.present
            && !bound
            && retired.attributes.link_count == 0
            && host.entry.occurrence_id == old.occurrence_id.0
            && host.entry.file_id == old.file_id.0
            && host.native_incarnation == old.native_incarnation
            && host.entry.kind == wire::EntryKind::Directory
            && host.entry.parent == old.parent.0
            && host.entry.name == parking_name
            && !host.entry.present
            && host.attributes.link_count == 0,
        "old parking directory is still linked or catalog and host disagree on the retired inode",
    )?;
    check(
        old_public_ino == old.file_id.0
            && new_public_ino == receipt.file_id.0
            && new_public_ino != old_public_ino
            && parking_absent,
        "settled parking name still exists or the public path does not match the new receipt",
    )
}

async fn transition(
    native: &Native,
    old: &GenerationRootRef,
    next: &GenerationRootRef,
    old_count: usize,
    checkpoint: &'static str,
    run: &Path,
) -> Result<PublicationReceipt> {
    let live = native.path.join("adaptive");
    let previous = installed_boundary(native).await?;
    let old_file_id = previous.file_id.0;
    let (old_layout, next_layout) = if old_count == 800 {
        ("flat800", "grouped801")
    } else {
        ("grouped801", "flat800")
    };
    let held_path = live.clone();
    let (old_public, held, first) = tokio::task::spawn_blocking(move || -> Result<_> {
        let root = syscalls::open_directory(&held_path)?;
        check(
            root.metadata()?.ino() == old_file_id,
            "old cursor opened the wrong public directory",
        )?;
        let held = if old_count == 800 {
            root.try_clone()?
        } else {
            syscalls::open_directory_at(&root, Path::new("provider"))?
        };
        let first = syscalls::chunk(&held)?
            .ok_or("old directory unexpectedly empty")?
            .names;
        check(
            !first.is_empty() && first.len() < old_count,
            "small buffer did not produce a partial page",
        )?;
        Ok((root, held, first))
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
            let result = syscalls::open_directory(&observed_path)
                .and_then(|root| Ok((root.metadata()?.ino(), syscalls::layout(&root)?)));
            let end = now();
            let value = match result {
                Ok((file_id, layout)) => {
                    json!({"started_ns":start,"ended_ns":end,"file_id":file_id,"layout":layout})
                }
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
        publish(native, next, Some(previous.stamp()), run).await
    }
    .await;
    stop.store(true, Ordering::Release);
    let observed = observing.await?;
    record(
        run,
        "concurrent-traversals",
        json!({"ok":observed.is_ok(),"observations":observed.as_ref().ok()}),
    )?;
    let (timing, receipt) = switching?;
    let observations = observed?;
    check(
        observations.iter().any(|v| {
            v["started_ns"].as_u64().unwrap() <= timing.syscall_returned_ns
                && v["ended_ns"].as_u64().unwrap() >= timing.syscall_started_ns
        }),
        "no traversal overlapped the actual rename",
    )?;
    check(
        observations.iter().all(|v| match v["layout"].as_str() {
            Some(layout) => {
                let file_id = v["file_id"].as_u64();
                (layout == old_layout && file_id == Some(old_file_id))
                    || (layout == next_layout && file_id == Some(receipt.file_id.0))
            }
            None => v["stale_errno"].is_i64(),
        }),
        "concurrent traversal mixed public directory identity and generation",
    )?;
    // This synthetic request names the immutable backing occurrence, which
    // the OS never opened. The actual old public FD below has an OS retain.
    typed_stale(native, &old.root, run).await?;
    let continued = tokio::task::spawn_blocking(move || {
        syscalls::finish_held(&held, first, &syscalls::expected(old_count))
    })
    .await?;
    record(
        run,
        "old-os-cursor",
        json!({"checkpoint":checkpoint,"operation_id":receipt.operation_id,"complete_original_membership":continued.is_ok(),"count":old_count}),
    )?;
    continued?;
    check_public_directory(native, &receipt, next_layout, checkpoint, run).await?;
    check_retirement(
        native, &previous, old_public, &timing, &receipt, checkpoint, run,
    )
    .await?;
    tokio::task::spawn_blocking(move || -> Result<()> {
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
    .await??;
    Ok(receipt)
}

fn record_child_page(
    cursor: &mut syscalls::ProviderCursor,
    checkpoint: &str,
    run: &Path,
) -> Result<()> {
    let (public_ino, child_ino, parent_ino) = cursor.inodes()?;
    let page_members = cursor.partial_page()?;
    record(
        run,
        "held-child-page",
        json!({
            "checkpoint":checkpoint,"public_ino":public_ino,"child_ino":child_ino,
            "parent_ino":parent_ino,"page_members":page_members
        }),
    )
}

async fn exercise(
    native: &Native,
    g0: &GenerationRootRef,
    g1: &GenerationRootRef,
    run: &Path,
) -> Result<PublicationReceipt> {
    let (_, initial) = publish(native, g0, None, run).await?;
    check_public_directory(native, &initial, "flat800", "initial-flat", run).await?;
    let live = native.path.join("adaptive");
    let mut old_file = tokio::task::spawn_blocking(move || -> Result<File> {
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
    let first_grouped = transition(native, g0, g1, 800, "first-grouped", run).await?;
    old_file = check_old_file(old_file, held_identity).await?;
    let mut first_a = tokio::task::block_in_place(|| -> Result<_> {
        let mut cursor = syscalls::ProviderCursor::open(&native.path, first_grouped.file_id.0)?;
        record_child_page(&mut cursor, "first-grouped", run)?;
        Ok(cursor)
    })?;

    transition(native, g1, g0, 801, "second-flat", run).await?;
    old_file = check_old_file(old_file, held_identity).await?;
    tokio::task::block_in_place(|| record_child_page(&mut first_a, "second-flat", run))?;

    // Publish the very same frozen grouped root while its first native
    // activation still has an open public FD and a partially consumed child FD.
    let final_receipt = transition(native, g0, g1, 800, "second-grouped", run).await?;
    tokio::task::block_in_place(|| -> Result<()> {
        record_child_page(&mut first_a, "second-grouped", run)?;
        let mut second_a = syscalls::ProviderCursor::open(&native.path, final_receipt.file_id.0)?;
        let (old_public_ino, old_child_ino, old_parent_ino) = first_a.inodes()?;
        let (new_public_ino, new_child_ino, new_parent_ino) = second_a.inodes()?;
        check(
            old_public_ino != new_public_ino && old_child_ino != new_child_ino,
            "reactivating the same frozen A reused a held public or direct child inode",
        )?;
        let from_path = syscalls::open_installed_directory(
            &native.path.join("adaptive"),
            "provider",
            new_child_ino,
        )?;
        second_a.partial_page()?;
        let old_members = first_a.finish(&syscalls::expected(801))?;
        let new_members = second_a.finish(&old_members)?;
        check(
            syscalls::listing_fd(&from_path)? == new_members,
            "raw listing by the fresh provider path disagrees with the held cursors",
        )?;
        record(
            run,
            "reactivated-child",
            json!({
                "old_public_ino":old_public_ino,"new_public_ino":new_public_ino,
                "old_child_ino":old_child_ino,"new_child_ino":new_child_ino,
                "old_parent_ino":old_parent_ino,"new_parent_ino":new_parent_ino,
                "old_members":old_members.len(),"new_members":new_members.len()
            }),
        )
    })?;
    old_file = check_old_file(old_file, held_identity).await?;
    drop(old_file);
    record(run, "old-file-close", json!({"bytes_preserved":true}))?;
    Ok(final_receipt)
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
    let prepared: Result<_> = async {
        let boundary = id();
        let mut roots = Vec::new();
        for (count, bytes) in [(800, G0), (801, G1)] {
            let source = run.join(format!("synthetic-{count}.bin"));
            std::fs::write(&source, bytes)?;
            let manifest = host.files().import_file(&source).await?;
            let file = ItemFile {
                hash: manifest.hash,
                size: manifest.size,
                media_type: "application/octet-stream".into(),
            };
            let mut nodes = Vec::new();
            let parent = if count == 801 {
                nodes.push(FrozenNode {
                    parent: 0,
                    id: id(),
                    name: "provider".into(),
                    kind: FrozenNodeKind::Directory,
                });
                1
            } else {
                0
            };
            for i in 0..count {
                nodes.push(FrozenNode {
                    parent,
                    id: id(),
                    name: format!("unit-{i:04}.bin"),
                    kind: FrozenNodeKind::File(file.clone()),
                });
            }
            let frozen = FrozenGeneration {
                mount_id: options.catalog.mount_id.clone(),
                boundary_id: boundary.clone(),
                generation_id: id(),
                parent: OccurrenceId::ROOT,
                name: "adaptive".into(),
                nodes,
            };
            roots.push(native.mount.prepare_generation(frozen).await?);
        }
        native.attach().await?;
        record(run, "mounted", json!({
            "filesystem_type":native.filesystem_type.as_str(),"path":path,
            "mount_id":options.catalog.mount_id,"session":native.info.as_ref().unwrap().session.session_id
        }))?;
        let final_receipt = exercise(&native, &roots[0], &roots[1], run).await?;
        Ok((roots, final_receipt))
    }.await;
    let cleanup = native.close(run).await;
    record(
        run,
        "first-session-result",
        json!({"business_ok":prepared.is_ok(),"business_error":prepared.as_ref().err().map(|e|e.to_string()),"cleanup_ok":cleanup.is_ok(),"cleanup_error":cleanup.as_ref().err().map(|e|e.to_string())}),
    )?;
    let (roots, final_receipt) = prepared?;
    cleanup?;
    let reopened_host = FileHost::open(config(&library)).await?;
    let verified = async {
        let catalog = CatalogStore::open(&reopened_host.platform()).await?;
        for root in &roots {
            check(
                catalog
                    .generation_root(&options.catalog.mount_id, &root.generation_id)
                    .await?
                    == *root,
                "frozen identity changed on reopen",
            )?;
        }
        Ok(())
    }
    .await;
    startup(&reopened_host, verified).await?;
    let mut reopened = Native::new(reopened_host, options, path.clone(), false).await?;
    let business = async {
        reopened.attach().await?;
        check_public_directory(
            &reopened,
            &final_receipt,
            "grouped801",
            "reopen-grouped",
            run,
        )
        .await?;
        tokio::task::spawn_blocking(move || -> Result<()> {
            check(
                std::fs::read(path.join("adaptive/provider/unit-0000.bin"))? == G1,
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
