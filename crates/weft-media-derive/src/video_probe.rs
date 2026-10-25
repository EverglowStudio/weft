use crate::{
    ARTIFACT, CasSource, Error, MAX_REQUEST_BYTES, MAX_SOURCE_BYTES, PLUGIN_ID, Result,
    ToolIdentity, VideoSourceInfo, WorkerConfig,
    run::{RUNNING, checked_file_use, combine, finish_worker},
};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};
use weft_core::files::FileUse;
use weft_plugin_host::{Attempt, Endpoint, Executable, Host, PluginHandle, Registration};
use weft_plugin_sdk::{CancellationToken, ErrorCode, ResolveRequest, Target};

pub(crate) const CONTEXT: &[u8] = b"weft.media-derive.video-probe.v1";

/// An accepted probe owns its worker until call, tools and process cleanup join.
/// Dropping any/all observers detaches that work without cancelling it.
#[derive(Clone)]
pub struct VideoProbeRun {
    cancel: CancellationToken,
    done: Shared<BoxFuture<'static, Result<VideoSourceInfo>>>,
}

impl VideoProbeRun {
    pub async fn wait(&self) -> Result<VideoSourceInfo> {
        self.done.clone().await
    }

    /// Cancel and join registration/resolve, then provider cleanup and process reap.
    /// Dropping this wait observer retains cancellation and owned completion.
    pub async fn cancel_and_wait(&self) -> Result<VideoSourceInfo> {
        self.cancel.cancel();
        self.wait().await
    }
}

/// Inspect immutable CAS video streams in the independent `weft-plugin-host` media worker.
/// Shares start/start_image's single permit; does not submit `weft-ingest` or write CAS.
/// Source version must equal its content hash, and tools must be Ffmpeg identities.
/// file_use must come from config.cas_root via the existing ManagedFiles queue.
pub fn start_video_probe(
    source: CasSource,
    tools: ToolIdentity,
    config: WorkerConfig,
    executable: PathBuf,
    file_use: FileUse,
) -> Result<VideoProbeRun> {
    let request = ProbeRequest { source, tools };
    request.canonical()?;
    if !executable.is_absolute() {
        return Err(Error::Invalid("video probe executable must be absolute"));
    }
    let encoded =
        serde_json::to_string(&config).map_err(|_| Error::Invalid("worker configuration"))?;
    if encoded.len() > 16 * 1024 {
        return Err(Error::Capacity);
    }
    let permit = RUNNING.try_acquire().map_err(|_| Error::Capacity)?;
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    let task = tokio::spawn(async move {
        // Acquired from config.cas_root before admission; observer drop cannot
        // release it before registration/resolve/cleanup and actual worker reap.
        let _permit = permit;
        let (_file_use, inherited_fd) = checked_file_use(file_use, config.cas_root.clone()).await?;
        let host = Host::new();
        let mut program = Executable::new(executable);
        program.inherited_fd = Some(inherited_fd);
        program
            .env
            .insert("WEFT_MEDIA_DERIVE_CONFIG".into(), encoded.into());
        let mut registered = false;
        let result = async {
            if stop.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let registering = host.register(Registration {
                plugin_id: PLUGIN_ID.into(),
                artifact: ARTIFACT.into(),
                endpoint: Endpoint::Executable(program),
                startup_timeout: Duration::from_secs(60),
                shutdown_timeout: Duration::from_secs(10),
            });
            tokio::pin!(registering);
            let plugin = tokio::select! { biased;
                _ = stop.cancelled() => {
                    // Retain the same registration future and its Host-owned child.
                    // Dropping it would turn ordinary cancellation into failed cleanup.
                    let registration = registering.await.map(|_| { registered = true; })
                        .map_err(Error::from);
                    return combine(Err(Error::Cancelled), registration);
                },
                plugin = &mut registering => plugin?,
            };
            registered = true;
            inspect(&plugin, &request, &stop).await
        }
        .await;
        combine(result, finish_worker(&host, registered).await)
    });
    Ok(VideoProbeRun {
        cancel,
        done: async move { task.await.map_err(|_| Error::Worker)? }
            .boxed()
            .shared(),
    })
}

async fn inspect(
    plugin: &PluginHandle,
    request: &ProbeRequest,
    stop: &CancellationToken,
) -> Result<VideoSourceInfo> {
    if stop.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let attempt = Attempt::new("video-probe", 1)?;
    let resolving = plugin.resolve(
        &attempt,
        ResolveRequest {
            target: request.canonical()?,
            context: CONTEXT.to_vec(),
            ..Default::default()
        },
        Duration::from_secs(180),
    );
    tokio::pin!(resolving);
    let response = tokio::select! { biased;
        _ = stop.cancelled() => {
            attempt.cancel();
            // Keep the call's Cancel/finish acknowledgment, including cleanup errors.
            // Worker shutdown additionally joins Work's actual process and file work.
            return match resolving.await {
                Ok(_) | Err(weft_plugin_host::Error::Cancelled) => Err(Error::Cancelled),
                Err(error) => Err(Error::combine(Error::Cancelled, probe_error(error))),
            };
        },
        response = &mut resolving => response.map_err(probe_error)?,
    };
    if stop.is_cancelled() {
        return Err(Error::Cancelled);
    }
    request.facts(
        response
            .target
            .into_option()
            .ok_or(Error::Media("video facts target missing"))?,
    )
}

// The private worker's bounded wire errors are part of this public probe result.
// Preserve additional SDK finish failures rather than replacing the first cause.
fn probe_error(error: weft_plugin_host::Error) -> Error {
    use weft_plugin_host::Error as HostError;
    match error {
        HostError::Cancelled => Error::Cancelled,
        HostError::Timeout => Error::Timeout,
        HostError::Capacity => Error::Capacity,
        HostError::CallCleanup { cause, cleanup } => {
            Error::combine(probe_error((*cause).clone()), (*cleanup).clone().into())
        }
        HostError::Rpc(ref rpc) => match rpc.code {
            ErrorCode::ResourceExhausted => Error::Capacity,
            ErrorCode::FailedPrecondition => Error::Changed,
            _ => error.into(),
        },
        _ => error.into(),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProbeRequest {
    pub source: CasSource,
    pub tools: ToolIdentity,
}

impl ProbeRequest {
    pub fn canonical(&self) -> Result<String> {
        crate::types::hash(&self.source.hash)?;
        if self.source.size == 0 || self.source.size > MAX_SOURCE_BYTES {
            return Err(Error::Invalid("video probe source size"));
        }
        if self.source.version != self.source.hash {
            return Err(Error::Invalid("inspection requires content version"));
        }
        let ToolIdentity::Ffmpeg { ffmpeg, ffprobe } = &self.tools else {
            return Err(Error::Invalid("video probe requires Ffmpeg tools"));
        };
        for tool in [ffmpeg, ffprobe] {
            crate::types::hash(&tool.executable_blake3)?;
            crate::types::hash(&tool.version_output_blake3)?;
            if tool.version.is_empty() || tool.version.len() > 256 || tool.version.contains('\0') {
                return Err(Error::Invalid("tool version"));
            }
        }
        let encoded =
            serde_json::to_string(self).map_err(|_| Error::Invalid("video probe encoding"))?;
        if encoded.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        Ok(encoded)
    }

    pub fn parse(text: &str) -> Result<Self> {
        if text.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        let request: Self =
            serde_json::from_str(text).map_err(|_| Error::Invalid("video probe JSON"))?;
        if request.canonical()? != text {
            return Err(Error::Invalid("video probe must use canonical encoding"));
        }
        Ok(request)
    }

    pub fn target(&self, info: &VideoSourceInfo) -> Result<Target> {
        let metadata =
            serde_json::to_vec(info).map_err(|_| Error::Invalid("video facts encoding"))?;
        // This is the existing image-info fact transport ceiling, not a new budget.
        // Full stream facts either fit or fail; no filtering or truncation occurs.
        if metadata.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        Ok(Target {
            id: self.canonical()?,
            display_name: "video-probe".into(),
            version: self.source.hash.clone(),
            size: Some(self.source.size),
            metadata,
            ..Default::default()
        })
    }

    pub fn facts(&self, target: Target) -> Result<VideoSourceInfo> {
        if target.id != self.canonical()?
            || target.version != self.source.hash
            || target.size != Some(self.source.size)
            || target.directory
        {
            return Err(Error::Changed);
        }
        if target.metadata.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        let info: VideoSourceInfo = serde_json::from_slice(&target.metadata)
            .map_err(|_| Error::Media("video facts JSON"))?;
        if info.source != self.source || info.tools != self.tools {
            return Err(Error::Changed);
        }
        crate::video::validate_streams(&info.streams)?;
        Ok(info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ToolFingerprint, VideoStreamInfo, VideoStreamKind};

    fn request() -> ProbeRequest {
        let tool = ToolFingerprint {
            version: "test-tool".into(),
            executable_blake3: "b".repeat(64),
            version_output_blake3: "c".repeat(64),
        };
        ProbeRequest {
            source: CasSource {
                hash: "a".repeat(64),
                size: 128,
                version: "a".repeat(64),
            },
            tools: ToolIdentity::Ffmpeg {
                ffmpeg: tool.clone(),
                ffprobe: tool,
            },
        }
    }

    fn facts(request: &ProbeRequest) -> VideoSourceInfo {
        VideoSourceInfo {
            source: request.source.clone(),
            tools: request.tools.clone(),
            streams: vec![VideoStreamInfo {
                index: 7,
                kind: VideoStreamKind::Audio,
                codec: "aac".into(),
                time_base: "1/48000".into(),
                width: None,
                height: None,
                sample_rate: Some(48000),
                channels: Some(2),
            }],
        }
    }

    #[test]
    fn request_is_canonical_content_versioned_and_video_only() {
        let mut request = request();
        let canonical = request.canonical().unwrap();
        assert_eq!(
            ProbeRequest::parse(&canonical)
                .unwrap()
                .canonical()
                .unwrap(),
            canonical
        );
        assert!(ProbeRequest::parse(&format!(" {canonical}")).is_err());
        let mut unknown: serde_json::Value = serde_json::from_str(&canonical).unwrap();
        unknown["streams"] = serde_json::json!([0, 1]);
        assert!(ProbeRequest::parse(&unknown.to_string()).is_err());
        assert!(matches!(
            ProbeRequest::parse(&"x".repeat(MAX_REQUEST_BYTES + 1)),
            Err(Error::Capacity)
        ));
        request.source.version = "caller-label".into();
        assert!(matches!(
            request.canonical(),
            Err(Error::Invalid("inspection requires content version"))
        ));
        request.source.version = request.source.hash.clone();
        let ToolIdentity::Ffmpeg { ffmpeg, ffprobe } = request.tools else {
            unreachable!()
        };
        request.tools = ToolIdentity::Vips {
            vips: ffmpeg,
            vipsheader: ffprobe,
        };
        assert!(matches!(
            request.canonical(),
            Err(Error::Invalid("video probe requires Ffmpeg tools"))
        ));
    }

    #[test]
    fn facts_pin_source_tools_and_target_without_truncating_the_complete_list() {
        let request = request();
        let info = facts(&request);
        let target = request.target(&info).unwrap();
        assert_eq!(request.facts(target.clone()).unwrap(), info);
        for field in 0..4 {
            let mut changed = target.clone();
            match field {
                0 => changed.id.push(' '),
                1 => changed.version = "d".repeat(64),
                2 => changed.size = Some(request.source.size + 1),
                _ => changed.directory = true,
            }
            assert!(matches!(request.facts(changed), Err(Error::Changed)));
        }
        let mut changed = info.clone();
        changed.source.hash = "d".repeat(64);
        assert!(matches!(
            request.facts(request.target(&changed).unwrap()),
            Err(Error::Changed)
        ));
        let mut changed = info.clone();
        let ToolIdentity::Ffmpeg { ffprobe, .. } = &mut changed.tools else {
            unreachable!()
        };
        ffprobe.version_output_blake3 = "d".repeat(64);
        assert!(matches!(
            request.facts(request.target(&changed).unwrap()),
            Err(Error::Changed)
        ));
        let mut complete = info;
        complete.streams = (0..128)
            .map(|index| VideoStreamInfo {
                index,
                ..complete.streams[0].clone()
            })
            .collect();
        assert!(serde_json::to_vec(&complete).unwrap().len() > MAX_REQUEST_BYTES);
        assert!(matches!(request.target(&complete), Err(Error::Capacity)));
        assert_eq!(complete.streams.len(), 128);
        let mut overlong = target;
        overlong.metadata = serde_json::to_vec(&complete).unwrap();
        assert!(matches!(request.facts(overlong), Err(Error::Capacity)));
    }

    #[test]
    fn worker_capacity_and_changed_errors_keep_their_first_cause_and_cleanup() {
        use weft_plugin_host::Error as HostError;
        use weft_plugin_sdk::ConnectError;
        assert!(matches!(
            probe_error(HostError::from(ConnectError::resource_exhausted("bounded"))),
            Error::Capacity
        ));
        let cleanup = std::sync::Arc::new(HostError::Closed);
        let error = probe_error(HostError::CallCleanup {
            cause: std::sync::Arc::new(HostError::from(ConnectError::failed_precondition(
                "changed",
            ))),
            cleanup,
        });
        let Error::Cleanup { primary, cleanup } = error else {
            panic!("lost SDK cleanup")
        };
        assert!(matches!(primary.as_ref(), Error::Changed));
        assert!(
            matches!(cleanup.as_ref(), Error::Host(error) if matches!(error.as_ref(), HostError::Closed))
        );
    }
}
