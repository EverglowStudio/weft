use super::*;

/// Holds accounting for one actual decode/surface lifetime. At most two exist,
/// including stale work: the displayed frame and one in-flight candidate.
pub struct ImageWork {
    shared: Arc<Shared>,
    id: u64,
    request: ImageDecodeRequest,
    cancel: CancellationToken,
    lease: ResourceLease,
    decoded: bool,
    submitted: bool,
    duration_us: u64,
}

impl ImageWork {
    pub(super) fn new(
        shared: Arc<Shared>,
        id: u64,
        request: ImageDecodeRequest,
        cancel: CancellationToken,
        lease: ResourceLease,
    ) -> Self {
        Self {
            shared,
            id,
            request,
            cancel,
            lease,
            decoded: false,
            submitted: false,
            duration_us: 100_000,
        }
    }
    pub fn request(&self) -> ImageDecodeRequest {
        self.request.clone()
    }
    pub fn reserved_bytes(&self) -> u64 {
        self.lease.reserved_bytes()
    }
    pub fn cancellation(&self) -> CancellationToken {
        self.cancel.clone()
    }

    pub fn ensure_current(&self) -> MediaResult<()> {
        self.lease.ensure_current()?;
        let core = self.shared.lock();
        core.ensure_open()?;
        self.current(&core)
    }

    fn current(&self, core: &Core) -> MediaResult<()> {
        if self.request.generation != core.state.generation {
            return Err(MediaError::Stale);
        }
        if self.cancel.is_cancelled() {
            return Err(MediaError::Cancelled);
        }
        // A late fit must not overwrite an already submitted detail.
        if self.request.pass == ImagePass::Fit && core.detail_submitted {
            return Err(MediaError::Stale);
        }
        Ok(())
    }

    /// Report only after the real decoder returned. Actual output is the sRGB
    /// surface after orientation/crop. Duration comes from that decoded frame.
    pub fn decoded(
        &mut self,
        width: u32,
        height: u32,
        duration_us: Option<u64>,
        retained_bytes: u64,
    ) -> MediaResult<()> {
        // Finishing even a stale operation frees its slot, not its resident bytes.
        self.lease.finish()?;
        self.ensure_current()?;
        if self.decoded
            || width != self.request.output_width
            || height != self.request.output_height
            || retained_bytes == 0
            || retained_bytes > self.lease.reserved_bytes()
        {
            return Err(MediaError::InvalidInput);
        }
        self.duration_us = match duration_us {
            Some(value) if (11_000..=60_000_000).contains(&value) => value,
            _ => 100_000,
        };
        self.decoded = true;
        Ok(())
    }

    /// Call immediately after a real synchronous draw/layer submission on the
    /// same host executor that applies view changes. This is NOT a paint signal.
    pub fn submitted(&mut self, now_us: u64) -> MediaResult<ImageReceipt> {
        self.lease.ensure_current()?;
        let mut core = self.shared.lock();
        core.ensure_open()?;
        self.current(&core)?;
        if !self.decoded || self.submitted {
            return Err(MediaError::InvalidInput);
        }
        let receipt = ImageReceipt {
            generation: self.request.generation,
            frame_index: self.request.frame_index,
            pass: self.request.pass,
            width: self.request.output_width,
            height: self.request.output_height,
        };
        match self.request.pass {
            ImagePass::Fit => {
                core.fit_submitted = true;
                core.frame_duration_us = self.duration_us;
                core.deadline_us = Some(now_us.saturating_add(self.duration_us));
            }
            ImagePass::Detail => core.detail_submitted = true,
        }
        core.state.submitted = Some(receipt.clone());
        core.state.phase = ImagePhase::Submitted;
        self.submitted = true;
        self.shared.publish(&mut core);
        Ok(receipt)
    }

    /// Preserve the operation's captured generation, also during close/drain.
    /// Dispose the failed candidate before dropping this work object.
    pub fn failed(&mut self, error: MediaError) {
        {
            let mut core = self.shared.lock();
            core.fail(self.request.generation, error);
            self.shared.publish(&mut core);
        }
        let _ = self.lease.finish();
    }
}

impl Drop for ImageWork {
    fn drop(&mut self) {
        self.cancel.cancel();
        let mut core = self.shared.lock();
        core.work.remove(&self.id);
        self.shared.publish(&mut core);
        // The caller must already have destroyed its actual platform pixels.
        // lease drops after this method, keeping `weft-media` close blocked until then.
    }
}
