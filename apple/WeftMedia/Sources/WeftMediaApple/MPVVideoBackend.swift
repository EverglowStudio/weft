import Foundation
import QuartzCore
@preconcurrency import WeftMediaMPV

/// The ObjC snapshot has readonly, copied fields and is never mutated after
/// delivery. This wrapper does not assert Sendable for any native mutable owner.
struct MPVSnapshot: @unchecked Sendable {
    let value: WFTMPVSnapshot
}

/// One latest observation and one scheduled delivery, even if MainActor is busy.
final class MPVObservationMailbox: @unchecked Sendable {
    private let lock = NSLock()
    private var latest: MPVSnapshot?
    private var scheduled = false
    private var accepting = true
    private var waiters: [CheckedContinuation<Void, Never>] = []
    var wake: (@Sendable () -> Void)?

    func submit(_ value: WFTMPVSnapshot) {
        lock.lock()
        guard accepting else { lock.unlock(); return }
        latest = MPVSnapshot(value: value)
        let needsWake = !scheduled
        scheduled = true
        lock.unlock()
        if needsWake { wake?() }
    }

    func take() -> MPVSnapshot? {
        lock.lock()
        let result = latest
        latest = nil
        var completed: [CheckedContinuation<Void, Never>] = []
        if result == nil {
            scheduled = false
            completed = waiters
            waiters.removeAll()
        }
        lock.unlock()
        for waiter in completed { waiter.resume() }
        return result
    }

    func close() {
        lock.lock()
        accepting = false
        latest = nil
        lock.unlock()
    }

    func join() async {
        await withCheckedContinuation { continuation in
            lock.lock()
            if scheduled { waiters.append(continuation); lock.unlock() }
            else { lock.unlock(); continuation.resume() }
        }
    }
}

/// ObjC invokes these blocks on native queues. Construct them outside actor
/// isolation even when registration happens in the MainActor owner. Only the
/// locked mailbox or a Sendable continuation is captured; no bridge work runs
/// here. Package contracts exercise these same entry points from real queues.
enum MPVNativeCallbacks {
    typealias CloseValue = (drained: Bool, terminated: Bool, failure: Int32, failureGeneration: UInt64,
                           streamFailure: Bool, errors: [Int32])

    nonisolated static func observation(to mailbox: MPVObservationMailbox) -> @Sendable (WFTMPVSnapshot) -> Void {
        { @Sendable snapshot in mailbox.submit(snapshot) }
    }

    nonisolated static func status(resuming continuation: CheckedContinuation<Int32, Never>) -> @Sendable (Int32) -> Void {
        { @Sendable status in continuation.resume(returning: status) }
    }

    nonisolated static func audioState(
        resuming continuation: CheckedContinuation<(muted: Bool, volume: Double), Never>
    ) -> @Sendable (Bool, Double) -> Void {
        { @Sendable muted, volume in continuation.resume(returning: (muted: muted, volume: volume)) }
    }

    nonisolated static func close(resuming continuation: CheckedContinuation<CloseValue, Never>) -> @Sendable (WFTMPVCloseReport) -> Void {
        { @Sendable report in
            // Copy the immutable native report to values before resuming the
            // actor-isolated waiter. The ObjC report never crosses an await.
            continuation.resume(returning: (report.drained, report.terminated, report.failure, report.failureGeneration,
                                            report.streamFailure, report.errors.map(\.int32Value)))
        }
    }
}

/// Consume the actual native receipt after accepted read/classification tasks
/// have joined. A recorded generation means this native cause was already sent
/// as Failed or retained with its failed delivery; it is not a read-failure tag.
func appendMPVNativeCloseErrors(_ report: MPVNativeCallbacks.CloseValue,
                                recordedFailureGeneration: UInt64?, to errors: inout VideoCloseAccumulator) {
    if report.failure < 0, recordedFailureGeneration != report.failureGeneration {
        errors.append(.backend)
    }
    // Distinct cleanup occurrences remain distinct even when their projection
    // has the same enum value as the native cause or another cleanup failure.
    for _ in report.errors { errors.append(.backend) }
}

/// One native owner for one pinned Rust media session. Rust remains the
/// sole source of intent, generation, errors and media state. mpv owns A/V timing.
@MainActor
public final class MPVVideoBackend {
    public let layer: CAMetalLayer
    private let bridge: any VideoBridge
    private let reader: MPVReadCoordinator
    private let registry: MPVStreamRegistry
    private let native: WFTMPVNative
    private let observations: MPVObservationMailbox
    private var latest: VideoRequest?
    private var token: String?
    private var worker: Task<Void, Never>?
    private var needsApply = false
    private var started = false
    private var startAttempted = false
    private var closing = false
    private var terminalFailureReported = false
    private var opened = false
    private var openedDurationMicroseconds: UInt64?
    private var resourcesReported = false
    private var seekedGeneration: UInt64?
    private var observedFrames: UInt64 = 0
    private var recordedNativeFailureGeneration: UInt64?
    private var appliedGeneration: UInt64?
    private var pendingCleanup = VideoCloseAccumulator()
    private var closeResult: VideoBackendCloseResult?
    private var closeWaiters: [CheckedContinuation<VideoBackendCloseResult, Never>] = []
    private var lifetimeOwner: MPVVideoBackend?

    public convenience init(bridge: any VideoBridge) {
        self.init(bridge: bridge, layer: CAMetalLayer())
    }

    init(bridge: any VideoBridge, layer: CAMetalLayer) {
        self.bridge = bridge
        layer.isOpaque = true
        layer.maximumDrawableCount = 3
        self.layer = layer
        let reader = MPVReadCoordinator(bridge: bridge)
        self.reader = reader
        let registry = MPVStreamRegistry(size: bridge.size, onRead: { slot, registry in
            Task { @MainActor in await reader.serve(slot, registry: registry) }
        }, onCancel: { ids, registry in
            Task { @MainActor in
                reader.cancel(ids)
                registry.cancellationDelivered()
            }
        }, onCopyFailure: { error, slot, registry in
            Task { @MainActor in await reader.copyFailed(error, slot: slot, registry: registry) }
        })
        self.registry = registry
        let observations = MPVObservationMailbox()
        self.observations = observations
        native = WFTMPVNative(layer: layer, provider: registry,
                             observation: MPVNativeCallbacks.observation(to: observations))
        observations.wake = { [weak self] in
            Task { @MainActor [weak self] in self?.receiveObservations() }
        }
        reader.stopInvalidatedGeneration = { [weak self] generation in
            guard let self else { return }
            await self.stopNative(generation: generation)
        }
        reader.localFailure = { [weak self] failure, generation in
            guard let self, let request = self.latest else { return }
            if self.closing { self.pendingCleanup.append(failure); return }
            guard request.generation == generation else { return }
            self.reportFailure(failure, for: request)
        }
    }

    /// Consumes only the original Rust request stream, including its Close.
    public func apply(_ request: VideoRequest) {
        guard closeResult == nil, !closing || request.intent == .closed else { return }
        guard !terminalFailureReported || request.intent == .closed else { return }
        if let latest, request.sequence < latest.sequence { return }
        if latest == request { return }
        lifetimeOwner = self
        if request.intent == .closed {
            closing = true
        }
        latest = request
        needsApply = true
        guard worker == nil else { return }
        worker = Task { [self] in
            await run()
            worker = nil
        }
    }

    /// Observes the retained close operation. Calling this before an authoritative
    /// Close waits; a missing worker never turns into a fabricated success.
    public func waitUntilClosed() async -> VideoBackendCloseResult {
        if let closeResult { return closeResult }
        return await withCheckedContinuation { closeWaiters.append($0) }
    }

    /// Apply mute and normalized volume (`0.0...1.0`) directly to the native libmpv core
    /// and await acknowledgement before returning (used to serialize mute-old before unmute-new).
    @discardableResult
    public func setAudio(muted: Bool, volume: Double) async -> Bool {
        guard closeResult == nil, !closing else { return false }
        let clamped = volume.isFinite ? min(1.0, max(0.0, volume)) : 1.0
        let status: Int32 = await withCheckedContinuation { continuation in
            native.setAudio(
                muted: muted,
                volume: clamped * 100.0,
                completion: MPVNativeCallbacks.status(resuming: continuation)
            )
        }
        return status >= 0
    }

    /// Read back live mute and normalized volume (`0.0...1.0`) directly from the native libmpv core.
    public func nativeAudioState() async -> (muted: Bool, volume: Double) {
        let state = await withCheckedContinuation { continuation in
            native.readAudioState(completion: MPVNativeCallbacks.audioState(resuming: continuation))
        }
        return (muted: state.muted, volume: state.volume / 100.0)
    }

    private func run() async {
        while needsApply, let request = latest, closeResult == nil {
            needsApply = false
            if request.intent == .closed { await close(for: request); return }
            guard !terminalFailureReported else { continue }
            guard bridge.size > 0, bridge.size <= UInt64(Int64.max) else {
                reportFailure(.unsupported, for: request)
                continue
            }
            if !startAttempted {
                startAttempted = true
                let status: Int32 = await withCheckedContinuation { continuation in
                    native.start(completion: MPVNativeCallbacks.status(resuming: continuation))
                }
                started = status >= 0
                if !started {
                    if closing { pendingCleanup.append(.backend) }
                    else if let latest { reportFailure(.backend, for: latest) }
                }
            }
            guard started, !closing, !terminalFailureReported, latest?.generation == request.generation else { continue }
            if appliedGeneration != request.generation {
                // Give mpv the stop intent before retiring its cookie. Waking a
                // blocked old read first would turn normal Rust invalidation
                // into a native load error before mpv learns about replacement.
                if let appliedGeneration { await stopNative(generation: appliedGeneration) }
                guard !closing, !terminalFailureReported, latest?.generation == request.generation else { continue }
                token = registry.prepare(generation: request.generation)
                await registry.joinTasks()
                let report = await bridge.drain(includeResident: false)
                guard consumeGenerationDrain(report, bridge: bridge, request: request, pending: &pendingCleanup) else {
                    if report.firstError == nil { reportFailure(.worker, for: request) }
                    continue
                }
            }
            guard !closing, !terminalFailureReported, latest?.sequence == request.sequence, let token else { continue }
            let status: Int32 = await withCheckedContinuation { continuation in
                native.apply(token: token, generation: request.generation, sequence: request.sequence,
                             playing: request.intent == .playing,
                             position: request.seekMicroseconds.map { NSNumber(value: $0) }, rate: request.rate,
                             audio: request.audioTrack, subtitle: request.subtitleTrack,
                             completion: MPVNativeCallbacks.status(resuming: continuation))
            }
            appliedGeneration = request.generation
            guard !closing, !terminalFailureReported, latest?.sequence == request.sequence else { continue }
            if status < 0, recordedNativeFailureGeneration != request.generation {
                recordedNativeFailureGeneration = request.generation
                reportFailure(.backend, for: request)
            }
        }
    }

    private func receiveObservations() {
        while let snapshot = observations.take()?.value {
            guard !closing, !terminalFailureReported, let request = latest, snapshot.generation == request.generation,
                  snapshot.sequence == request.sequence else { continue }
            if snapshot.failure < 0, recordedNativeFailureGeneration != request.generation {
                // END_FILE supplies only an approximate native reason. A read
                // rejection in this generation cannot prove a shared cause.
                recordedNativeFailureGeneration = request.generation
                reportFailure(.backend, for: request)
            }
            guard !terminalFailureReported else { continue }
            guard snapshot.loaded else { continue }
            if !opened {
                let capabilities = VideoCapabilities(
                    backend: "libmpv", output: "CAMetalLayer (ANGLE Metal)",
                    container: snapshot.container, videoCodec: snapshot.videoCodec, audioCodec: snapshot.audioCodec,
                    durationMicroseconds: snapshot.durationMicroseconds?.uint64Value,
                    tracks: snapshot.tracks.map {
                        VideoTrack(id: $0.identifier, kind: $0.kind == "audio" ? .audio : .subtitle, label: $0.label)
                    })
                guard report(.opened(capabilities), for: request) else { continue }
                openedDurationMicroseconds = capabilities.durationMicroseconds
                opened = true
            }
            var position = snapshot.positionMicroseconds
            if snapshot.ended, let duration = openedDurationMicroseconds {
                // The accepted timeline includes its duration endpoint. At EOF,
                // mpv's playback clock can outlast it; this is not a frame PTS.
                position = min(position, duration)
            }
            if !resourcesReported { resourcesReported = report(.resourcesUnknown, for: request) }
            if request.seekMicroseconds != nil, seekedGeneration != request.generation {
                // A load/command reply or byte seek is not a playback seek ACK.
                // mpv's actual post-load PLAYBACK_RESTART and time-pos are needed.
                guard snapshot.restarted else { continue }
                guard report(.seeked(positionMicroseconds: position), for: request) else { continue }
                seekedGeneration = request.generation
            }
            let phase: VideoEvent.Phase = snapshot.ended ? .ended :
                (snapshot.buffering ? .buffering : (snapshot.paused ? .paused : .playing))
            // mpv's speed is the selected multiplier, including while paused or
            // holding EOF. Report effective rate without changing that selection.
            let observedRate = (snapshot.paused || snapshot.buffering || snapshot.ended) ? 0 : snapshot.rate
            _ = report(.playback(phase, positionMicroseconds: position, rate: observedRate), for: request)
            _ = report(.tracksSelected(audio: snapshot.audioTrack, subtitle: snapshot.subtitleTrack), for: request)
            if snapshot.renderedFrames > observedFrames {
                observedFrames = snapshot.renderedFrames
                _ = report(.frameAvailable(positionMicroseconds: position), for: request)
            }
        }
    }

    @discardableResult
    private func report(_ event: VideoEvent, for request: VideoRequest) -> Bool {
        do { try bridge.report(event, for: request); return true }
        catch {
            let failure = bridge.classify(error)
            if ![.cancelled, .stale, .closed].contains(failure) { pendingCleanup.append(failure) }
            return false
        }
    }

    private func reportFailure(_ failure: VideoFailure, for request: VideoRequest) {
        guard latest?.generation == request.generation, !closing, !terminalFailureReported,
              ![.cancelled, .stale, .closed, .busy].contains(failure) else { return }
        // Accepted Failed is already in Rust and is excluded from final Closed.
        do {
            try bridge.report(failure == .unsupported ? .unsupported : .failed(failure), for: request)
            // Rust invalidates the generation and emits its paused target when
            // accepting Failed. It is a terminal error, not a request to reload
            // the same failed media. Only the authoritative Close remains work.
            terminalFailureReported = true
        }
        catch {
            // Preserve the undelivered platform cause too. ACK/delivery errors
            // are separate occurrences and never deduplicated by enum equality.
            pendingCleanup.append(failure)
            let deliveryFailure = bridge.classify(error)
            if ![.cancelled, .stale, .closed].contains(deliveryFailure) { pendingCleanup.append(deliveryFailure) }
        }
    }

    private func stopNative(generation: UInt64) async {
        let status: Int32 = await withCheckedContinuation { continuation in
            native.stop(generation: generation, completion: MPVNativeCallbacks.status(resuming: continuation))
        }
        if status < 0 { pendingCleanup.append(.backend) }
    }

    private func close(for request: VideoRequest) async {
        closing = true
        observations.close()
        if let appliedGeneration { await stopNative(generation: appliedGeneration) }
        registry.stopAdmission()
        let nativeReport: MPVNativeCallbacks.CloseValue = await withCheckedContinuation { continuation in
            native.close(completion: MPVNativeCallbacks.close(resuming: continuation))
        }
        // Cleanup is never skipped because an earlier operation failed.
        await registry.joinTasks()
        appendMPVNativeCloseErrors(nativeReport, recordedFailureGeneration: recordedNativeFailureGeneration,
                                  to: &pendingCleanup)
        if nativeReport.terminated { await registry.finishWakeups() }
        await observations.join()
        if nativeReport.drained {
            layer.removeFromSuperlayer()
            layer.contents = nil
            layer.device = nil
        }
        let rustDrain = await bridge.drain(includeResident: true)
        pendingCleanup.merge(rustDrain)
        let result = pendingCleanup.result(drained: nativeReport.drained && registry.fullyDrained && rustDrain.drained)
        var acknowledgementError: VideoFailure?
        if result.drained {
            do { try bridge.report(.closed(result), for: request) }
            catch { acknowledgementError = bridge.classify(error) }
        }
        let receipt = VideoBackendCloseResult(result: result, acknowledgementError: acknowledgementError)
        closeResult = receipt
        let waiters = closeWaiters
        closeWaiters.removeAll()
        for waiter in waiters { waiter.resume(returning: receipt) }
        // Incomplete receipts retain the original scope/registration. The host
        // must not wait for Rust source-close behind a rejected backend ACK.
        if receipt.acknowledged { lifetimeOwner = nil }
    }
}
