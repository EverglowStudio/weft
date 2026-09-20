@preconcurrency import AVFoundation
import Foundation
import QuartzCore

/// One AVPlayer for one pinned Rust session. This executes coalesced Rust targets;
/// it does not own product intent, generations, persistence or retry policy.
@MainActor
public final class AppleVideoBackend {
    public let layer = AVPlayerLayer()
    private let bridge: any VideoBridge
    private let contentType: String
    private var latest: VideoRequest?
    private var applied: VideoRequest?
    private var worker: Task<Void, Never>?
    private var metadataWork: Task<Void, Never>?
    private var probe: (any VideoRead)?
    private var needsApply = false
    private var closing = false
    private var closed = false
    private var openedReported = false
    private var seeking = false
    private var endedObserved = false
    private var seekedGeneration: UInt64?
    private var completedSeek: (generation: UInt64, target: UInt64, position: UInt64)?
    private var loaderGeneration: UInt64?
    private var container = "unknown"
    private var player: AVPlayer?
    private var item: AVPlayerItem?
    private var asset: AVURLAsset?
    private var loader: VideoResourceLoader?
    private var metadata: VideoMetadata?
    private var output: AVPlayerItemVideoOutput?
    private var observations: [NSKeyValueObservation] = []
    private var notifications: [NSObjectProtocol] = []
    private var timeObserver: Any?
    private var observerEpoch: UInt64 = 0

    public init(bridge: any VideoBridge, contentType: String) {
        self.bridge = bridge
        self.contentType = contentType
        layer.videoGravity = .resizeAspect
    }

    /// Called only with the authoritative Rust request stream, including Close.
    public func submit(_ request: VideoRequest) {
        guard !closed else { return }
        if let latest, request.sequence < latest.sequence { return }
        if latest?.generation != request.generation {
            completedSeek = nil
            player?.pause()
            probe?.cancel()
            item?.cancelPendingSeeks()
            loader?.suspend(generation: request.generation)
        }
        latest = request
        if request.intent == .closed { closing = true; player?.pause() }
        schedule()
    }

    public func waitUntilClosed() async { await worker?.value }

    private func schedule() {
        needsApply = true
        guard worker == nil else { return }
        worker = Task { [self] in
            defer { worker = nil }
            while needsApply, let request = latest, !closed {
                needsApply = false
                if request.intent == .closed { await close(for: request); break }
                do {
                    if let loader, loaderGeneration != request.generation {
                        loader.suspend(generation: request.generation)
                        try await loader.drain()
                        guard latest?.generation == request.generation, !closing else { needsApply = true; continue }
                        loaderGeneration = request.generation
                        loader.resume()
                    }
                    if player == nil {
                        guard bridge.size > 0, bridge.size <= UInt64(Int64.max) else { throw VideoFailure.unsupported }
                        let read = try bridge.read(generation: request.generation, offset: 0,
                                                   length: UInt32(min(4096, bridge.size)))
                        probe = read
                        let header = try await read.value()
                        probe = nil
                        guard latest?.generation == request.generation, !closing else { needsApply = true; continue }
                        container = VideoMetadata.container(header.signature())
                        createPlayer(for: request)
                    }
                    guard let metadata, let player, let item else { continue }
                    if !openedReported {
                        try bridge.report(.opened(metadata.capabilities), for: request)
                        openedReported = true
                        try bridge.report(.resourcesUnknown, for: request)
                    }
                    try metadata.select(on: item, request: request)
                    if let target = request.seekMicroseconds, seekedGeneration != request.generation {
                        player.pause()
                        if completedSeek?.generation != request.generation || completedSeek?.target != target {
                            seeking = true
                            let finished = await withCheckedContinuation { continuation in
                                player.seek(to: CMTime(value: Int64(target), timescale: 1_000_000),
                                            toleranceBefore: .zero, toleranceAfter: .zero) { done in
                                    continuation.resume(returning: done)
                                }
                            }
                            seeking = false
                            guard latest?.generation == request.generation,
                                  latest?.seekMicroseconds == target, !closing else { needsApply = true; continue }
                            guard finished, let position = position() else { throw VideoFailure.backend }
                            completedSeek = (request.generation, target, position)
                            endedObserved = false
                        }
                        guard let current = latest, current.generation == request.generation,
                              current.seekMicroseconds == target, !closing else { needsApply = true; continue }
                        guard let completion = completedSeek else { throw VideoFailure.backend }
                        // Rust can advance sequence before its request reaches submit.
                        // Keep the real completion through Stale; acknowledge it with
                        // the next same-generation request without repeating the seek.
                        try bridge.report(.seeked(positionMicroseconds: completion.position), for: current)
                        seekedGeneration = current.generation
                        completedSeek = nil
                        // A play/pause/rate command may have arrived during seek.
                        if current.sequence != request.sequence { needsApply = true; continue }
                    }
                    guard latest?.sequence == request.sequence, !closing else { needsApply = true; continue }
                    applied = request
                    if request.intent == .playing { player.playImmediately(atRate: Float(request.rate)) }
                    else { player.pause() }
                    reportSelection()
                    observePlayback()
                } catch {
                    probe = nil
                    let failure = bridge.classify(error)
                    if [.cancelled, .stale, .closed].contains(failure) { continue }
                    emit(failure == .unsupported ? .unsupported : .failed(failure), for: request)
                    player?.pause()
                }
            }
        }
    }

    private func createPlayer(for request: VideoRequest) {
        let loader = VideoResourceLoader(bridge: bridge, generation: request.generation, contentType: contentType)
        // This URL never contains a file path, provider URL, credential or ticket.
        let asset = AVURLAsset(url: URL(string: "weft-media://\(UUID().uuidString)/asset")!)
        asset.resourceLoader.setDelegate(loader, queue: .main)
        let item = AVPlayerItem(asset: asset)
        item.preferredForwardBufferDuration = 2
        let output = AVPlayerItemVideoOutput(pixelBufferAttributes: [
            kCVPixelBufferPixelFormatTypeKey as String: kCVPixelFormatType_32BGRA,
        ])
        item.add(output)
        let player = AVPlayer(playerItem: item)
        player.actionAtItemEnd = .pause
        player.appliesMediaSelectionCriteriaAutomatically = false
        self.loader = loader
        loaderGeneration = request.generation
        self.asset = asset
        self.item = item
        self.output = output
        self.player = player
        layer.player = player
        applied = request
        installObservers(player: player, item: item)
    }

    private func installObservers(player: AVPlayer, item: AVPlayerItem) {
        let epoch = observerEpoch
        observations.append(item.observe(\.status, options: [.initial, .new]) { [weak self] _, _ in
            Task { @MainActor [weak self] in
                guard let self, self.observerEpoch == epoch, !self.closing else { return }
                self.statusChanged()
            }
        })
        observations.append(player.observe(\.timeControlStatus, options: [.new]) { [weak self] _, _ in
            Task { @MainActor [weak self] in
                guard let self, self.observerEpoch == epoch else { return }
                self.observePlayback()
            }
        })
        for name in [AVPlayerItem.didPlayToEndTimeNotification, AVPlayerItem.failedToPlayToEndTimeNotification,
                     AVPlayerItem.mediaSelectionDidChangeNotification] {
            notifications.append(NotificationCenter.default.addObserver(forName: name, object: item, queue: .main) { [weak self] _ in
                MainActor.assumeIsolated {
                    guard let self, self.observerEpoch == epoch, !self.closing else { return }
                    if name == AVPlayerItem.didPlayToEndTimeNotification { self.observePlayback(ended: true) }
                    else if name == AVPlayerItem.failedToPlayToEndTimeNotification {
                        if let request = self.applied { self.emit(.failed(.backend), for: request) }
                    } else { self.reportSelection() }
                }
            })
        }
        timeObserver = player.addPeriodicTimeObserver(forInterval: CMTime(value: 1, timescale: 4), queue: .main) { [weak self] _ in
            MainActor.assumeIsolated {
                guard let self, self.observerEpoch == epoch else { return }
                self.observePlayback()
                self.observeFrame()
            }
        }
    }

    private func statusChanged() {
        guard let item, let request = latest else { return }
        if item.status == .failed {
            let error = item.error as NSError?
            let unsupported = error?.domain == AVFoundationErrorDomain
                && [AVError.fileFormatNotRecognized.rawValue, AVError.decoderNotFound.rawValue].contains(error?.code ?? 0)
            emit(unsupported ? .unsupported : .failed(.backend), for: request)
        } else if item.status == .readyToPlay, metadataWork == nil, metadata == nil, let asset {
            metadataWork = Task { [weak self] in
                guard let self else { return }
                defer { self.metadataWork = nil }
                do {
                    let result = try await VideoMetadata.load(asset: asset, container: self.container)
                    guard !self.closing else { return }
                    self.metadata = result
                    self.schedule()
                } catch {
                    guard !self.closing, let current = self.latest else { return }
                    self.emit(self.bridge.classify(error) == .unsupported ? .unsupported : .failed(.backend), for: current)
                }
            }
        }
    }

    private func position() -> UInt64? {
        guard let time = player?.currentTime(), let value = VideoMetadata.microseconds(time) else { return nil }
        return min(value, metadata?.capabilities.durationMicroseconds ?? value)
    }

    private func observePlayback(ended: Bool = false) {
        guard !closing, !seeking, openedReported, let player, let request = applied, let position = position() else { return }
        let phase: VideoEvent.Phase
        if ended {
            // A queued end notification from before a seek cannot end the new
            // timeline merely because it is delivered after the seek callback.
            if let duration = metadata?.capabilities.durationMicroseconds,
               position < (duration > 1_000 ? duration - 1_000 : 0) { return }
            endedObserved = true
        }
        if endedObserved { phase = .ended }
        else {
            switch player.timeControlStatus {
            case .playing: phase = .playing
            case .waitingToPlayAtSpecifiedRate: phase = .buffering
            case .paused: phase = .paused
            @unknown default: return
            }
        }
        emit(.playback(phase, positionMicroseconds: position, rate: Double(player.rate)), for: request)
    }

    private func reportSelection() {
        guard !closing, openedReported, let request = applied, let metadata, let item else { return }
        let (audio, subtitle) = metadata.selection(on: item)
        emit(.tracksSelected(audio: audio, subtitle: subtitle), for: request)
    }

    private func observeFrame() {
        guard !closing, !seeking, openedReported, layer.isReadyForDisplay,
              let output, let metadata, let player, let request = applied else { return }
        let time = player.currentTime()
        guard output.hasNewPixelBuffer(forItemTime: time) else { return }
        do {
            let lease = try bridge.reserveFrame(generation: request.generation, bytes: metadata.frameReservationBytes)
            autoreleasepool {
                var displayTime = CMTime.invalid
                if let buffer = output.copyPixelBuffer(forItemTime: time, itemTimeForDisplay: &displayTime),
                   CVPixelBufferGetDataSize(buffer) <= metadata.frameReservationBytes,
                   let position = VideoMetadata.microseconds(displayTime) {
                    emit(.frameAvailable(positionMicroseconds: min(position, metadata.capabilities.durationMicroseconds ?? position)), for: request)
                }
            }
            try lease.finish()
        } catch {
            // Observation pressure must not fabricate a frame or stop the player.
            // The normal Rust budget/state stream exposes current reservations.
        }
    }

    private func emit(_ event: VideoEvent, for request: VideoRequest) {
        do { try bridge.report(event, for: request) }
        catch {
            // Rust rejects observations from superseded sequences/generations.
            // Real source errors are already retained by that same session.
        }
    }

    private func close(for request: VideoRequest) async {
        closing = true
        observerEpoch &+= 1
        probe?.cancel()
        player?.pause()
        item?.cancelPendingSeeks()
        if let timeObserver { player?.removeTimeObserver(timeObserver) }
        timeObserver = nil
        observations.forEach { $0.invalidate() }
        observations.removeAll()
        notifications.forEach { NotificationCenter.default.removeObserver($0) }
        notifications.removeAll()
        layer.player = nil
        player?.replaceCurrentItem(with: nil)
        if let output { item?.remove(output) }
        output = nil
        asset?.cancelLoading()
        asset?.resourceLoader.setDelegate(nil, queue: nil)
        metadataWork?.cancel()
        await metadataWork?.value
        metadataWork = nil
        metadata = nil
        player = nil
        item = nil
        asset = nil
        var failure: VideoFailure?
        do { try await loader?.close() } catch { failure = bridge.classify(error) }
        loader = nil
        do { try await bridge.drain(includeResident: true) } catch { failure = failure ?? bridge.classify(error) }
        emit(.closed(failure), for: request)
        closed = true
    }
}
