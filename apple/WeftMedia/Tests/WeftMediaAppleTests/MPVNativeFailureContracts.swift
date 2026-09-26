import Foundation
import QuartzCore
@preconcurrency import WeftMediaMPV
@preconcurrency import XCTest
@testable import WeftMediaApple

/// Test-owned bounded bytes and admitted work, independent of Rust/UniFFI.
private final class FailureContractLifetime: @unchecked Sendable {
    private let lock = NSLock()
    private var work = 0
    private var residents = 0

    func change(work delta: Int = 0, residents residentDelta: Int = 0) {
        lock.lock(); work += delta; residents += residentDelta; lock.unlock()
    }
    var drained: Bool {
        lock.lock(); defer { lock.unlock() }
        return work == 0 && residents == 0
    }
    func bytes(_ count: Int) -> VideoBytes {
        let pointer = UnsafeMutableRawPointer.allocate(byteCount: count, alignment: 1)
        pointer.initializeMemory(as: UInt8.self, repeating: 0, count: count)
        change(residents: 1)
        // This immutable test allocation has no Rust lease. Registry current
        // checks still apply to every actual callback and late completion.
        return VideoBytes(bytesNoCopy: pointer, count: count, ensureCurrent: {}) { [self] pointer, _ in
            pointer.deallocate()
            change(residents: -1)
        }
    }
}

@MainActor
private final class FailureContractRead: VideoRead {
    let length: Int
    let held: Bool
    let lifetime: FailureContractLifetime
    var entered = false
    var cancelled = false
    private var gate: CheckedContinuation<Void, Never>?

    init(length: Int, held: Bool, lifetime: FailureContractLifetime) {
        self.length = length; self.held = held; self.lifetime = lifetime
    }
    func value() async throws -> VideoBytes {
        lifetime.change(work: 1)
        defer { lifetime.change(work: -1) }
        entered = true
        if held { await withCheckedContinuation { gate = $0 } }
        if cancelled { throw VideoFailure.cancelled }
        return lifetime.bytes(length)
    }
    // Cancellation does not finish the owned read. The contract releases it
    // only after the native callback has returned or the owner begins closing.
    func cancel() { cancelled = true }
    func release() { gate?.resume(); gate = nil }
}

@MainActor
private final class FailureContractBridge: VideoBridge {
    let size: UInt64 = 4096
    let lifetime = FailureContractLifetime()
    var holdNextRead = false
    var heldRead: FailureContractRead?
    var rejectFailureReport = false
    var failureReports: [VideoFailure] = []
    var closedReports: [VideoCloseResult] = []

    func read(generation: UInt64, offset: UInt64, length: UInt32) throws -> any VideoRead {
        guard offset <= size, UInt64(length) <= size - offset, length <= 256 * 1024 else {
            throw VideoFailure.invalidInput
        }
        let read = FailureContractRead(length: Int(length), held: holdNextRead, lifetime: lifetime)
        if holdNextRead { heldRead = read; holdNextRead = false }
        return read
    }
    func reserveFrame(generation: UInt64, bytes: UInt64) throws -> any VideoAllocation {
        throw VideoFailure.unsupported
    }
    func drain(includeResident: Bool) async -> VideoCloseResult {
        while !lifetime.drained { try? await Task.sleep(for: .milliseconds(2)) }
        return VideoCloseResult(drained: true)
    }
    func report(_ event: VideoEvent, for request: VideoRequest) throws {
        if case let .failed(failure) = event {
            failureReports.append(failure)
            if rejectFailureReport { throw VideoFailure.backend }
        }
        if case let .closed(result) = event { closedReports.append(result) }
    }
    func classify(_ error: any Error) -> VideoFailure { error as? VideoFailure ?? .backend }
}

@MainActor
private func failureRegistry(_ bridge: FailureContractBridge) -> MPVStreamRegistry {
    let reader = MPVReadCoordinator(bridge: bridge)
    return MPVStreamRegistry(size: bridge.size, onRead: { slot, registry in
        Task { @MainActor in await reader.serve(slot, registry: registry) }
    }, onCancel: { ids, registry in
        Task { @MainActor in reader.cancel(ids); registry.cancellationDelivered() }
    }, onCopyFailure: { error, slot, registry in
        Task { @MainActor in await reader.copyFailed(error, slot: slot, registry: registry) }
    })
}

private func failureCompanionRead(_ cookie: MPVStreamCookie) async -> Int64 {
    await withCheckedContinuation { continuation in
        DispatchQueue(label: "weft.mpv.contract.companion-read").async {
            // The buffer exists only on this real blocking-callback stack.
            let buffer = UnsafeMutableRawPointer.allocate(byteCount: 32, alignment: 1)
            defer { buffer.deallocate() }
            continuation.resume(returning: cookie.read(into: buffer, capacity: 32))
        }
    }
}

@MainActor
final class MPVNativeFailureContracts: XCTestCase {
    private func waitFor(_ description: String, predicate: () -> Bool) async throws {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(20))
        while !predicate(), clock.now < deadline { try await Task.sleep(for: .milliseconds(10)) }
        if !predicate() {
            XCTFail("Timed out: \(description)")
            throw VideoFailure.backend
        }
    }

    private func request(_ sequence: UInt64, generation: UInt64, intent: VideoRequest.Intent) -> VideoRequest {
        VideoRequest(sequence: sequence, generation: generation, intent: intent,
                     seekMicroseconds: nil, rate: 1, audioTrack: nil, subtitleTrack: nil)
    }

    func testActualNativeEndFileErrorSurvivesLateSameGenerationCancellation() async throws {
        let bridge = FailureContractBridge()
        let streams = failureRegistry(bridge)
        let mailbox = MPVObservationMailbox()
        let native = WFTMPVNative(layer: CAMetalLayer(), provider: streams,
                                 observation: MPVNativeCallbacks.observation(to: mailbox))
        let token = streams.prepare(generation: 1)
        bridge.holdNextRead = true
        let companion = try XCTUnwrap(streams.open(token: token) as? MPVStreamCookie)
        let companionTask = Task { await failureCompanionRead(companion) }
        var observedFailure: Int32 = 0
        var operationError: (any Error)?
        do {
            try await waitFor("same-generation companion read is owned") { bridge.heldRead?.entered == true }
            let started: Int32 = await withCheckedContinuation { continuation in
                native.start(completion: MPVNativeCallbacks.status(resuming: continuation))
            }
            XCTAssertEqual(started, 0)
            if started < 0 { throw VideoFailure.backend }
            let applied: Int32 = await withCheckedContinuation { continuation in
                native.apply(token: token, generation: 1, sequence: 1, playing: false,
                             position: nil, rate: 1, audio: nil, subtitle: nil,
                             completion: MPVNativeCallbacks.status(resuming: continuation))
            }
            XCTAssertEqual(applied, 0)
            if applied < 0 { throw VideoFailure.backend }
            // The other stream returns valid bounded copies of invalid media.
            // libmpv itself must produce the error; no event/report is fabricated.
            try await waitFor("actual native END_FILE error") {
                while let snapshot = mailbox.take()?.value {
                    if snapshot.failure < 0 { observedFailure = snapshot.failure }
                }
                return observedFailure < 0
            }
            XCTAssertFalse(bridge.heldRead?.cancelled ?? true)
            XCTAssertTrue(bridge.failureReports.isEmpty) // The native cause is not delivered to Rust.
        } catch { operationError = error }

        // The companion uses the real callback implementation on its own GCD
        // stack. It is a direct transport contract, not a second mpv-owned file.
        streams.stopAdmission()
        companion.close()
        let callbackResult = await companionTask.value
        XCTAssertEqual(callbackResult, -1)
        let nativeReport: MPVNativeCallbacks.CloseValue = await withCheckedContinuation { continuation in
            native.close(completion: MPVNativeCallbacks.close(resuming: continuation))
        }
        XCTAssertFalse(streams.fullyDrained)
        bridge.heldRead?.cancel()
        bridge.heldRead?.release() // Only now can value() throw the late normal Cancelled.
        await streams.joinTasks()
        if nativeReport.terminated { await streams.finishWakeups() }
        mailbox.close()
        while mailbox.take() != nil {}
        await mailbox.join()

        var errors = VideoCloseAccumulator()
        appendMPVNativeCloseErrors(nativeReport, recordedFailureGeneration: nil, to: &errors)
        let drained = await bridge.drain(includeResident: true)
        errors.merge(drained)
        let result = errors.result(drained: nativeReport.drained && streams.fullyDrained && drained.drained)
        XCTAssertLessThan(observedFailure, 0)
        XCTAssertEqual(nativeReport.failure, observedFailure)
        XCTAssertEqual(nativeReport.failureGeneration, 1)
        XCTAssertFalse(nativeReport.streamFailure)
        XCTAssertTrue(nativeReport.errors.isEmpty)
        XCTAssertTrue(nativeReport.terminated)
        XCTAssertEqual(result.firstError, .backend)
        XCTAssertTrue(result.cleanupErrors.isEmpty)
        XCTAssertEqual(result.omittedCleanupErrors, 0)
        XCTAssertTrue(result.drained)
        XCTAssertTrue(bridge.lifetime.drained)
        if let operationError { throw operationError }
    }

    func testActualNativeOpeningCancellationDoesNotInventBackend() async throws {
        let bridge = FailureContractBridge()
        bridge.holdNextRead = true
        let backend = MPVVideoBackend(bridge: bridge)
        var operationError: (any Error)?
        do {
            backend.apply(request(1, generation: 1, intent: .paused))
            try await waitFor("actual mpv stream read is held") { bridge.heldRead?.entered == true }
            backend.apply(request(2, generation: 2, intent: .closed))
            try await waitFor("normal close cancelled the owned read") { bridge.heldRead?.cancelled == true }
            XCTAssertTrue(bridge.closedReports.isEmpty)
        } catch { operationError = error }
        backend.apply(request(2, generation: 2, intent: .closed))
        bridge.heldRead?.release()
        let close = await backend.waitUntilClosed()
        XCTAssertTrue(close.acknowledged)
        XCTAssertTrue(close.result.drained)
        XCTAssertNil(close.result.firstError)
        XCTAssertTrue(close.result.cleanupErrors.isEmpty)
        XCTAssertEqual(close.result.omittedCleanupErrors, 0)
        XCTAssertTrue(bridge.failureReports.isEmpty)
        XCTAssertEqual(bridge.closedReports.count, 1)
        XCTAssertTrue(bridge.lifetime.drained)
        let repeated = await backend.waitUntilClosed()
        XCTAssertEqual(close, repeated)
        if let operationError { throw operationError }
    }

    func testActualNativeCauseAndEqualDeliveryErrorAreBothRetained() async throws {
        let bridge = FailureContractBridge()
        bridge.rejectFailureReport = true
        let backend = MPVVideoBackend(bridge: bridge)
        var operationError: (any Error)?
        do {
            backend.apply(request(1, generation: 1, intent: .paused))
            try await waitFor("actual native error reaches the rejecting bridge") { !bridge.failureReports.isEmpty }
            XCTAssertEqual(bridge.failureReports, [.backend])
        } catch { operationError = error }
        backend.apply(request(2, generation: 2, intent: .closed))
        let close = await backend.waitUntilClosed()
        XCTAssertTrue(close.acknowledged)
        XCTAssertTrue(close.result.drained)
        XCTAssertEqual(close.result.firstError, .backend)
        XCTAssertEqual(close.result.cleanupErrors, [.backend])
        XCTAssertEqual(close.result.omittedCleanupErrors, 0)
        XCTAssertEqual(bridge.closedReports, [close.result])
        XCTAssertTrue(bridge.lifetime.drained)
        let repeated = await backend.waitUntilClosed()
        XCTAssertEqual(close, repeated)
        if let operationError { throw operationError }
    }
}
