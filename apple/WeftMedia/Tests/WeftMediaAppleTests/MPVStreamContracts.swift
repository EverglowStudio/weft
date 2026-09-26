import Foundation
@preconcurrency import XCTest
@testable import WeftMediaApple

private final class ByteLifetime: @unchecked Sendable {
    private let lock = NSLock()
    private var current = true
    private var releases = 0

    func invalidate() { lock.lock(); current = false; lock.unlock() }
    func check() throws {
        lock.lock()
        let valid = current
        lock.unlock()
        if !valid { throw VideoFailure.stale }
    }
    func released() { lock.lock(); releases += 1; lock.unlock() }
    var releaseCount: Int { lock.lock(); defer { lock.unlock() }; return releases }
}

private func testBytes(_ count: Int, value: UInt8 = 0x5a, lifetime: ByteLifetime = ByteLifetime()) -> VideoBytes {
    let pointer = UnsafeMutableRawPointer.allocate(byteCount: count, alignment: 1)
    pointer.initializeMemory(as: UInt8.self, repeating: value, count: count)
    return VideoBytes(bytesNoCopy: pointer, count: count, ensureCurrent: { try lifetime.check() }) { pointer, _ in
        pointer.deallocate()
        lifetime.released()
    }
}

@MainActor
private final class ContractRead: VideoRead {
    let length: Int
    let valueByte: UInt8
    var suspended: Bool
    var cancelled = false
    var copyLifetime: ByteLifetime?
    var completion: CheckedContinuation<VideoBytes, any Error>?

    init(length: Int, value: UInt8, suspended: Bool) {
        self.length = length
        valueByte = value
        self.suspended = suspended
    }
    func value() async throws -> VideoBytes {
        if !suspended { return testBytes(length, value: valueByte, lifetime: copyLifetime ?? ByteLifetime()) }
        return try await withCheckedThrowingContinuation { completion = $0 }
    }
    // Deliberately does not finish the underlying I/O. Tests deliver late bytes.
    func cancel() { cancelled = true }
    func finish() { completion?.resume(returning: testBytes(length, value: valueByte)); completion = nil }
}

@MainActor
private final class ContractBridge: VideoBridge {
    let size: UInt64
    var suspended = false
    var reads: [(generation: UInt64, offset: UInt64, length: UInt32, read: ContractRead)] = []
    var readWaiters: [CheckedContinuation<ContractRead, Never>] = []
    var reportError: VideoFailure?
    var drainResult = VideoCloseResult(drained: true)
    var closedReports: [VideoCloseResult] = []
    var failedReports: [VideoFailure] = []
    var drainCalls = 0
    var copyLifetime: ByteLifetime?

    init(size: UInt64 = 1024 * 1024) { self.size = size }
    func read(generation: UInt64, offset: UInt64, length: UInt32) throws -> any VideoRead {
        let read = ContractRead(length: Int(length), value: UInt8(truncatingIfNeeded: generation), suspended: suspended)
        read.copyLifetime = copyLifetime
        reads.append((generation, offset, length, read))
        if !readWaiters.isEmpty { readWaiters.removeFirst().resume(returning: read) }
        return read
    }
    func nextRead() async -> ContractRead {
        await withCheckedContinuation { readWaiters.append($0) }
    }
    func reserveFrame(generation: UInt64, bytes: UInt64) throws -> any VideoAllocation { throw VideoFailure.unsupported }
    func drain(includeResident: Bool) async -> VideoCloseResult { drainCalls += 1; return drainResult }
    func report(_ event: VideoEvent, for request: VideoRequest) throws {
        if case let .closed(result) = event { closedReports.append(result) }
        if case let .failed(failure) = event { failedReports.append(failure) }
        if let reportError { throw reportError }
    }
    func classify(_ error: any Error) -> VideoFailure { error as? VideoFailure ?? .backend }
}

@MainActor
private func registry(_ bridge: ContractBridge) -> MPVStreamRegistry {
    let reader = MPVReadCoordinator(bridge: bridge)
    return MPVStreamRegistry(size: bridge.size, onRead: { slot, registry in
        Task { @MainActor in await reader.serve(slot, registry: registry) }
    }, onCancel: { ids, registry in
        Task { @MainActor in reader.cancel(ids); registry.cancellationDelivered() }
    }, onCopyFailure: { error, slot, registry in
        Task { @MainActor in await reader.copyFailed(error, slot: slot, registry: registry) }
    })
}

private struct CallbackRead: Sendable {
    let count: Int64
    let bytes: [UInt8]
}

/// Only a dedicated GCD thread invokes the blocking C-style callback; never a
/// Task.detached body or MainActor. The pointer is allocated on that same stack.
private func readCallback(_ cookie: MPVStreamCookie, capacity: UInt64 = 4) async -> CallbackRead {
    await withCheckedContinuation { continuation in
        DispatchQueue.global().async {
            let allocation = Int(min(capacity, MPVStreamRegistry.blockBytes))
            let buffer = UnsafeMutableRawPointer.allocate(byteCount: max(1, allocation), alignment: 1)
            defer { buffer.deallocate() }
            buffer.initializeMemory(as: UInt8.self, repeating: 0xa5, count: max(1, allocation))
            let count = cookie.read(into: buffer, capacity: capacity)
            let bytes = count > 0 ? Array(UnsafeRawBufferPointer(start: buffer, count: Int(count))) : []
            continuation.resume(returning: CallbackRead(count: count, bytes: bytes))
        }
    }
}

@MainActor
final class MPVStreamContracts: XCTestCase {
    func testCopyInvalidationKeepsCallbackOwnedUntilStopAdmissionCompletes() async throws {
        let lifetime = ByteLifetime()
        lifetime.invalidate()
        let bridge = ContractBridge(size: 8)
        bridge.copyLifetime = lifetime
        let reader = MPVReadCoordinator(bridge: bridge)
        var stopEntered = false
        var stopCompletion: CheckedContinuation<Void, Never>?
        reader.stopInvalidatedGeneration = { generation in
            XCTAssertEqual(generation, 1)
            stopEntered = true
            await withCheckedContinuation { stopCompletion = $0 }
        }
        let streams = MPVStreamRegistry(size: bridge.size, onRead: { slot, registry in
            Task { @MainActor in await reader.serve(slot, registry: registry) }
        }, onCancel: { ids, registry in
            Task { @MainActor in reader.cancel(ids); registry.cancellationDelivered() }
        }, onCopyFailure: { error, slot, registry in
            Task { @MainActor in await reader.copyFailed(error, slot: slot, registry: registry) }
        })
        let cookie = try XCTUnwrap(streams.open(token: streams.prepare(generation: 1)) as? MPVStreamCookie)
        var returned = false
        let callback = Task { let value = await readCallback(cookie); returned = true; return value }
        let deadline = ContinuousClock.now.advanced(by: .seconds(5))
        while !stopEntered && ContinuousClock.now < deadline { try await Task.sleep(for: .milliseconds(2)) }
        XCTAssertTrue(stopEntered)
        XCTAssertFalse(returned)
        XCTAssertEqual(lifetime.releaseCount, 0)
        stopCompletion?.resume()
        let value = await callback.value
        XCTAssertEqual(value.count, -1)
        XCTAssertTrue(value.bytes.isEmpty)
        XCTAssertEqual(lifetime.releaseCount, 1)
        cookie.close()
        streams.stopAdmission()
        await streams.joinTasks()
        await streams.finishWakeups()
        XCTAssertTrue(streams.fullyDrained)
        XCTAssertTrue(bridge.failedReports.isEmpty)
    }

    func testBoundedCopyRetainsTinyOriginalOwnerAndRejectsStale() throws {
        let lifetime = ByteLifetime()
        var bytes: VideoBytes? = testBytes(7, lifetime: lifetime)
        var output = [UInt8](repeating: 0, count: 8)
        try output.withUnsafeMutableBytes { destination in
            XCTAssertEqual(try bytes?.copy(into: destination, count: 7), 7)
            XCTAssertThrowsError(try bytes?.copy(into: destination, count: 8))
            lifetime.invalidate()
            XCTAssertThrowsError(try bytes?.copy(into: destination, count: 7))
        }
        XCTAssertEqual(lifetime.releaseCount, 0)
        bytes = nil
        XCTAssertEqual(lifetime.releaseCount, 1)
        XCTAssertEqual(Array(output.prefix(7)), [UInt8](repeating: 0x5a, count: 7))
    }

    func testFourCookieLimitAndOpaqueTokenOnly() async throws {
        let bridge = ContractBridge()
        let streams = registry(bridge)
        let token = streams.prepare(generation: 1)
        XCTAssertNil(streams.open(token: "file:///private/input"))
        var cookies: [MPVStreamCookie] = []
        for _ in 0..<4 { cookies.append(try XCTUnwrap(streams.open(token: token) as? MPVStreamCookie)) }
        XCTAssertNil(streams.open(token: token))
        for cookie in cookies { cookie.close() }
        streams.stopAdmission()
        await streams.joinTasks()
        await streams.finishWakeups()
        XCTAssertTrue(streams.fullyDrained)
    }

    func testCancelBeforeWaitIsStickyAndNeverEOF() async throws {
        let bridge = ContractBridge()
        let streams = registry(bridge)
        let token = streams.prepare(generation: 1)
        let cookie = try XCTUnwrap(streams.open(token: token) as? MPVStreamCookie)
        cookie.cancel()
        let cancelled = await readCallback(cookie)
        XCTAssertEqual(cancelled.count, -1)
        XCTAssertEqual(cookie.seek(to: 0), -1)
        XCTAssertTrue(bridge.reads.isEmpty)
        cookie.close()
        streams.stopAdmission()
        await streams.joinTasks()
        await streams.finishWakeups()
        XCTAssertTrue(streams.fullyDrained)
    }

    func testCancelledFourSlotsStayOwnedUntilTheirLateTasksReturn() async throws {
        let bridge = ContractBridge()
        bridge.suspended = true
        let streams = registry(bridge)
        let token = streams.prepare(generation: 1)
        let cookies = try (0..<4).map { _ in try XCTUnwrap(streams.open(token: token) as? MPVStreamCookie) }
        let callbacks = cookies.map { cookie in Task { await readCallback(cookie) } }
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(5))
        while bridge.reads.count < 4 && clock.now < deadline { try await Task.sleep(for: .milliseconds(2)) }
        XCTAssertEqual(bridge.reads.count, 4)
        let nextToken = streams.prepare(generation: 2)
        for callback in callbacks {
            let result = await callback.value
            XCTAssertEqual(result.count, -1)
        }
        for cookie in cookies { cookie.close() }
        XCTAssertNil(streams.open(token: nextToken))
        for entry in bridge.reads { entry.read.finish() }
        await streams.joinTasks()
        let next = try XCTUnwrap(streams.open(token: nextToken) as? MPVStreamCookie)
        next.close()
        streams.stopAdmission()
        await streams.finishWakeups()
        XCTAssertTrue(streams.fullyDrained)
    }

    func testABCReplacementDropsLateAAndEOFCanSeekAgain() async throws {
        let bridge = ContractBridge(size: 8)
        let streams = registry(bridge)
        bridge.suspended = true
        let a = try XCTUnwrap(streams.open(token: streams.prepare(generation: 1)) as? MPVStreamCookie)
        let aReadTask = Task { await readCallback(a) }
        let aRead = await bridge.nextRead()
        let bToken = streams.prepare(generation: 2)
        let aResult = await aReadTask.value
        XCTAssertEqual(aResult.count, -1)
        XCTAssertTrue(aResult.bytes.isEmpty)
        a.close()
        // Late completion must release its allocation; it cannot write into the
        // callback buffer (already deallocated) or the next generation's slot.
        aRead.finish()
        await streams.joinTasks()
        bridge.suspended = false
        let b = try XCTUnwrap(streams.open(token: bToken) as? MPVStreamCookie)
        let bResult = await readCallback(b)
        XCTAssertEqual(bResult.bytes, [2, 2, 2, 2])
        XCTAssertEqual(b.seek(to: 8), 8)
        let eof = await readCallback(b)
        XCTAssertEqual(eof.count, 0)
        XCTAssertEqual(b.seek(to: 0), 0)
        let afterEOF = await readCallback(b)
        XCTAssertEqual(afterEOF.bytes, [2, 2, 2, 2])
        let cToken = streams.prepare(generation: 3)
        XCTAssertEqual(b.seek(to: 0), -1)
        b.close()
        await streams.joinTasks()
        let c = try XCTUnwrap(streams.open(token: cToken) as? MPVStreamCookie)
        let cResult = await readCallback(c)
        XCTAssertEqual(cResult.bytes, [3, 3, 3, 3])
        XCTAssertEqual(bridge.reads.map(\.generation), [1, 2, 2, 3])
        XCTAssertTrue(bridge.reads.allSatisfy { $0.length <= 256 * 1024 })
        c.close()
        streams.stopAdmission()
        await streams.joinTasks()
        await streams.finishWakeups()
        XCTAssertTrue(streams.fullyDrained)
    }

    func testLargeNativeCapacityClampsBeforeIntegerConversion() async throws {
        let bridge = ContractBridge()
        let streams = registry(bridge)
        let cookie = try XCTUnwrap(streams.open(token: streams.prepare(generation: 7)) as? MPVStreamCookie)
        let zero = await readCallback(cookie, capacity: 0)
        XCTAssertEqual(zero.count, -1)
        XCTAssertTrue(bridge.reads.isEmpty)
        let result = await readCallback(cookie, capacity: .max)
        XCTAssertEqual(result.count, 256 * 1024)
        XCTAssertEqual(bridge.reads.first?.length, 256 * 1024)
        XCTAssertEqual(cookie.seek(to: -1), -1)
        XCTAssertEqual(cookie.seek(to: Int64(bridge.size) + 1), -1)
        cookie.close()
        streams.stopAdmission()
        await streams.joinTasks()
        await streams.finishWakeups()
        XCTAssertTrue(streams.fullyDrained)
    }

    func testNativeCloseBeforeOpenPreservesDrainAndACKFailuresSeparately() async {
        let bridge = ContractBridge()
        bridge.drainResult = VideoCloseResult(firstError: .io, cleanupErrors: [.worker], drained: true)
        bridge.reportError = .integrity
        let backend = MPVVideoBackend(bridge: bridge)
        backend.apply(VideoRequest(sequence: 9, generation: 4, intent: .closed, seekMicroseconds: nil,
                                   rate: 1, audioTrack: nil, subtitleTrack: nil))
        let first = await backend.waitUntilClosed()
        let second = await backend.waitUntilClosed()
        XCTAssertEqual(first, second)
        XCTAssertEqual(first.result.firstError, .io)
        XCTAssertEqual(first.result.cleanupErrors, [.worker])
        XCTAssertTrue(first.result.drained)
        XCTAssertEqual(first.acknowledgementError, .integrity)
        XCTAssertFalse(first.acknowledged)
        XCTAssertEqual(bridge.closedReports.count, 1)
        XCTAssertEqual(bridge.drainCalls, 1)
    }

    func testUnknownDrainDoesNotSendACK() async {
        let bridge = ContractBridge()
        bridge.drainResult = VideoCloseResult(firstError: .worker, drained: false)
        let backend = MPVVideoBackend(bridge: bridge)
        backend.apply(VideoRequest(sequence: 1, generation: 1, intent: .closed, seekMicroseconds: nil,
                                   rate: 1, audioTrack: nil, subtitleTrack: nil))
        let receipt = await backend.waitUntilClosed()
        XCTAssertFalse(receipt.result.drained)
        XCTAssertFalse(receipt.acknowledged)
        XCTAssertTrue(bridge.closedReports.isEmpty)
    }

    func testBoundedErrorOrderOverflowAndSaturation() {
        var errors = VideoCloseAccumulator()
        errors.append(.integrity)
        for _ in 0..<19 { errors.append(.io) }
        let report = errors.result(drained: true)
        XCTAssertEqual(report.firstError, .integrity)
        XCTAssertEqual(report.cleanupErrors, [VideoFailure](repeating: .io, count: 16))
        XCTAssertEqual(report.omittedCleanupErrors, 3)
        errors.merge(VideoCloseResult(firstError: .worker, omittedCleanupErrors: .max, drained: false))
        XCTAssertEqual(errors.result(drained: false).omittedCleanupErrors, .max)
    }

    func testGenerationDrainReportsPrimaryOnceAndRetainsOnlyCleanup() {
        let bridge = ContractBridge()
        let request = VideoRequest(sequence: 2, generation: 2, intent: .paused, seekMicroseconds: 1,
                                   rate: 1, audioTrack: nil, subtitleTrack: nil)
        var pending = VideoCloseAccumulator()
        XCTAssertFalse(consumeGenerationDrain(VideoCloseResult(firstError: .integrity, cleanupErrors: [.io, .io], drained: true),
            bridge: bridge, request: request, pending: &pending))
        XCTAssertEqual(bridge.failedReports, [.integrity])
        XCTAssertEqual(pending.result(drained: true).firstError, .io)
        XCTAssertEqual(pending.result(drained: true).cleanupErrors, [.io])
        var cancelled = VideoCloseAccumulator()
        XCTAssertTrue(consumeGenerationDrain(VideoCloseResult(firstError: .cancelled, drained: true),
            bridge: bridge, request: request, pending: &cancelled))
        XCTAssertNil(cancelled.result(drained: true).firstError)
        XCTAssertEqual(bridge.failedReports, [.integrity])
    }
}
