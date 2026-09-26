import Foundation
import UIKit
@preconcurrency import XCTest
@testable import WeftMediaApple

/// An isolated bounded file fixture. This exercises the native owner and stream
/// adapter, not Rust/UniFFI/source-close. The product's real bridge is a separate
/// mandatory central gate; no file URL or path is ever passed to mpv.
private final class MPVFixtureFile: @unchecked Sendable {
    let size: UInt64
    private let file: FileHandle
    private let queue = DispatchQueue(label: "weft.mpv.contract-file")
    private let lock = NSLock()
    private var generation: UInt64 = 0
    private var work = 0
    private var residents = 0

    init(url: URL) throws {
        file = try FileHandle(forReadingFrom: url)
        size = try file.seekToEnd()
        try file.seek(toOffset: 0)
    }
    func setGeneration(_ value: UInt64) { lock.lock(); generation = value; lock.unlock() }
    func check(_ expected: UInt64) throws {
        lock.lock()
        let valid = generation == expected
        lock.unlock()
        if !valid { throw VideoFailure.stale }
    }
    private func add(work delta: Int = 0, residents residentDelta: Int = 0) {
        lock.lock(); work += delta; residents += residentDelta; lock.unlock()
    }
    func drained(includeResident: Bool) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        return work == 0 && (!includeResident || residents == 0)
    }
    func read(generation: UInt64, offset: UInt64, length: UInt32) async throws -> VideoBytes {
        add(work: 1)
        return try await withCheckedThrowingContinuation { continuation in
            queue.async { [self] in
                defer { add(work: -1) }
                do {
                    try check(generation)
                    try file.seek(toOffset: offset)
                    guard let data = try file.read(upToCount: Int(length)), data.count == Int(length) else {
                        throw VideoFailure.io
                    }
                    let pointer = UnsafeMutableRawPointer.allocate(byteCount: data.count, alignment: 1)
                    data.copyBytes(to: pointer.assumingMemoryBound(to: UInt8.self), count: data.count)
                    add(residents: 1)
                    let bytes = VideoBytes(bytesNoCopy: pointer, count: data.count,
                                           ensureCurrent: { try self.check(generation) }) { pointer, _ in
                        pointer.deallocate()
                        self.add(residents: -1)
                    }
                    continuation.resume(returning: bytes)
                } catch { continuation.resume(throwing: error) }
            }
        }
    }
    func close() throws { try file.close() }
}

@MainActor
private final class MPVFixtureRead: VideoRead {
    let file: MPVFixtureFile
    let generation: UInt64
    let offset: UInt64
    let length: UInt32
    let held: Bool
    var gate: CheckedContinuation<Void, Never>?
    var cancelled = false
    var entered: (() -> Void)?

    init(file: MPVFixtureFile, generation: UInt64, offset: UInt64, length: UInt32, held: Bool) {
        self.file = file; self.generation = generation; self.offset = offset; self.length = length; self.held = held
    }
    func value() async throws -> VideoBytes {
        if held {
            await withCheckedContinuation { gate = $0; entered?() }
        }
        if cancelled { throw VideoFailure.cancelled }
        let bytes = try await file.read(generation: generation, offset: offset, length: length)
        if cancelled { throw VideoFailure.cancelled }
        return bytes
    }
    func cancel() { cancelled = true }
    func release() { gate?.resume(); gate = nil }
}

@MainActor
private final class MPVFixtureBridge: VideoBridge {
    let file: MPVFixtureFile
    var size: UInt64 { file.size }
    var generation: UInt64 = 0
    var sequence: UInt64 = 0
    var holdGeneration: UInt64?
    var heldRead: MPVFixtureRead?
    var events: [(request: VideoRequest, event: VideoEvent)] = []
    var maximumRead: UInt32 = 0

    init(file: MPVFixtureFile) { self.file = file }
    func read(generation: UInt64, offset: UInt64, length: UInt32) throws -> any VideoRead {
        guard generation == self.generation else { throw VideoFailure.stale }
        maximumRead = max(maximumRead, length)
        let read = MPVFixtureRead(file: file, generation: generation, offset: offset, length: length,
                                  held: generation == holdGeneration && heldRead == nil)
        if read.held { read.entered = { [weak self, weak read] in self?.heldRead = read } }
        return read
    }
    func reserveFrame(generation: UInt64, bytes: UInt64) throws -> any VideoAllocation { throw VideoFailure.unsupported }
    func drain(includeResident: Bool) async -> VideoCloseResult {
        while !file.drained(includeResident: includeResident) { try? await Task.sleep(for: .milliseconds(2)) }
        return VideoCloseResult(drained: true)
    }
    func report(_ event: VideoEvent, for request: VideoRequest) throws {
        guard request.generation == generation, request.sequence == sequence else { throw VideoFailure.stale }
        switch event {
        case let .playback(_, position, _), let .seeked(position), let .frameAvailable(position):
            // Keep the same strict position boundary as the real Rust bridge.
            guard position <= UInt64(Int64.max), duration.map({ position <= $0 }) ?? true else {
                throw VideoFailure.invalidInput
            }
        default: break
        }
        events.append((request, event))
    }
    func classify(_ error: any Error) -> VideoFailure { error as? VideoFailure ?? .io }
    func apply(_ backend: MPVVideoBackend, sequence: UInt64, generation: UInt64,
               intent: VideoRequest.Intent = .playing, seek: UInt64? = nil, rate: Double = 1) {
        self.generation = generation
        self.sequence = sequence
        file.setGeneration(generation)
        backend.apply(VideoRequest(sequence: sequence, generation: generation, intent: intent,
                                   seekMicroseconds: seek, rate: rate, audioTrack: nil, subtitleTrack: nil))
    }
    func playback(sequence expected: UInt64) -> (phase: VideoEvent.Phase, position: UInt64, rate: Double, selectedRate: Double)? {
        for (request, event) in events.reversed() where request.sequence == expected {
            if case let .playback(phase, position, rate) = event { return (phase, position, rate, request.rate) }
        }
        return nil
    }
    func hasSeek(_ generation: UInt64) -> Bool {
        events.contains { request, event in
            if case .seeked = event { return request.generation == generation }
            return false
        }
    }
    func hasFrame(_ generation: UInt64) -> Bool {
        events.contains { request, event in
            if case .frameAvailable = event { return request.generation == generation }
            return false
        }
    }
    var ended: Bool {
        events.contains { request, event in
            if case .playback(.ended, _, _) = event { return request.generation == generation }
            return false
        }
    }
    var duration: UInt64? {
        for (_, event) in events {
            if case let .opened(capabilities) = event { return capabilities.durationMicroseconds }
        }
        return nil
    }
}

@MainActor
final class MPVNativePlaybackContracts: XCTestCase {
    private func waitFor(_ description: String, timeout: Duration = .seconds(20),
                         predicate: () -> Bool) async throws {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: timeout)
        while !predicate(), clock.now < deadline { try await Task.sleep(for: .milliseconds(10)) }
        if !predicate() {
            XCTFail("Timed out: \(description)")
            throw VideoFailure.backend
        }
    }

    func testActualNativeABCAndEOFReload() async throws {
        guard let path = ProcessInfo.processInfo.environment["WEFT_MPV_CONTRACT_FILE"] else {
            throw XCTSkip("Central queue must supply a pinned H.264 or High10 fixture; this is not a product PASS.")
        }
        let file = try MPVFixtureFile(url: URL(fileURLWithPath: path))
        let bridge = MPVFixtureBridge(file: file)
        let backend = MPVVideoBackend(bridge: bridge)
        let window = UIWindow(frame: CGRect(x: 0, y: 0, width: 640, height: 480))
        let controller = UIViewController()
        window.rootViewController = controller
        controller.loadViewIfNeeded()
        backend.layer.frame = controller.view.bounds
        controller.view.layer.addSublayer(backend.layer)
        window.makeKeyAndVisible()
        controller.view.layoutIfNeeded()
        backend.layer.frame = controller.view.bounds
        var operationError: (any Error)?
        do {
            bridge.apply(backend, sequence: 1, generation: 1)
            try await waitFor("A opened and rendered") { bridge.hasFrame(1) && bridge.duration != nil }
            let duration = try XCTUnwrap(bridge.duration)
            XCTAssertGreaterThan(duration, 1_000_000)
            // Keep the generation/source unchanged: effective pause must not
            // overwrite the selected multiplier or require a media reload.
            bridge.apply(backend, sequence: 2, generation: 1, intent: .paused, rate: 1.5)
            try await waitFor("actual pause reports zero at selected 1.5x") {
                guard let playback = bridge.playback(sequence: 2), case .paused = playback.phase else { return false }
                return playback.rate == 0
            }
            let paused = try XCTUnwrap(bridge.playback(sequence: 2))
            XCTAssertEqual(paused.selectedRate, 1.5)
            bridge.apply(backend, sequence: 3, generation: 1, rate: 1.5)
            try await waitFor("actual resume preserves 1.5x and advances position") {
                guard let playback = bridge.playback(sequence: 3), case .playing = playback.phase else { return false }
                return playback.rate == 1.5 && playback.position > paused.position
            }
            XCTAssertEqual(bridge.playback(sequence: 3)?.selectedRate, 1.5)
            bridge.holdGeneration = 2
            bridge.apply(backend, sequence: 4, generation: 2, seek: duration / 3)
            try await waitFor("B accepted an actual stream read") { bridge.heldRead != nil }
            bridge.apply(backend, sequence: 5, generation: 3, seek: duration / 2)
            bridge.heldRead?.release()
            try await waitFor("C seeked and rendered after cancelling B") { bridge.hasSeek(3) && bridge.hasFrame(3) }
            XCTAssertFalse(bridge.hasSeek(2))
            bridge.apply(backend, sequence: 6, generation: 4, seek: duration > 100_000 ? duration - 100_000 : 0)
            try await waitFor("real EOF") { bridge.ended }
            let eof = try XCTUnwrap(bridge.playback(sequence: 6))
            XCTAssertLessThanOrEqual(eof.position, duration)
            XCTAssertEqual(eof.rate, 0)
            XCTAssertEqual(eof.selectedRate, 1)
            bridge.apply(backend, sequence: 7, generation: 5, seek: duration / 4)
            try await waitFor("EOF-to-new-generation seek and render") { bridge.hasSeek(5) && bridge.hasFrame(5) }
            XCTAssertLessThanOrEqual(bridge.maximumRead, 256 * 1024)
            for (_, event) in bridge.events {
                if case let .failed(failure) = event { XCTFail("Unexpected failure: \(failure)") }
                if case .unsupported = event { XCTFail("Fixture unsupported by this actual candidate") }
            }
        } catch { operationError = error }
        // Always close the real native owner, even when an earlier assertion or
        // wait failed. No forced process exit, file deletion or detached cleanup.
        bridge.heldRead?.release()
        bridge.apply(backend, sequence: 8, generation: 6, intent: .closed)
        let close = await backend.waitUntilClosed()
        XCTAssertTrue(close.acknowledged)
        XCTAssertTrue(close.result.drained)
        XCTAssertNil(close.result.firstError)
        XCTAssertTrue(close.result.cleanupErrors.isEmpty)
        XCTAssertEqual(close.result.omittedCleanupErrors, 0)
        let repeatedClose = await backend.waitUntilClosed()
        XCTAssertEqual(close, repeatedClose)
        XCTAssertTrue(file.drained(includeResident: true))
        backend.layer.removeFromSuperlayer()
        window.isHidden = true
        try file.close()
        if let operationError { throw operationError }
    }

    func testActualNativeZeroSizeLayerAttachesRendersAndCloses() async throws {
        guard let path = ProcessInfo.processInfo.environment["WEFT_MPV_CONTRACT_FILE"] else {
            throw XCTSkip("Central queue must supply a pinned H.264 or High10 fixture; this is not a product PASS.")
        }
        let file = try MPVFixtureFile(url: URL(fileURLWithPath: path))
        let bridge = MPVFixtureBridge(file: file)
        let backend = MPVVideoBackend(bridge: bridge)
        let window = UIWindow(frame: CGRect(x: 0, y: 0, width: 640, height: 480))
        let controller = UIViewController()
        window.rootViewController = controller
        controller.loadViewIfNeeded()
        var operationError: (any Error)?
        do {
            // Actual Opened/Paused before attachment forces EGL surface creation
            // at zero size; no scheduling delay or renderer stub sets this up.
            XCTAssertEqual(backend.layer.bounds.size, .zero)
            XCTAssertNil(backend.layer.superlayer)
            bridge.apply(backend, sequence: 1, generation: 1, intent: .paused)
            try await waitFor("opened and paused with an unattached zero-size layer") {
                guard bridge.duration != nil, let playback = bridge.playback(sequence: 1),
                      case .paused = playback.phase else { return false }
                return playback.rate == 0
            }
            XCTAssertEqual(backend.layer.bounds.size, .zero)
            XCTAssertNil(backend.layer.superlayer)
            XCTAssertFalse(bridge.hasFrame(1))

            backend.layer.contentsScale = window.screen.scale
            backend.layer.frame = controller.view.bounds
            controller.view.layer.addSublayer(backend.layer)
            window.makeKeyAndVisible()
            controller.view.layoutIfNeeded()
            backend.layer.frame = controller.view.bounds
            XCTAssertGreaterThan(backend.layer.bounds.width, 0)
            XCTAssertGreaterThan(backend.layer.bounds.height, 0)
            XCTAssertTrue(backend.layer.superlayer === controller.view.layer)
            XCTAssertTrue(controller.view.window === window)
            XCTAssertFalse(window.isHidden)
            // Keep the same native owner, source and generation. Its first real
            // draw must recover the existing surface, without a media reload.
            bridge.apply(backend, sequence: 2, generation: 1)
            try await waitFor("real frame and playback after zero-size attachment") {
                guard let playback = bridge.playback(sequence: 2), case .playing = playback.phase else { return false }
                return bridge.hasFrame(1) && playback.position > 300_000 && playback.rate == 1
            }
            XCTAssertFalse(bridge.hasSeek(1))
            XCTAssertLessThanOrEqual(bridge.maximumRead, 256 * 1024)
            for (_, event) in bridge.events {
                if case let .failed(failure) = event { XCTFail("Unexpected failure: \(failure)") }
                if case .unsupported = event { XCTFail("Fixture unsupported by this actual candidate") }
            }
        } catch { operationError = error }
        // Even a failed recovery must join the actual owner and preserve its
        // close report before the fixture or visible window is released.
        bridge.apply(backend, sequence: 3, generation: 2, intent: .closed)
        let close = await backend.waitUntilClosed()
        XCTAssertTrue(close.acknowledged)
        XCTAssertTrue(close.result.drained)
        XCTAssertNil(close.result.firstError)
        XCTAssertTrue(close.result.cleanupErrors.isEmpty)
        XCTAssertEqual(close.result.omittedCleanupErrors, 0)
        let repeatedClose = await backend.waitUntilClosed()
        XCTAssertEqual(close, repeatedClose)
        XCTAssertTrue(file.drained(includeResident: true))
        backend.layer.removeFromSuperlayer()
        window.isHidden = true
        try file.close()
        if let operationError { throw operationError }
    }

    func testActualNativeNaturalEOFClosesWithoutRejection() async throws {
        guard let path = ProcessInfo.processInfo.environment["WEFT_MPV_CONTRACT_FILE"] else {
            throw XCTSkip("Central queue must supply a pinned short H.264 or High10 fixture; this is not a product PASS.")
        }
        let file = try MPVFixtureFile(url: URL(fileURLWithPath: path))
        let bridge = MPVFixtureBridge(file: file)
        let backend = MPVVideoBackend(bridge: bridge)
        let window = UIWindow(frame: CGRect(x: 0, y: 0, width: 640, height: 480))
        let controller = UIViewController()
        window.rootViewController = controller
        controller.loadViewIfNeeded()
        backend.layer.frame = controller.view.bounds
        controller.view.layer.addSublayer(backend.layer)
        window.makeKeyAndVisible()
        controller.view.layoutIfNeeded()
        backend.layer.frame = controller.view.bounds
        var operationError: (any Error)?
        do {
            // No seek or replacement generation precedes this actual EOF.
            bridge.apply(backend, sequence: 1, generation: 1)
            try await waitFor("natural playback opened and rendered") { bridge.hasFrame(1) && bridge.duration != nil }
            let duration = try XCTUnwrap(bridge.duration)
            XCTAssertGreaterThan(duration, 1_000_000)
            try await waitFor("natural EOF in the accepted timeline") { bridge.ended }
            let eof = try XCTUnwrap(bridge.playback(sequence: 1))
            XCTAssertLessThanOrEqual(eof.position, duration)
            XCTAssertEqual(eof.rate, 0)
            XCTAssertEqual(eof.selectedRate, 1)
            XCTAssertFalse(bridge.hasSeek(1))
            for (_, event) in bridge.events {
                if case let .failed(failure) = event { XCTFail("Unexpected failure: \(failure)") }
                if case .unsupported = event { XCTFail("Fixture unsupported by this actual candidate") }
            }
        } catch { operationError = error }
        // Report rejections remain in the owner's close result. Do not erase
        // them to make resource drain or EOF look like successful cleanup.
        bridge.apply(backend, sequence: 2, generation: 2, intent: .closed)
        let close = await backend.waitUntilClosed()
        XCTAssertTrue(close.acknowledged)
        XCTAssertTrue(close.result.drained)
        XCTAssertNil(close.result.firstError)
        XCTAssertTrue(close.result.cleanupErrors.isEmpty)
        XCTAssertEqual(close.result.omittedCleanupErrors, 0)
        let repeatedClose = await backend.waitUntilClosed()
        XCTAssertEqual(close, repeatedClose)
        XCTAssertTrue(file.drained(includeResident: true))
        backend.layer.removeFromSuperlayer()
        window.isHidden = true
        try file.close()
        if let operationError { throw operationError }
    }
}
