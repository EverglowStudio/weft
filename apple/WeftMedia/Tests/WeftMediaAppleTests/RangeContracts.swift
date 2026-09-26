import Foundation
@preconcurrency import XCTest
@testable import WeftMediaApple

@MainActor
final class RangeContracts: XCTestCase {
    // MPV has sequential read/seek callbacks, not an all-data-to-end flag.
    // A short first read must not change the immutable end of the stream.
    func testSequentialMPVReadsReachPinnedEOFInBoundedBlocks() async throws {
        try await withStream(size: 9_000_000) { source, cookie in
            XCTAssertEqual(cookie.streamSize(), 9_000_000)
            XCTAssertEqual(cookie.seek(to: 17), 17)
            let first = await rangeRead(cookie, capacity: 1)
            XCTAssertEqual(first.count, 1)
            XCTAssertEqual(first.bytes, [0x53])
            var position: UInt64 = 18
            while position < source.size {
                let result = await rangeRead(cookie, capacity: .max)
                let expected = min(MPVStreamRegistry.blockBytes, source.size - position)
                XCTAssertEqual(result.count, Int64(expected))
                XCTAssertEqual(result.bytes, [UInt8](repeating: 0x53, count: Int(expected)))
                guard result.count == Int64(expected) else { throw VideoFailure.io }
                position += expected
            }
            let eof = await rangeRead(cookie, capacity: 1)
            XCTAssertEqual(eof.count, 0)
            XCTAssertTrue(eof.bytes.isEmpty)
            let reads = source.reads
            XCTAssertEqual(reads.first?.offset, 17)
            XCTAssertEqual(reads.first?.length, 1)
            XCTAssertEqual(reads.reduce(UInt64(0)) { $0 + UInt64($1.length) }, 9_000_000 - 17)
            XCTAssertTrue(reads.allSatisfy { $0.length > 0 && $0.length <= 256 * 1024 })
        }
    }

    func testFiniteRequestsClampOnlyAtPinnedEOF() async throws {
        try await withStream(size: 100) { source, cookie in
            let zero = await rangeRead(cookie, capacity: 0)
            XCTAssertEqual(zero.count, -1)
            XCTAssertTrue(source.reads.isEmpty)
            XCTAssertEqual(cookie.seek(to: 98), 98)
            // A rejected seek must leave the valid cursor unchanged.
            XCTAssertEqual(cookie.seek(to: 101), -1)
            XCTAssertEqual(cookie.seek(to: -1), -1)
            let tail = await rangeRead(cookie, capacity: 8)
            XCTAssertEqual(tail.count, 2)
            XCTAssertEqual(tail.bytes, [0x53, 0x53])
            XCTAssertEqual(source.reads.count, 1)
            XCTAssertEqual(source.reads.first?.offset, 98)
            XCTAssertEqual(source.reads.first?.length, 2)
            XCTAssertEqual(cookie.seek(to: 100), 100)
            let eof = await rangeRead(cookie, capacity: 0)
            XCTAssertEqual(eof.count, 0)
            XCTAssertTrue(eof.bytes.isEmpty)
            XCTAssertEqual(source.reads.count, 1)
        }
        // Native callback capacities are unsigned. Signed negative lengths no
        // longer exist; zero away from EOF is rejected above, and huge positive
        // capacities are clamped before narrowing in the sequential contract.
        let source = RangeSource(size: .max)
        let streams = source.registry()
        XCTAssertNil(streams.open(token: streams.prepare(generation: 1)))
        streams.stopAdmission()
        await streams.joinTasks()
        await streams.finishWakeups()
        XCTAssertTrue(streams.fullyDrained)
        XCTAssertTrue(source.reads.isEmpty)
    }

    // The old container-signature assertion now belongs to the real product
    // bridge: AppleVideoContracts.testContainerObservationUsesBytesNotFilename
    // requires actual MP4 and Matroska capabilities through MPV, and its corrupt
    // movie contract rejects filename-only capabilities. No parser is duplicated.
    private func withStream(size: UInt64,
                            body: @MainActor (RangeSource, MPVStreamCookie) async throws -> Void) async throws {
        let source = RangeSource(size: size)
        let streams = source.registry()
        var cookie: MPVStreamCookie?
        var failure: Error?
        do {
            let opened = try XCTUnwrap(streams.open(token: streams.prepare(generation: 1)) as? MPVStreamCookie)
            cookie = opened
            try await body(source, opened)
        } catch { failure = error }
        cookie?.close()
        streams.stopAdmission()
        await streams.joinTasks()
        await streams.finishWakeups()
        XCTAssertTrue(streams.fullyDrained)
        if let failure { throw failure }
    }
}

private final class RangeSource: @unchecked Sendable {
    struct Read: Sendable { let offset: UInt64; let length: UInt32 }
    let size: UInt64
    private let lock = NSLock()
    private var recorded: [Read] = []
    var reads: [Read] { lock.lock(); defer { lock.unlock() }; return recorded }

    init(size: UInt64) { self.size = size }

    func registry() -> MPVStreamRegistry {
        MPVStreamRegistry(size: size, onRead: { [self] slot, streams in
            lock.lock()
            recorded.append(Read(offset: slot.offset, length: slot.length))
            lock.unlock()
            let count = Int(slot.length)
            let pointer = UnsafeMutableRawPointer.allocate(byteCount: count, alignment: 1)
            pointer.initializeMemory(as: UInt8.self, repeating: 0x53, count: count)
            let bytes = VideoBytes(bytesNoCopy: pointer, count: count, ensureCurrent: {
                guard streams.isCurrent(slot) else { throw VideoFailure.stale }
            }) { pointer, _ in pointer.deallocate() }
            streams.finish(slot, result: .success(bytes))
        }, onCancel: { _, streams in streams.cancellationDelivered() }, onCopyFailure: { error, slot, streams in
            streams.finish(slot, result: .failure(error as? VideoFailure ?? .io))
        })
    }
}

private struct RangeReadResult: Sendable { let count: Int64; let bytes: [UInt8] }

// The production stream callback blocks only a native thread. Keep that same
// boundary here; never block MainActor or a cooperative Swift task executor.
private func rangeRead(_ cookie: MPVStreamCookie, capacity: UInt64) async -> RangeReadResult {
    await withCheckedContinuation { continuation in
        DispatchQueue.global().async {
            let count = max(1, Int(min(capacity, MPVStreamRegistry.blockBytes)))
            let pointer = UnsafeMutableRawPointer.allocate(byteCount: count, alignment: 1)
            defer { pointer.deallocate() }
            let read = cookie.read(into: pointer, capacity: capacity)
            let bytes = read > 0 ? Array(UnsafeRawBufferPointer(start: pointer, count: Int(read))) : []
            continuation.resume(returning: RangeReadResult(count: read, bytes: bytes))
        }
    }
}
