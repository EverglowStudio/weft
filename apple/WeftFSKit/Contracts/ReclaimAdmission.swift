import Darwin
import Foundation
import FSKit
import ObjectiveC
import WeftMountBridge

// Build like DirectoryEnumeration.swift, substituting this @main source.
// A standalone process has no kernel vnode to authorize an FSItem's reclaim.
// After checking FSKit's real refusal, supply just that decision for WeftItem
// in this executable. Its retirement, bridge call and shutdown stay unchanged.
private final class KernelPermittedItem: FSItem {
    override func tryReclaim(_ block: @escaping () -> Void) -> Bool {
        block()
        return true
    }

    static func permitTestItems() {
        let selector = #selector(FSItem.tryReclaim(_:))
        let method = class_getInstanceMethod(KernelPermittedItem.self, selector)!
        precondition(class_addMethod(WeftItem.self, selector, method_getImplementation(method),
                                     method_getTypeEncoding(method)))
    }
}

private enum Event: Equatable { case entered, rejected(UInt64), detaching, detachFailed }

private class ReclaimBridge: MountBridge, @unchecked Sendable {
    let events = AsyncStream<Event>.makeStream()
    let release = AsyncStream<Void>.makeStream()
    private let lock = NSLock()
    private var retired: Set<UInt64> = []
    private var completed: Set<UInt64> = []
    private var active: UInt64?
    private(set) var detached = false

    var retiredIDs: Set<UInt64> { lock.withLock { retired } }
    var completedIDs: Set<UInt64> { lock.withLock { completed } }

    override func retireItem(nativeId: UInt64) throws {
        lock.withLock { precondition(retired.insert(nativeId).inserted, "Retired twice") }
    }

    override func reclaimItem(nativeId: UInt64) async throws {
        try Task.checkCancellation() // A queued caller may already have been cancelled.
        lock.withLock {
            precondition(retired.contains(nativeId) && active == nil)
            active = nativeId
        }
        if nativeId == 1 {
            events.continuation.yield(.entered)
            for await _ in release.stream { break }
        }
        try Task.checkCancellation() // Cancellation during the bridge await also matters.
        lock.withLock {
            precondition(active == nativeId && completed.insert(nativeId).inserted)
            active = nil
        }
    }

    override func detach() async throws {
        lock.withLock {
            precondition(!detached && active == nil && completed == retired && completed.count == 64,
                         "Shutdown crossed an accepted reclaim")
            detached = true
        }
    }
}

private final class FailingDetachBridge: ReclaimBridge, @unchecked Sendable {
    let fail = AsyncStream<Void>.makeStream()

    override func detach() async throws {
        events.continuation.yield(.detaching)
        for await _ in fail.stream { break }
        defer { events.continuation.yield(.detachFailed) }
        throw MountError.Failure(code: .io, message: "Contract detach failure")
    }
}

@main
private struct ReclaimAdmissionContract {
    static func drainsAfterDetachFailure(_ info: MountInfo) async throws -> Bool {
        let bridge = FailingDetachBridge(noHandle: .init())
        let volume = try WeftVolume(bridge: bridge, info: info, filesystemType: "weft")
        let returned = DispatchSemaphore(value: 0)
        let unmount = Task.detached {
            await volume.unmount()
            let completedAtReturn = bridge.completedIDs
            returned.signal()
            return completedAtReturn
        }

        var events = bridge.events.stream.makeAsyncIterator()
        let detaching = await events.next()
        precondition(detaching == .detaching)
        let reclaim = Task { try await volume.reclaimItem(WeftItem(fileID: 101, nativeID: 1)) }
        let entered = await events.next()
        precondition(entered == .entered && bridge.retiredIDs == [1] && bridge.completedIDs.isEmpty)
        bridge.fail.continuation.yield(())
        let failed = await events.next()
        precondition(failed == .detachFailed)

        let stillWaiting = await withCheckedContinuation { waiter in
            DispatchQueue.global().asyncAfter(deadline: .now() + .milliseconds(200)) {
                waiter.resume(returning: returned.wait(timeout: .now()) == .timedOut)
            }
        }
        bridge.release.continuation.yield(())
        try await reclaim.value
        let completedAtReturn = await unmount.value
        return stillWaiting && completedAtReturn == [1] && bridge.retiredIDs == [1]
    }

    static func main() async throws {
        // A lost queued callback or drain must fail the executable, not hang it.
        alarm(20)
        defer { alarm(0) }
        let bridge = ReclaimBridge(noHandle: .init())
        let root = Snapshot(entry: .init(occurrenceId: 2, fileId: 2, parent: 2, entryId: nil, canonicalItemId: "root",
            name: "/", kind: .directory, file: nil, linkTarget: nil, revision: 1, contentRevision: nil, present: true),
            attributes: .init(mode: 0o755, uid: 0, gid: 0, flags: 0, size: 0, allocatedSize: 0, linkCount: 2,
                accessTimeNs: 0, modifyTimeNs: 0, changeTimeNs: 0, birthTimeNs: 0, addedTimeNs: 0, backupTimeNs: 0),
            parentFileId: 2, nativeIncarnation: 2, sequence: 1, retainId: nil)
        let info = MountInfo(session: .init(mountId: "mount", sessionId: "session"), root: root,
            volumeUuid: "00000000-0000-4000-8000-000000000001", volumeName: "Contract",
            statistics: .init(blockSize: 4096, totalBytes: 0, freeBytes: 0, availableBytes: 0, totalFiles: 0, freeFiles: 0))
        let volume = try WeftVolume(bridge: bridge, info: info, filesystemType: "weft")
        let items = (1...65).map { WeftItem(fileID: UInt64(100 + $0), nativeID: UInt64($0)) }
        var ordinary = try (0..<64).map { _ in try volume.callbacks.admit() }
        do { _ = try volume.callbacks.admit(); preconditionFailure("65th ordinary callback admitted") }
        catch {
            let failure = error as NSError
            precondition(failure.domain == NSPOSIXErrorDomain && failure.code == Int(EBUSY))
        }
        try await volume.reclaimItem(WeftItem(fileID: 700, nativeID: 700))
        precondition(bridge.retiredIDs.isEmpty, "An undelivered FSItem was retired")
        KernelPermittedItem.permitTestItems()

        func start(_ item: WeftItem) -> Task<NSError?, Never> {
            Task {
                do { try await volume.reclaimItem(item); return nil }
                catch { bridge.events.continuation.yield(.rejected(item.nativeID)); return error as NSError }
            }
        }
        var events = bridge.events.stream.makeAsyncIterator()
        let first = start(items[0])
        let entry = await events.next()
        precondition(entry == .entered, "Ordinary pressure blocked the real cleanup")

        // Leave a free ordinary slot so ENODEV (not an occupied slot) observes
        // unmount's stopOrdinary before the remaining reclaims are submitted.
        ordinary.removeLast().finish()
        let unmount = Task { await volume.unmount() }
        while true {
            do { try volume.callbacks.admit().finish() }
            catch {
                let failure = error as NSError
                precondition(failure.domain == NSPOSIXErrorDomain && failure.code == Int(ENODEV))
                break
            }
            await Task.yield()
        }
        var jobs = [UInt64(1): first]
        for item in items.dropFirst() { jobs[item.nativeID] = start(item) }
        // With the first cleanup held, the first rejection proves that all 63
        // waiting slots are occupied regardless of the order tasks were scheduled.
        guard case let .rejected(excess)? = await events.next(), let refused = jobs[excess] else {
            preconditionFailure("Expected exactly one over-limit callback")
        }
        let error = await refused.value
        precondition(error?.domain == NSPOSIXErrorDomain && error?.code == Int(EBUSY))
        precondition(bridge.retiredIDs == [1], "Waiting or rejected FSItems were retired early")

        first.cancel()
        for (id, job) in jobs where id != 1 && id != excess { job.cancel() }
        for lease in ordinary { lease.finish() }
        bridge.release.continuation.yield(())
        for (id, job) in jobs where id != excess {
            let error = await job.value
            precondition(error == nil, "Accepted cleanup lost after cancellation")
        }
        await unmount.value
        precondition(bridge.detached && bridge.completedIDs == Set(jobs.keys).subtracting([excess]))

        // Retry the very same rejected FSItem; admission did not consume its tryReclaim.
        let retry = items[Int(excess) - 1]
        try await volume.reclaimItem(retry)
        precondition(bridge.completedIDs == Set(jobs.keys))
        print("FSKit reclaim admission contract passed: 64 ordinary, 64 reclaimed, 1 retry, shutdown drained")
        guard try await drainsAfterDetachFailure(info) else {
            FileHandle.standardError.write(Data("Unmount returned before the accepted reclaim finished after detach failed\n".utf8))
            exit(1)
        }
        print("FSKit failed-detach contract passed: unmount waited for one accepted reclaim")
    }
}
