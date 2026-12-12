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
    private let lock = NSLock()
    private var releaseWaiters: [CheckedContinuation<Void, Never>] = []
    private var released = false
    private var retired: Set<UInt64> = []
    private var completed: Set<UInt64> = []
    private var active: Set<UInt64> = []
    private var maxObservedConcurrent = 0
    private(set) var detached = false

    var retiredIDs: Set<UInt64> { lock.withLock { retired } }
    var completedIDs: Set<UInt64> { lock.withLock { completed } }
    var peakConcurrent: Int { lock.withLock { maxObservedConcurrent } }

    func releaseHeld() {
        let waiters: [CheckedContinuation<Void, Never>] = lock.withLock {
            released = true
            let pending = releaseWaiters
            releaseWaiters.removeAll()
            return pending
        }
        for waiter in waiters { waiter.resume() }
    }

    private func waitForRelease() async {
        await withCheckedContinuation { continuation in
            let immediate = lock.withLock {
                if released { return true }
                releaseWaiters.append(continuation)
                return false
            }
            if immediate { continuation.resume() }
        }
    }

    override func retireItem(nativeId: UInt64) throws {
        lock.withLock { precondition(retired.insert(nativeId).inserted, "Retired twice") }
    }

    override func reclaimItem(nativeId: UInt64) async throws {
        try Task.checkCancellation() // A queued caller may already have been cancelled.
        lock.withLock {
            precondition(retired.contains(nativeId) && active.insert(nativeId).inserted)
            precondition(active.count <= NativeCallbacks.maxConcurrentReclaims, "Exceeded reclaim concurrency")
            maxObservedConcurrent = max(maxObservedConcurrent, active.count)
        }
        if nativeId <= UInt64(NativeCallbacks.maxConcurrentReclaims) {
            events.continuation.yield(.entered)
            await waitForRelease()
        }
        try Task.checkCancellation() // Cancellation during the bridge await also matters.
        lock.withLock {
            precondition(active.remove(nativeId) != nil && completed.insert(nativeId).inserted)
        }
    }

    override func detach() async throws {
        let expected = NativeCallbacks.maxConcurrentReclaims + NativeCallbacks.maxQueuedReclaims
        lock.withLock {
            precondition(!detached && active.isEmpty && completed == retired && completed.count == expected,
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
        throw MountError.Failure(code: .io, message: "Contract detach failure", resource: nil)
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
        bridge.releaseHeld()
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
        let totalReclaims = NativeCallbacks.maxConcurrentReclaims + NativeCallbacks.maxQueuedReclaims
        let items = (1...(totalReclaims + 1)).map { WeftItem(fileID: UInt64(100 + $0), nativeID: UInt64($0)) }
        var ordinary = try (0..<NativeCallbacks.metadataCapacity).map { _ in try volume.callbacks.admit() }
        do { _ = try volume.callbacks.admit(); preconditionFailure("129th metadata callback admitted") }
        catch {
            let failure = error as NSError
            precondition(failure.domain == NSPOSIXErrorDomain && failure.code == Int(EBUSY))
        }
        var reads = try (0..<NativeCallbacks.readCapacity).map { _ in try volume.callbacks.admitRead() }
        do { _ = try volume.callbacks.admitRead(); preconditionFailure("65th read callback admitted") }
        catch {
            let failure = error as NSError
            precondition(failure.domain == NSPOSIXErrorDomain && failure.code == Int(EBUSY))
        }
        // Close never fails with EBUSY even when metadata and read lanes are both saturated.
        let closeLease = volume.callbacks.admitClose()
        closeLease.finish()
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
        var jobs: [UInt64: Task<NSError?, Never>] = [:]
        for item in items.prefix(NativeCallbacks.maxConcurrentReclaims) {
            jobs[item.nativeID] = start(item)
        }
        for _ in 0..<NativeCallbacks.maxConcurrentReclaims {
            let entry = await events.next()
            precondition(entry == .entered, "Ordinary pressure blocked the real cleanup")
        }
        precondition(bridge.peakConcurrent == NativeCallbacks.maxConcurrentReclaims)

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
        for item in items.dropFirst(NativeCallbacks.maxConcurrentReclaims) { jobs[item.nativeID] = start(item) }
        // With all concurrent reclaim slots held, the first rejection proves that all
        // queued waiting slots are occupied regardless of task scheduling order.
        guard case let .rejected(excess)? = await events.next(), let refused = jobs[excess] else {
            preconditionFailure("Expected exactly one over-limit callback")
        }
        let error = await refused.value
        precondition(error?.domain == NSPOSIXErrorDomain && error?.code == Int(EBUSY))
        let activeSet = Set((1...NativeCallbacks.maxConcurrentReclaims).map(UInt64.init))
        precondition(bridge.retiredIDs == activeSet, "Waiting or rejected FSItems were retired early")

        for (id, job) in jobs where id != excess { job.cancel() }
        for lease in ordinary { lease.finish() }
        for lease in reads { lease.finish() }
        bridge.releaseHeld()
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
        print("FSKit reclaim admission contract passed: \(NativeCallbacks.metadataCapacity) metadata, \(NativeCallbacks.readCapacity) reads, \(totalReclaims) reclaimed, 1 retry, shutdown drained")
        guard try await drainsAfterDetachFailure(info) else {
            FileHandle.standardError.write(Data("Unmount returned before the accepted reclaim finished after detach failed\n".utf8))
            exit(1)
        }
        print("FSKit failed-detach contract passed: unmount waited for one accepted reclaim")
    }
}
