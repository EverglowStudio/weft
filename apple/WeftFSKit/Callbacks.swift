import Darwin
import Foundation
import os

private enum NativeCallbackLane {
    case metadata
    case read
    case close
    case reclaim
}

/// Native handler lifetimes only. Rust owns all business admission and work.
/// This closes the gap between an awaited Rust result and the real SDK reply.
final class NativeCallbacks: @unchecked Sendable {
    static let metadataCapacity = 128
    static let readCapacity = 64
    static let maxConcurrentReclaims = 8
    static let maxQueuedReclaims = 4096

    private let lock = NSLock()
    private var stopping = false
    private static let log = Logger(subsystem: "studio.everglow.weft.fskit", category: "MountResource")
    private var activeMetadata = 0
    private var activeReads = 0
    private var activeCloses = 0
    // Bounded concurrent reclaims run through native retirement and exact Rust
    // cleanup while XNU bursts wait cleanly in the bounded queue without touching FSItems.
    private var activeReclaims = 0
    private var reclaimQueue: [CheckedContinuation<Bool, Never>?] = []
    private var reclaimQueueHead = 0
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func admit(publisherPossible: Bool = false) throws -> NativeCallbackLease {
        lock.lock()
        defer { lock.unlock() }
        guard publisherPossible || !stopping else { throw fsError(ENODEV) }
        guard activeMetadata < Self.metadataCapacity else {
            Self.log.error("source=swift_callbacks errno=16 a=\(Self.metadataCapacity) b=\(Self.metadataCapacity)")
            throw fsError(EBUSY)
        }
        activeMetadata += 1
        return NativeCallbackLease(owner: self, ordinaryAllowed: !stopping, lane: .metadata)
    }

    /// Data reads use a dedicated lane so saturated thumbnail or media reads
    /// never block fast metadata callbacks or Finder directory switching.
    func admitRead() throws -> NativeCallbackLease {
        lock.lock()
        defer { lock.unlock() }
        guard !stopping else { throw fsError(ENODEV) }
        guard activeReads < Self.readCapacity else {
            Self.log.error("source=swift_read_callbacks errno=16 a=\(Self.readCapacity) b=\(Self.readCapacity)")
            throw fsError(EBUSY)
        }
        activeReads += 1
        return NativeCallbackLease(owner: self, ordinaryAllowed: true, lane: .read)
    }

    /// Close runs on a dedicated non-failing lane so handle release is never
    /// dropped with EBUSY under read/metadata saturation or during teardown.
    func admitClose() -> NativeCallbackLease {
        lock.lock()
        activeCloses += 1
        let ordinaryAllowed = !stopping
        lock.unlock()
        return NativeCallbackLease(owner: self, ordinaryAllowed: ordinaryAllowed, lane: .close)
    }

    /// FSKit can reclaim during drain. Ordinary saturation must not prevent
    /// releasing an existing native owner. Once admitted, this cleanup belongs
    /// to the volume; cancellation of the observing task does not withdraw it.
    func admitReclaim() async throws -> NativeCallbackLease {
        let admitted = await withCheckedContinuation { continuation in
            lock.lock()
            if activeReclaims < Self.maxConcurrentReclaims {
                activeReclaims += 1
                lock.unlock()
                continuation.resume(returning: true)
            } else if reclaimQueue.count - reclaimQueueHead < Self.maxQueuedReclaims {
                reclaimQueue.append(continuation)
                lock.unlock()
            } else {
                lock.unlock()
                continuation.resume(returning: false)
            }
        }
        guard admitted else {
            let total = Self.maxConcurrentReclaims + Self.maxQueuedReclaims
            Self.log.error("source=swift_reclaim errno=16 a=\(total) b=\(total)")
            throw fsError(EBUSY)
        }
        return NativeCallbackLease(owner: self, ordinaryAllowed: false, lane: .reclaim)
    }

    func stopOrdinary() {
        lock.lock()
        stopping = true
        lock.unlock()
    }

    func drain() async {
        await withCheckedContinuation { continuation in
            lock.lock()
            if activeMetadata == 0 && activeReads == 0 && activeCloses == 0 && activeReclaims == 0 {
                lock.unlock()
                continuation.resume()
            } else {
                waiters.append(continuation)
                lock.unlock()
            }
        }
    }

    fileprivate func finish(lane: NativeCallbackLane) {
        lock.lock()
        switch lane {
        case .metadata:
            activeMetadata -= 1
        case .read:
            activeReads -= 1
        case .close:
            activeCloses -= 1
        case .reclaim:
            if reclaimQueueHead < reclaimQueue.count {
                let next = reclaimQueue[reclaimQueueHead]!
                reclaimQueue[reclaimQueueHead] = nil
                reclaimQueueHead += 1
                if reclaimQueueHead == reclaimQueue.count {
                    reclaimQueue.removeAll(keepingCapacity: false)
                    reclaimQueueHead = 0
                } else if reclaimQueueHead >= 256 && reclaimQueueHead * 2 >= reclaimQueue.count {
                    reclaimQueue.removeFirst(reclaimQueueHead)
                    reclaimQueueHead = 0
                }
                // The slot remains occupied across handoff: drain cannot see
                // a gap between the completed reclaim and an admitted waiter.
                lock.unlock()
                next.resume(returning: true)
                return
            }
            activeReclaims -= 1
        }
        let drained = activeMetadata == 0 && activeReads == 0 && activeCloses == 0 && activeReclaims == 0
        let ready = drained ? waiters : []
        if drained { waiters.removeAll() }
        lock.unlock()
        for waiter in ready { waiter.resume() }
    }
}

final class NativeCallbackLease: @unchecked Sendable {
    let ordinaryAllowed: Bool
    private let owner: NativeCallbacks
    private let lane: NativeCallbackLane
    private let lock = NSLock()
    private var finished = false

    fileprivate init(owner: NativeCallbacks, ordinaryAllowed: Bool, lane: NativeCallbackLane) {
        self.lane = lane
        self.owner = owner
        self.ordinaryAllowed = ordinaryAllowed
    }

    func finish() {
        lock.lock()
        let shouldFinish = !finished
        finished = true
        lock.unlock()
        if shouldFinish { owner.finish(lane: lane) }
    }

    deinit { finish() }
}
