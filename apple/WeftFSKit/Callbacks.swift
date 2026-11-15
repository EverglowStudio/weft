import Darwin
import Foundation
import os

/// Native handler lifetimes only. Rust owns all business admission and work.
/// This closes the gap between an awaited Rust result and the real SDK reply.
final class NativeCallbacks: @unchecked Sendable {
    private let lock = NSLock()
    private var stopping = false
    private static let capacity = 64
    private static let log = Logger(subsystem: "studio.everglow.weft.fskit", category: "MountResource")
    private var active = 0
    // One reclaim runs through native retirement and the exact Rust cleanup.
    // Waiting callbacks have not touched the FSItem yet.
    private var reclaiming = false
    private var reclaimQueue: [CheckedContinuation<Bool, Never>] = []
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func admit(publisherPossible: Bool = false) throws -> NativeCallbackLease {
        lock.lock()
        defer { lock.unlock() }
        guard publisherPossible || !stopping else { throw fsError(ENODEV) }
        guard active < Self.capacity else {
            Self.log.error("source=swift_callbacks errno=16 a=\(Self.capacity) b=\(Self.capacity)")
            throw fsError(EBUSY)
        }
        active += 1
        return NativeCallbackLease(owner: self, ordinaryAllowed: !stopping, reclaim: false)
    }

    /// FSKit can reclaim during drain. Ordinary saturation must not prevent
    /// releasing an existing native owner. Once admitted, this cleanup belongs
    /// to the volume; cancellation of the observing task does not withdraw it.
    func admitReclaim() async throws -> NativeCallbackLease {
        let admitted = await withCheckedContinuation { continuation in
            lock.lock()
            if !reclaiming {
                reclaiming = true
                lock.unlock()
                continuation.resume(returning: true)
            } else if reclaimQueue.count < Self.capacity - 1 {
                reclaimQueue.append(continuation)
                lock.unlock()
            } else {
                lock.unlock()
                continuation.resume(returning: false)
            }
        }
        guard admitted else {
            Self.log.error("source=swift_reclaim errno=16 a=\(Self.capacity) b=\(Self.capacity)")
            throw fsError(EBUSY)
        }
        return NativeCallbackLease(owner: self, ordinaryAllowed: false, reclaim: true)
    }

    func stopOrdinary() {
        lock.lock()
        stopping = true
        lock.unlock()
    }

    func drain() async {
        await withCheckedContinuation { continuation in
            lock.lock()
            if active == 0 && !reclaiming {
                lock.unlock()
                continuation.resume()
            } else {
                waiters.append(continuation)
                lock.unlock()
            }
        }
    }

    fileprivate func finish(reclaim: Bool) {
        lock.lock()
        if reclaim {
            if !reclaimQueue.isEmpty {
                let next = reclaimQueue.removeFirst()
                // The lane remains occupied across handoff: drain cannot see
                // a gap between the completed reclaim and an admitted waiter.
                lock.unlock()
                next.resume(returning: true)
                return
            }
            reclaiming = false
        } else {
            active -= 1
        }
        let drained = active == 0 && !reclaiming
        let ready = drained ? waiters : []
        if drained { waiters.removeAll() }
        lock.unlock()
        for waiter in ready { waiter.resume() }
    }
}

final class NativeCallbackLease: @unchecked Sendable {
    let ordinaryAllowed: Bool
    private let owner: NativeCallbacks
    private let reclaim: Bool
    private let lock = NSLock()
    private var finished = false

    fileprivate init(owner: NativeCallbacks, ordinaryAllowed: Bool, reclaim: Bool) {
        self.reclaim = reclaim
        self.owner = owner
        self.ordinaryAllowed = ordinaryAllowed
    }

    func finish() {
        lock.lock()
        let shouldFinish = !finished
        finished = true
        lock.unlock()
        if shouldFinish { owner.finish(reclaim: reclaim) }
    }

    deinit { finish() }
}
