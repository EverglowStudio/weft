import Darwin
import Foundation

/// Native handler lifetimes only. Rust owns all business admission and work.
/// This closes the gap between an awaited Rust result and the real SDK reply.
final class NativeCallbacks: @unchecked Sendable {
    private let lock = NSLock()
    private var stopping = false
    private var active = 0
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func admit(publisherPossible: Bool = false) throws -> NativeCallbackLease {
        lock.lock()
        defer { lock.unlock() }
        guard publisherPossible || !stopping else { throw fsError(ENODEV) }
        guard active < 64 else { throw fsError(EBUSY) }
        active += 1
        return NativeCallbackLease(owner: self, ordinaryAllowed: !stopping)
    }

    func stopOrdinary() {
        lock.lock()
        stopping = true
        lock.unlock()
    }

    func drain() async {
        await withCheckedContinuation { continuation in
            lock.lock()
            if active == 0 {
                lock.unlock()
                continuation.resume()
            } else {
                waiters.append(continuation)
                lock.unlock()
            }
        }
    }

    fileprivate func finish() {
        lock.lock()
        active -= 1
        let ready = active == 0 ? waiters : []
        if active == 0 { waiters.removeAll() }
        lock.unlock()
        for waiter in ready { waiter.resume() }
    }
}

final class NativeCallbackLease: @unchecked Sendable {
    let ordinaryAllowed: Bool
    private let owner: NativeCallbacks
    private let lock = NSLock()
    private var finished = false

    fileprivate init(owner: NativeCallbacks, ordinaryAllowed: Bool) {
        self.owner = owner
        self.ordinaryAllowed = ordinaryAllowed
    }

    func finish() {
        lock.lock()
        let shouldFinish = !finished
        finished = true
        lock.unlock()
        if shouldFinish { owner.finish() }
    }

    deinit { finish() }
}
