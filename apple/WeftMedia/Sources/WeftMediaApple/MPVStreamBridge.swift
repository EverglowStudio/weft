import Foundation
@preconcurrency import WeftMediaMPV

/// Immutable submission fields cross to MainActor. Mutable completion fields are
/// accessed only under the registry condition. A slot never contains a C buffer.
final class MPVReadSlot: @unchecked Sendable {
    let id = makeUUIDv7()
    let cookie: MPVStreamCookie
    let epoch: UInt64
    let offset: UInt64
    let length: UInt32
    var result: Result<VideoBytes, VideoFailure>?
    var taskFinished = false
    var callbackFinished = false
    var cancelDelivered = false

    init(cookie: MPVStreamCookie, epoch: UInt64, offset: UInt64, length: UInt32) {
        self.cookie = cookie
        self.epoch = epoch
        self.offset = offset
        self.length = length
    }
}

/// NSCondition protects all cursor/slot state. Only mpv's read callback waits.
/// The atomic flag makes cancellation sticky before the asynchronous broadcaster
/// obtains the condition; its broadcast then cannot pass a not-yet-waiting reader.
final class MPVStreamRegistry: NSObject, WFTMPVStreamProvider, @unchecked Sendable {
    static let maximumCookies = 4
    static let maximumSlots = 4
    static let blockBytes: UInt64 = 256 * 1024
    let size: UInt64
    private let condition = NSCondition()
    private let wakeQueue = DispatchQueue(label: "weft.mpv.cancel-wakeup")
    private let wake: DispatchSourceUserDataAdd
    private var cookies: [UUID: MPVStreamCookie] = [:]
    private var slots: [UUID: MPVReadSlot] = [:]
    private var accepting = true
    private var prepared: (token: String, generation: UInt64)?
    private var cancellationDeliveries = 0
    private var taskWaiters: [CheckedContinuation<Void, Never>] = []
    private let onRead: @Sendable (MPVReadSlot, MPVStreamRegistry) -> Void
    private let onCancel: @Sendable ([UUID], MPVStreamRegistry) -> Void
    private let onCopyFailure: @Sendable (any Error, MPVReadSlot, MPVStreamRegistry) -> Void

    init(size: UInt64,
         onRead: @escaping @Sendable (MPVReadSlot, MPVStreamRegistry) -> Void,
         onCancel: @escaping @Sendable ([UUID], MPVStreamRegistry) -> Void,
         onCopyFailure: @escaping @Sendable (any Error, MPVReadSlot, MPVStreamRegistry) -> Void) {
        self.size = size
        self.onRead = onRead
        self.onCancel = onCancel
        self.onCopyFailure = onCopyFailure
        wake = DispatchSource.makeUserDataAddSource(queue: wakeQueue)
        super.init()
        wake.setEventHandler { [weak self] in self?.deliverCancellation() }
        wake.resume()
    }

    /// Called for an authoritative generation, independently of demux progress.
    /// A retired cookie is never rebound or resurrected. Native control actively
    /// stops/reloads the same owner with this new opaque token.
    func prepare(generation: UInt64) -> String {
        condition.lock()
        if let prepared, prepared.generation == generation {
            condition.unlock()
            return prepared.token
        }
        let token = "weft-media://\(makeSecretTokenHex())"
        prepared = (token, generation)
        let retired = Array(cookies.values)
        condition.unlock()
        for cookie in retired { cookie.cancel() }
        return token
    }

    func open(token: String) -> (any WFTMPVStream)? {
        condition.lock()
        defer { condition.unlock() }
        guard accepting, size > 0, size <= UInt64(Int64.max),
              let prepared, token == prepared.token, cookies.count < Self.maximumCookies else { return nil }
        let cookie = MPVStreamCookie(registry: self, generation: prepared.generation)
        cookies[cookie.id] = cookie
        return cookie
    }

    func stopAdmission() {
        condition.lock()
        accepting = false
        let active = Array(cookies.values)
        condition.unlock()
        for cookie in active { cookie.cancel() }
    }

    // No condition lock, actor hop, allocation, Rust FFI or join in cancel_fn.
    fileprivate func wakeCancellation() { wake.add(data: 1) }

    private func deliverCancellation() {
        condition.lock()
        var ids: [UUID] = []
        for slot in slots.values where !isCurrentLocked(slot) && !slot.cancelDelivered {
            slot.cancelDelivered = true
            ids.append(slot.id)
        }
        if !ids.isEmpty { cancellationDeliveries += 1 }
        condition.broadcast()
        condition.unlock()
        if !ids.isEmpty { onCancel(ids, self) }
    }

    func cancellationDelivered() {
        condition.lock()
        cancellationDeliveries -= 1
        let waiters = takeTaskWaiters()
        condition.unlock()
        for waiter in waiters { waiter.resume() }
    }

    func isCurrent(_ slot: MPVReadSlot) -> Bool {
        condition.lock()
        defer { condition.unlock() }
        return isCurrentLocked(slot)
    }

    private func isCurrentLocked(_ slot: MPVReadSlot) -> Bool {
        accepting && !slot.cookie.flag.cancelled && !slot.cookie.closed &&
            prepared?.generation == slot.cookie.generation && slot.cookie.epoch == slot.epoch
    }

    func finish(_ slot: MPVReadSlot, result: Result<VideoBytes, VideoFailure>) {
        condition.lock()
        // The argument retains bytes outside the lock even when this result is
        // already late. Releasing a Rust lease never occurs under our condition.
        if isCurrentLocked(slot), !slot.callbackFinished { slot.result = result }
        slot.taskFinished = true
        let released = pruneLocked(slot)
        condition.broadcast()
        let waiters = takeTaskWaiters()
        condition.unlock()
        withExtendedLifetime(released) {}
        for waiter in waiters { waiter.resume() }
    }

    fileprivate func read(_ cookie: MPVStreamCookie, into buffer: UnsafeMutableRawPointer,
                          capacity: UInt64) -> Int64 {
        condition.lock()
        cookie.callbacks += 1
        while accepting && !cookie.flag.cancelled && !cookie.closed &&
            (slots.count >= Self.maximumSlots || slots.values.contains { $0.cookie === cookie }) {
            condition.wait()
        }
        guard accepting, !cookie.flag.cancelled, !cookie.closed, cookie.cursor <= size else {
            leaveCallbackLocked(cookie)
            condition.unlock()
            return -1
        }
        if cookie.cursor == size {
            leaveCallbackLocked(cookie)
            condition.unlock()
            return 0
        }
        guard capacity > 0 else {
            leaveCallbackLocked(cookie)
            condition.unlock()
            return -1 // zero capacity away from EOF must not fabricate EOF
        }
        let length = UInt32(min(capacity, Self.blockBytes, size - cookie.cursor))
        let slot = MPVReadSlot(cookie: cookie, epoch: cookie.epoch, offset: cookie.cursor, length: length)
        slots[slot.id] = slot
        condition.unlock()
        onRead(slot, self)
        condition.lock()
        while slot.result == nil && isCurrentLocked(slot) { condition.wait() }
        let result = slot.result
        slot.result = nil
        let current = isCurrentLocked(slot)
        condition.unlock()

        // SAFETY: mpv lends buffer for this callback only. The async reader has
        // returned an owned immutable value, never this pointer. No lock crosses
        // ensureCurrent (Rust FFI) or memcpy. Capacity is clamped before Int casts.
        var copied: Int64 = -1
        var copyFailure: (any Error)?
        if current, let result, case let .success(bytes) = result {
            do {
                copied = Int64(try bytes.copy(into: UnsafeMutableRawBufferPointer(start: buffer, count: Int(length)),
                                             count: Int(length)))
            } catch {
                // Stale/current-check rejection cannot return a positive count.
                // The Rust owner retains source failures; normal invalidation is
                // not converted into another Failed/close error here.
                copied = -1
                copyFailure = error
            }
        }
        condition.lock()
        if !isCurrentLocked(slot) { copied = -1 }
        if copied > 0 { cookie.cursor = slot.offset + UInt64(copied) }
        // Keep this same slot charged until MainActor has classified the current
        // check failure and stopped its native load if it was invalidated.
        // The borrowed buffer remains only on this blocked callback stack.
        if copyFailure != nil { slot.taskFinished = false }
        condition.unlock()
        if let copyFailure { onCopyFailure(copyFailure, slot, self) }
        condition.lock()
        if copyFailure != nil {
            while !slot.taskFinished && isCurrentLocked(slot) { condition.wait() }
        }
        slot.callbackFinished = true
        let released = pruneLocked(slot)
        leaveCallbackLocked(cookie)
        let waiters = takeTaskWaiters()
        condition.broadcast()
        condition.unlock()
        withExtendedLifetime((result, released)) {}
        for waiter in waiters { waiter.resume() }
        return copied
    }

    fileprivate func seek(_ cookie: MPVStreamCookie, to offset: Int64) -> Int64 {
        condition.lock()
        defer { condition.unlock() }
        guard accepting, !cookie.flag.cancelled, !cookie.closed,
              offset >= 0, UInt64(offset) <= size else { return -1 }
        // A concurrent old read may finish, but cannot overwrite this cursor.
        cookie.epoch &+= 1
        cookie.cursor = UInt64(offset)
        condition.broadcast()
        wake.add(data: 1)
        return offset
    }

    fileprivate func closed(_ cookie: MPVStreamCookie) {
        cookie.cancel()
        condition.lock()
        cookie.closed = true
        pruneCookieLocked(cookie)
        condition.broadcast()
        condition.unlock()
    }

    private func leaveCallbackLocked(_ cookie: MPVStreamCookie) {
        cookie.callbacks -= 1
        pruneCookieLocked(cookie)
    }

    private func pruneCookieLocked(_ cookie: MPVStreamCookie) {
        if cookie.closed && cookie.callbacks == 0 && !slots.values.contains(where: { $0.cookie === cookie }) {
            cookies.removeValue(forKey: cookie.id)
        }
    }

    private func pruneLocked(_ slot: MPVReadSlot) -> MPVReadSlot? {
        guard slot.taskFinished && slot.callbackFinished else { return nil }
        let removed = slots.removeValue(forKey: slot.id)
        pruneCookieLocked(slot.cookie)
        return removed
    }

    private func takeTaskWaiters() -> [CheckedContinuation<Void, Never>] {
        guard slots.isEmpty, cancellationDeliveries == 0 else { return [] }
        let result = taskWaiters
        taskWaiters.removeAll()
        return result
    }

    /// Native terminate_destroy must precede the final registry receipt. A failed
    /// native close still joins admitted tasks, but retains live registration.
    func joinTasks() async {
        await withCheckedContinuation { continuation in
            condition.lock()
            if slots.isEmpty && cancellationDeliveries == 0 {
                condition.unlock()
                continuation.resume()
            } else {
                taskWaiters.append(continuation)
                condition.unlock()
            }
        }
    }

    var fullyDrained: Bool {
        condition.lock()
        defer { condition.unlock() }
        return !accepting && cookies.isEmpty && slots.isEmpty && cancellationDeliveries == 0
    }

    func finishWakeups() async {
        // No native callbacks remain. This barrier also consumes a wake queued by
        // the final close_fn before the owner can release the registry/provider.
        await withCheckedContinuation { continuation in
            wake.setCancelHandler { continuation.resume() }
            wake.cancel()
        }
    }
}

final class MPVStreamCookie: NSObject, WFTMPVStream, @unchecked Sendable {
    let id = makeUUIDv7()
    let generation: UInt64
    let flag = WFTMPVCancelFlag()
    private let registry: MPVStreamRegistry
    fileprivate var cursor: UInt64 = 0
    fileprivate var epoch: UInt64 = 0
    fileprivate var callbacks = 0
    fileprivate var closed = false

    init(registry: MPVStreamRegistry, generation: UInt64) {
        self.registry = registry
        self.generation = generation
    }

    func read(into buffer: UnsafeMutableRawPointer, capacity: UInt64) -> Int64 {
        registry.read(self, into: buffer, capacity: capacity)
    }
    func seek(to offset: Int64) -> Int64 { registry.seek(self, to: offset) }
    func streamSize() -> Int64 { Int64(registry.size) }
    func cancel() { if flag.cancel() { registry.wakeCancellation() } }
    func close() { registry.closed(self) }
}

private func makeUUIDv7() -> UUID {
    var rng = SystemRandomNumberGenerator()
    let randA = rng.next()
    let randB = rng.next()
    let unixMs = UInt64(max(0, Date().timeIntervalSince1970 * 1000.0))
    return UUID(uuid: (
        UInt8((unixMs >> 40) & 0xff),
        UInt8((unixMs >> 32) & 0xff),
        UInt8((unixMs >> 24) & 0xff),
        UInt8((unixMs >> 16) & 0xff),
        UInt8((unixMs >> 8) & 0xff),
        UInt8(unixMs & 0xff),
        0x70 | UInt8(randA & 0x0f),
        UInt8((randA >> 8) & 0xff),
        0x80 | UInt8(randB & 0x3f),
        UInt8((randB >> 8) & 0xff),
        UInt8((randB >> 16) & 0xff),
        UInt8((randB >> 24) & 0xff),
        UInt8((randB >> 32) & 0xff),
        UInt8((randB >> 40) & 0xff),
        UInt8((randB >> 48) & 0xff),
        UInt8((randB >> 56) & 0xff)
    ))
}

private func makeSecretTokenHex() -> String {
    var rng = SystemRandomNumberGenerator()
    return (0..<4).map { _ in String(format: "%016llx", rng.next()) }.joined()
}

/// This is the only adapter that invokes the existing MainActor Rust bridge.
/// All waiting here suspends tasks; no cooperative executor thread is blocked.
@MainActor
final class MPVReadCoordinator {
    private let bridge: any VideoBridge
    private var reads: [UUID: any VideoRead] = [:]
    var localFailure: ((VideoFailure, UInt64) -> Void)?
    var stopInvalidatedGeneration: ((UInt64) async -> Void)?

    init(bridge: any VideoBridge) { self.bridge = bridge }

    func serve(_ slot: MPVReadSlot, registry: MPVStreamRegistry) async {
        while registry.isCurrent(slot) {
            do {
                let read = try bridge.read(generation: slot.cookie.generation, offset: slot.offset, length: slot.length)
                reads[slot.id] = read
                let bytes = try await read.value()
                reads.removeValue(forKey: slot.id)
                guard bytes.count == Int(slot.length) else {
                    if registry.isCurrent(slot) { localFailure?(.io, slot.cookie.generation) }
                    registry.finish(slot, result: .failure(.io))
                    return
                }
                registry.finish(slot, result: .success(bytes))
                return
            } catch {
                reads.removeValue(forKey: slot.id)
                let failure = bridge.classify(error)
                if failure == .busy, registry.isCurrent(slot) {
                    // Capacity pressure stays in the same bounded slot/task.
                    try? await Task.sleep(for: .milliseconds(10))
                    continue
                }
                // The bridge retains its source failure; normal invalidation
                // is not a local platform failure. Neither is evidence of the
                // cause of an independent native END_FILE error.
                if [.cancelled, .stale, .closed].contains(failure), registry.isCurrent(slot) {
                    await stopInvalidatedGeneration?(slot.cookie.generation)
                }
                registry.finish(slot, result: .failure(failure))
                return
            }
        }
        registry.finish(slot, result: .failure(.cancelled))
    }

    func cancel(_ ids: [UUID]) {
        for id in ids { reads[id]?.cancel() }
    }

    func copyFailed(_ error: any Error, slot: MPVReadSlot, registry: MPVStreamRegistry) async {
        let failure = bridge.classify(error)
        if [.cancelled, .stale, .closed].contains(failure), registry.isCurrent(slot) {
            await stopInvalidatedGeneration?(slot.cookie.generation)
        }
        if ![.cancelled, .stale, .closed, .busy].contains(failure) {
            localFailure?(failure, slot.cookie.generation)
        }
        registry.finish(slot, result: .failure(failure))
    }
}
