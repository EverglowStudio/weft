import Foundation
import WeftMountBridge

/// Only the outcome and possible rollback of this one native invocation.
/// Exact host tokens and the bounded release queue remain entirely in Rust.
struct NativeReplyCompletion: @unchecked Sendable {
    let failure: MountError?
    let reclaimNativeID: UInt64?

    init(failure: MountError? = nil, reclaimNativeID: UInt64? = nil) {
        self.failure = failure
        self.reclaimNativeID = reclaimNativeID
    }

    func reclaim(using bridge: MountBridge) async throws {
        if let reclaimNativeID {
            try await bridge.reclaimItem(nativeId: reclaimNativeID)
        }
    }
}

/// Owns one real FSKit reply block. Rust retains this foreign async object until
/// its owned Begin/deliver/Complete job finishes, independently of its observer.
final class RetainedNativeReply: NativeReply, @unchecked Sendable {
    private let lock = NSLock()
    private let bridge: MountBridge
    private var body: ((CallbackDelivery) -> NativeReplyCompletion)?
    private var completion: Task<Void, Error>?

    init(bridge: MountBridge, _ body: @escaping (CallbackDelivery) -> NativeReplyCompletion) {
        self.bridge = bridge
        self.body = body
    }

    private func job(_ delivery: CallbackDelivery) -> Task<Void, Error> {
        lock.lock()
        defer { lock.unlock() }
        if let completion { return completion }
        // Move native captures out of the retained callback object. The helper
        // drops them after the actual block and all lock-scoped work returns.
        let invocation = NativeInvocation(body!)
        body = nil
        let bridge = self.bridge
        let task = Task { try await invocation.run(delivery, bridge: bridge) }
        completion = task
        return task
    }

    func deliver(delivery: CallbackDelivery) async throws {
        // Creating a Task is not drain evidence. Only its actual completion can
        // return through the generated foreign-future ABI to Rust Complete.
        try await job(delivery).value
    }

    func fail(_ error: Error) async {
        // Covers local validation/transport failure before Rust delivered a DTO.
        // If Rust already invoked this object, observe that same completion.
        do { try await deliver(delivery: .failed(error: replyFailure(error))) }
        catch { /* Rust retains the delivery outcome; never call the block twice. */ }
    }
}

private final class NativeInvocation: @unchecked Sendable {
    private var body: ((CallbackDelivery) -> NativeReplyCompletion)?

    init(_ body: @escaping (CallbackDelivery) -> NativeReplyCompletion) { self.body = body }

    func run(_ delivery: CallbackDelivery, bridge: MountBridge) async throws {
        let result = invokeAndRelease(delivery)
        // The real block, lock and SDK captures have all been released. A failed
        // result constructor may still own a specific Rust native ID to reclaim.
        try await result.reclaim(using: bridge)
        if let failure = result.failure { throw failure }
    }

    private func invokeAndRelease(_ delivery: CallbackDelivery) -> NativeReplyCompletion {
        let callback = body!
        body = nil
        return callback(delivery)
    }
}
