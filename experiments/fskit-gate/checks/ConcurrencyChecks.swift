import Dispatch
import Foundation
import FSKit

enum CheckFailure: Error { case failed(String) }
func check(_ condition: Bool, _ message: String) throws {
    if !condition { throw CheckFailure.failed(message) }
}
func wait(_ semaphore: DispatchSemaphore) throws {
    try check(semaphore.wait(timeout: .now() + 5) == .success, "Concurrency check timed out")
}
func snapshot(_ revision: UInt64, size: UInt64, parent: UInt64 = 2, links: UInt64 = 1) -> Object {
    ["id": UInt64(3), "revision": revision, "parent": parent, "kind": "file", "mode": UInt64(0o644),
     "links": links, "size": size, "version": revision]
}

final class Outcomes {
    private let lock = NSLock()
    private var failures: [String] = []
    private var events: [String] = []
    func record(_ event: String) { lock.lock(); defer { lock.unlock() }; events.append(event) }
    func run(_ body: () throws -> Void) {
        do { try body() }
        catch { lock.lock(); failures.append(String(describing: error)); lock.unlock() }
    }
    func verify() throws -> [String] {
        lock.lock(); defer { lock.unlock() }
        try check(failures.isEmpty, failures.joined(separator: "; "))
        return events
    }
}

@main
struct ConcurrencyChecks {
    static func delayedOldResponse(oldSize: UInt64, newSize: UInt64) throws {
        let cache = GateItems()
        let outcomes = Outcomes()
        let oldIOFinished = DispatchSemaphore(value: 0)
        let deliverOld = DispatchSemaphore(value: 0)
        let finished = DispatchSemaphore(value: 0)
        DispatchQueue.global().async {
            defer { finished.signal() }
            outcomes.run {
                // This old RPC has its bytes, but its Swift continuation resumes
                // only after the newer mutation response has populated attributes.
                let old = snapshot(10, size: oldSize, links: 2)
                oldIOFinished.signal()
                try wait(deliverOld)
                let attrs = try cache.attributes(old)
                try check(attrs.size == newSize, "Late response restored an old file length")
                try check(attrs.parentID.rawValue == 5 && attrs.linkCount == 1, "Late response restored old namespace attributes")
                try cache.deliver(old, make: { _, attrs in attrs }, reply: { result, error in
                    outcomes.run {
                        try check(error == nil && result?.size == newSize, "Lookup delivery ignored the revision high-water mark")
                    }
                })
            }
        }
        try wait(oldIOFinished)
        let attrs = try cache.attributes(snapshot(11, size: newSize, parent: 5))
        try check(attrs.size == newSize, "New mutation did not construct its attributes")
        deliverOld.signal()
        try wait(finished)
        _ = try outcomes.verify()
    }

    static func deliveryAndReclaim() throws {
        let cache = GateItems()
        let outcomes = Outcomes()
        let object = snapshot(1, size: 4)
        var initial: GateItem?
        try cache.deliver(object, make: { item, _ in item }, reply: { item, _ in initial = item })
        let item = try required(initial)
        let inReply = DispatchSemaphore(value: 0)
        let finishReply = DispatchSemaphore(value: 0)
        let oldDone = DispatchSemaphore(value: 0)
        let reclaimAttempted = DispatchSemaphore(value: 0)
        let reclaimDone = DispatchSemaphore(value: 0)
        let lookupAttempted = DispatchSemaphore(value: 0)
        let lookupDone = DispatchSemaphore(value: 0)
        DispatchQueue.global().async {
            defer { oldDone.signal() }
            outcomes.run {
                try cache.deliver(object, make: { found, _ in found }, reply: { found, error in
                    outcomes.run {
                        try check(error == nil && found === item, "Concurrent delivery changed the cached FSItem identity")
                        outcomes.record("old-reply-start")
                        inReply.signal()
                        try wait(finishReply)
                        outcomes.record("old-reply-end")
                    }
                })
            }
        }
        try wait(inReply)
        DispatchQueue.global().async {
            reclaimAttempted.signal()
            cache.reclaim(item)
            outcomes.record("reclaim-end")
            reclaimDone.signal()
        }
        DispatchQueue.global().async {
            lookupAttempted.signal()
            outcomes.run {
                try cache.deliver(object, make: { found, _ in found }, reply: { _, error in
                    outcomes.run { try check(error == nil, "Second lookup failed") }
                    outcomes.record("next-reply")
                })
            }
            lookupDone.signal()
        }
        try wait(reclaimAttempted)
        try wait(lookupAttempted)
        // The deliberately delayed reply is synchronous and runs under the same
        // lock as tryReclaim; no IO or await is introduced into production code.
        let reclaimBlocked = reclaimDone.wait(timeout: .now() + 0.1) == .timedOut
        let lookupBlocked = lookupDone.wait(timeout: .now() + 0.1) == .timedOut
        finishReply.signal()
        try wait(oldDone)
        if reclaimBlocked { try wait(reclaimDone) }
        if lookupBlocked { try wait(lookupDone) }
        try check(reclaimBlocked && lookupBlocked, "Reclaim or a new item delivery crossed the in-flight reply")
        let events = try outcomes.verify()
        let end = try required(events.firstIndex(of: "old-reply-end"))
        try check(end < required(events.firstIndex(of: "reclaim-end")), "Reclaim overtook delivery")
        try check(end < required(events.firstIndex(of: "next-reply")), "A second identity overtook delivery")
    }

    static func main() throws {
        try delayedOldResponse(oldSize: 4, newSize: 65536)
        try delayedOldResponse(oldSize: 65536, newSize: 3)
        try deliveryAndReclaim()
        print("P1 adapter checks passed: delayed growth/shrink responses and reply/reclaim serialization")
        print("These helper checks do not certify the kernel's real lookup/reclaim scheduling.")
    }
}
