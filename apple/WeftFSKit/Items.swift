import Darwin
import FSKit
import Foundation
import WeftMountBridge

final class WeftItem: FSItem {
    let fileID: UInt64
    let nativeID: UInt64

    init(fileID: UInt64, nativeID: UInt64) {
        self.fileID = fileID
        self.nativeID = nativeID
        super.init()
    }
}

/// The only Swift map contains native FSItem objects keyed by Rust native ID.
/// Rust owns incarnation selection and alias sharing, never a Swift version map.
final class WeftItems: @unchecked Sendable {
    // Every field below is populated by nativeAttributesLocked from one selected snapshot.
    static let supportedAttributes: FSItem.Attribute = [
        .type, .mode, .linkCount, .uid, .gid, .flags, .size, .allocSize, .fileID, .parentID,
        .accessTime, .modifyTime, .changeTime, .birthTime, .backupTime, .addedTime,
        .supportsLimitedXAttrs, .inhibitKernelOffloadedIO,
    ]

    private let lock = NSLock()
    private let bridge: MountBridge
    private var values: [UInt64: WeftItem] = [:]

    init(_ bridge: MountBridge) { self.bridge = bridge }

    func retainedDirectories(_ identifiers: [UInt64]) -> [WeftItem] {
        synchronized { identifiers.compactMap { values[$0] } }
    }

    func synchronized<T>(_ body: () throws -> T) rethrows -> T {
        lock.lock()
        defer { lock.unlock() }
        return try body()
    }

    // Only call inside synchronized(). No I/O or await occurs.
    private func itemLocked(_ snapshot: Snapshot, created: inout WeftItem?) throws -> (WeftItem, Snapshot) {
        // Rust deduplicates by (FileId, nativeIncarnation), retaining the first
        // exact token and owning release of every surplus alias acquisition.
        let nativeID = try bridge.retainItem(snapshot: snapshot)
        let item: WeftItem
        if let existing = values[nativeID] {
            item = existing
        } else {
            item = WeftItem(fileID: snapshot.entry.fileId, nativeID: nativeID)
            values[nativeID] = item
            created = item
        }
        return (item, try bridge.selectSnapshot(nativeId: item.nativeID, snapshot: snapshot))
    }

    func attributesLocked(_ incoming: Snapshot) throws -> FSItem.Attributes {
        // The DTO carries its exact incarnation. Rust selects that scope's
        // bounded high water mark when attributes are actually delivered.
        // A current incarnation must never replace an old reader's size.
        let snapshot = try bridge.selectSnapshot(nativeId: 0, snapshot: incoming)
        return try nativeAttributesLocked(snapshot)
    }

    private func nativeAttributesLocked(_ snapshot: Snapshot) throws -> FSItem.Attributes {
        let source = snapshot.attributes
        let attributes = FSItem.Attributes()
        attributes.fileID = try required(FSItem.Identifier(rawValue: snapshot.entry.fileId))
        attributes.parentID = try required(FSItem.Identifier(rawValue: snapshot.parentFileId))
        attributes.type = snapshot.entry.kind.nativeItemType
        guard let links = UInt32(exactly: source.linkCount) else { throw fsError(EOVERFLOW) }
        attributes.mode = source.mode
        attributes.uid = source.uid
        attributes.gid = source.gid
        attributes.flags = source.flags
        attributes.linkCount = links
        attributes.size = source.size
        attributes.allocSize = source.allocatedSize
        attributes.accessTime = nativeTime(source.accessTimeNs)
        attributes.modifyTime = nativeTime(source.modifyTimeNs)
        attributes.changeTime = nativeTime(source.changeTimeNs)
        attributes.birthTime = nativeTime(source.birthTimeNs)
        attributes.addedTime = nativeTime(source.addedTimeNs)
        attributes.backupTime = nativeTime(source.backupTimeNs)
        attributes.supportsLimitedXAttrs = false
        attributes.inhibitKernelOffloadedIO = true
        return attributes
    }

    func attributes(_ snapshot: Snapshot) throws -> FSItem.Attributes {
        try synchronized { try attributesLocked(snapshot) }
    }

    func deliver<T>(_ snapshot: Snapshot, returningItem: Bool = true,
                    make: (WeftItem?, FSItem.Attributes) throws -> T,
                    reply: (T?, Error?) -> Void) -> NativeReplyCompletion {
        synchronized {
            // At most one native object is created by this delivery. This local
            // capture is sufficient for rollback; no token table lives in Swift.
            var created: WeftItem?
            do {
                let item: WeftItem?
                let attributes: FSItem.Attributes
                // Consume the item's incoming token before any other result
                // construction can fail, including in rename/remove replies.
                if returningItem {
                    let selected = try itemLocked(snapshot, created: &created)
                    item = selected.0
                    attributes = try nativeAttributesLocked(selected.1)
                } else {
                    item = nil
                    attributes = try attributesLocked(snapshot)
                }
                let result = try make(item, attributes)
                // FSKit counts the returned FSItem during this real block.
                reply(result, nil)
                return NativeReplyCompletion()
            } catch {
                var failure: Error = error
                var reclaimNativeID: UInt64?
                if let created {
                    // No reply has exposed this object to the OS, and the same
                    // lock prevents another lookup from delivering it first.
                    let cleanup = reclaimLocked(created)
                    reclaimNativeID = cleanup.reclaimNativeID
                    if let cleanupFailure = cleanup.failure {
                        failure = cleanupFailure
                    } else if reclaimNativeID == nil {
                        failure = MountError.Failure(code: .internal,
                            message: "Undelivered native item rejected reclaim")
                    }
                }
                reply(nil, nativeError(failure))
                return NativeReplyCompletion(failure: replyFailure(failure), reclaimNativeID: reclaimNativeID)
            }
        }
    }

    private func reclaimLocked(_ item: WeftItem) -> NativeReplyCompletion {
        var failure: MountError?
        let reclaimed = item.tryReclaim {
            // Break Rust's reuse index before another lookup can acquire this
            // lock. The old ID/handles remain for exact, owned async cleanup.
            do { try self.bridge.retireItem(nativeId: item.nativeID) }
            catch { failure = replyFailure(error) }
            if self.values[item.nativeID] === item {
                self.values.removeValue(forKey: item.nativeID)
            }
        }
        return NativeReplyCompletion(failure: failure,
                                     reclaimNativeID: reclaimed ? item.nativeID : nil)
    }

    func reclaim(_ item: WeftItem) -> NativeReplyCompletion {
        synchronized { reclaimLocked(item) }
    }
}
