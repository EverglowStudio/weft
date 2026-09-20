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

/// The only Swift map contains native FSItem objects, never catalog metadata.
/// Ordinary aliases share FileId; directory occurrences have distinct FileIds.
final class WeftItems: @unchecked Sendable {
    private let lock = NSLock()
    private let bridge: MountBridge
    private var values: [UInt64: WeftItem] = [:]

    init(_ bridge: MountBridge) { self.bridge = bridge }

    func synchronized<T>(_ body: () throws -> T) rethrows -> T {
        lock.lock()
        defer { lock.unlock() }
        return try body()
    }

    // Only call inside synchronized(). No I/O or await occurs.
    private func itemLocked(_ snapshot: Snapshot, created: inout WeftItem?) throws -> (WeftItem, Snapshot) {
        let fileID = snapshot.entry.fileId
        let item: WeftItem
        if let existing = values[fileID] {
            // Rust keeps this native ID's original token and queues the fresh
            // incoming token for release, including an alias's own occurrence.
            item = existing
        } else {
            item = WeftItem(fileID: fileID, nativeID: try bridge.retainItem(snapshot: snapshot))
            values[fileID] = item
            created = item
        }
        return (item, try bridge.selectSnapshot(nativeId: item.nativeID, snapshot: snapshot))
    }

    func attributesLocked(_ incoming: Snapshot) throws -> FSItem.Attributes {
        let nativeID = values[incoming.entry.fileId]?.nativeID ?? 0
        // Rust owns the bounded, FileId-shared high water mark. A late old reply
        // must not acquire a newer FSKit sequence number with older attributes.
        let snapshot = try bridge.selectSnapshot(nativeId: nativeID, snapshot: incoming)
        return try nativeAttributesLocked(snapshot)
    }

    private func nativeAttributesLocked(_ snapshot: Snapshot) throws -> FSItem.Attributes {
        let source = snapshot.attributes
        let attributes = FSItem.Attributes()
        attributes.fileID = try required(FSItem.Identifier(rawValue: snapshot.entry.fileId))
        attributes.parentID = try required(FSItem.Identifier(rawValue: snapshot.parentFileId))
        switch snapshot.entry.kind {
        case .file: attributes.type = .file
        case .directory: attributes.type = .directory
        case .cycleLink: attributes.type = .symlink
        }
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
                    if reclaimLocked(created) { reclaimNativeID = created.nativeID }
                    else {
                        failure = MountError.Failure(code: .internal,
                            message: "Undelivered native item rejected reclaim")
                    }
                }
                reply(nil, nativeError(failure))
                return NativeReplyCompletion(failure: replyFailure(failure), reclaimNativeID: reclaimNativeID)
            }
        }
    }

    private func reclaimLocked(_ item: WeftItem) -> Bool {
        item.tryReclaim {
            if self.values[item.fileID] === item {
                self.values.removeValue(forKey: item.fileID)
            }
        }
    }

    func reclaim(_ item: WeftItem) -> Bool {
        synchronized { reclaimLocked(item) }
    }
}
