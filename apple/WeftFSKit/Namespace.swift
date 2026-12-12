import Darwin
import FSKit
import Foundation
import WeftMountBridge

extension WeftVolume {
    private func perform(actual: ActualCallback, reply: RetainedNativeReply,
                         ordinary: @escaping () async throws -> MutationResult) throws {
        let lease = try callbacks.admit(publisherPossible: true)
        Task {
            defer { lease.finish() }
            var rustOwnsDrain = false
            do {
                // Capture once from exact native operands. A retained ticket is
                // never refreshed or rebound to a later publisher step.
                if let ticket = try await bridge.captureCallback(actual: actual) {
                    let task = try bridge.callback(ticket: ticket, actual: actual, reply: reply)
                    rustOwnsDrain = true
                    try await task.wait()
                } else {
                    guard lease.ordinaryAllowed else { throw fsError(ENODEV) }
                    let result = try await ordinary()
                    try await reply.deliver(delivery: .applied(entry: nil, receipt: nil, mutation: result))
                }
            } catch { await reply.fail(error) }
            if !rustOwnsDrain {
                // Both delivery success and failure reach this barrier, after
                // the real block and any failed-construction reclaim returned.
                await drainNativeRetains()
            }
        }
    }

    private func mutationReply<T>(_ replyHandler: @escaping (T?, Error?) -> Void,
                                  returningItem: Bool = false,
                                  make: @escaping (MutationResult, WeftItem?, FSItem.Attributes) throws -> T) -> RetainedNativeReply {
        RetainedNativeReply(bridge: bridge) { delivery in
            switch delivery {
            case let .failed(error):
                replyHandler(nil, nativeError(error))
                // The native error was delivered. Rust retains the typed
                // operation result and decides its disposition at Complete.
                return NativeReplyCompletion()
            case let .applied(_, _, result):
                // Applied.entry describes the `weft-mount-publisher` result, which can differ
                // from the actual removed object. Consume only mutation.item.
                return self.items.deliver(result.item, returningItem: returningItem,
                    make: { item, attributes in try make(result, item, attributes) }, reply: replyHandler)
            }
        }
    }

    func createItem(named name: FSFileName, type: FSItem.ItemType, in directory: FSItem,
                    attributes request: FSItem.SetAttributesRequest, context: FSContext,
                    replyHandler: @escaping (FSCreateItemResult?, Error?) -> Void) {
        do {
            guard type == .file || type == .directory else { throw fsError(ENOTSUP) }
            let kind: EntryKind = type == .directory ? .directory : .file
            let attributes = try NativeAttributeRequest(request, creating: true)
            try attributes.validateType(kind)
            let parentID = try id(directory)
            let name = try nativeName(name)
            let actual = try bridge.createActual(parentNativeId: parentID, name: name, kind: kind, linkTarget: nil)
            let reply = mutationReply(replyHandler, returningItem: true) { result, item, itemAttributes in
                let response = try required(FSCreateItemResult(newItem: required(item),
                    newItemName: FSFileName(string: result.item.entry.name),
                    newItemAttributes: itemAttributes,
                    directoryAttributes: self.items.attributesLocked(result.sourceDirectory), freeSpace: nil))
                attributes.finish(request, kind: result.item.entry.kind)
                return response
            }
            try perform(actual: actual, reply: reply) {
                try await self.bridge.createItem(parentNativeId: parentID, name: name,
                                                  kind: kind, attributes: attributes.update)
            }
        } catch { replyHandler(nil, nativeError(error)) }
    }

    func createSymbolicLink(named name: FSFileName, in directory: FSItem,
                            attributes request: FSItem.SetAttributesRequest, linkContents: FSFileName,
                            context: FSContext, replyHandler: @escaping (FSCreateSymlinkResult?, Error?) -> Void) {
        do {
            let parentID = try id(directory)
            let actual = try bridge.createActual(parentNativeId: parentID, name: nativeName(name),
                                                  kind: .cycleLink, linkTarget: nativeName(linkContents))
            let reply = mutationReply(replyHandler, returningItem: true) { result, item, itemAttributes in
                // `weft-mount-publisher` supplies the authoritative graph cycle-link attributes.
                request.consumedAttributes = []
                return try required(FSCreateSymlinkResult(newItem: required(item),
                    newItemName: FSFileName(string: result.item.entry.name),
                    newItemAttributes: itemAttributes,
                    directoryAttributes: self.items.attributesLocked(result.sourceDirectory), freeSpace: nil))
            }
            try perform(actual: actual, reply: reply) {
                throw MountError.Failure(code: .unsupported, message: "Ordinary symbolic link creation is unsupported", resource: nil)
            }
        } catch { replyHandler(nil, nativeError(error)) }
    }

    func createLink(to item: FSItem, named name: FSFileName, in directory: FSItem, context: FSContext,
                    replyHandler: @escaping (FSCreateLinkResult?, Error?) -> Void) {
        // Existing graph file aliases share FileId; arbitrary POSIX link creation
        // is outside the ordinary library contract and is not advertised.
        replyHandler(nil, fsError(ENOTSUP))
    }

    func renameItem(_ item: FSItem, inDirectory source: FSItem, named sourceName: FSFileName,
                    to destinationName: FSFileName, inDirectory destination: FSItem,
                    overItem: FSItem?, context: FSContext,
                    replyHandler: @escaping (FSRenameItemResult?, Error?) -> Void) {
        do {
            let nativeID = try id(item)
            let sourceID = try id(source)
            let destinationID = try id(destination)
            let sourceName = try nativeName(sourceName)
            let destinationName = try nativeName(destinationName)
            let overID = try overItem.map { try id($0) }
            let actual = try bridge.renameActual(nativeId: nativeID, sourceParentNativeId: sourceID,
                sourceName: sourceName, destinationParentNativeId: destinationID,
                destinationName: destinationName, overNativeId: overID)
            let reply = mutationReply(replyHandler) { result, _, itemAttributes in
                guard (overID != nil) == (result.overItem != nil) else { throw fsError(EIO) }
                let destination = try required(result.destinationDirectory)
                let overwritten = try result.overItem.map { try self.items.attributesLocked($0) }
                // The original item's nativeId never changes or follows a path.
                return try required(FSRenameItemResult(newName: FSFileName(string: result.item.entry.name),
                    renamedItemAttributes: itemAttributes,
                    sourceDirectoryAttributes: self.items.attributesLocked(result.sourceDirectory),
                    destinationDirectoryAttributes: self.items.attributesLocked(destination),
                    overItemAttributes: overwritten, freeSpace: nil))
            }
            try perform(actual: actual, reply: reply) {
                try await self.bridge.renameItem(nativeId: nativeID, sourceParentNativeId: sourceID,
                    sourceName: sourceName, destinationParentNativeId: destinationID,
                    destinationName: destinationName, overNativeId: overID)
            }
        } catch { replyHandler(nil, nativeError(error)) }
    }

    func removeItem(_ item: FSItem, named name: FSFileName, from directory: FSItem, context: FSContext,
                    replyHandler: @escaping (FSRemoveItemResult?, Error?) -> Void) {
        do {
            let nativeID = try id(item)
            let parentID = try id(directory)
            let name = try nativeName(name)
            let actual = try bridge.removeActual(nativeId: nativeID, parentNativeId: parentID, name: name)
            let reply = mutationReply(replyHandler) { result, _, itemAttributes in
                try required(FSRemoveItemResult(itemAttributes: itemAttributes,
                    directoryAttributes: self.items.attributesLocked(result.sourceDirectory), freeSpace: nil))
            }
            try perform(actual: actual, reply: reply) {
                try await self.bridge.removeItem(nativeId: nativeID, parentNativeId: parentID, name: name)
            }
        } catch { replyHandler(nil, nativeError(error)) }
    }
}
