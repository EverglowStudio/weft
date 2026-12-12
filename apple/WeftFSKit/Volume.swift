import Darwin
import FSKit
import Foundation
import os
import WeftMountBridge

final class WeftVolume: FSVolume, FSVolume.Handler, FSVolume.ReadWriteHandler,
                        FSVolume.DataCacheHandler, FSVolume.XattrHandler {
    let bridge: MountBridge
    let filesystemType: String
    let items: WeftItems
    let callbacks = NativeCallbacks()
    private let log = Logger(subsystem: "studio.everglow.weft.fskit", category: "Lifecycle")
    private var directoryCacheWatch: Task<Void, Never>?

    init(bridge: MountBridge, info: MountInfo, filesystemType: String) throws {
        let uuid = try required(UUID(uuidString: info.volumeUuid))
        self.bridge = bridge
        self.filesystemType = filesystemType
        self.items = WeftItems(bridge)
        // Bootstrap's root is descriptive and has no native retain token.
        // The host's session-root pin is independent of any OS root FSItem.
        super.init(volumeID: FSVolume.Identifier(uuid: uuid), volumeName: FSFileName(string: info.volumeName))
    }

    func native(_ item: FSItem) throws -> WeftItem { try required(item as? WeftItem) }
    func id(_ item: FSItem) throws -> UInt64 { try native(item).nativeID }

    var maximumLinkCount: Int { Int(UInt32.max) }
    var maximumNameLength: Int { 255 }
    var restrictsOwnershipChanges: Bool { true }
    var truncatesLongNames: Bool { false }
    // This is the Rust/SQL representation bound, not a capacity measurement.
    var maximumFileSize: UInt64 { UInt64(Int64.max) }
    var maximumFileSizeInBits: Int { 63 }
    var maximumXattrSize: Int { 64 * 1024 }
    var enableOpenUnlinkEmulation: Bool { false }
    var supportedVolumeCapabilities: FSVolume.SupportedCapabilities {
        let capabilities = FSVolume.SupportedCapabilities()
        capabilities.supports64BitObjectIDs = true
        capabilities.supportsHardLinks = false
        capabilities.supportsSymbolicLinks = true
        capabilities.supportsSparseFiles = true
        capabilities.supportsHiddenFiles = true
        capabilities.supportsPersistentObjectIDs = false
        capabilities.caseFormat = .sensitive
        return capabilities
    }

    var volumeStatistics: FSStatFSResult {
        let source = bridge.cachedStatistics()
        let result = FSStatFSResult(fileSystemTypeName: filesystemType)
        result.blockSize = Int(source.blockSize)
        result.ioSize = 256 * 1024
        result.totalBytes = source.totalBytes
        result.freeBytes = source.freeBytes
        result.availableBytes = source.availableBytes
        result.usedBytes = source.totalBytes >= source.freeBytes ? source.totalBytes - source.freeBytes : 0
        if source.blockSize > 0 {
            result.totalBlocks = source.totalBytes / UInt64(source.blockSize)
            result.freeBlocks = source.freeBytes / UInt64(source.blockSize)
            result.availableBlocks = source.availableBytes / UInt64(source.blockSize)
            result.usedBlocks = result.usedBytes / UInt64(source.blockSize)
        }
        result.totalFiles = source.totalFiles
        result.freeFiles = source.freeFiles
        return result
    }

    func activateVolume(options: FSTaskOptions, replyHandler: @escaping (FSActivateResult?, Error?) -> Void) {
        let lease: NativeCallbackLease
        do { lease = try callbacks.admit() }
        catch { replyHandler(nil, nativeError(error)); return }
        Task {
            defer { lease.finish() }
            var completion = NativeReplyCompletion()
            do {
                let snapshot = try await bridge.rootItem()
                completion = items.deliver(snapshot,
                    make: { item, _ in try required(FSActivateResult(rootItem: required(item))) }, reply: replyHandler)
            } catch { replyHandler(nil, nativeError(error)) }
            await finishNativeReply(completion)
        }
    }

    func mount(options: FSTaskOptions) async throws {
        do { try await bridge.nativeReady() }
        catch { throw nativeError(error) }
        items.synchronized {
            directoryCacheWatch = Task { [weak self, bridge] in
                var after: UInt64 = 0
                while !Task.isCancelled {
                    do {
                        let update = try await bridge.watchLiveDirectories(after: after)
                        guard !Task.isCancelled, let volume = self else { return }
                        after = update.revision
                        volume.invalidateDirectoryNames(update.nativeIds)
                    } catch {
                        if !Task.isCancelled {
                            self?.log.error("Live directory cache notifications stopped")
                        }
                        return
                    }
                }
            }
        }
        // Only the external host can attach after the actual OS mount succeeds.
    }

    private func invalidateDirectoryNames(_ identifiers: [UInt64]) {
        for directory in items.retainedDirectories(identifiers) {
            // FSKit can reenter the module here. Neither Rust nor Swift holds
            // an item, page, or namespace lock while asking it to purge names.
            if let error = setCacheState(for: directory, cacheMode: .none,
                                         coherencyType: .noCache, action: .invalidate) {
                let code = (error as NSError).code
                log.error("Live directory name cache invalidation failed errno=\(code, privacy: .public)")
            }
        }
    }

    func synchronize(flags: FSSyncFlags) async throws {
        do { try await bridge.synchronize() }
        catch { throw nativeError(error) }
    }

    func unmount() async {
        let cacheWatch = items.synchronized {
            let task = directoryCacheWatch
            directoryCacheWatch = nil
            return task
        }
        cacheWatch?.cancel()
        callbacks.stopOrdinary()
        await callbacks.drain()
        do {
            try await bridge.detach()
        }
        catch {
            // This SDK callback is nonthrowing. Rust retains the first typed
            // close failure; neither this callback nor a timeout proves drain.
            log.error("Unmount drain failed; inspect the library host's typed close result")
        }
        await callbacks.drain()
        await cacheWatch?.value
    }

    func deactivateVolume(options: FSDeactivateOptions) async throws {
        // FSKit performs sync/unmount/reclaim before deactivation. Avoid new I/O.
    }

    func recordCloseFailure() {
        log.error("File close failed; inspect the library host's typed close result")
    }

    func drainNativeRetains() async {
        do { try await bridge.drainNativeRetains() }
        catch {
            // The block has already replied. Rust retains the typed cleanup
            // failure; a second reply cannot undo that delivered OS result.
            log.error("Native retain drain failed; inspect the library host's typed close result")
        }
    }

    private func finishNativeReply(_ completion: NativeReplyCompletion) async {
        do { try await completion.reclaim(using: bridge) }
        catch { log.error("Native rollback reclaim failed; inspect the library host's typed close result") }
        // Drain even if reclaim failed. Do not wait for future OS reclaims or
        // the callback tracker that still includes this native handler.
        await drainNativeRetains()
    }

    func reclaimItem(_ item: FSItem) async throws {
        do {
            let lease = try await callbacks.admitReclaim()
            defer { lease.finish() }
            let item = try native(item)
            let completion = items.reclaim(item)
            // Once tryReclaim retires the item, cancellation of the FSKit caller
            // must not cancel its UniFFI cleanup. Hold the lease through completion.
            try await Task { try await completion.reclaim(using: bridge) }.value
            if let failure = completion.failure { throw failure }
        } catch { throw nativeError(error) }
    }

    func lookupItem(named name: FSFileName, in directory: FSItem, context: FSContext,
                    replyHandler: @escaping (FSLookupItemResult?, Error?) -> Void) {
        let lease: NativeCallbackLease
        do { lease = try callbacks.admit() }
        catch { replyHandler(nil, directoryRejection(nativeError(error), stage: "lookup.admit")); return }
        Task {
            defer { lease.finish() }
            var completion = NativeReplyCompletion()
            var stage: StaticString = "lookup.operand"
            do {
                if Task.isCancelled { throw fsError(ECANCELED) }
                let parent = try id(directory)
                let component = try nativeName(name)
                stage = "lookup.bridge"
                let snapshot = try await bridge.lookupItem(parentNativeId: parent, name: component)
                completion = items.deliver(snapshot, make: { item, attributes in
                    try required(FSLookupItemResult(foundItem: required(item),
                        itemName: FSFileName(string: snapshot.entry.name), itemAttributes: attributes))
                }, reply: { result, error in
                    // WeftItems already mapped the delivery failure.
                    replyHandler(result, error.map { self.directoryRejection($0, stage: "lookup.deliver") })
                })
            } catch is CancellationError {
                replyHandler(nil, directoryRejection(fsError(ECANCELED), stage: stage))
            } catch {
                let mapped = Task.isCancelled ? fsError(ECANCELED) : nativeError(error)
                replyHandler(nil, directoryRejection(mapped, stage: stage))
            }
            await finishNativeReply(completion)
        }
    }

    func attributes(_ request: FSItem.GetAttributesRequest, of item: FSItem,
                    context: FSContext) async throws -> FSGetAttributesResult {
        var stage: StaticString = "getattr.admit"
        do {
            if Task.isCancelled { throw fsError(ECANCELED) }
            let lease = try callbacks.admit()
            defer { lease.finish() }
            stage = "getattr.operand"
            let nativeID = try id(item)
            stage = "getattr.bridge"
            let snapshot = try await bridge.getItem(nativeId: nativeID)
            if Task.isCancelled { throw fsError(ECANCELED) }
            stage = "getattr.select"
            let attributes = try items.attributes(snapshot)
            stage = "getattr.result"
            return try required(FSGetAttributesResult(attributes: attributes))
        } catch is CancellationError {
            throw directoryRejection(fsError(ECANCELED), stage: stage)
        } catch {
            let mapped = Task.isCancelled ? fsError(ECANCELED) : nativeError(error)
            throw directoryRejection(mapped, stage: stage)
        }
    }

    func setAttributes(_ request: FSItem.SetAttributesRequest, on item: FSItem,
                       context: FSContext) async throws -> FSSetAttributesResult {
        var diagnostic = NativeSetAttributesDiagnostic(request)
        do {
            let lease = try callbacks.admit()
            defer { lease.finish() }
            let attributes = try NativeAttributeRequest(request)
            let nativeID = try id(item)
            if attributes.requiresTypeCheck {
                diagnostic.stage = .bridge
                let current = try await bridge.getItem(nativeId: nativeID)
                diagnostic.stage = .convert
                try attributes.validateType(current.entry.kind)
            }
            diagnostic.stage = .bridge
            let snapshot = try await bridge.setAttributes(nativeId: nativeID, update: attributes.update)
            let result = try required(FSSetAttributesResult(attributes: diagnostic.nativeAttributes {
                try items.attributes(snapshot)
            }, freeSpace: nil))
            attributes.finish(request, kind: snapshot.entry.kind)
            diagnostic.stage = .returnReady
            diagnostic.succeeded(consumed: request.consumedAttributes)
            return result
        } catch {
            let mapped = nativeError(error)
            diagnostic.failed(original: error, mapped: mapped)
            throw mapped
        }
    }

    func readSymbolicLink(_ item: FSItem, context: FSContext) async throws -> FSReadSymlinkResult {
        do {
            if Task.isCancelled { throw fsError(ECANCELED) }
            let lease = try callbacks.admit()
            defer { lease.finish() }
            let nativeID = try id(item)
            let contents = try await bridge.readlinkItem(nativeId: nativeID)
            if Task.isCancelled { throw fsError(ECANCELED) }
            let snapshot = try await bridge.getItem(nativeId: nativeID)
            return try required(FSReadSymlinkResult(contents: FSFileName(string: contents),
                                                    symlinkAttributes: items.attributes(snapshot)))
        } catch is CancellationError {
            throw fsError(ECANCELED)
        } catch {
            if Task.isCancelled { throw fsError(ECANCELED) }
            throw nativeError(error)
        }
    }

    func enumerateDirectory(_ directory: FSItem, startingAt cookie: FSDirectoryCookie, verifier: FSDirectoryVerifier,
                            attributes request: FSItem.GetAttributesRequest?, packer: FSDirectoryEntryPacker,
                            context: FSContext) async throws -> FSEnumerateDirectoryResult {
        try await enumerateDirectory(directory, startingAt: cookie, verifier: verifier, attributes: request,
                                     packEntry: packer.packEntry(name:itemType:itemID:nextCookie:attributes:))
    }

    typealias PackEntry = (FSFileName, FSItem.ItemType, FSItem.Identifier, FSDirectoryCookie, FSItem.Attributes?) -> Bool

    func enumerateDirectory(_ directory: FSItem, startingAt cookie: FSDirectoryCookie, verifier: FSDirectoryVerifier,
                            attributes request: FSItem.GetAttributesRequest?,
                            packEntry: PackEntry) async throws -> FSEnumerateDirectoryResult {
        if Task.isCancelled { throw directoryRejection(fsError(ECANCELED), stage: "enumerate.admit") }
        let lease: NativeCallbackLease
        do { lease = try callbacks.admit() }
        catch { throw directoryRejection(nativeError(error), stage: "enumerate.admit") }
        defer { lease.finish() }
        // Darwin's getattrlistbulk selects the readdir + getattr fallback when
        // native bulk attribute packing returns ENOTSUP before issuing a cookie.
        if request != nil {
            throw fsError(ENOTSUP)
        }
        var stage: StaticString = "enumerate.operand"
        do {
            if Task.isCancelled { throw fsError(ECANCELED) }
            let nativeID = try id(directory)
            stage = "enumerate.begin"
            let generationLease = try await bridge.beginDirectory(nativeId: nativeID, cookie: cookie.rawValue,
                                                                  verifier: verifier.rawValue)
            // UniFFI shields both lease calls, including delivery of the acquired ID.
            // Leave page reads cancellable and finish the lease before the native callback.
            let result: FSEnumerateDirectoryResult
            do {
                result = try await enumeratePages(nativeID: nativeID, generationLease: generationLease,
                    cookie: cookie, verifier: verifier, stage: &stage, packEntry: packEntry)
            } catch {
                // Rust retains cleanup failure independently of the primary error.
                try? await bridge.endDirectory(leaseId: generationLease)
                throw error
            }
            stage = "enumerate.end"
            try await bridge.endDirectory(leaseId: generationLease)
            try Task.checkCancellation()
            return result
        } catch is CancellationError {
            throw directoryRejection(fsError(ECANCELED), stage: stage)
        } catch {
            let mapped = Task.isCancelled ? fsError(ECANCELED) : nativeError(error, enumeratingDirectory: true)
            throw directoryRejection(mapped, stage: stage)
        }
    }

    private func enumeratePages(nativeID: UInt64, generationLease: String, cookie: FSDirectoryCookie,
                                verifier: FSDirectoryVerifier, stage: inout StaticString,
                                packEntry: PackEntry) async throws -> FSEnumerateDirectoryResult {
        var next = cookie.rawValue
        var current = verifier.rawValue
        while true {
            if Task.isCancelled { throw fsError(ECANCELED) }
            stage = "enumerate.page"
            let page = try await bridge.enumerateItem(nativeId: nativeID, leaseId: generationLease, cookie: next,
                                                      verifier: current, includeDots: true)
            if Task.isCancelled { throw fsError(ECANCELED) }
            stage = "enumerate.pack"
            guard page.entries.count <= 128, page.verifier != 0 else { throw fsError(EIO) }
            current = page.verifier
            for entry in page.entries {
                if Task.isCancelled { throw fsError(ECANCELED) }
                guard entry.nextCookie != next else { throw fsError(EIO) }
                let row = entry.snapshot.entry
                // Names have no attribute delivery, native owner or high-water update.
                let itemID = try required(FSItem.Identifier(rawValue: row.fileId))
                let packed = packEntry(FSFileName(string: row.name), row.kind.nativeItemType, itemID,
                                       FSDirectoryCookie(entry.nextCookie), nil)
                if !packed { return try required(FSEnumerateDirectoryResult(verifier: current)) }
                next = entry.nextCookie
            }
            if !page.hasMore { return try required(FSEnumerateDirectoryResult(verifier: current)) }
            guard !page.entries.isEmpty else { throw fsError(EIO) }
        }
    }

    private func directoryRejection(_ mapped: Error, stage: StaticString) -> Error {
        // The origin of a resource rejection is recorded where the error is mapped.
        // Record only the failing native operation; no row, cursor, path or error text.
        let error = mapped as NSError
        let code = error.domain == NSPOSIXErrorDomain ? String(error.code) : "nonposix"
        log.error("directory reject stage=\(stage.description, privacy: .public) errno=\(code, privacy: .public)")
        return mapped
    }
}
