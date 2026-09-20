import Darwin
import FSKit
import Foundation
import os

final class GateVolume: FSVolume, FSVolume.Handler, FSVolume.ReadWriteHandler, FSVolume.DataCacheHandler, FSVolume.XattrHandler {
    private let client: GateClient
    private let items = GateItems()
    private let log = Logger(subsystem: "studio.everglow.weft.p04.gate", category: "Lifecycle")
    init(_ client: GateClient) {
        self.client = client
        super.init(volumeID: FSVolume.Identifier(uuid: client.volumeID), volumeName: FSFileName(string: "Weft P04 Gate"))
    }
    private func id(_ item: FSItem) throws -> UInt64 { try required(item as? GateItem).id }
    private func filename(_ name: FSFileName) throws -> String { try required(name.string) }
    private func fresh(_ item: FSItem) async throws -> FSItem.Attributes {
        let value = try await client.call("get", ["id": id(item)])
        return try items.attributes(value)
    }
    private func create(_ name: FSFileName, kind: String, directory: FSItem,
                        request: FSItem.SetAttributesRequest, target: String = "") async throws -> Object {
        var fields: Object = ["parent": try id(directory), "name": try filename(name), "kind": kind, "target": target]
        if request.isValid(.mode) { fields["mode"] = request.mode }
        let result = try await client.call("create", fields)
        request.consumedAttributes = request.isValid(.mode) ? [.mode] : []
        return result
    }

    var maximumLinkCount: Int { 256 }
    var maximumNameLength: Int { 255 }
    var restrictsOwnershipChanges: Bool { true }
    var truncatesLongNames: Bool { false }
    var maximumFileSize: UInt64 { 1024 * 1024 }
    var maximumFileSizeInBits: Int { 21 }
    // Implement only the byte limit: FSKit gives a bits override precedence.
    var maximumXattrSize: Int { 65536 }
    var enableOpenUnlinkEmulation: Bool { false }
    var supportedVolumeCapabilities: FSVolume.SupportedCapabilities {
        let c = FSVolume.SupportedCapabilities()
        c.supports64BitObjectIDs = true
        c.supportsHardLinks = true
        c.supportsSymbolicLinks = true
        c.supportsSparseFiles = true
        c.supportsPersistentObjectIDs = false
        c.caseFormat = .sensitive
        return c
    }
    var volumeStatistics: FSStatFSResult {
        let s = FSStatFSResult(fileSystemTypeName: "weftp04")
        s.blockSize = 4096; s.ioSize = 65536
        // This is the fixture budget, not a product capacity measurement.
        s.totalBytes = 64 * 1024 * 1024; s.freeBytes = 32 * 1024 * 1024
        s.availableBytes = s.freeBytes; s.usedBytes = s.totalBytes - s.freeBytes
        s.totalBlocks = s.totalBytes / 4096; s.freeBlocks = s.freeBytes / 4096
        s.availableBlocks = s.freeBlocks; s.usedBlocks = s.totalBlocks - s.freeBlocks
        s.totalFiles = 256; s.freeFiles = 128
        return s
    }
    func activateVolume(options: FSTaskOptions, replyHandler: @escaping (FSActivateResult?, Error?) -> Void) {
        Task {
            do {
                let value = try await client.call("get", ["id": 2])
                try items.deliver(value, make: { item, _ in
                    try required(FSActivateResult(rootItem: item))
                }, reply: replyHandler)
            } catch { replyHandler(nil, error) }
        }
    }
    func deactivateVolume(options: FSDeactivateOptions) async throws {}
    func mount(options: FSTaskOptions) async throws { _ = try await client.call("mount") }
    func unmount() async {
        // Successful writes and metadata operations were already durable. This
        // void callback cannot promise to surface a new flush failure to the OS.
        log.debug("Unmounted Weft P04 gate")
    }
    func synchronize(flags: FSSyncFlags) async throws { _ = try await client.call("sync") }
    func reclaimItem(_ item: FSItem) async throws { items.reclaim(try required(item as? GateItem)) }
    func lookupItem(named name: FSFileName, in directory: FSItem, context: FSContext,
                    replyHandler: @escaping (FSLookupItemResult?, Error?) -> Void) {
        Task {
            do {
                let value = try await client.call("lookup", ["parent": id(directory), "name": filename(name)])
                let name = FSFileName(string: try required(value["name"] as? String))
                try items.deliver(required(value["attributes"] as? Object), make: { item, attrs in
                    try required(FSLookupItemResult(foundItem: item, itemName: name, itemAttributes: attrs))
                }, reply: replyHandler)
            } catch { replyHandler(nil, error) }
        }
    }
    func createItem(named name: FSFileName, type: FSItem.ItemType, in directory: FSItem,
                    attributes request: FSItem.SetAttributesRequest, context: FSContext,
                    replyHandler: @escaping (FSCreateItemResult?, Error?) -> Void) {
        Task {
            do {
                guard type == .file || type == .directory else { throw posix(ENOTSUP) }
                let value = try await create(name, kind: type == .directory ? "directory" : "file", directory: directory, request: request)
                let name = FSFileName(string: try required(value["name"] as? String))
                let directoryAttributes = try await fresh(directory)
                try items.deliver(required(value["attributes"] as? Object), make: { item, attrs in
                    try required(FSCreateItemResult(newItem: item, newItemName: name, newItemAttributes: attrs,
                        directoryAttributes: directoryAttributes, freeSpace: nil))
                }, reply: replyHandler)
            } catch { replyHandler(nil, error) }
        }
    }
    func createSymbolicLink(named name: FSFileName, in directory: FSItem, attributes request: FSItem.SetAttributesRequest,
                            linkContents: FSFileName, context: FSContext,
                            replyHandler: @escaping (FSCreateSymlinkResult?, Error?) -> Void) {
        Task {
            do {
                let value = try await create(name, kind: "symlink", directory: directory, request: request, target: filename(linkContents))
                let name = FSFileName(string: try required(value["name"] as? String))
                let directoryAttributes = try await fresh(directory)
                try items.deliver(required(value["attributes"] as? Object), make: { item, attrs in
                    try required(FSCreateSymlinkResult(newItem: item, newItemName: name, newItemAttributes: attrs,
                        directoryAttributes: directoryAttributes, freeSpace: nil))
                }, reply: replyHandler)
            } catch { replyHandler(nil, error) }
        }
    }
    func createLink(to item: FSItem, named name: FSFileName, in directory: FSItem, context: FSContext) async throws -> FSCreateLinkResult {
        _ = try await client.call("link", ["id": id(item), "parent": id(directory), "name": filename(name)])
        return try required(FSCreateLinkResult(linkName: name, linkAttributes: await fresh(item),
            directoryAttributes: await fresh(directory), freeSpace: nil))
    }
    func readSymbolicLink(_ item: FSItem, context: FSContext) async throws -> FSReadSymlinkResult {
        let value = try await client.call("readlink", ["id": id(item)])
        return try required(FSReadSymlinkResult(contents: FSFileName(string: required(value["target"] as? String)), symlinkAttributes: await fresh(item)))
    }
    func renameItem(_ item: FSItem, inDirectory source: FSItem, named sourceName: FSFileName,
                    to destinationName: FSFileName, inDirectory destination: FSItem, overItem: FSItem?, context: FSContext) async throws -> FSRenameItemResult {
        var fields: Object = ["id": try id(item), "parent": try id(source), "name": try filename(sourceName),
                              "destination_parent": try id(destination), "destination_name": try filename(destinationName)]
        if let overItem { fields["over"] = try id(overItem) }
        let value = try await client.call("rename", fields)
        let overwritten: FSItem.Attributes?
        if let overItem { overwritten = try await fresh(overItem) } else { overwritten = nil }
        return try required(FSRenameItemResult(newName: FSFileName(string: required(value["name"] as? String)),
            renamedItemAttributes: await fresh(item), sourceDirectoryAttributes: await fresh(source),
            destinationDirectoryAttributes: await fresh(destination), overItemAttributes: overwritten, freeSpace: nil))
    }
    func removeItem(_ item: FSItem, named name: FSFileName, from directory: FSItem, context: FSContext) async throws -> FSRemoveItemResult {
        _ = try await client.call("remove", ["id": id(item), "parent": id(directory), "name": filename(name)])
        return try required(FSRemoveItemResult(itemAttributes: await fresh(item), directoryAttributes: await fresh(directory), freeSpace: nil))
    }
    func attributes(_ request: FSItem.GetAttributesRequest, of item: FSItem, context: FSContext) async throws -> FSGetAttributesResult {
        try required(FSGetAttributesResult(attributes: await fresh(item)))
    }
    func setAttributes(_ request: FSItem.SetAttributesRequest, on item: FSItem, context: FSContext) async throws -> FSSetAttributesResult {
        var fields: Object = ["id": try id(item)]
        var consumed: FSItem.Attribute = []
        if request.isValid(.size) { fields["size"] = request.size; consumed.insert(.size) }
        if request.isValid(.mode) { fields["mode"] = request.mode; consumed.insert(.mode) }
        let value = try await client.call("setattr", fields)
        request.consumedAttributes = consumed
        return try required(FSSetAttributesResult(attributes: items.attributes(required(value["attributes"] as? Object)), freeSpace: nil))
    }
    func enumerateDirectory(_ directory: FSItem, startingAt cookie: FSDirectoryCookie, verifier: FSDirectoryVerifier,
                            attributes request: FSItem.GetAttributesRequest?, packer: FSDirectoryEntryPacker,
                            context: FSContext) async throws -> FSEnumerateDirectoryResult {
        var next = cookie.rawValue
        var current = verifier.rawValue
        // Request bounded pages until the kernel's packer fills or the directory ends.
        while true {
            let value = try await client.call("enumerate", ["parent": id(directory), "cookie": next, "verifier": current])
            current = try uint(value["verifier"])
            let rows = try required(value["entries"] as? [Object])
            if rows.isEmpty { break }
            for row in rows {
                let attrs = try items.attributes(required(row["attributes"] as? Object))
                let name = try required(row["name"] as? String)
                let candidate = try uint(row["cookie"])
                if request != nil && (name == "." || name == "..") { next = candidate; continue }
                if !packer.packEntry(name: FSFileName(string: name), itemType: attrs.type, itemID: attrs.fileID,
                                     nextCookie: FSDirectoryCookie(candidate), attributes: request == nil ? nil : attrs) {
                    return try required(FSEnumerateDirectoryResult(verifier: current))
                }
                next = candidate
            }
        }
        return try required(FSEnumerateDirectoryResult(verifier: current))
    }
    func read(from item: FSItem, at offset: off_t, length: Int, into buffer: FSMutableFileDataBuffer) async throws -> FSReadFileResult {
        guard offset >= 0, length >= 0 else { throw posix(EINVAL) }
        guard length <= buffer.length else { throw posix(EIO) }
        let itemID = try id(item)
        var filled = 0
        // A successful FSKit short read denotes EOF, not the RPC quota. Fill the
        // supplied buffer in bounded chunks; no pointer or item lock spans IO.
        while true {
            let requested = min(length - filled, 65536)
            let (position, overflow) = offset.addingReportingOverflow(off_t(filled))
            guard !overflow else { throw posix(EOVERFLOW) }
            let value = try await client.call("read", ["id": itemID, "offset": position, "length": requested])
            let bytes = try required(value["bytes"] as? [UInt8])
            let attributes = try required(value["attributes"] as? Object)
            let size = try uint(attributes["size"])
            let available = size > UInt64(position) ? size - UInt64(position) : 0
            // The backend reads exactly the available range and reports its
            // matching catalog snapshot. An unexplained short reply is an error.
            guard bytes.count == Int(min(UInt64(requested), available)) else { throw posix(EIO) }
            try buffer.withUnsafeMutableBytes { destination in
                guard filled <= destination.count, bytes.count <= destination.count - filled else { throw posix(EIO) }
                bytes.withUnsafeBytes { source in
                    if !source.isEmpty {
                        let target = UnsafeMutableRawBufferPointer(rebasing: destination[filled..<(filled + bytes.count)])
                        target.copyMemory(from: source)
                    }
                }
            }
            filled += bytes.count
            if filled == length || bytes.count < requested {
                return try required(FSReadFileResult(bytesRead: filled, itemAttributes: items.attributes(attributes)))
            }
        }
    }
    func write(contents: Data, to item: FSItem, at offset: off_t) async throws -> FSWriteFileResult {
        guard offset >= 0 else { throw posix(EINVAL) }
        // FSKit may offer a larger buffer. A short write keeps each RPC bounded.
        let value = try await client.call("write", ["id": id(item), "offset": offset, "bytes": Array(contents.prefix(65536))])
        return try required(FSWriteFileResult(bytesWritten: Int(uint(value["count"])),
            itemAttributes: items.attributes(required(value["attributes"] as? Object)), freeSpace: nil))
    }
    // Omitting supportedXattrNames selects general native xattr support.
    var xattrOperationsInhibited: Bool { false }
    func xattr(named name: FSFileName, of item: FSItem, context: FSContext) async throws -> FSGetXattrResult {
        let value = try await client.call("get_xattr", ["id": id(item), "name": filename(name)])
        let bytes = try required(value["bytes"] as? [UInt8])
        guard bytes.count <= 65536 else { throw posix(EIO) }
        return try required(FSGetXattrResult(xattrValue: Data(bytes)))
    }
    func setXattr(named name: FSFileName, to value: Data?, on item: FSItem,
                  policy: FSVolume.SetXattrPolicy, context: FSContext) async throws -> FSSetXattrResult {
        var fields: Object = ["id": try id(item), "name": try filename(name), "policy": policy.rawValue]
        if policy != .delete {
            guard let bytes = value else { throw posix(EINVAL) }
            guard bytes.count <= 65536 else { throw posix(E2BIG) }
            fields["bytes"] = Array(bytes)
        }
        _ = try await client.call("set_xattr", fields)
        return try required(FSSetXattrResult(freeSpace: nil))
    }
    func xattrs(of item: FSItem, context: FSContext) async throws -> FSListXattrsResult {
        let value = try await client.call("list_xattrs", ["id": id(item)])
        let names = try required(value["names"] as? [String])
        guard names.count <= 64 else { throw posix(EIO) }
        return try required(FSListXattrsResult(xattrNames: names.map { FSFileName(string: $0) }))
    }
    var isDataCacheInhibited: Bool { false }
    func open(_ item: FSItem, modes: FSVolume.OpenModes, cacheMode: FSVolume.DataCacheMode, context: FSContext) async throws -> FSOpenItemResult {
        _ = try await client.call("open", ["id": id(item), "requested_cache": cacheMode.rawValue])
        return FSOpenItemResult(grantedCoherency: .noCache)
    }
    func close(_ item: FSItem, context: FSContext) async {
        // All writes are durable before their successful reply, independent of
        // this nonthrowing close notification and of file-level fsync behavior.
        do { _ = try await client.call("close", ["id": id(item)]) }
        catch { log.error("Close notification failed: \(error.localizedDescription, privacy: .public)") }
    }
    func upgrade(_ item: FSItem, cacheMode: FSVolume.DataCacheMode, context: FSContext) async throws -> FSUpgradeItemResult {
        FSUpgradeItemResult(grantedCoherency: .noCache)
    }
}
