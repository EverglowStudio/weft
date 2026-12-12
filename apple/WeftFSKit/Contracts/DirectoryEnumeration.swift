import Darwin
import FSKit
import Foundation
import WeftMountBridge

// Run only through generated_swift_directory_handoff. Rust controls the real
// loopback lease and page requests through barriers separate from Connect.
@main
struct DirectoryEnumerationContract {
    private static func report(_ state: String) {
        FileHandle.standardOutput.write(Data((state + "\n").utf8))
    }

    private static func expect(_ number: Int, _ body: () async throws -> Void) async throws {
        do {
            try await body()
            preconditionFailure("Expected a directory error")
        } catch {
            let mapped = error as NSError
            precondition(mapped.domain == NSPOSIXErrorDomain && mapped.code == number)
        }
    }

    static func main() async throws {
        var input = FileHandle.standardInput.bytes.lines.makeAsyncIterator()
        func receive(_ expected: String) async throws {
            let line = try await input.next()
            precondition(line == expected)
        }

        let url = try required(try await input.next())
        let bridge = try await MountBridge.connect(resourceUrl: url, filesystemType: "weftfs",
                                                   process: NativeProcessIdentity.current.get())
        let volume = try WeftVolume(bridge: bridge, info: bridge.info(), filesystemType: "weftfs")
        let root = try await bridge.rootItem()
        let id = try bridge.retainItem(snapshot: root)
        let directory = WeftItem(fileID: root.entry.fileId, nativeID: id, kind: .directory)

        // Both operations must deliver their result even to an already cancelled caller.
        try await Task {
            withUnsafeCurrentTask { $0?.cancel() }
            let lease = try await bridge.beginDirectory(nativeId: id, cookie: 0, verifier: 0)
            precondition(Task.isCancelled && !lease.isEmpty)
            try await bridge.endDirectory(leaseId: lease)
            precondition(Task.isCancelled)
        }.value
        report("ready")

        for _ in 0..<3 {
            try await receive("enumerate")
            let callback = Task {
                try await expect(Int(ECANCELED)) {
                    _ = try await volume.enumerateDirectory(directory, startingAt: .initial,
                        verifier: .initial, attributes: nil) { _, _, _, _, _ in false }
                }
            }
            try await receive("cancel")
            callback.cancel()
            report("cancelled")
            try await callback.value
            report("returned")
        }

        try await receive("fill")
        var leases = [String]()
        for _ in 0..<64 {
            leases.append(try await bridge.beginDirectory(nativeId: id, cookie: 0, verifier: 0))
        }
        do {
            _ = try await bridge.beginDirectory(nativeId: id, cookie: 0, verifier: 0)
            preconditionFailure("Directory callback capacity exceeded")
        } catch let error as MountError {
            guard case let .Failure(.capacity, _, resource?) = error else { throw error }
            precondition(resource.site == .bridgeDirectoryCallbacks)
            precondition(resource.used == 64 && resource.limit == 64 && resource.reserved == 0)
            precondition((nativeError(error) as NSError).code == Int(EBUSY))
        }
        report("full")
        try await receive("drain")
        for lease in leases { try await bridge.endDirectory(leaseId: lease) }
        try await checkPacking(bridge, volume, directory)
        report("drained")

        // A failed page remains primary when returning the lease also fails.
        try await receive("fail")
        try await expect(Int(EBUSY)) {
            _ = try await volume.enumerateDirectory(directory, startingAt: .initial,
                verifier: .initial, attributes: nil) { _, _, _, _, _ in
                preconditionFailure("Failed page packed an entry")
            }
        }
        report("failed")
        try await receive("detach")
        try bridge.retireItem(nativeId: id)
        try await bridge.reclaimItem(nativeId: id)
        do {
            try await bridge.detach()
            preconditionFailure("Lost the cleanup failure")
        } catch MountError.Failure(.io, _, _) {}
    }

    private static func checkPacking(_ bridge: MountBridge, _ volume: WeftVolume,
                                     _ directory: WeftItem) async throws {
        let id = directory.nativeID
        let lease = try await bridge.beginDirectory(nativeId: id, cookie: 0, verifier: 0)
        let first = try await bridge.enumerateItem(nativeId: id, leaseId: lease, cookie: 0,
                                                   verifier: 0, includeDots: true)
        try await bridge.endDirectory(leaseId: lease)
        precondition(first.entries.count == 128 && first.hasMore)
        let types: [FSItem.ItemType] = [.directory, .directory, .directory, .file, .symlink, .symlink]
        var newer = first.entries[3].snapshot
        newer.sequence += 1
        newer.attributes.size = 420
        _ = try volume.items.attributes(newer)
        for (index, type) in types.enumerated() {
            let row = first.entries[index].snapshot
            let native = try volume.items.attributes(row)
            precondition(native.isValid(.type) && native.isValid(.fileID))
            precondition(native.type == type && native.fileID.rawValue == row.entry.fileId)
            if index == 3 { precondition(native.size == 420 && native.size != row.attributes.size) }
        }

        let verifier = FSDirectoryVerifier(first.verifier)
        func pack(_ from: UInt64, accepting count: Int, attempts: Int) async throws -> UInt64 {
            var accepted = from
            var calls = 0
            _ = try await volume.enumerateDirectory(directory, startingAt: FSDirectoryCookie(from),
                verifier: from == 0 ? .initial : verifier, attributes: nil) { name, type, fileID, next, attrs in
                let index = Int(accepted)
                precondition(attrs == nil && next.rawValue == accepted + 1)
                if index < first.entries.count {
                    let entry = first.entries[index].snapshot.entry
                    precondition(name.data == Data(entry.name.utf8) && fileID.rawValue == entry.fileId)
                    precondition(type == (index < types.count ? types[index] : .directory))
                } else {
                    precondition(name.string == "item-\(index - 2)" && fileID.rawValue == accepted + 8)
                }
                calls += 1
                if calls > count { return false }
                accepted = next.rawValue
                return true
            }
            precondition(calls == attempts)
            return accepted
        }
        let none = try await pack(0, accepting: 0, attempts: 1)
        precondition(none == 0)
        let partial = try await pack(3, accepting: 126, attempts: 127)
        let last = try await pack(partial, accepting: 3, attempts: 3)
        let eof = try await pack(last, accepting: 0, attempts: 0)
        precondition(eof == 132)
        let fields: [FSItem.Attribute] = [
            .type, .mode, .linkCount, .uid, .gid, .flags, .size, .allocSize, .fileID, .parentID,
            .accessTime, .modifyTime, .changeTime, .birthTime, .backupTime, .addedTime,
            .supportsLimitedXAttrs, .inhibitKernelOffloadedIO,
        ]
        let all = fields.reduce(FSItem.Attribute(rawValue: 0)) { $0.union($1) }
        let unknown = FSItem.Attribute(rawValue: 1 << 18)
        for mask in [FSItem.Attribute(rawValue: 0), all, unknown, all.union(unknown)] + fields {
            let request = FSItem.GetAttributesRequest()
            request.wantedAttributes = mask
            try await expect(Int(ENOTSUP)) {
                _ = try await volume.enumerateDirectory(directory, startingAt: FSDirectoryCookie(partial),
                    verifier: verifier, attributes: request) { _, _, _, _, _ in
                    preconditionFailure("Bulk requests must not pack entries")
                }
            }
        }
        try await expect(FSError.Code.invalidDirectoryCookie.rawValue) {
            _ = try await pack(.max, accepting: 0, attempts: 0)
        }
        do {
            _ = try await bridge.beginDirectory(nativeId: id, cookie: .max, verifier: first.verifier)
            preconditionFailure("Accepted unknown cookie")
        } catch let error as MountError {
            guard case let .Failure(.invalidDirectoryCookie, _, resource?) = error else { throw error }
            precondition(resource.site == .bridgeCookie)
            precondition((nativeError(error) as NSError).code == Int(ESTALE))
        }
        let protectedItem = MountError.Failure(code: .permissionDenied, message: "resource bridge_pending 5 6", resource: nil)
        precondition((nativeError(protectedItem) as NSError).code == Int(EPERM))
    }
}
