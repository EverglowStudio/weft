import Darwin
import FSKit
import Foundation
import WeftMountBridge

// From the Weft root, using an existing matching bindings and bundle pair (zsh):
// out=$(mktemp -d)
// xcrun swiftc -parse-as-library -swift-version 5 -target "$(uname -m)-apple-macos27.0" \
//   -sdk "$(xcrun --sdk macosx --show-sdk-path)" -module-cache-path "$out/cache" \
//   -I "$FSKIT_BINDINGS" -I "$FSKIT_BUNDLE/module" \
//   -Xcc "-fmodule-map-file=$FSKIT_BINDINGS/WeftMountBridgeFFI.modulemap" \
//   apple/WeftFSKit/{Attributes,Callbacks,IO,Items,Namespace,NativeReply,NativeSupport,SetAttributesDiagnostic,Volume}.swift \
//   apple/WeftFSKit/Contracts/DirectoryEnumeration.swift "$FSKIT_BUNDLE/module/WeftMountBridge.o" \
//   "$FSKIT_BINDINGS/libweft_mount_bridge.a" -framework FSKit -framework Security -framework SystemConfiguration \
//   -lresolv -liconv -o "$out/directory-contract" && "$out/directory-contract"

private typealias Page = Result<NativeDirectoryPage, MountError>
private enum Step {
    case select(Snapshot, returning: Snapshot? = nil)
    case begin(UInt64, UInt64, FailureCode? = nil)
    case page(UInt64, UInt64, Page, dots: Bool = true)
    case end(FailureCode? = nil)
}

// One awaited callback at a time. An unexpected bridge call fails the contract.
private final class DirectoryBridge: MountBridge, @unchecked Sendable {
    var steps: ArraySlice<Step> = []
    var selects = 0
    private func next(_ method: StaticString = #function) -> Step {
        guard let step = steps.popFirst() else { preconditionFailure("Unexpected \(method)") }
        return step
    }

    override func beginDirectory(nativeId: UInt64, cookie: UInt64, verifier: UInt64) async throws -> String {
        guard case let .begin(c, v, failure) = next(), (cookie, verifier) == (c, v), nativeId == 73
        else { preconditionFailure("Unexpected begin at \(cookie)/\(verifier)") }
        if let failure { throw MountError.Failure(code: failure, message: "contract") }
        return "test-lease"
    }

    override func enumerateItem(nativeId: UInt64, leaseId: String, cookie: UInt64, verifier: UInt64,
                                includeDots: Bool) async throws -> NativeDirectoryPage {
        guard case let .page(c, v, result, dots) = next(), (cookie, verifier) == (c, v),
              nativeId == 73, leaseId == "test-lease", includeDots == dots
        else { preconditionFailure("Unexpected page at \(cookie)/\(verifier)") }
        return try result.get()
    }

    override func endDirectory(leaseId: String) async throws {
        guard case let .end(failure) = next(), leaseId == "test-lease"
        else { preconditionFailure("Unexpected end") }
        if let failure { throw MountError.Failure(code: failure, message: "contract") }
    }

    override func selectSnapshot(nativeId: UInt64, snapshot: Snapshot) throws -> Snapshot {
        guard case let .select(incoming, selected) = next(), nativeId == 0, snapshot == incoming
        else { preconditionFailure("Unexpected selectSnapshot") }
        selects += 1
        return selected ?? snapshot
    }
    override func retainItem(snapshot: Snapshot) throws -> UInt64 { preconditionFailure("Unexpected retainItem") }
    override func getItem(nativeId: UInt64) async throws -> Snapshot { preconditionFailure("Unexpected getItem") }
}

@main
struct DirectoryEnumerationContract {
    private static let fields: [FSItem.Attribute] = [
        .type, .mode, .linkCount, .uid, .gid, .flags, .size, .allocSize, .fileID, .parentID,
        .accessTime, .modifyTime, .changeTime, .birthTime, .backupTime, .addedTime,
        .supportsLimitedXAttrs, .inhibitKernelOffloadedIO,
    ]

    private static func sameAttributes(_ actual: FSItem.Attributes, _ expected: FSItem.Attributes) {
        // SDK 27 capability setters preserve their Boolean values but do not
        // set isValid bits; check those getters below, separately from metadata.
        for field in fields where field != .supportsLimitedXAttrs && field != .inhibitKernelOffloadedIO {
            precondition(actual.isValid(field) && expected.isValid(field), "Invalid SDK attribute bit \(field.rawValue)")
        }
        precondition(actual.type == expected.type && actual.mode == expected.mode && actual.linkCount == expected.linkCount)
        precondition(actual.uid == expected.uid && actual.gid == expected.gid && actual.flags == expected.flags)
        precondition(actual.size == expected.size && actual.allocSize == expected.allocSize)
        precondition(actual.fileID == expected.fileID && actual.parentID == expected.parentID)
        precondition(actual.supportsLimitedXAttrs == expected.supportsLimitedXAttrs &&
                     actual.inhibitKernelOffloadedIO == expected.inhibitKernelOffloadedIO)
        precondition(!actual.supportsLimitedXAttrs && actual.inhibitKernelOffloadedIO)
        let a = [actual.accessTime, actual.modifyTime, actual.changeTime, actual.birthTime, actual.backupTime, actual.addedTime]
        let e = [expected.accessTime, expected.modifyTime, expected.changeTime, expected.birthTime, expected.backupTime, expected.addedTime]
        for (a, e) in zip(a, e) { precondition(a.tv_sec == e.tv_sec && a.tv_nsec == e.tv_nsec) }
    }

    private static func row(_ name: String, _ kind: EntryKind, _ id: UInt64, _ cookie: UInt64) -> NativeDirectoryEntry {
        let file = kind == .file ? ItemFile(hash: "fixture", size: 42, mediaType: "application/octet-stream") : nil
        let target = kind == .cycleLink ? ".." : (kind == .generationLink ? "generation" : nil)
        let entry = Entry(occurrenceId: 100 + cookie, fileId: id, parent: 2, entryId: nil,
            canonicalItemId: "item-\(id)", name: name, kind: kind, file: file, linkTarget: target,
            revision: 1, contentRevision: file == nil ? nil : 1, present: true)
        let attributes = WeftMountBridge.Attributes(mode: 0o755, uid: 501, gid: 20, flags: 0x8001,
            size: file?.size ?? 0, allocatedSize: file == nil ? 0 : 4096, linkCount: kind == .directory ? 2 : 1,
            accessTimeNs: -1, modifyTimeNs: 2_519_025_326, changeTimeNs: 3, birthTimeNs: 4, addedTimeNs: 5, backupTimeNs: 6)
        return NativeDirectoryEntry(snapshot: Snapshot(entry: entry, attributes: attributes, parentFileId: 2,
            nativeIncarnation: kind == .file ? 81 : id, sequence: 1, retainId: nil), nextCookie: cookie)
    }

    static func main() async throws {
        // The public gallery is an ordinary directory; both actual link kinds remain symlinks.
        let rows = [row(".", .directory, 2, 1), row("..", .directory, 2, 2),
                    row("Gallery", .directory, 40, 7), row("片段.bin", .file, 0x1_0000_0005, 11),
                    row("loop", .cycleLink, 42, 13), row("generation-link", .generationLink, 43, 17)]
        let types: [FSItem.ItemType] = [.directory, .directory, .directory, .file, .symlink, .symlink]
        let bridge = DirectoryBridge(noHandle: .init())
        let info = MountInfo(session: .init(mountId: "mount", sessionId: "session"), root: rows[0].snapshot,
            volumeUuid: "00000000-0000-4000-8000-000000000001", volumeName: "Contract",
            statistics: .init(blockSize: 4096, totalBytes: 0, freeBytes: 0, availableBytes: 0, totalFiles: 0, freeFiles: 0))
        let volume = try WeftVolume(bridge: bridge, info: info, filesystemType: "weft")
        let directory = WeftItem(fileID: 2, nativeID: 73)

        // Compare against real per-item conversion, including a newer selected size.
        var selected = rows.map { $0.snapshot }
        selected[3].sequence += 1
        selected[3].attributes.size = 420
        func selections(_ indices: [Int]) -> [Step] {
            indices.map { .select(rows[$0].snapshot, returning: selected[$0]) }
        }
        bridge.steps = selections(Array(rows.indices))[...]
        let native = try rows.map { try volume.items.attributes($0.snapshot) }
        for i in rows.indices {
            precondition(native[i].isValid(.type) && native[i].isValid(.fileID))
            precondition(native[i].type == types[i] && native[i].fileID.rawValue == rows[i].snapshot.entry.fileId)
        }
        precondition(bridge.steps.isEmpty)
        precondition(native[3].size == 420 && native[3].size != rows[3].snapshot.attributes.size)

        // Observe the public packEntry arguments and its Bool contract, not the SDK's byte packing.
        @discardableResult
        func run(_ steps: [Step], from cookie: FSDirectoryCookie = .initial,
                 verifier: FSDirectoryVerifier = .initial, request: FSItem.GetAttributesRequest? = nil,
                 attempts: [Int] = [], space: Int = .max, error expected: Int? = nil) async throws -> FSDirectoryCookie {
            bridge.steps = steps[...]
            bridge.selects = 0
            var count = 0, accepted = cookie
            do {
                _ = try await volume.enumerateDirectory(directory, startingAt: cookie, verifier: verifier,
                    attributes: request) { name, type, id, next, attributes in
                    precondition(count < attempts.count, "Unexpected packEntry")
                    let i = attempts[count]
                    precondition(name.data == Data(rows[i].snapshot.entry.name.utf8))
                    precondition(type == native[i].type && id == native[i].fileID && next.rawValue == rows[i].nextCookie)
                    precondition(bridge.selects == (request == nil ? 0 : count + 1))
                    if request != nil {
                        guard let attributes else { preconditionFailure("Missing typed attributes") }
                        sameAttributes(attributes, native[i])
                    } else { precondition(attributes == nil) }
                    count += 1
                    guard count <= space else { return false }
                    accepted = next
                    return true
                }
                precondition(expected == nil, "Expected an enumeration error")
            } catch {
                guard let expected else { throw error }
                let ns = error as NSError
                precondition(ns.domain == NSPOSIXErrorDomain && ns.code == expected, "Unexpected error: \(ns)")
            }
            precondition(count == attempts.count && bridge.steps.isEmpty, "Missing packEntry or bridge call")
            precondition(bridge.selects == (request == nil ? 0 : count))
            return accepted
        }

        let v: UInt64 = 59
        let verifier = FSDirectoryVerifier(v)
        func page(_ entries: [NativeDirectoryEntry], more: Bool = false, verifier: UInt64 = 59) -> Page {
            .success(.init(entries: entries, verifier: verifier, hasMore: more))
        }
        let first = page(Array(rows[0...2]), more: true)
        let second = page(Array(rows[3...5]))
        let initial: [Step] = [.begin(0, 0), .page(0, 0, first)]

        // Reject the first row; then fill across a page boundary and resume at the last accepted cookie.
        let none = try await run([.begin(0, 0), .page(0, 0, page(Array(rows[0...1]), more: true)), .end()],
                                 attempts: [0], space: 0)
        precondition(none == .initial)
        let partial = try await run(initial + [.page(7, v, second), .end()], attempts: [0, 1, 2, 3, 4], space: 4)
        let last = try await run([.begin(11, v), .page(11, v, page(Array(rows[4...5]))), .end()],
                                 from: partial, verifier: verifier, attempts: [4, 5])
        try await run([.begin(17, v), .page(17, v, page([])), .end()], from: last, verifier: verifier)

        let all = fields.reduce(FSItem.Attribute(rawValue: 0)) { $0.union($1) }
        precondition(WeftItems.supportedAttributes == all)
        func request(_ mask: FSItem.Attribute) -> FSItem.GetAttributesRequest {
            let request = FSItem.GetAttributesRequest()
            request.wantedAttributes = mask
            return request
        }
        let typed = request(all)
        // Every SDK field, their union, and an empty (but non-nil) request are supported.
        for mask in [FSItem.Attribute(rawValue: 0), all] + fields {
            try await run([.begin(0, 0), .page(0, 0, page(Array(rows[2...5])), dots: false)] +
                          selections([2, 3, 4, 5]) + [.end()], request: request(mask), attempts: [2, 3, 4, 5])
        }
        let unknown = FSItem.Attribute(rawValue: 1 << 18)
        for mask in [unknown, all.union(unknown)] {
            try await run([], request: request(mask), error: Int(ENOTSUP))
        }
        let typedStart: [Step] = [.begin(0, 0), .page(0, 0, page(Array(rows[2...3]), more: true), dots: false)]
        let typedNone = try await run(typedStart + selections([2]) + [.end()], request: typed, attempts: [2], space: 0)
        precondition(typedNone == .initial)
        let typedPartial = try await run(typedStart + selections([2, 3]) +
            [.page(11, v, page(Array(rows[4...5])), dots: false)] + selections([4]) + [.end()],
            request: typed, attempts: [2, 3, 4], space: 2)
        let typedLast = try await run([.begin(11, v), .page(11, v, page(Array(rows[4...5])), dots: false)] +
            selections([4, 5]) + [.end()], from: typedPartial, verifier: verifier, request: typed, attempts: [4, 5])
        try await run([.begin(17, v), .page(17, v, page([]), dots: false), .end()],
                      from: typedLast, verifier: verifier, request: typed)

        // A names checkpoint may replay a dots-only page: skip both, advancing to cookie 2.
        try await run([.begin(0, v), .page(0, v, page(Array(rows[0...1]), more: true), dots: false),
                       .page(2, v, page(Array(rows[2...5])), dots: false)] + selections([2, 3, 4, 5]) + [.end()],
                      from: none, verifier: verifier, request: typed, attempts: [2, 3, 4, 5])
        // The reverse keeps the typed checkpoint's cookies and does not insert dots.
        try await run([.begin(11, v), .page(11, v, page(Array(rows[4...5]))), .end()],
                      from: typedPartial, verifier: verifier, attempts: [4, 5])
        try await run([.begin(11, v, .invalidDirectoryCookie)], from: partial, verifier: verifier,
                      error: FSError.Code.invalidDirectoryCookie.rawValue)
        // Lookup and remove forward ordinary POSIX errors, even if their
        // parent directory was replaced during pathname resolution.
        let retiredDirectory = MountError.Failure(code: .invalidDirectoryCookie, message: "contract")
        let lookupError = nativeError(retiredDirectory) as NSError
        precondition(lookupError.domain == NSPOSIXErrorDomain && lookupError.code == Int(ESTALE))
        let protectedItem = MountError.Failure(code: .permissionDenied, message: "contract")
        let removalError = nativeError(protectedItem) as NSError
        precondition(removalError.domain == NSPOSIXErrorDomain && removalError.code == Int(EPERM))
        // A failure after accepted rows remains the primary error even when releasing the lease fails.
        try await run(initial + [.page(7, v, .failure(.Failure(code: .capacity, message: "contract"))), .end(.io)],
                      attempts: [0, 1, 2], error: Int(EBUSY))
        try await run(typedStart + selections([2, 3]) +
                      [.page(11, v, .failure(.Failure(code: .capacity, message: "contract")), dots: false), .end(.io)],
                      request: typed, attempts: [2, 3], error: Int(EBUSY))

        let stalled = NativeDirectoryEntry(snapshot: rows[0].snapshot, nextCookie: 0)
        for bad in [page([], more: true), page([], verifier: 0), page([stalled]), page(Array(repeating: rows[0], count: 129))] {
            for request: FSItem.GetAttributesRequest? in [nil, typed] {
                try await run([.begin(0, 0), .page(0, 0, bad, dots: request == nil), .end()], request: request, error: Int(EIO))
            }
        }
        print("FSKit directory enumeration contracts passed")
    }
}
