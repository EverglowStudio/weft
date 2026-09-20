import Darwin
import FSKit
import Foundation

typealias Object = [String: Any]

func posix(_ code: Int32 = EIO) -> Error { fs_errorForPOSIXError(code) }
func required<T>(_ value: T?) throws -> T { guard let value else { throw posix() }; return value }
func uint(_ value: Any?) throws -> UInt64 { try required(value as? NSNumber).uint64Value }

struct GateClient {
    let port: Int
    let token: String
    let run: String
    let volumeID: UUID

    init(resource: FSResource) throws {
        guard let resource = resource as? FSGenericURLResource,
              let url = URLComponents(url: resource.url, resolvingAgainstBaseURL: false),
              url.scheme == "weftp04", url.host == "127.0.0.1", let port = url.port,
              let token = url.queryItems?.first(where: { $0.name == "token" })?.value,
              let run = url.queryItems?.first(where: { $0.name == "run" })?.value,
              token.count == 64, token.allSatisfy({ $0.isHexDigit }),
              run.count == 32, run.allSatisfy({ $0.isHexDigit }) else { throw posix(EINVAL) }
        let parts = [8, 4, 4, 4, 12]
        var index = run.startIndex
        let uuid = parts.map { size -> String in
            let end = run.index(index, offsetBy: size)
            defer { index = end }
            return String(run[index..<end])
        }.joined(separator: "-")
        self.volumeID = try required(UUID(uuidString: uuid))
        self.port = port; self.token = token; self.run = run
    }

    func call(_ op: String, _ fields: Object = [:]) async throws -> Object {
        var body = fields
        body["op"] = op; body["token"] = token
        var request = URLRequest(url: URL(string: "http://127.0.0.1:\(port)/callback")!)
        request.httpMethod = "POST"
        request.timeoutInterval = 10
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.httpBody = try JSONSerialization.data(withJSONObject: body)
        // The backend admits one bounded request, replies, and closes the connection.
        let (data, response) = try await URLSession.shared.data(for: request)
        guard (response as? HTTPURLResponse)?.statusCode == 200, data.count <= 4 * 1024 * 1024,
              let object = try JSONSerialization.jsonObject(with: data) as? Object else { throw posix() }
        if let code = object["errno"] as? NSNumber { throw posix(code.int32Value) }
        return try required(object["ok"] as? Object)
    }
}

final class GateItem: FSItem {
    let id: UInt64
    init(_ id: UInt64) { self.id = id; super.init() }
}

// IO completes before entering this synchronization context. It orders attribute
// construction, final FSKit reply delivery, and tryReclaim; never IO or an await.
final class GateItems {
    private let lock = NSLock()
    private var values: [UInt64: GateItem] = [:]
    // Retain metadata high-water marks across FSItem reclamation. The backend
    // retains at most 256 inode IDs for this run, so this map is also bounded.
    private var snapshots: [UInt64: GateMetadata] = [:]

    private func attributesLocked(_ incoming: GateMetadata) throws -> FSItem.Attributes {
        let selected: GateMetadata
        if let known = snapshots[incoming.id], known.revision > incoming.revision {
            selected = known
        } else {
            snapshots[incoming.id] = incoming
            selected = incoming
        }
        // FSKit allocates an internal sequence number when attributes are made.
        // A late old response must never acquire a newer sequence with old fields.
        return try selected.makeAttributes()
    }

    func attributes(_ object: Object) throws -> FSItem.Attributes {
        let snapshot = try GateMetadata(object)
        lock.lock(); defer { lock.unlock() }
        return try attributesLocked(snapshot)
    }

    func deliver<Result>(_ object: Object,
                         make: (GateItem, FSItem.Attributes) throws -> Result,
                         reply: (Result?, Error?) -> Void) throws {
        let snapshot = try GateMetadata(object)
        lock.lock(); defer { lock.unlock() }
        let attrs = try attributesLocked(snapshot)
        let item = values[snapshot.id] ?? GateItem(snapshot.id)
        values[snapshot.id] = item
        let result = try make(item, attrs)
        // Use FSKit's explicit completion handler. An async return would release
        // the lock before the framework counted the item handed to the kernel.
        reply(result, nil)
    }

    func reclaim(_ item: GateItem) {
        lock.lock(); defer { lock.unlock() }
        _ = item.tryReclaim {
            if self.values[item.id] === item { self.values.removeValue(forKey: item.id) }
        }
    }
}

private struct GateMetadata {
    let id: UInt64
    let revision: UInt64
    let parent: UInt64
    let kind: String
    let mode: UInt32
    let links: UInt32
    let size: UInt64
    let version: UInt64

    init(_ object: Object) throws {
        id = try uint(object["id"]); revision = try uint(object["revision"])
        parent = try uint(object["parent"]); kind = try required(object["kind"] as? String)
        mode = UInt32(try uint(object["mode"])); links = UInt32(try uint(object["links"]))
        size = try uint(object["size"]); version = try uint(object["version"])
    }

    // Called only by GateItems while its attribute/delivery lock is held.
    func makeAttributes() throws -> FSItem.Attributes {
        let result = FSItem.Attributes()
        result.fileID = try required(FSItem.Identifier(rawValue: id))
        result.parentID = try required(FSItem.Identifier(rawValue: parent))
        result.type = kind == "directory" ? .directory : (kind == "symlink" ? .symlink : .file)
        result.mode = mode
        result.uid = getuid(); result.gid = getgid()
        result.linkCount = links
        result.size = size
        result.allocSize = (result.size + 4095) / 4096 * 4096
        result.flags = 0
        result.supportsLimitedXAttrs = false
        result.inhibitKernelOffloadedIO = true
        let stamp = timespec(tv_sec: Int(version) + 1_790_000_000, tv_nsec: 0)
        result.modifyTime = stamp; result.changeTime = stamp; result.accessTime = stamp
        result.birthTime = stamp; result.addedTime = stamp; result.backupTime = stamp
        return result
    }
}
