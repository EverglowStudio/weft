import Darwin
import FSKit
import Foundation
import WeftMountBridge

// Central-only executable contract against the real SDK request and production
// converter. Compile with Attributes.swift, NativeSupport.swift and the formally
// generated bridge module; this does not construct a MountBridge or mount.
@main
struct AttributeModeContract {
    private enum Failure: Error {
        case permissions, consumedTooEarly, consumedMask, inputChanged
        case typeCheckMissing, unexpectedSuccess, wrongError, unrelatedAttributes
    }

    private static func accept(_ mode: UInt32, kind: EntryKind, permissions: UInt32,
                               creating: Bool = false, type: FSItem.ItemType? = nil) throws {
        let request = FSItem.SetAttributesRequest()
        request.mode = mode
        if let type { request.type = type }
        let attributes = try NativeAttributeRequest(request, creating: creating)
        guard attributes.update.mode == permissions else { throw Failure.permissions }
        guard attributes.requiresTypeCheck == (mode & UInt32(S_IFMT) != 0 || type != nil) else {
            throw Failure.typeCheckMissing
        }
        try attributes.validateType(kind)
        guard request.consumedAttributes.isEmpty else { throw Failure.consumedTooEarly }
        guard request.mode == mode else { throw Failure.inputChanged }
        attributes.finish(request, kind: kind)
        guard request.consumedAttributes == [.mode] else { throw Failure.consumedMask }
    }

    private static func reject(_ operation: () throws -> Void) throws {
        do { try operation() }
        catch {
            let error = error as NSError
            guard error.domain == NSPOSIXErrorDomain, error.code == Int(EINVAL) else {
                throw Failure.wrongError
            }
            return
        }
        throw Failure.unexpectedSuccess
    }

    static func main() throws {
        let kinds: [(EntryKind, FSItem.ItemType, UInt32)] = [
            (.file, .file, UInt32(S_IFREG)),
            (.directory, .directory, UInt32(S_IFDIR)),
            (.cycleLink, .symlink, UInt32(S_IFLNK)),
        ]
        // The exact native-ui-03 failure and permission-only chmod requests.
        try accept(0o100644, kind: .file, permissions: 0o644)
        for (kind, _, typeBits) in kinds {
            for permissions in [UInt32(0), 0o644, 0o755, 0o7777] {
                try accept(permissions, kind: kind, permissions: permissions)
                try accept(typeBits | permissions, kind: kind, permissions: permissions)
            }
            for bit in 0..<12 {
                let permission = UInt32(1) << bit
                try accept(typeBits | permission, kind: kind, permissions: permission)
            }
            for (other, _, _) in kinds where other != kind {
                try reject { try accept(typeBits | 0o644, kind: other, permissions: 0o644) }
            }
        }
        // Every other S_IFMT encoding, including known unsupported node kinds,
        // fails rather than being erased. High bits must never be truncated.
        for encoding in 1...15 {
            let typeBits = UInt32(encoding) << 12
            if kinds.contains(where: { $0.2 == typeBits }) { continue }
            try reject { try accept(typeBits | 0o644, kind: .file, permissions: 0o644) }
        }
        for bit in 16..<32 {
            try reject { try accept((UInt32(1) << bit) | 0o100644, kind: .file, permissions: 0o644) }
        }

        try accept(0o100644, kind: .file, permissions: 0o644, creating: true, type: .file)
        try accept(0o40755, kind: .directory, permissions: 0o755, creating: true, type: .directory)
        try reject { try accept(0o100644, kind: .directory, permissions: 0o644, creating: true) }
        try reject { try accept(0o100644, kind: .file, permissions: 0o644, creating: true, type: .directory) }
        try reject { try accept(0o644, kind: .file, permissions: 0o644, creating: true, type: .directory) }
        // The ordinary read-only type guard remains strict even for a match.
        try reject { try accept(0o644, kind: .file, permissions: 0o644, type: .file) }

        let invalid = FSItem.SetAttributesRequest()
        invalid.mode = 0o100644
        invalid.linkCount = 1
        invalid.consumedAttributes = [.flags]
        try reject { _ = try NativeAttributeRequest(invalid) }
        guard invalid.consumedAttributes == [.flags] else { throw Failure.consumedMask }
        for nanoseconds in [-1, 1_000_000_000] {
            let request = FSItem.SetAttributesRequest()
            request.mode = 0o100644
            request.modifyTime = timespec(tv_sec: 0, tv_nsec: nanoseconds)
            try reject { _ = try NativeAttributeRequest(request) }
        }

        let request = FSItem.SetAttributesRequest()
        request.mode = 0o40755
        request.uid = 501
        request.gid = 20
        request.flags = 0x8001
        request.size = 12
        request.modifyTime = timespec(tv_sec: 2, tv_nsec: 519025326)
        request.birthTime = timespec(tv_sec: 1, tv_nsec: 518805027)
        let attributes = try NativeAttributeRequest(request)
        try attributes.validateType(.directory)
        guard attributes.update.uid == 501, attributes.update.gid == 20,
              attributes.update.flags == 0x8001, attributes.update.size == 12,
              attributes.update.modifyTimeNs == 2_519_025_326,
              attributes.update.birthTimeNs == 1_518_805_027 else { throw Failure.unrelatedAttributes }
        attributes.finish(request, kind: .directory)
        guard request.consumedAttributes == [.mode, .uid, .gid, .flags, .modifyTime, .birthTime] else {
            throw Failure.consumedMask
        }
        print("FSKit attribute-mode contracts passed")
    }
}
