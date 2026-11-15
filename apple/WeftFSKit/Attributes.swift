import Darwin
import FSKit
import WeftMountBridge

extension EntryKind {
    var nativeItemType: FSItem.ItemType {
        switch self {
        case .file: return .file
        case .directory: return .directory
        case .cycleLink, .generationLink: return .symlink
        }
    }
}

/// Converts the SDK request without storing any mutable file metadata in Swift.
struct NativeAttributeRequest {
    let update: AttributeUpdate
    let consumed: FSItem.Attribute
    private let requestedType: FSItem.ItemType?

    var requiresTypeCheck: Bool { requestedType != nil }

    init(_ request: FSItem.SetAttributesRequest, creating: Bool = false) throws {
        let readOnly: [FSItem.Attribute] = [.linkCount, .allocSize, .fileID, .parentID, .changeTime,
                                            .supportsLimitedXAttrs, .inhibitKernelOffloadedIO]
        guard !readOnly.contains(where: request.isValid), creating || !request.isValid(.type) else {
            throw fsError(EINVAL)
        }
        var requestedType: FSItem.ItemType? = creating && request.isValid(.type) ? request.type : nil
        var consumed: FSItem.Attribute = []
        func value<T>(_ attribute: FSItem.Attribute, _ read: () throws -> T) rethrows -> T? {
            guard request.isValid(attribute) else { return nil }
            consumed.insert(attribute)
            return try read()
        }
        update = try AttributeUpdate(
            mode: value(.mode) {
                let raw = request.mode
                let permissions: UInt32 = 0o7777
                let typeMask = UInt32(S_IFMT)
                // FSKit can supply a complete POSIX mode. Only the permission
                // bits belong in the catalog; never silently discard other bits.
                guard raw & ~(typeMask | permissions) == 0 else { throw fsError(EINVAL) }
                let modeType: FSItem.ItemType?
                switch raw & typeMask {
                case 0: modeType = nil
                case UInt32(S_IFREG): modeType = .file
                case UInt32(S_IFDIR): modeType = .directory
                case UInt32(S_IFLNK): modeType = .symlink
                default: throw fsError(EINVAL)
                }
                if let modeType {
                    guard requestedType == nil || requestedType == modeType else { throw fsError(EINVAL) }
                    requestedType = modeType
                }
                return raw & permissions
            },
            uid: value(.uid) { request.uid },
            gid: value(.gid) { request.gid },
            flags: value(.flags) { request.flags },
            size: value(.size) { request.size },
            accessTimeNs: value(.accessTime) { try wireTime(request.accessTime) },
            modifyTimeNs: value(.modifyTime) { try wireTime(request.modifyTime) },
            birthTimeNs: value(.birthTime) { try wireTime(request.birthTime) },
            addedTimeNs: value(.addedTime) { try wireTime(request.addedTime) },
            backupTimeNs: value(.backupTime) { try wireTime(request.backupTime) })
        self.consumed = consumed
        self.requestedType = requestedType
    }

    // Validate against the same native item's Rust identity, or the SDK create
    // operand. Type bits describe that object; they never request a type change.
    func validateType(_ kind: EntryKind) throws {
        guard let requestedType else { return }
        guard requestedType == kind.nativeItemType else { throw fsError(EINVAL) }
    }

    func finish(_ request: FSItem.SetAttributesRequest, kind: EntryKind) {
        var actual = consumed
        // SDK requires non-file size changes to be ignored, not reported applied.
        if kind != .file { actual.remove(.size) }
        request.consumedAttributes = actual
    }
}
