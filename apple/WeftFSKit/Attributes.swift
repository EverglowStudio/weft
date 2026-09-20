import Darwin
import FSKit
import WeftMountBridge

/// Converts the SDK request without storing any mutable file metadata in Swift.
struct NativeAttributeRequest {
    let update: AttributeUpdate
    let consumed: FSItem.Attribute

    init(_ request: FSItem.SetAttributesRequest, creating: Bool = false) throws {
        let readOnly: [FSItem.Attribute] = [.linkCount, .allocSize, .fileID, .parentID, .changeTime,
                                            .supportsLimitedXAttrs, .inhibitKernelOffloadedIO]
        guard !readOnly.contains(where: request.isValid), creating || !request.isValid(.type) else {
            throw fsError(EINVAL)
        }
        var consumed: FSItem.Attribute = []
        func value<T>(_ attribute: FSItem.Attribute, _ read: () throws -> T) rethrows -> T? {
            guard request.isValid(attribute) else { return nil }
            consumed.insert(attribute)
            return try read()
        }
        update = try AttributeUpdate(
            mode: value(.mode) { request.mode },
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
    }

    func finish(_ request: FSItem.SetAttributesRequest, kind: EntryKind) {
        var actual = consumed
        // SDK requires non-file size changes to be ignored, not reported applied.
        if kind != .file { actual.remove(.size) }
        request.consumedAttributes = actual
    }
}
