import FSKit
import Foundation
import os
import WeftMountBridge

/// One bounded record per completed native set-attributes invocation. This local
/// diagnostic never retains an item, request, error message, or business state.
struct NativeSetAttributesDiagnostic {
    enum Stage: String {
        case convert
        case bridge
        case nativeAttributes = "native_attributes"
        case result
        case returnReady = "return_ready"
    }

    private static let log = Logger(subsystem: "studio.everglow.weft.fskit", category: "SetAttributes")
    private let fields: String
    // Admission and SDK-to-wire conversion happen before the bridge stage.
    var stage: Stage = .convert

    init(_ request: FSItem.SetAttributesRequest) {
        let known: [FSItem.Attribute] = [
            .type, .mode, .linkCount, .uid, .gid, .flags, .size, .allocSize,
            .fileID, .parentID, .accessTime, .modifyTime, .changeTime, .birthTime,
            .backupTime, .addedTime, .supportsLimitedXAttrs, .inhibitKernelOffloadedIO,
        ]
        var requested: FSItem.Attribute = []
        for attribute in known where request.isValid(attribute) { requested.insert(attribute) }
        // Observe the existing ordinary-request guard, including the type bit.
        // This mask is diagnostic only; NativeAttributeRequest owns validation.
        let rejected: FSItem.Attribute = [.type, .linkCount, .allocSize, .fileID, .parentID,
                                         .changeTime, .supportsLimitedXAttrs, .inhibitKernelOffloadedIO]
        let mode: UInt32? = requested.contains(.mode) ? request.mode : nil
        fields = [
            "requested=0x\(String(requested.rawValue, radix: 16))",
            "reject=0x\(String(requested.intersection(rejected).rawValue, radix: 16))",
            "mode=\(Self.number(mode))",
            "mode_invalid=\(Self.number(mode.map { $0 & ~UInt32(0o7777) }))",
            "access_nsec=\(Self.number(requested.contains(.accessTime) ? request.accessTime.tv_nsec : nil))",
            "modify_nsec=\(Self.number(requested.contains(.modifyTime) ? request.modifyTime.tv_nsec : nil))",
            "change_nsec=\(Self.number(requested.contains(.changeTime) ? request.changeTime.tv_nsec : nil))",
            "birth_nsec=\(Self.number(requested.contains(.birthTime) ? request.birthTime.tv_nsec : nil))",
            "added_nsec=\(Self.number(requested.contains(.addedTime) ? request.addedTime.tv_nsec : nil))",
            "backup_nsec=\(Self.number(requested.contains(.backupTime) ? request.backupTime.tv_nsec : nil))",
        ].joined(separator: " ")
    }

    // Preserve argument evaluation and the existing Items lock boundary while
    // distinguishing native attribute conversion from the SDK result creation.
    mutating func nativeAttributes(_ body: () throws -> FSItem.Attributes) rethrows -> FSItem.Attributes {
        stage = .nativeAttributes
        let attributes = try body()
        stage = .result
        return attributes
    }

    func succeeded(consumed: FSItem.Attribute) {
        emit(level: .default, outcome: "ok", category: "none", domain: "none", code: 0,
             consumed: "0x\(String(consumed.rawValue, radix: 16))")
    }

    func failed(original: Error, mapped: Error) {
        let error = mapped as NSError
        emit(level: .error, outcome: "error", category: Self.mountCategory(original),
             domain: Self.domain(error.domain), code: error.code, consumed: "-")
    }

    private func emit(level: OSLogType, outcome: String, category: String, domain: String,
                      code: Int, consumed: String) {
        // A fixed key set, fixed categories/domains and integer widths keep this
        // single record below 1 KiB. No callback identity or arbitrary strings.
        Self.log.log(level: level, "set_attributes stage=\(stage.rawValue, privacy: .public) outcome=\(outcome, privacy: .public) \(fields, privacy: .public) mount_error=\(category, privacy: .public) domain=\(domain, privacy: .public) code=\(code, privacy: .public) consumed=\(consumed, privacy: .public)")
    }

    private static func number<T: BinaryInteger>(_ value: T?) -> String {
        value.map { String($0) } ?? "-"
    }

    private static func domain(_ value: String) -> String {
        // Mapped bridge failures use POSIX or FSKit. Only known SDK domains are
        // emitted verbatim; an unexpected domain cannot inject arbitrary text.
        switch value {
        case NSPOSIXErrorDomain, FSKitErrorDomain, NSCocoaErrorDomain,
             NSOSStatusErrorDomain, NSURLErrorDomain:
            return value.utf8.count <= 64 ? value : "other"
        default: return "other"
        }
    }

    private static func mountCategory(_ error: Error) -> String {
        guard let failure = error as? MountError else { return "non_mount" }
        switch failure {
        case let .Failure(code, _, _):
            switch code {
            case .invalidArgument: return "invalidArgument"
            case .notFound: return "notFound"
            case .alreadyExists: return "alreadyExists"
            case .notDirectory: return "notDirectory"
            case .isDirectory: return "isDirectory"
            case .notEmpty: return "notEmpty"
            case .permissionDenied: return "permissionDenied"
            case .noAttribute: return "noAttribute"
            case .tooLarge: return "tooLarge"
            case .noSpace: return "noSpace"
            case .capacity: return "capacity"
            case .conflict: return "conflict"
            case .stale: return "stale"
            case .closed: return "closed"
            case .unavailable: return "unavailable"
            case .deadlineExceeded: return "deadlineExceeded"
            case .replyLost: return "replyLost"
            case .io: return "io"
            case .internal: return "internal"
            case .unsupported: return "unsupported"
            case .nameTooLong: return "nameTooLong"
            case .invalidDirectoryCookie: return "invalidDirectoryCookie"
            }
        }
    }
}
