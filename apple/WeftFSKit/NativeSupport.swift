import Darwin
import FSKit
import Foundation
import os
import WeftMountBridge

func fsError(_ code: Int32 = EIO) -> Error { fs_errorForPOSIXError(code) }

func required<T>(_ value: T?) throws -> T {
    guard let value else { throw fsError() }
    return value
}

func nativeName(_ name: FSFileName) throws -> String {
    try required(name.string)
}

// Log only explicit source labels and unsigned counts. Host/transport strings
// may be arbitrary; never forward one to unified logging.
private let resourceLog = Logger(subsystem: "studio.everglow.weft.fskit", category: "MountResource")
private let resourceSites: Set<String> = [
    "bridge_pending", "bridge_read_pending", "bridge_cleanup", "bridge_retain_track", "bridge_retain_reserve",
    "bridge_directory_callbacks", "directory_reclaimed",
    "directory_page", "directory_empty_pages", "bridge_page_parent", "bridge_page_target", "bridge_page_wire",
]

private func recordResourceError(_ message: String, errno: Int32) {
    let parts = message.split(separator: " ", maxSplits: 4)
    if parts.count == 4, parts[0] == "resource", resourceSites.contains(String(parts[1])),
       let a = UInt64(parts[2]), let b = UInt64(parts[3]) {
        let source = String(parts[1])
        resourceLog.error("source=\(source, privacy: .public) errno=\(errno) a=\(a) b=\(b)")
    } else if errno == EBUSY || errno == ESTALE {
        let source: String
        switch message {
        case "mount operation failed": source = "host_other"
        case "native bridge resource limit reached", "native item or directory cookie is retired":
            source = "bridge_other"
        default: source = "other"
        }
        resourceLog.error("source=\(source, privacy: .public) errno=\(errno) a=0 b=0")
    }
}

func nativeErrno(_ code: FailureCode) -> Int {
    switch code {
    case .invalidArgument: return Int(EINVAL)
    case .notFound: return Int(ENOENT)
    case .alreadyExists: return Int(EEXIST)
    case .notDirectory: return Int(ENOTDIR)
    case .isDirectory: return Int(EISDIR)
    case .notEmpty: return Int(ENOTEMPTY)
    case .permissionDenied: return Int(EPERM)
    case .noAttribute: return Int(ENOATTR)
    case .tooLarge: return Int(E2BIG)
    case .noSpace: return Int(ENOSPC)
    case .capacity: return Int(EBUSY)
    case .conflict: return Int(EAGAIN)
    case .stale, .invalidDirectoryCookie: return Int(ESTALE)
    case .closed: return Int(ENODEV)
    case .unavailable, .replyLost: return Int(EIO)
    case .deadlineExceeded: return Int(ETIMEDOUT)
    case .io, .internal: return Int(EIO)
    case .unsupported: return Int(ENOTSUP)
    case .nameTooLong: return Int(ENAMETOOLONG)
    }
}

func nativeError(_ error: Error, enumeratingDirectory: Bool = false) -> Error {
    guard case let MountError.Failure(code, message) = error else { return error }
    if code == .invalidDirectoryCookie {
        // FSKit interprets its cookie code only in enumeration replies. A
        // stale directory during pathname resolution is a POSIX failure.
        let number = enumeratingDirectory ? FSError.Code.invalidDirectoryCookie.rawValue : Int(ESTALE)
        let source: String
        switch message {
        case "directory cookie/verifier has retired": source = "bridge_cookie"
        case "mount operation failed": source = "host_cookie"
        default: source = "other_cookie"
        }
        resourceLog.error("source=\(source, privacy: .public) errno=\(number) a=0 b=0")
        return NSError(domain: NSPOSIXErrorDomain, code: number)
    }
    let number = nativeErrno(code)
    recordResourceError(message, errno: Int32(number))
    return fsError(Int32(number))
}

func replyFailure(_ error: Error) -> MountError {
    // Do not send arbitrary native error descriptions or user paths to the host.
    if let error = error as? MountError { return error }
    let error = error as NSError
    let code: FailureCode
    if error.domain == NSPOSIXErrorDomain {
        switch Int32(error.code) {
        case EINVAL: code = .invalidArgument
        case ENOENT: code = .notFound
        case EEXIST: code = .alreadyExists
        case ENOTDIR: code = .notDirectory
        case EISDIR: code = .isDirectory
        case ENOTEMPTY: code = .notEmpty
        case EPERM, EACCES: code = .permissionDenied
        case ENOATTR: code = .noAttribute
        case E2BIG, EOVERFLOW: code = .tooLarge
        case ENOSPC: code = .noSpace
        case EBUSY: code = .capacity
        case ENODEV: code = .closed
        case ENOTSUP: code = .unsupported
        case ENAMETOOLONG: code = .nameTooLong
        case ESTALE: code = .stale
        case ETIMEDOUT: code = .deadlineExceeded
        default: code = .io
        }
    } else {
        code = .io
    }
    return .Failure(code: code, message: "Native FSKit result delivery failed")
}

enum NativeProcessIdentity {
    // Shared by probe/load and every volume in this actual extension process.
    private static let nonce = makeUUIDv7().uuidString.lowercased()
    static let current: Result<ExtensionProcess, Error> = Result {
        var info = proc_bsdinfo()
        let expected = Int32(MemoryLayout<proc_bsdinfo>.stride)
        guard proc_pidinfo(getpid(), PROC_PIDTBSDINFO, 0, &info, expected) == expected else {
            throw fsError(errno == 0 ? EIO : errno)
        }
        return ExtensionProcess(pid: UInt32(getpid()),
                                startIdentity: "\(info.pbi_start_tvsec):\(info.pbi_start_tvusec)",
                                launchNonce: nonce)
    }

    private static func makeUUIDv7() -> UUID {
        var rng = SystemRandomNumberGenerator()
        let randA = rng.next()
        let randB = rng.next()
        let unixMs = UInt64(max(0, Date().timeIntervalSince1970 * 1000.0))
        return UUID(uuid: (
            UInt8((unixMs >> 40) & 0xff),
            UInt8((unixMs >> 32) & 0xff),
            UInt8((unixMs >> 24) & 0xff),
            UInt8((unixMs >> 16) & 0xff),
            UInt8((unixMs >> 8) & 0xff),
            UInt8(unixMs & 0xff),
            0x70 | UInt8(randA & 0x0f),
            UInt8((randA >> 8) & 0xff),
            0x80 | UInt8(randB & 0x3f),
            UInt8((randB >> 8) & 0xff),
            UInt8((randB >> 16) & 0xff),
            UInt8((randB >> 24) & 0xff),
            UInt8((randB >> 32) & 0xff),
            UInt8((randB >> 40) & 0xff),
            UInt8((randB >> 48) & 0xff),
            UInt8((randB >> 56) & 0xff)
        ))
    }
}

func nativeTime(_ nanoseconds: Int64) -> timespec {
    let seconds = nanoseconds / 1_000_000_000
    let remainder = nanoseconds % 1_000_000_000
    return timespec(tv_sec: Int(remainder < 0 ? seconds - 1 : seconds),
                    tv_nsec: Int(remainder < 0 ? remainder + 1_000_000_000 : remainder))
}

func wireTime(_ value: timespec) throws -> Int64 {
    guard (0..<1_000_000_000).contains(value.tv_nsec) else { throw fsError(EINVAL) }
    let (seconds, overflow) = Int64(value.tv_sec).multipliedReportingOverflow(by: 1_000_000_000)
    let (total, additionOverflow) = seconds.addingReportingOverflow(Int64(value.tv_nsec))
    guard !overflow, !additionOverflow else { throw fsError(EOVERFLOW) }
    return total
}
