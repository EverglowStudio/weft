import Darwin
import FSKit
import Foundation
import WeftMountBridge

func fsError(_ code: Int32 = EIO) -> Error { fs_errorForPOSIXError(code) }

func required<T>(_ value: T?) throws -> T {
    guard let value else { throw fsError() }
    return value
}

func nativeName(_ name: FSFileName) throws -> String {
    try required(name.string)
}

func nativeError(_ error: Error) -> Error {
    guard let failure = error as? MountError else { return error }
    switch failure {
    case let .Failure(code, _):
        let number: Int32
        switch code {
        case .invalidArgument: number = EINVAL
        case .notFound: number = ENOENT
        case .alreadyExists: number = EEXIST
        case .notDirectory: number = ENOTDIR
        case .isDirectory: number = EISDIR
        case .notEmpty: number = ENOTEMPTY
        case .permissionDenied: number = EPERM
        case .noAttribute: number = ENOATTR
        case .tooLarge: number = E2BIG
        case .noSpace: number = ENOSPC
        case .capacity: number = EBUSY
        case .conflict: number = EAGAIN
        case .stale: number = ESTALE
        case .closed: number = ENODEV
        case .unavailable, .replyLost: number = EIO
        case .deadlineExceeded: number = ETIMEDOUT
        case .io, .internal: number = EIO
        case .unsupported: number = ENOTSUP
        case .nameTooLong: number = ENAMETOOLONG
        case .invalidDirectoryCookie:
            // FSVolume enumeration specifies the POSIX domain with this FSKit
            // code. Preserve the typed stale-cookie result at the OS boundary.
            return NSError(domain: NSPOSIXErrorDomain, code: FSError.Code.invalidDirectoryCookie.rawValue)
        }
        return fsError(number)
    }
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
    private static let nonce = UUID().uuidString.lowercased()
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
