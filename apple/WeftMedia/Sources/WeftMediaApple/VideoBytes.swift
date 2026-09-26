import Foundation
import WeftMediaBytes

/// Immutable native allocation. NSData retains the original Rust bytes and host
/// lease, including 1–14 byte buffers that Swift Data would inline.
public final class VideoBytes: @unchecked Sendable {
    private let storage: WFTVideoBytes
    private let ensureCurrent: @Sendable () throws -> Void
    public var count: Int { Int(storage.count) }

    /// Transfers exclusive ownership of initialized bytes to immutable NSData.
    /// The callback must be thread safe; it may run on a native read queue.
    public init(bytesNoCopy: UnsafeMutableRawPointer, count: Int,
                ensureCurrent: @escaping @Sendable () throws -> Void,
                deallocator: @escaping @Sendable (UnsafeMutableRawPointer, Int) -> Void) {
        precondition(count > 0)
        self.ensureCurrent = ensureCurrent
        storage = WFTVideoBytes(bytesNoCopy: bytesNoCopy, count: UInt(count)) { pointer, size in
            deallocator(pointer, Int(size))
        }
    }

    /// The caller owns a writable callback-stack buffer for this synchronous
    /// invocation. No pointer is retained. NSData holds the original Rust buffer
    /// and host lease; neither a mailbox transfer nor a copy releases that owner.
    /// Invalidation racing the copy is rejected before any positive read return.
    func copy(into destination: UnsafeMutableRawBufferPointer, count: Int) throws -> Int {
        guard count > 0, count <= 256 * 1024, count <= self.count,
              count <= destination.count, let base = destination.baseAddress else {
            throw VideoFailure.invalidInput
        }
        try ensureCurrent()
        guard storage.copy(to: base, capacity: UInt(destination.count), count: UInt(count)) else {
            throw VideoFailure.invalidInput
        }
        try ensureCurrent()
        return count
    }
}
