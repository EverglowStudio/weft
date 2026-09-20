@preconcurrency import AVFoundation
import Foundation
import WeftMediaBytes

/// Immutable native allocation. The deallocator follows the NSData AVFoundation
/// actually receives, including 1–14 byte requests that Swift Data would inline.
public final class VideoBytes: @unchecked Sendable {
    private let storage: WFTVideoBytes
    public var count: Int { Int(storage.count) }

    /// Transfers exclusive ownership of initialized bytes to immutable NSData.
    /// The callback must be thread safe; it may run on an AVFoundation queue.
    public init(bytesNoCopy: UnsafeMutableRawPointer, count: Int,
                deallocator: @escaping @Sendable (UnsafeMutableRawPointer, Int) -> Void) {
        precondition(count > 0)
        storage = WFTVideoBytes(bytesNoCopy: bytesNoCopy, count: UInt(count)) { pointer, size in
            deallocator(pointer, Int(size))
        }
    }

    /// Only the small container signature is copied; full media is never buffered.
    func signature() -> Data { storage.prefix(32) }

    @MainActor
    func respond(to request: AVAssetResourceLoadingDataRequest) { storage.respond(to: request) }
}
