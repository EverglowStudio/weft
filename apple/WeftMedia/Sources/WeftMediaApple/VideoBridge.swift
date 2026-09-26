import Foundation

/// Transport values at the platform boundary, not a second media session.
public struct VideoRequest: Sendable, Equatable {
    public enum Intent: Sendable, Equatable { case paused, playing, closed }
    public let sequence: UInt64
    public let generation: UInt64
    public let intent: Intent
    public let seekMicroseconds: UInt64?
    public let rate: Double
    public let audioTrack: String?
    public let subtitleTrack: String?

    public init(sequence: UInt64, generation: UInt64, intent: Intent,
                seekMicroseconds: UInt64?, rate: Double, audioTrack: String?, subtitleTrack: String?) {
        self.sequence = sequence
        self.generation = generation
        self.intent = intent
        self.seekMicroseconds = seekMicroseconds
        self.rate = rate
        self.audioTrack = audioTrack
        self.subtitleTrack = subtitleTrack
    }
}

public struct VideoTrack: Sendable, Equatable {
    public enum Kind: Sendable, Equatable { case audio, subtitle }
    public let id: String
    public let kind: Kind
    public let label: String
}

public struct VideoCapabilities: Sendable {
    public let backend: String
    public let output: String
    public let container: String
    public let videoCodec: String?
    public let audioCodec: String?
    public let durationMicroseconds: UInt64?
    public let tracks: [VideoTrack]
}

public enum VideoFailure: Error, Sendable, Equatable {
    case cancelled, stale, closed, busy, sourceChanged, io, integrity, worker, unsupported, invalidInput, backend
}

/// Ordered errors from one owner, independent of whether its resources drained.
public struct VideoCloseResult: Sendable, Equatable {
    public let firstError: VideoFailure?
    public let cleanupErrors: [VideoFailure]
    public let omittedCleanupErrors: UInt32
    public let drained: Bool

    public init(firstError: VideoFailure? = nil, cleanupErrors: [VideoFailure] = [],
                omittedCleanupErrors: UInt32 = 0, drained: Bool) {
        precondition(cleanupErrors.count <= 16)
        precondition(firstError != nil || (cleanupErrors.isEmpty && omittedCleanupErrors == 0))
        self.firstError = firstError
        self.cleanupErrors = cleanupErrors
        self.omittedCleanupErrors = omittedCleanupErrors
        self.drained = drained
    }
}

/// Native cleanup and delivery of Rust's backend-release ACK are separate facts.
public struct VideoBackendCloseResult: Sendable, Equatable {
    public let result: VideoCloseResult
    public let acknowledgementError: VideoFailure?
    public var acknowledged: Bool { result.drained && acknowledgementError == nil }

    public init(result: VideoCloseResult, acknowledgementError: VideoFailure?) {
        self.result = result
        self.acknowledgementError = acknowledgementError
    }
}

/// A bounded diagnostic accumulator, not another session state machine.
struct VideoCloseAccumulator {
    private var first: VideoFailure?
    private var cleanup: [VideoFailure] = []
    private var omitted: UInt32 = 0

    mutating func append(_ failure: VideoFailure) {
        if first == nil { first = failure }
        else if cleanup.count < 16 { cleanup.append(failure) }
        else { addOmitted(1) }
    }

    mutating func merge(_ result: VideoCloseResult) {
        if let first = result.firstError { append(first) }
        for failure in result.cleanupErrors { append(failure) }
        addOmitted(result.omittedCleanupErrors)
    }

    private mutating func addOmitted(_ count: UInt32) {
        let (sum, overflow) = omitted.addingReportingOverflow(count)
        omitted = overflow ? .max : sum
    }

    func result(drained: Bool) -> VideoCloseResult {
        VideoCloseResult(firstError: first, cleanupErrors: cleanup,
                         omittedCleanupErrors: omitted, drained: drained)
    }
}

/// Preserve a generation drain's cleanup details when projecting its first
/// error into the existing scalar Failed event. Final close never uses this
/// projection: it always sends the complete, still-undelivered report.
@MainActor
func consumeGenerationDrain(_ result: VideoCloseResult, bridge: any VideoBridge,
                            request: VideoRequest, pending: inout VideoCloseAccumulator) -> Bool {
    guard let first = result.firstError else { return result.drained }
    // A report with only omitted details cannot lose its sole typed anchor.
    // Retain it intact for Closed instead of inventing a replacement error.
    guard !result.cleanupErrors.isEmpty || result.omittedCleanupErrors == 0 else {
        pending.merge(result)
        return false
    }
    let remainder = VideoCloseResult(firstError: result.cleanupErrors.first,
        cleanupErrors: Array(result.cleanupErrors.dropFirst()),
        omittedCleanupErrors: result.omittedCleanupErrors, drained: result.drained)
    if [.cancelled, .stale, .closed].contains(first) {
        // Only this known generation-cancellation boundary filters the signal;
        // errors from actual final cleanup are never globally filtered.
        pending.merge(remainder)
        return result.drained
    }
    do {
        try bridge.report(first == .unsupported ? .unsupported : .failed(first), for: request)
        pending.merge(remainder)
    } catch {
        pending.merge(result)
        let failure = bridge.classify(error)
        if ![.cancelled, .stale, .closed].contains(failure) { pending.append(failure) }
    }
    return false
}

public enum VideoEvent: Sendable {
    public enum Phase: Sendable { case playing, paused, buffering, ended }
    case opened(VideoCapabilities)
    case playback(Phase, positionMicroseconds: UInt64, rate: Double)
    case seeked(positionMicroseconds: UInt64)
    /// A frame delivered to the native surface. Not FPS, scan-out or hardware
    /// decode evidence; actual visible output is verified separately.
    case frameAvailable(positionMicroseconds: UInt64)
    case tracksSelected(audio: String?, subtitle: String?)
    case resourcesUnknown
    case unsupported
    case failed(VideoFailure)
    case closed(VideoCloseResult)
}

@MainActor
public protocol VideoRead: AnyObject {
    /// Bytes must keep their Rust buffer and host allocation charged until the last
    /// consumer releases it, including native callbacks and queued delivery.
    func value() async throws -> VideoBytes
    func cancel()
}

@MainActor
public protocol VideoAllocation: AnyObject {
    /// Acknowledge completion, retaining the byte reservation until deinit.
    func finish() throws
}

@MainActor
public protocol VideoBridge: AnyObject {
    /// Immutable for this adapter's entire lifetime. Never an expiring URL.
    var size: UInt64 { get }
    func read(generation: UInt64, offset: UInt64, length: UInt32) throws -> any VideoRead
    func reserveFrame(generation: UInt64, bytes: UInt64) throws -> any VideoAllocation
    /// Cancellation of a waiter may precede actual I/O completion. This method
    /// waits for the Rust work count; close additionally waits for resident data.
    func drain(includeResident: Bool) async -> VideoCloseResult
    func report(_ event: VideoEvent, for request: VideoRequest) throws
    func classify(_ error: Error) -> VideoFailure
}
