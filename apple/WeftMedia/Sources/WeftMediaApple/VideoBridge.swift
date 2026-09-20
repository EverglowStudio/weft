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
    public let container: String
    public let videoCodec: String?
    public let audioCodec: String?
    public let durationMicroseconds: UInt64?
    public let tracks: [VideoTrack]
}

public enum VideoFailure: Error, Sendable, Equatable {
    case cancelled, stale, closed, busy, sourceChanged, io, unsupported, invalidInput, backend
}

public enum VideoEvent: Sendable {
    public enum Phase: Sendable { case playing, paused, buffering, ended }
    case opened(VideoCapabilities)
    case playback(Phase, positionMicroseconds: UInt64, rate: Double)
    case seeked(positionMicroseconds: UInt64)
    /// A sampled decoded frame while the attached AVPlayerLayer is ready. Not FPS
    /// or proof of scan-out; actual visible output is verified separately.
    case frameAvailable(positionMicroseconds: UInt64)
    case tracksSelected(audio: String?, subtitle: String?)
    case resourcesUnknown
    case unsupported
    case failed(VideoFailure)
    case closed(VideoFailure?)
}

@MainActor
public protocol VideoRead: AnyObject {
    /// Bytes must keep their Rust buffer and host allocation charged until the last
    /// consumer releases it, including retention by AVFoundation after respond().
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
    func drain(includeResident: Bool) async throws
    func report(_ event: VideoEvent, for request: VideoRequest) throws
    func classify(_ error: Error) -> VideoFailure
}
