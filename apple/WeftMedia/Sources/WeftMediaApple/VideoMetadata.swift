@preconcurrency import AVFoundation
import Foundation

@MainActor
final class VideoMetadata {
    let capabilities: VideoCapabilities
    let audio: AVMediaSelectionGroup?
    let subtitles: AVMediaSelectionGroup?
    let frameReservationBytes: UInt64

    private init(capabilities: VideoCapabilities, audio: AVMediaSelectionGroup?,
                 subtitles: AVMediaSelectionGroup?, frameReservationBytes: UInt64) {
        self.capabilities = capabilities
        self.audio = audio
        self.subtitles = subtitles
        self.frameReservationBytes = frameReservationBytes
    }

    static func load(asset: AVURLAsset, container: String) async throws -> VideoMetadata {
        let video = try await asset.loadTracks(withMediaType: .video)
        guard let first = video.first, try await asset.load(.isPlayable) else { throw VideoFailure.unsupported }
        let formats = try await first.load(.formatDescriptions)
        guard let format = formats.first else { throw VideoFailure.unsupported }
        let dimensions = CMVideoFormatDescriptionGetDimensions(format)
        guard dimensions.width > 0, dimensions.height > 0 else { throw VideoFailure.unsupported }
        // The sampled BGRA output is retained only within one callback. Reserve
        // stride headroom before acquiring it; decoder/GPU internals stay unknown.
        let frameBytes = (UInt64(dimensions.width) * 4 + 4096) * UInt64(dimensions.height)
        let audio = try await asset.loadMediaSelectionGroup(for: .audible)
        let subtitles = try await asset.loadMediaSelectionGroup(for: .legible)
        var tracks = options(audio, prefix: "audio", kind: .audio)
        tracks += options(subtitles, prefix: "subtitle", kind: .subtitle)
        guard tracks.count <= 64 else { throw VideoFailure.unsupported }
        let audioTracks = try await asset.loadTracks(withMediaType: .audio)
        var audioCodec: String?
        if let track = audioTracks.first {
            let audioFormats = try await track.load(.formatDescriptions)
            audioCodec = audioFormats.first.map { fourCC(CMFormatDescriptionGetMediaSubType($0)) }
        }
        let duration = try await asset.load(.duration)
        return VideoMetadata(capabilities: VideoCapabilities(container: container,
            videoCodec: fourCC(CMFormatDescriptionGetMediaSubType(format)), audioCodec: audioCodec,
            durationMicroseconds: microseconds(duration), tracks: tracks),
            audio: audio, subtitles: subtitles, frameReservationBytes: frameBytes)
    }

    func select(on item: AVPlayerItem, request: VideoRequest) throws {
        if let audio {
            let option = try option(request.audioTrack, in: audio, prefix: "audio") ?? audio.defaultOption
            item.select(option, in: audio)
        } else if request.audioTrack != nil { throw VideoFailure.unsupported }
        if let subtitles {
            item.select(try option(request.subtitleTrack, in: subtitles, prefix: "subtitle"), in: subtitles)
        } else if request.subtitleTrack != nil { throw VideoFailure.unsupported }
    }

    func selection(on item: AVPlayerItem) -> (String?, String?) {
        (selected(item, group: audio, prefix: "audio"), selected(item, group: subtitles, prefix: "subtitle"))
    }

    private func selected(_ item: AVPlayerItem, group: AVMediaSelectionGroup?, prefix: String) -> String? {
        guard let group, let option = item.currentMediaSelection.selectedMediaOption(in: group),
              let index = group.options.firstIndex(of: option) else { return nil }
        return "\(prefix):\(index)"
    }

    private func option(_ id: String?, in group: AVMediaSelectionGroup, prefix: String) throws -> AVMediaSelectionOption? {
        guard let id else { return nil }
        guard id.hasPrefix("\(prefix):"), let index = Int(id.dropFirst(prefix.count + 1)),
              group.options.indices.contains(index) else { throw VideoFailure.invalidInput }
        return group.options[index]
    }

    private static func options(_ group: AVMediaSelectionGroup?, prefix: String, kind: VideoTrack.Kind) -> [VideoTrack] {
        (group?.options ?? []).enumerated().map { index, option in
            let clean = option.displayName.unicodeScalars.filter { !CharacterSet.controlCharacters.contains($0) }
            var label = String(String.UnicodeScalarView(clean))
            while label.utf8.count > 512 { label.removeLast() }
            return VideoTrack(id: "\(prefix):\(index)", kind: kind, label: label.isEmpty ? "Track \(index + 1)" : label)
        }
    }

    static func microseconds(_ time: CMTime) -> UInt64? {
        let seconds = time.seconds
        guard seconds.isFinite, seconds >= 0, seconds * 1_000_000 < Double(Int64.max) else { return nil }
        return UInt64((seconds * 1_000_000).rounded(.towardZero))
    }

    static func container(_ bytes: Data) -> String {
        if bytes.count >= 12, String(data: bytes[4..<8], encoding: .ascii) == "ftyp" {
            return String(data: bytes[8..<12], encoding: .ascii) == "qt  " ? "QuickTime" : "ISO BMFF"
        }
        if bytes.starts(with: [0x1a, 0x45, 0xdf, 0xa3]) { return "EBML (Matroska/WebM)" }
        if bytes.starts(with: Array("RIFF".utf8)) { return "RIFF" }
        if bytes.starts(with: Array("OggS".utf8)) { return "Ogg" }
        return "unknown"
    }

    private static func fourCC(_ code: FourCharCode) -> String {
        let bytes = [24, 16, 8, 0].map { UInt8((code >> $0) & 0xff) }
        return bytes.allSatisfy { (32...126).contains($0) }
            ? String(bytes: bytes, encoding: .ascii)! : String(format: "0x%08x", code)
    }
}
