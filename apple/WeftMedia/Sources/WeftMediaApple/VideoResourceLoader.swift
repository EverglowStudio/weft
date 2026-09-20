@preconcurrency import AVFoundation
import Foundation

/// All delegate calls and mutable state are confined to the main queue. Rust I/O
/// remains asynchronous. AVFoundation receives at most 256 KiB per response.
@MainActor
final class VideoResourceLoader: NSObject, @preconcurrency AVAssetResourceLoaderDelegate {
    static let blockBytes: UInt32 = 256 * 1024
    static let maximumRequests = 4

    private final class Job {
        let request: AVAssetResourceLoadingRequest
        var task: Task<Void, Never>?
        var read: (any VideoRead)?
        init(_ request: AVAssetResourceLoadingRequest) { self.request = request }
    }

    private let bridge: any VideoBridge
    private let contentType: String
    private var jobs: [ObjectIdentifier: Job] = [:]
    private var generation: UInt64
    private var suspended = false
    private var closed = false

    init(bridge: any VideoBridge, generation: UInt64, contentType: String) {
        self.bridge = bridge
        self.generation = generation
        self.contentType = contentType
    }

    func resourceLoader(_ resourceLoader: AVAssetResourceLoader,
                        shouldWaitForLoadingOfRequestedResource request: AVAssetResourceLoadingRequest) -> Bool {
        guard !closed, jobs.count < Self.maximumRequests else {
            request.finishLoading(with: VideoFailure.busy)
            return true
        }
        if let info = request.contentInformationRequest {
            info.contentType = contentType
            info.contentLength = Int64(bridge.size)
            info.isByteRangeAccessSupported = true
        }
        guard request.dataRequest != nil else { request.finishLoading(); return true }
        let job = Job(request)
        jobs[ObjectIdentifier(request)] = job
        start(job)
        return true
    }

    func resourceLoader(_ resourceLoader: AVAssetResourceLoader,
                        didCancel request: AVAssetResourceLoadingRequest) {
        let job = jobs[ObjectIdentifier(request)]
        job?.read?.cancel()
        job?.task?.cancel()
        // Keep the job until its waiter has returned. Rust's drain covers workers
        // whose cancelled waiters have already detached.
        if job?.task == nil { jobs.removeValue(forKey: ObjectIdentifier(request)) }
    }

    func suspend(generation: UInt64) {
        self.generation = generation
        suspended = true
        for job in jobs.values { job.read?.cancel(); job.task?.cancel() }
    }

    func drain() async throws {
        let tasks = jobs.values.compactMap(\.task)
        for task in tasks { await task.value }
        try await bridge.drain(includeResident: false)
    }

    func resume() {
        guard !closed else { return }
        suspended = false
        for job in Array(jobs.values) { start(job) }
    }

    func close() async throws {
        closed = true
        suspend(generation: generation)
        for job in jobs.values where !job.request.isCancelled && !job.request.isFinished {
            job.request.finishLoading(with: VideoFailure.cancelled)
        }
        try await drain()
        jobs.removeAll()
    }

    private func start(_ job: Job) {
        guard !suspended, !closed, job.task == nil else { return }
        let admittedGeneration = generation
        job.task = Task { [self, job] in
            defer {
                job.read = nil
                job.task = nil
                if job.request.isCancelled || job.request.isFinished || closed {
                    jobs.removeValue(forKey: ObjectIdentifier(job.request))
                }
            }
            do {
                guard let data = job.request.dataRequest else { throw VideoFailure.invalidInput }
                let end = try Self.endOffset(offset: data.requestedOffset, length: data.requestedLength,
                    toEnd: data.requestsAllDataToEndOfResource, size: bridge.size)
                while !job.request.isCancelled {
                    try Task.checkCancellation()
                    guard !suspended, generation == admittedGeneration else { return }
                    let offset = max(data.requestedOffset, data.currentOffset)
                    guard offset >= 0 else { throw VideoFailure.invalidInput }
                    if UInt64(offset) >= end { break }
                    let length = UInt32(min(UInt64(Self.blockBytes), end - UInt64(offset)))
                    do {
                        let read = try bridge.read(generation: admittedGeneration, offset: UInt64(offset), length: length)
                        job.read = read
                        let bytes = try await read.value()
                        job.read = nil
                        try Task.checkCancellation()
                        guard !job.request.isCancelled, !suspended, generation == admittedGeneration else { return }
                        guard bytes.count == Int(length) else { throw VideoFailure.io }
                        // The native NSData owns the lease through its deallocator.
                        // AVFoundation can retain it beyond this invocation.
                        bytes.respond(to: data)
                    } catch {
                        if bridge.classify(error) == .busy {
                            try await Task.sleep(for: .milliseconds(10))
                            continue
                        }
                        throw error
                    }
                }
                if !job.request.isCancelled { job.request.finishLoading() }
            } catch {
                // Rust may invalidate work before the request pump calls suspend.
                // Leave this request unfinished so drain/resume can serve it under
                // the delivered generation. Do not turn normal invalidation into
                // an AVPlayerItem loading failure or retry the old generation.
                if [.cancelled, .stale, .closed].contains(bridge.classify(error)) { return }
                if !job.request.isCancelled && !job.request.isFinished {
                    job.request.finishLoading(with: error)
                }
            }
        }
    }

    static func endOffset(offset: Int64, length: Int, toEnd: Bool, size: UInt64) throws -> UInt64 {
        guard offset >= 0, length >= 0, UInt64(offset) <= size, size <= UInt64(Int64.max) else {
            throw VideoFailure.invalidInput
        }
        if toEnd { return size }
        let (end, overflow) = UInt64(offset).addingReportingOverflow(UInt64(length))
        guard !overflow else { throw VideoFailure.invalidInput }
        return min(end, size)
    }
}
