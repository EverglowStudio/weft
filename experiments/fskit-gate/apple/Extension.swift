import FSKit
import Foundation

@main
struct WeftP04Extension: UnaryFileSystemExtension {
    var fileSystem: FSUnaryFileSystem & FSUnaryFileSystemOperations { GateFileSystem.shared }
}

final class GateFileSystem: FSUnaryFileSystem, FSUnaryFileSystemOperations {
    static let shared = GateFileSystem()
    func probeResource(resource: FSResource, replyHandler: @escaping (FSProbeResult?, Error?) -> Void) {
        Task {
            do {
                let client = try GateClient(resource: resource)
                let hello = try await client.call("hello")
                guard hello["run"] as? String == client.run else { throw posix() }
                replyHandler(.usable(name: "Weft P04 Gate", containerID: FSContainerIdentifier(uuid: client.volumeID)), nil)
            } catch { replyHandler(nil, error) }
        }
    }
    func loadResource(resource: FSResource, options: FSTaskOptions,
                      replyHandler: @escaping (FSVolume?, Error?) -> Void) {
        Task {
            do {
                let client = try GateClient(resource: resource)
                let hello = try await client.call("hello")
                guard hello["run"] as? String == client.run else { throw posix() }
                containerStatus = .ready
                replyHandler(GateVolume(client), nil)
            } catch { replyHandler(nil, error) }
        }
    }
    func unloadResource(resource: FSResource, options: FSTaskOptions,
                        replyHandler: @escaping (Error?) -> Void) { replyHandler(nil) }
    func didFinishLoading() {}
}
