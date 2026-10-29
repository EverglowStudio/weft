import FSKit
import Foundation
import WeftMountBridge

@main
struct WeftFSKitExtension: UnaryFileSystemExtension {
    var fileSystem: FSUnaryFileSystem & FSUnaryFileSystemOperations { WeftFileSystem.shared }
}

final class WeftFileSystem: FSUnaryFileSystem, FSUnaryFileSystemOperations {
    static let shared = WeftFileSystem()

    private func filesystemType() throws -> String {
        let attributes = try required(Bundle.main.object(forInfoDictionaryKey: "EXAppExtensionAttributes") as? [String: Any])
        let type = try required(attributes["FSFileSystemType"] as? String)
        guard (attributes["FSShortName"] as? String) == type,
              (attributes["FSSupportedSchemes"] as? [String]) == [type] else {
            throw POSIXError(.EINVAL)
        }
        return type
    }

    private func connect(_ resource: FSResource, filesystemType: String) async throws -> MountBridge {
        let url = try required(resource as? FSGenericURLResource).url
        // Rust validates the package's expected type before URL/authentication.
        return try await MountBridge.connect(resourceUrl: url.absoluteString,
                                              filesystemType: filesystemType,
                                              process: NativeProcessIdentity.current.get())
    }

    func probeResource(resource: FSResource, replyHandler: @escaping (FSProbeResult?, Error?) -> Void) {
        Task {
            do {
                let bridge = try await connect(resource, filesystemType: filesystemType())
                let info = try await bridge.bootstrap()
                let uuid = try required(UUID(uuidString: info.volumeUuid))
                replyHandler(.usable(name: info.volumeName, containerID: FSContainerIdentifier(uuid: uuid)), nil)
            } catch { replyHandler(nil, nativeError(error)) }
        }
    }

    func loadResource(resource: FSResource, options: FSTaskOptions,
                      replyHandler: @escaping (FSVolume?, Error?) -> Void) {
        Task {
            do {
                let type = try filesystemType()
                let bridge = try await connect(resource, filesystemType: type)
                let info = try await bridge.bootstrap()
                let volume = try WeftVolume(bridge: bridge, info: info, filesystemType: type)
                containerStatus = .ready
                replyHandler(volume, nil)
            } catch { replyHandler(nil, nativeError(error)) }
        }
    }

    func unloadResource(resource: FSResource, options: FSTaskOptions,
                        replyHandler: @escaping (Error?) -> Void) {
        // FSKit has already unmounted/deactivated the volume and reclaimed its
        // items. The volume's Rust detach path owns publication and I/O drain.
        replyHandler(nil)
    }

    func didFinishLoading() {}
}
