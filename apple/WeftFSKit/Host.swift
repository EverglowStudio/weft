import FSKit
import SwiftUI

@main
struct WeftFilesHost: App {
    @State private var settingsFailed = false
    var body: some Scene {
        WindowGroup("Weft Files") {
            VStack(alignment: .leading, spacing: 16) {
                Label("Weft Files", systemImage: "externaldrive.connected.to.line.below")
                    .font(.title2)
                Text("Browse and edit your connected file library in Finder.")
                Text("Enable Weft Files in System Settings → General → Login Items & Extensions → File System Extensions. Your library host manages the connection and mount.")
                    .foregroundStyle(.secondary)
                Button("Open File System Extensions") {
                    settingsFailed = !FSClient.shared.openFileSystemExtensionsSettings()
                }
                if settingsFailed {
                    Text("Open System Settings and follow the path above.")
                        .foregroundStyle(.secondary)
                }
                Text("Keep the library host running while files are open.")
                    .font(.callout)
            }
            .padding(28)
            .frame(width: 460)
        }
        .windowResizability(.contentSize)
    }
}
