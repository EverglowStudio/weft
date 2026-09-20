import SwiftUI

@main
struct WeftP04Host: App {
    var body: some Scene {
        WindowGroup("Weft P04 FSKit Gate") {
            VStack(alignment: .leading, spacing: 12) {
                Text("Weft P04 FSKit platform experiment").font(.headline)
                Text("Enable Weft P04 Gate in System Settings → General → Login Items & Extensions → File System Extensions, then run the prepared mount command.")
                Text("This app only hosts the isolated extension. Test data and mounting are controlled by the gate runner.")
            }.padding(24).frame(width: 470)
        }
    }
}
