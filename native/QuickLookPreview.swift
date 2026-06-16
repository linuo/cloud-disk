import Cocoa
import Quartz

final class PreviewController: NSObject, QLPreviewPanelDataSource, QLPreviewPanelDelegate, NSApplicationDelegate {
    private let url: NSURL

    init(path: String) {
        self.url = NSURL(fileURLWithPath: path)
        super.init()
    }

    func applicationDidFinishLaunching(_ notification: Notification) {
        guard let panel = QLPreviewPanel.shared() else {
            fputs("Quick Look panel is unavailable\n", stderr)
            NSApp.terminate(nil)
            return
        }
        panel.dataSource = self
        panel.delegate = self
        panel.reloadData()
        panel.makeKeyAndOrderFront(nil)
        NSApp.activate(ignoringOtherApps: true)
        NotificationCenter.default.addObserver(
            self,
            selector: #selector(panelWillClose(_:)),
            name: NSWindow.willCloseNotification,
            object: panel
        )
    }

    func numberOfPreviewItems(in panel: QLPreviewPanel!) -> Int {
        return 1
    }

    func previewPanel(_ panel: QLPreviewPanel!, previewItemAt index: Int) -> QLPreviewItem! {
        return url
    }

    @objc private func panelWillClose(_ notification: Notification) {
        NSApp.terminate(nil)
    }
}

let arguments = CommandLine.arguments
guard arguments.count == 2 else {
    fputs("Usage: quicklook-preview <file>\n", stderr)
    exit(64)
}

let filePath = arguments[1]
guard FileManager.default.fileExists(atPath: filePath) else {
    fputs("File does not exist: \(filePath)\n", stderr)
    exit(66)
}

let app = NSApplication.shared
let controller = PreviewController(path: filePath)
app.setActivationPolicy(.regular)
app.delegate = controller
app.run()

