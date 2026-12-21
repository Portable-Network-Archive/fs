import AppKit
import ApplicationServices
import FSKit

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data("\(message)\n".utf8))
    exit(1)
}

guard ProcessInfo.processInfo.environment["RUNNER_ENVIRONMENT"] == "github-hosted" else {
    fail("This test setup is for GitHub-hosted runners only")
}

func attribute(_ element: AXUIElement, _ name: String) -> CFTypeRef? {
    var result: CFTypeRef?
    return AXUIElementCopyAttributeValue(element, name as CFString, &result) == .success ? result : nil
}

enum Module: String, CaseIterable {
    case local = "io.macfuse.app.fsmodule.macfuse-local"
    case regular = "io.macfuse.app.fsmodule.macfuse"

    var title: String { self == .local ? "macFUSE (local)" : "macFUSE" }
}

func labels(_ element: AXUIElement) -> [String] {
    var result = [kAXTitleAttribute, kAXDescriptionAttribute, kAXIdentifierAttribute].compactMap {
        attribute(element, $0) as? String
    }
    if let label = attribute(element, kAXTitleUIElementAttribute),
       CFGetTypeID(label) == AXUIElementGetTypeID() {
        let text = label as! AXUIElement
        if attribute(text, kAXRoleAttribute) as? String == kAXStaticTextRole,
           let name = attribute(text, kAXValueAttribute) as? String { result.append(name) }
    }
    return result
}

func findSwitches(_ app: NSRunningApplication) -> [Module: AXUIElement] {
    let settings = AXUIElementCreateApplication(app.processIdentifier)
    var pending = attribute(settings, kAXWindowsAttribute) as? [AXUIElement] ?? []
    var seen = Set<AXUIElement>()
    var found: [Module: AXUIElement] = [:]
    while let element = pending.popLast() {
        guard seen.insert(element).inserted else { continue }
        guard seen.count < 2048 else { fail("Settings accessibility tree is unexpectedly large") }
        if let role = attribute(element, kAXRoleAttribute) as? String,
           role == kAXCheckBoxRole || role == "AXSwitch" {
            let names = labels(element)
            let matches = Module.allCases.filter { names.contains($0.title) || names.contains($0.rawValue) }
            guard matches.count <= 1 else { fail("One switch matches both macFUSE modules") }
            if let module = matches.first {
                guard found[module] == nil else { fail("Ambiguous switch for \(module.title)") }
                found[module] = element
            }
        }
        pending += attribute(element, kAXChildrenAttribute) as? [AXUIElement] ?? []
    }
    return found
}

guard AXIsProcessTrusted() else { fail("Runner does not have Accessibility permission") }
guard #available(macOS 27, *), FSClient.shared.openFileSystemExtensionsSettings() else {
    fail("Could not open FSKit settings (requires macOS 27)")
}

let clock = ContinuousClock()
let deadline = clock.now + .seconds(30)
var pressed: [Module: AXUIElement] = [:]
var observed = Set<Module>()
while clock.now < deadline {
    if let settings = NSRunningApplication.runningApplications(
        withBundleIdentifier: "com.apple.systempreferences"
    ).first {
        let controls = findSwitches(settings)
        for module in Module.allCases {
            guard let control = controls[module],
                  let value = attribute(control, kAXValueAttribute) as? NSNumber else { continue }
            switch value.intValue {
            case 1:
                if observed.insert(module).inserted { print("System Settings shows \(module.title) enabled") }
            case 0: observed.remove(module)
            default: fail("Unexpected \(module.title) switch value: \(value)")
            }
        }
        if observed.count == Module.allCases.count { break }
        if controls.count == Module.allCases.count {
            for module in Module.allCases where !observed.contains(module) && pressed[module] == nil {
                guard let control = controls[module],
                      attribute(control, kAXEnabledAttribute) as? Bool == true,
                      (attribute(control, kAXValueAttribute) as? NSNumber)?.intValue == 0 else { continue }
                guard !pressed.values.contains(control) else { fail("A pressed macFUSE switch changed identity") }
                let status = AXUIElementPerformAction(control, kAXPressAction as CFString)
                guard status == .success else { fail("Could not press \(module.title): AX error \(status.rawValue)") }
                pressed[module] = control
                // Press at most one switch before reacquiring the Settings hierarchy.
                break
            }
        }
    }
    try await Task.sleep(for: .milliseconds(500))
}
for module in Module.allCases where !observed.contains(module) {
    guard pressed[module] != nil else { fail("Could not enable \(module.title)") }
    print("::warning::Pressed \(module.title) once but did not observe it on; attempting the real mount")
}
