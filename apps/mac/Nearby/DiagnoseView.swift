import SwiftUI

/// One sentence for every finding the core can return. No `default`, so a new finding breaks the build.
func findingHeadline(_ cause: DiagnosisCause) -> String {
    switch cause {
    case .firewall: return "A firewall is probably in the way."
    case .macPermissionDenied: return "This Mac isn't allowed to reach other computers on your network."
    case .vpn: return "A VPN is probably getting in the way."
    case .routerBlocking: return "Your network probably doesn't let computers see each other."
    case .otherComputerOff: return "The other computer is probably off, asleep, or has Nearby closed."
    case .noNetwork: return "This Mac isn't connected to a network."
    case .allGood: return "Nothing wrong was found."
    }
}

struct DiagnoseView: View {
    @Bindable var model: EngineModel
    /// Empty means "this computer only".
    @State private var choice = ""
    @State private var running = false
    @State private var finding: Finding?
    @State private var address = ""
    @State private var addressResult: String?
    @State private var addressOK = false

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            ScreenTitle("Why can't I see it?")
            Picker("Check", selection: $choice) {
                Text("This computer only").tag("")
                ForEach(model.peers, id: \.id) { Text(verbatim: $0.name).tag($0.id) }
            }
            HStack {
                Button("Check") { Task { await run() } }.disabled(running)
                if running { ProgressView().controlSize(.small) }
            }
            if let finding {
                VStack(alignment: .leading, spacing: 3) {
                    Text(verbatim: findingHeadline(finding.cause)).font(.callout.bold())
                    Text(verbatim: finding.message).font(.callout)
                    if let fix = finding.fix { Text(verbatim: fix).font(.callout).foregroundStyle(.secondary) }
                    if finding.cause == .firewall {
                        Text("On a Mac: System Settings, Network, Firewall, Options, make sure Nearby is set to allow incoming connections.")
                            .font(.callout).foregroundStyle(.secondary)
                    }
                }.fixedSize(horizontal: false, vertical: true)
            }
            Divider()
            Text("Type its address").font(.subheadline)
            if choice.isEmpty {
                Text("Pick a computer above first.").font(.caption).foregroundStyle(.secondary)
            }
            TextField("192.168.1.20", text: $address).textFieldStyle(.roundedBorder)
            Button("Use this address") { Task { await useAddress() } }
                .disabled(choice.isEmpty || address.trimmingCharacters(in: .whitespaces).isEmpty)
            if let addressResult {
                Text(verbatim: addressResult).font(.callout).foregroundStyle(addressOK ? Color.green : Color.red)
                    .fixedSize(horizontal: false, vertical: true)
            }
            if let own = model.listenAddress() {
                Text(verbatim: "This Mac's address: \(own)").font(.caption).foregroundStyle(.secondary).textSelection(.enabled)
            }
            Button("Back") { model.screen = .main }
        }
        .onAppear {
            if let id = model.diagnosePeerId, model.peers.contains(where: { $0.id == id }) { choice = id }
            model.diagnosePeerId = nil
        }
    }

    private func run() async {
        running = true
        finding = nil
        finding = await model.diagnose(choice.isEmpty ? nil : choice)
        running = false
    }

    private func useAddress() async {
        let text = address.trimmingCharacters(in: .whitespaces)
        if let failure = await model.setManualAddress(choice, text) {
            addressOK = false
            addressResult = failure
        } else {
            addressOK = true
            addressResult = "Saved. Nearby will try that address."
        }
    }
}
