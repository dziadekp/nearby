import SwiftUI

struct PairView: View {
    @Bindable var model: EngineModel
    private enum Mode { case choose, show, type }
    @State private var mode: Mode = .choose
    @State private var code = ""
    @State private var typedAddress = ""
    @State private var chosenCandidate: String?

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            ScreenTitle("Pair a computer")
            Text("Do this once. Show a code on one computer and type it on the other.")
                .font(.callout).foregroundStyle(.secondary).fixedSize(horizontal: false, vertical: true)
            if let message = model.pairingMessage {
                Text(verbatim: message).font(.callout).foregroundStyle(.red).fixedSize(horizontal: false, vertical: true)
            }
            switch mode {
            case .choose: chooser
            case .show: showCode
            case .type: typeCode
            }
            Divider()
            Button("Back") { model.closePair() }
        }
        .padding(.vertical, 4)
        // Reopening the panel while a code is showing goes back to that code, not the start.
        .onAppear { if model.pairingCode != nil { mode = .show } }
        .onChange(of: model.pairingCode) { _, new in
            if new == nil, mode == .show { mode = .choose }
        }
    }

    private var chooser: some View {
        VStack(alignment: .leading, spacing: 8) {
            Button("Show a code on this computer") {
                mode = .show
                Task { await model.showCode(); if model.pairingCode == nil { mode = .choose } }
            }.buttonStyle(.borderedProminent).controlSize(.large)
            Button("Type a code from the other computer") { mode = .type }.controlSize(.large)
        }
    }

    private var showCode: some View {
        VStack(alignment: .leading, spacing: 8) {
            if let shown = model.pairingCode {
                Text(verbatim: shown).font(.system(size: 40, weight: .bold, design: .monospaced)).kerning(6)
                    .foregroundStyle(Theme.accent).frame(maxWidth: .infinity).card()
                    .accessibilityLabel("Pairing code " + shown.map(String.init).joined(separator: " "))
                Text("Type this on the other computer. It works once, for 5 minutes.")
                    .font(.callout).fixedSize(horizontal: false, vertical: true)
                if let own = model.listenAddress() {
                    Text(verbatim: "If it isn't listed there, use the address \(own)").font(.caption).foregroundStyle(.secondary)
                }
                Button("Cancel") { model.cancelShowingCode(); mode = .choose }
            } else {
                Text("Getting a code...")
            }
        }
    }

    private var typeCode: some View {
        VStack(alignment: .leading, spacing: 8) {
            Text("Computers nearby").font(.headline)
            if model.candidates.isEmpty {
                Text("None found yet. You can type an address below.").font(.callout).foregroundStyle(.secondary)
            }
            ForEach(model.candidates, id: \.id) { candidate in
                Button {
                    chosenCandidate = candidate.id
                    typedAddress = ""
                } label: {
                    HStack {
                        Image(systemName: chosenCandidate == candidate.id ? "largecircle.fill.circle" : "circle")
                        Text(verbatim: candidate.name).lineLimit(1).truncationMode(.tail)
                    }
                }.buttonStyle(.plain)
            }
            TextField("Or the other computer's address, like 192.168.1.20", text: $typedAddress).textFieldStyle(.roundedBorder)
                .onChange(of: typedAddress) { _, new in if !new.isEmpty { chosenCandidate = nil } }
            TextField("6-digit code", text: $code).textFieldStyle(.roundedBorder)
                .onChange(of: code) { _, new in code = String(new.filter(\.isNumber).prefix(6)) }
            HStack {
                Button(model.isPairingBusy ? "Pairing..." : "Pair") {
                    let target: PairTarget = chosenCandidate.map { .candidate(id: $0) }
                        ?? .address(addr: typedAddress.trimmingCharacters(in: .whitespaces))
                    Task { await model.typeCode(code, target: target) }
                }
                .disabled(model.isPairingBusy || code.count != 6 || (chosenCandidate == nil && typedAddress.trimmingCharacters(in: .whitespaces).isEmpty))
                Button("Back") { mode = .choose }.disabled(model.isPairingBusy)
            }
        }
        .task {
            // Poll every 2 seconds while this view is open; the task stops when it closes.
            while !Task.isCancelled {
                model.pollCandidates()
                try? await Task.sleep(for: .seconds(2))
            }
        }
    }
}
