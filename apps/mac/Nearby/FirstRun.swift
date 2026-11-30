import SwiftUI

/// Two short steps shown the first time only. The engine does not start until Continue.
struct FirstRunView: View {
    @Bindable var model: EngineModel
    @State private var step = 1
    @State private var login = LaunchAtLogin()
    @State private var startAtLogin = true

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            if step == 1 {
                Text("Nearby sends files between your own computers. Nothing passes through the internet.")
                    .font(.headline).fixedSize(horizontal: false, vertical: true)
                Text("Your Mac will ask to let Nearby find devices on your local network. Please choose Allow, or Nearby can't see your other computers.")
                    .fixedSize(horizontal: false, vertical: true)
                Button("Continue") {
                    model.continueFirstRun()
                    step = 2
                }
            } else {
                Text("Start Nearby when you log in?").font(.headline)
                Toggle("Start Nearby when you log in", isOn: $startAtLogin)
                LaunchAtLoginNotes(login: login)
                Text("Nearby stays in the Dock and the menu bar. Closing its window keeps transfers running.").font(.callout)
                Button(login.message == nil ? "Done" : "Retry") {
                    login.set(startAtLogin)
                    if login.message == nil && !login.needsApproval && login.isOn == startAtLogin {
                        model.finishFirstRun()
                    }
                }
                if login.message != nil || login.needsApproval {
                    Button("Check startup status") { login.reload() }
                    Button("Continue without confirmed automatic startup") { model.finishFirstRun() }
                }
            }
        }
    }
}
