# Nearby

Send files, folders and text between your own computers on the same network. Mac to Windows,
Mac to Mac, Windows to Windows. Nothing passes through the internet, there is no account, and
there is no server.

- **Pair once** with a 6-digit code shown on one computer and typed on the other.
- **Send** files, folders, typed text or whatever is on your clipboard.
- **Offline is fine**: a send waits up to 7 days and goes when the other computer is back.
- **Interrupted transfers resume** where they stopped.
- **Encrypted** between the two computers, end to end.

Free and open source. Please read [Good to know](#good-to-know) before you install.

## Install

Download the latest version from the [Releases](../../releases) page.

### Mac (Apple silicon, macOS 26 or later)

1. Open `Nearby-<version>.dmg` and drag **Nearby** into **Applications**.
2. Open Nearby from Applications. Allow it to find devices on your local network when the Mac asks.
3. Nearby stays in the Dock and the menu bar. Closing its window keeps it running.

### Windows (10 or 11, 64-bit)

1. Run `Nearby_<version>_x64-setup.exe`.
2. The installer is not yet signed with a paid Windows certificate, so Windows may show
   "Windows protected your PC". Choose **More info**, then **Run anyway**.
3. Nearby opens and stays in the system tray. Closing its window keeps it running.

### Pair two computers

1. Open Nearby on both.
2. On one, choose **Pair a computer**, then **Show a code**.
3. On the other, choose **Pair a computer**, then **Type a code**, pick the first computer and type the code.

If the other computer is not listed, type its address instead. Nearby shows each computer's own
address on the pairing screen.

## How it works

One Rust engine (`crates/nearby-core`) does the pairing, discovery, encryption and transfers. The
Mac app is SwiftUI (`apps/mac`) and talks to the engine through UniFFI (`crates/nearby-ffi`). The
Windows app is Tauri 2 with a plain HTML and JavaScript window (`apps/windows`).

- Computers find each other with mDNS (`_nearbyshare._tcp`) and talk over TCP port 47820.
- Pairing uses SPAKE2 with the 6-digit code; connections after that use the Noise protocol with
  the keys pinned at pairing. A computer counts as reachable only after it proves its key.
- Announcements on the network carry a random name and nothing that identifies you. Your
  computer's name is announced only while it is showing a pairing code.
- Keys live in the system's own secret store (Keychain on Mac, Credential Manager on Windows).
- The activity log keeps names and sizes, never contents. Texts shown in the window are held in
  memory only and are gone when Nearby quits.

## Good to know

- **No warranty and no security guarantee.** Nearby is provided "as is" under the MIT license.
  Nobody guarantees that it is secure, free of defects or fit for any purpose. What this page
  says is how Nearby is designed to work, not a promise.
- **It has not been audited.** The cryptography uses well-known libraries (`snow`, `spake2`,
  `blake3`), but there has been no independent security audit.
- **Run your own checks.** The code is public so you can read it, scan the downloads with your
  own security tools, or build it from source before you run it. Please do.
  [SECURITY.md](SECURITY.md) lists what to check.
- **You decide.** Whether Nearby is right for your computers and your data is your call, and you
  use it at your own risk.
- **Same network only.** Both computers must be on the same local network. There is no relay.
- **The Windows installer is unsigned for now**, so Windows shows a warning.
- **Windows-to-Windows has had less real-world use** than the Mac and Mac-to-Windows paths. It
  uses the same engine.

## Build from source

Needs Rust (stable). On a Mac you also need Xcode and `xcodegen`.

```sh
# Engine tests
cargo test --workspace

# Mac app
scripts/build-mac-core.sh
cd apps/mac && xcodegen generate
xcodebuild -project Nearby.xcodeproj -scheme Nearby -destination 'platform=macOS,arch=arm64' build

# Windows installer, on Windows
cd apps/windows/src-tauri && cargo tauri build

# Windows installer, cross-built on a Mac
scripts/build-windows.sh
```

To sign the Mac app yourself, change the team in `apps/mac/Shared/ShareRequest.swift` and pass
your own `DEVELOPMENT_TEAM` to `xcodebuild`. `scripts/release-mac.sh` builds the notarized
download.

Some engine tests (`discovery`, `waiting`) need two programs on one computer to hear each
other's multicast on the local network. On networks or machines that do not allow that, those
tests fail while the app itself works.

## License

[MIT](LICENSE) © 2026 Peter Nalepa
