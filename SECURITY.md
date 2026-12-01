# Security

Nearby moves your files between your own computers, so mistakes here matter. Please read this
page before you install it.

## No warranty and no security guarantee

Nearby is free, open-source software under the [MIT license](LICENSE). It is provided "as is",
without warranty of any kind.

- Nobody guarantees that Nearby is secure, free of defects, or fit for any particular purpose.
  That includes the author, Nalepa Labs and every contributor.
- Nothing in this file, the README, the release notes, the app itself or any video or post about
  Nearby is a promise, a guarantee or security advice.
- You decide whether Nearby is right for your computers and your data, and you use it at your own
  risk. To the extent the law allows, the authors are not liable for any loss or damage from using
  it. The full terms are in [LICENSE](LICENSE).

## Run your own checks

The code is public so that you do not have to take anyone's word for what it does. Before you
install or rely on Nearby, please check it yourself, or have someone you trust check it:

- Read the code. The parts that matter most are `crates/nearby-core/src/pairing.rs`, `secure.rs`
  and `wire.rs`.
- Scan the downloads with your own security tools before you run them.
- Compare a download's SHA-256 with the one printed in the release notes.
- On a Mac, check the signature yourself: `spctl -a -vv /Applications/Nearby.app`.
- The Windows installer is **not signed**. Windows will warn you about it. If you are not
  comfortable with that, build it from source instead (see the README).
- Do not use Nearby for material you cannot afford to have exposed unless your own review
  satisfies you.

## How Nearby is designed to work

These are design goals, described so you know what to check. They are not guarantees.

- Files and text are meant to travel only between the two paired computers, encrypted end to end.
- A computer is meant to be trusted only after it proves the key pinned at pairing.
- Nearby is built to send nothing to any server. There is no telemetry in the code.
- The pairing code is meant to work once, for 5 minutes.

## What has not been done

- No independent security audit.
- No formal review of the protocol design.
- No paid Windows code-signing certificate.
- Windows-to-Windows has had less real-world use than Mac and Mac-to-Windows.

## Reporting a problem

Please do not open a public issue for a security problem. Use GitHub's
**Security → Report a vulnerability** on this repository.

Nearby is a small project maintained in spare time. Reports are read and taken seriously, but
there is no guaranteed response time and no guarantee of a fix.
