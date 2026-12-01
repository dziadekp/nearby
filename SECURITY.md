# Security policy

Nearby moves your files between your own computers, so mistakes here matter. Please read this
page before you install it.

## Good to know first

- **There is no warranty and no security guarantee.** Nearby is free, open-source software under
  the [MIT license](LICENSE), provided "as is". Nobody guarantees that it is secure, free of
  defects or fit for any purpose, and nothing written or said about it is a promise or security
  advice.
- **It has not been audited.** No independent security audit and no formal review of the protocol
  design.
- **The Windows installer is not signed.** Windows will warn you about it.
- **You decide.** Whether Nearby is right for your computers and your data is your call, and you
  use it at your own risk.

## Run your own checks

The code is public so you do not have to take anyone's word for what it does. Before you install
or rely on Nearby, check it yourself or have someone you trust check it:

- Read the code. The parts that matter most are `crates/nearby-core/src/pairing.rs`, `secure.rs`
  and `wire.rs`.
- Scan the downloads with your own security tools before you run them.
- Compare a download's SHA-256 with the one in the release notes.
- On a Mac, check the signature: `spctl -a -vv /Applications/Nearby.app`.
- Not comfortable running an unsigned Windows installer? Build it from source (see the README).

## How Nearby is designed to work

This is what the code is written to do, so you know what to check. It is not a guarantee.

- Files and text travel only between the two paired computers, encrypted end to end.
- A computer is trusted only after it proves the key pinned at pairing.
- Nothing is sent to any server. There is no telemetry.
- The pairing code works once, for 5 minutes.

## Reporting a vulnerability

**Please don't open a public issue.** Report it privately instead: go to the repository's
**Security** tab on GitHub and choose **Report a vulnerability**:
<https://github.com/dziadekp/nearby/security/advisories/new>.

Include what you found, the Nearby version, your operating system and steps to reproduce.

Nearby is a small project maintained in spare time. Reports are read, but there is no guaranteed
response time and no guarantee of a fix.

## Scope

In scope: anything that lets someone else on the network read, change or inject what two paired
computers send each other, pair without the code, or reach files outside the folder Nearby
receives into.

Out of scope: someone who already controls one of the paired computers or its user account, and
problems in the operating system or in other software.

## Supported versions

Only the latest release. Any fix goes there.
