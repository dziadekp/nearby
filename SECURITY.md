# Security

Nearby moves your files between your own computers, so mistakes here matter.

## Reporting a problem

Please do not open a public issue for a security problem. Use GitHub's
**Security → Report a vulnerability** on this repository. You will get a reply within a few days.

## What Nearby promises

- Files and text travel only between the two paired computers, encrypted end to end.
- A computer is trusted only after it proves the key pinned at pairing.
- Nothing is sent to any server. There is no telemetry.
- The pairing code works once, for 5 minutes.

## What has not been done

- No independent security audit.
- No formal review of the protocol design.

If you rely on Nearby for sensitive material, read `crates/nearby-core/src/pairing.rs`,
`secure.rs` and `wire.rs` and judge for yourself.
