# Changelog

## 2.15.3.2 — 2026-12-18

- Add `NatsServer.returncode`: the managed child's exit status once it has
  exited, `None` while it runs and whenever the manager holds no child (before
  `start()`, after `stop()`, after a failed start that ended its child). An
  application that notices its connection close can read it from another
  thread, even while `start()` or `stop()` runs, to tell whether the broker
  itself ended and with what status. The read never waits for the manager's
  lock; on POSIX it takes turns with the manager's own checks of the child, so
  it never hides a crashed broker from `stop()` or `start()`. The bundled NATS
  server, the pinned `nats-py` and the rest of the API are unchanged.

## 2.15.3.1 — 2026-12-04

- Recover a crashed broker after a reboot or remount on ZFS, btrfs and other
  filesystems that number their device at mount time. Recovery compared the
  fence file's device number as well as its inode; the same file reported a
  new device after the remount, so every later start refused with
  `lease_identity_changed` until the runtime directory was moved aside by
  hand. Recovery now proves the fence by its inode. A copied or replaced
  fence file is still refused.

## 2.15.3.0 — 2026-12-02

- Update the bundled NATS server from 2.15.0 to 2.15.3 and build it with
  Go 1.26.11. This brings upstream's bug fixes and newer module dependencies
  (`golang.org/x/crypto` 0.58.0, `golang.org/x/sys` 0.50.0, `nats-io/jwt`
  2.8.3, `nats-io/nkeys` 0.4.17) and the Go standard-library security fixes
  through 1.26.11. The managed-server API, the pinned `nats-py` and the
  macOS 12 platform minimum are unchanged.

## 2.15.0.3 — 2026-10-25

- Rebuild the pinned NATS server with Go 1.26.10 to include standard-library
  security fixes through that release. Keep NATS, its module dependencies,
  the managed-server API and the macOS 12 platform minimum unchanged.

## 2.15.0.2 — 2026-10-07

- Repair POSIX permissions on existing store, runtime and log directories owned
  by the current OS user before starting NATS. A store created with mode 0755
  no longer prevents dependent services from starting.
- Verify mode 0700 after repair, refuse foreign-owned directories and final
  symlinks during repair, and preserve stored data and its permissions.

## 2.15.0.0 — 2026-09-23

Initial package: six platform wheels for nats-server 2.15.0, a managed
loopback server with JetStream, and Object Store acceptance coverage.

The wheels target macOS 12+, but macOS runtime acceptance ran on macOS 15
(Intel and Apple Silicon); macOS 12 itself has not been tested.
# 2.15.0.1

- Add opt-in stale runtime recovery using a kernel-held lifetime fence inherited
  by the actual broker, across Windows, Linux and macOS. Keep fail-closed as the
  default and for legacy, missing, copied or uncertain ownership evidence.
- Preserve JetStream data during recovery; expose diagnostic reasons, marker
  paths and the recovered generation. Never infer process death from a PID or port.
- Test inherited ownership, orphan brokers, closed listeners, crash windows,
  copied stores, interrupted cleanup and persistent KV/Object Store recovery.
