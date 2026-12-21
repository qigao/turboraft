# TurboRaft

TurboRaft is a C11 Raft library built on the Salts package family. It separates
the deterministic consensus core from transport, durable WAL storage, snapshot
transfer, application state machines, and a standalone CHttp JSON-RPC/HTTP
control plane.

The repository includes pre-vote and check-quorum elections, batched
replication, ReadIndex, leadership transfer, learners, Joint Consensus,
segmented WAL recovery, resumable snapshots, durable snapshot configuration,
live log compaction, and a caller-driven CNet adapter.

An optional [multicore runtime](include/turboraft/raft_multicore.h) assigns
multiple groups to fixed owner threads, with bounded request/completion queues.
[NodeConfig](include/turboraft/raft_node_config.h) loads strict, versioned JSON;
see the [design and configuration contract](docs/DESIGN.md#optional-multicore-orchestration-130)
and [durable counter example](examples/multicore_node.c).

Application database writes use [TurboDB ORM](docs/architecture/turbodb-orm-state-machine.md)
for SQL execution and transactions. Applications own the schema and atomically
commit business rows, entry identity and the applied marker through `Orm::C`.
Database drivers and dialects belong to TurboDB. Raft Core owns consensus.

## Ownership model

- `TurboRaft::Core` and `TurboRaft::Service` are single-owner state machines.
- `TurboRaft::Multicore` optionally creates owner threads. Each group stays on
  one owner; storage and state-machine callbacks run on that thread.
- `TurboRaft::CNet` exposes transport framing plus a bounded adapter around a
  caller-owned CNet client. It never starts an I/O thread.
- `TurboRaft::SnapshotManager` emits transport-neutral payloads through a
  bounded enqueue callback.
- `TurboRaft::ControlPlane` owns a JSON-RPC server from standalone
  `CHttp::App`. Its status provider runs on Application workers;
  use an executor or mailbox when Raft belongs to another thread.

Successful send admission keeps bytes in bounded local storage. CNet retains
immutable Salts buffer slices until terminal completion. Admission does not mean the remote peer received or persisted
the bytes.

## Dependencies

Native CI builds with Slate 0.1.26, Ninja, Python 3.12 and a C11
toolchain. Install pkgconf on the host for the vcpkg dependency provider.

### Upstream dependency versions

Select exact SaltsBase, CMeta, SaltsUtils, SaltsCNet, CHttp and test-only
TurboDB versions and installation roots in [.env.example](.env.example).
Set their values in a local `.env`. Slate reads declared keys from that file
and gives the process environment precedence. Use roots from the same compiler,
architecture and triplet. Use the verified Salts SDK restore prefixes, each
containing `sdk-restore-receipt.json` with its version and archive digest.
SaltsUtils supplies DataBind and the host schema
compiler, and SaltsCNet supplies the SHA-256 implementation.

Select the vcpkg-cache tag with `VCPKG_CACHE_VERSION` and its checkout with
`VCPKG_CACHE_REPOSITORY_ROOT`. Pass the matching [platform descriptor](dependencies/)
to that checkout's `scripts/restore-native-dependency.py resolve-release`,
then run `locked` with the resulting URL/SHA-256 lock. Set
`VCPKG_INSTALLED_DIR` to the restored root containing the target triplet.
Restore the pinned [re2c](dependencies/re2c.lock.json) and
[Lemon](dependencies/lemon.lock.json) packages for the build host. Set
`TURBORAFT_RE2C_ROOT` and `LEMON_ROOT` to their receipt roots. Lemon uses
the template from that same package.

[Native CI](docs/SUPPORTED_PLATFORMS.md) verifies the upstream release inputs
and builds the pinned CHttp and TurboDB tags with their Slate presets against
the same Salts SDKs used by TurboRaft. Use the resulting installation prefixes
for `CHTTP_ROOT` and `TURBODB_ROOT`, or the corresponding `TURBORAFT_MSVC_*`
roots for MSVC. The CI script shows the SDK install commands and targets.
[Upstream build script](.github/ci/build-upstream.ps1)
Find the archives and checksums on [GitHub Releases](https://github.com/qigao/turboraft/releases).
The release matrix includes separate Linux x64 builds for Clang and GCC,
Linux and macOS arm64 builds for Clang, and Windows x64 builds for MSVC
and LLVM-MinGW. Use `windows-llvm-mingw-x64` for FlowMQ's Windows toolchain.
Verify the archive against `SHA256SUMS`. Compare the selected profile's
`inputs` in the release manifest with `share/turboraft/sdk-inputs.json`
and your upstream receipts before linking. The file records the Salts
archive digests and the CHttp source revision. Keep each compiler's
libraries, tools and runtime DLLs in separate prefixes.

### Source builds

```sh
slate doctor --preset release
slate build --preset release
slate run --preset release --target turboraft_dsl_embed_demo
slate test --preset tests --list
slate test --preset tests
slate test --preset benchmarks --label benchmark
slate install --preset release --components dev --prefix build/slate-stage
```

The [Slate project](slate.json) opens in the Slate VS Code extension. Select
`debug` for a debug build or `debug-tests` to include tests in its tree.
On Windows, `debug-msvc`, `release-msvc`, `tests-msvc`, and
`debug-tests-msvc` select MSVC through `VSDEVCMD_BAT`. Set the corresponding
`TURBORAFT_MSVC_*` roots in your `.env` using [.env.example](.env.example). Restore the
`x64-windows` cache for these presets and set
`TURBORAFT_MSVC_VCPKG_INSTALLED_DIR` to the returned root containing that
triplet. The debug presets emit symbols with optimizations disabled and use
the release CRT and dependencies to match the published MSVC SDKs. The test
presets also need the TurboDB SDK built with the selected Salts versions.

For cross builds, set `SLATE_HOST_SALTS_BASE_ROOT` and `SLATE_HOST_SALTS_UTILS_ROOT` for
the build machine's `salts-idlc`. Keep the main SDK roots set to the target.
Android also needs `ANDROID_NDK_TOOLCHAIN_DIR`.

The [build graph](raft/module.json) regenerates the schema and parser outputs
in the selected build directory. Benchmarks that read Linux process counters
are selected only on Linux. The `dev` component stages the public static
archives, headers, node schema, callback contract, notices and package metadata.

### Use the installed SDK

Set `TURBORAFT_ROOT` to the extracted SDK prefix. In the consuming Slate
project, declare that variable and the SDK roots for the selected compiler
under `env`. Import the companion manifest in `slate.json`:

```json
{"libraries": ["${envPath:TURBORAFT_ROOT}/share/slate/turboraft/module.json"]}
```

Select the libraries your application uses, for example
`"private": {"deps": ["turboraft_core", "turboraft_service"]}`.
The companion manifest refers to the separately restored upstream SDKs, so
release archives can retain the existing dependency and licensing boundary.
Applications migrating from `find_package(TurboRaft CONFIG)` use the Slate
manifest above and select targets such as `turboraft_core` for `TurboRaft::Core`.

See the [supported platforms](docs/SUPPORTED_PLATFORMS.md) and the
[operations guide](docs/OPERATIONS.md).
