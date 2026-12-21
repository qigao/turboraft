# Platforms, dependencies and qualification

This document describes the matrix declared by the current workflows. A
workflow definition is not evidence that the current revision passed; report
actual run results with their source revision and resolved dependency versions.

## Continuous integration matrix

The [CI workflow](../.github/workflows/ci.yml) prepares native dependency inputs
and builds the complete graph for each lane before running its Slate tests.
Changes to sources, build manifests, dependency inputs and workflows trigger CI.

| Lane | Runner / toolchain | Configure, build and test preset |
| --- | --- | --- |
| Linux Release | `ubuntu-24.04`, GCC, Ninja | `ci-linux-gcc-x64` |
| Linux Release | `ubuntu-24.04`, Clang, Ninja | `ci-linux-clang-x64` |
| Linux ASan + UBSan | `ubuntu-24.04`, Clang Debug, Ninja | `ci-linux-clang-x64-asan-ubsan` |
| Linux TSan | `ubuntu-24.04`, Clang Debug, Ninja | `ci-linux-clang-x64-tsan` |
| Linux arm64 Release | `ubuntu-24.04-arm`, Clang, Ninja | `ci-linux-clang-arm64` |
| macOS arm64 Release | `macos-15`, Apple Clang, Ninja | `ci-macos-clang-arm64` |
| Windows x64 Release | `windows-2025`, MSVC through `VsDevCmd`, Ninja | `ci-windows-msvc-x64` |
| Windows x64 Release | `windows-2025`, LLVM-MinGW, Ninja | `ci-windows-llvm-mingw-x64` |

The matching Salts SDK releases also determine which native architectures can
be tested. Linux arm64 builds CHttp and TurboDB on the ARM runner. macOS x64
and Windows arm64 are outside this native test and release matrix.

The presets also describe other compiler and cross-compilation configurations.
Their presence does not establish equivalent runtime or release qualification.
Android build/install checks do not establish device execution. See the
[project presets](../slate.json) and [CI presets](../slates/CI.json)
for the actual available configurations.

## Native dependency inputs

Follow the [upstream dependency instructions](../README.md#upstream-dependency-versions)
before configuring. Slate reads declared keys from the local `.env` or process environment. The selected
compiler, target triplet, host RID, dependency installation and SDK roots must
belong to the same restore.

The [native-input action](../.github/actions/setup-native-inputs/action.yml)
uses the selected vcpkg-cache release resolver to produce URL/SHA-256 locks.
The locked restore supplies an installation root in its receipt.
Missing release inputs, unavailable assets or digest mismatches fail instead of
selecting another dependency source.

Target libraries and host tools are distinct inputs. re2c and Lemon come from
the selected vcpkg-cache host packages via `TURBORAFT_RE2C_ROOT` and `LEMON_ROOT`.
Lemon
uses its paired `lempar.c`. The installed SaltsUtils SDK supplies `salts-idlc`.
The [wire schema](../schema/turboraft_wire.schema) generates a C
binding in the build tree. See the
[schema documentation](../schema/README.md) and [text grammar build](TEXT_SYNTAX.md#build).

The CI runner writes its local `.env` from the seven SDK version assignments in
the checked-in [`.env.example`](../.env.example). An SDK upgrade PR changes these
assignments so the PR, default branch, and release tag each use the versions
committed with that revision.

Each native job verifies the selected Salts release manifests, recorded
producer attempts and SDK archive digests. The CMeta and SaltsUtils inputs
must match the exact SaltsBase archive. SaltsUtils must also match CMeta.
CMeta's core tests must reference the selected SaltsCNet source commit.
For SaltsCNet, verify the published cache source commit independently of
the vcpkg binary bundle version. The ASan/UBSan lane builds the qualified
SaltsCNet source with instrumentation.

Slate 0.1.26 installs TurboDB's ORM and SQLite driver and the CHttp SDK
from their respective source tags, then builds, tests and installs the
full TurboRaft graph. Each build uses the job's own toolchain and SDK roots.
The LLVM-MinGW lane uses `qigao-x64-windows-llvm-mingw` and the CNet
`windows-x64` profile. MSVC uses `x64-windows` and `windows-msvc-x64`.
Release archives record the restored inputs per platform so downstream
projects can detect a republished SDK even when the version is unchanged.
Keep existing deployments on their matching archive set until the new
set has passed their own integration tests. Roll back all matching inputs
together. The control plane's native error discriminator follows the
64-bit DataBind binding contract. Its JSON-RPC error code stays unchanged.

## Local build and test

```sh
slate doctor --preset tests-msvc
slate build --preset tests-msvc
slate test --preset tests-msvc
```

Linux x64 Release uses `tests --compiler gcc`. Select `benchmarks` and
`--label benchmark` to run the platform's benchmarks. Examples are included
in the release graph.

Slate passes static archive arguments in response files. Linux GCC uses GNU
`ar`. Clang builds on Linux and macOS require `llvm-ar` on PATH. The macOS CI
toolchain selects Homebrew's `llvm-ar` directly and compiles with Apple Clang.

## Native SDK packaging

The [release workflow](../.github/workflows/native-sdk-release.yml) runs the
same eight native jobs as the [CI matrix](../.github/workflows/ci.yml). After
testing and installation, the six Release jobs archive their SDK prefixes with
the license and notices. Each job checks its archive and restricts the Slate
imports to the tested compiler, including on shared Linux triplets.
Publication waits for all eight jobs, including both sanitizer runs.

[GitHub Releases](https://github.com/qigao/turboraft/releases) provides one
`.tar.gz` per Release profile, a versioned JSON manifest and `SHA256SUMS`.
The manifest identifies the source commit, producer run, dependency versions
and each archive's byte size and SHA-256. Download the archive for the target
architecture and compiler, verify its digest, then extract it. The extracted
prefix contains the libraries, public headers and the Slate SDK manifest in
`share/slate/turboraft/module.json`.

## Reporting validation

Retain the exact revision, resolved package versions/source refs, compiler,
triplet, preset, configure/build output and Slate test results. Keep sanitizer,
package-content, host runtime and device runtime evidence distinct. A failed
restore or configure prevents the corresponding build/test claim; a targeted
local test does not establish that the complete suite passed.
