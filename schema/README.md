# TurboRaft wire schema

[`turboraft_wire.schema`](turboraft_wire.schema) defines the current Raft batch
and snapshot payloads. It contains one bounded message with eight entry slots,
snapshot chunks with canonical ConfState metadata, and snapshot acknowledgements.
The version 6 envelope is defined by `TR_RAFT_WIRE_VERSION` in
[`raft_wire_codec.h`](../raft/include/turboraft/raft_wire_codec.h).

The Slate `turboraft_core` target generates and compiles the wire binding in
`$builddir/schema/generated/wire`. The `turboraft_control_plane` target owns
the control DTOs in `$builddir/schema/generated/control`.

Configure requires `salts-idlc` from the selected `SALTS_UTILS_ROOT`. The wire
build explicitly enables
`--binary-codec` and depends on both the schema and compiler. Generation failure
stops the build; checked-in generated sources are not used as a fallback.
DataBind remains a runtime dependency; the schema compiler is a build-time tool.

Regenerate through the normal project build after loading the SDK environment:

```powershell
slate build --preset release
```

Only the current wire contract is supported. There are no historical schema
copies, version-specific encoders, or downgrade paths. Changes to wire bytes
must update the wire version and the current codec tests under
[`raft/tests/core/`](../raft/tests/core/), including rejection of unsupported frames.
