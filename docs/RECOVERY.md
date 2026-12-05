# WAL backup and recovery

TurboRaft keeps one durable fact source set per Raft group:

- `<prefix>.manifest` names the authoritative bounded live WAL sequence range;
- `<prefix>.NNNNNNNN.wal` contains ordered Raft transactions in that range;
- `<prefix>.snapshot.<index>.<term>` contains an opaque FSM snapshot;
- `<prefix>.lock` prevents concurrent writers and is not part of a backup.

## Backup

Quiesce and close the storage instance before copying files. Copy the durable
`<prefix>.manifest`, every WAL segment in its authoritative live range, and
the latest committed snapshot image, if present, as one backup set. The manifest is mandatory:
the live-retention bound does not identify the store's monotonic segment
sequence, so enumerating only low-numbered files can lose authoritative data.
Record the TurboRaft version, node ID, cluster ID, and backup time beside that
set.

Copying an active prefix is unsupported: a snapshot file may have reached disk
before its referencing WAL transaction, or the final WAL frame may still be in
flight. For online backup, at the single Service owner-loop boundary:

1. Stop ingress and call `tr_raft_service_prepare_backup()`. It returns
   `SALTS_EBUSY` until no Ready, unread read state, or retrying journal
   compaction remains.
2. Close the caller-owned WAL storage, then copy the manifest, its live WAL
   range, and current snapshot image as one set.
3. Reopen the WAL and call `tr_raft_service_resume_backup()` with its fresh
   `tr_raft_storage_t` adapter before restarting ingress.

While prepared, Service rejects all state-advancing APIs with `SALTS_EBUSY`;
read-only status, configuration, progress, and operation-status queries remain
available. Service never closes, copies, or reopens caller-owned WAL files.

## Startup validation

`tr_raft_wal_storage_open()` requires consecutive segment numbers and
transaction predecessor IDs. It validates segment headers, frame sizes,
transaction checksums, Raft index/term invariants, and snapshot metadata.
After replay, it verifies the current snapshot image against its recorded
checksum and, when present, digest. Earlier records can refer to images
already deleted after their replacements committed.

A partial final transaction is an uncommitted torn tail and is truncated.
Checksum mismatch, missing committed snapshot data, sequence gaps, or invalid
Raft state return `SALTS_EPROTO`; I/O failures return `SALTS_EIO`. Recovery
never skips a damaged committed record.

## FSM recovery order

1. Open and replay WAL storage.
2. If a snapshot exists, pass its opaque bytes to the application `restore`
   callback.
3. Create Core with the snapshot index/term as the compacted log base.
4. Load the contiguous suffix after that base.
5. Apply committed suffix entries in index order.

An FSM restore failure faults startup. Do not start from an empty FSM or apply
suffix entries on top of an unverified state.

For the asynchronous CFlow/CMeta application contract, the
application's durable applied marker and exact entry identity are separate
facts from the Raft snapshot boundary. Recreate the CFlow instance and
application persistence first, initialize Core from the proven durable
application boundary, then replay/reconcile the committed suffix. Never treat
Ready admission as application completion or blindly retry an uncertain host
commit.

See [the CFlow application contract](architecture/cflow-replicated-state-machine.md) for the complete
ownership, crash-cut, reconciliation, and shutdown protocol.

## Restore or rebuild

Restore a complete matching backup set while the node is stopped. Open a
restored set with `create_if_missing=false`: a missing manifest/high-sequence
WAL set must fail restore rather than being reinterpreted as a fresh empty
store. If no valid backup exists, remove the failed node's local files only
after removing or isolating that node operationally, then let it rejoin from a
healthy cluster member through snapshot installation. Never copy another live node's local WAL
as a substitute for the Raft snapshot protocol.
