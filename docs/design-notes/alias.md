# Design document for index aliases

User-facing behavior is in [`ft.alias.md`](../commands/ft.alias.md). This note covers how aliases are stored, kept consistent across a cluster, and rolled out.

# Data model

With the search coordinator enabled, each alias is its own metadata entry of type `vs_alias`, keyed by `ObjName(db, alias)`, whose content is an `AliasEntry { index_name, index_version, index_fingerprint }`. Nothing about an alias is written into the index's own `vs_index_schema` entry, and an alias command never writes to an index entry.

`index_version` and `index_fingerprint` are the metadata version and fingerprint of the index entry the alias was created against. An alias is live only while an index named `index_name` exists in the database, its schema has been stamped from metadata, and its version and fingerprint equal `index_version` and `index_fingerprint`. The fingerprint matters when an index is replaced by a different definition at the same version. Liveness is checked at read time by one helper in the `SchemaManager`, under the same mutex that guards the index map, and every reader goes through it: name resolution in `GetIndexSchema`, `FT.ALIASLIST`, `FT.INFO`, the alias fanout checks on each shard, and the checks of the alias commands themselves. A real index name is always resolved before an alias.

The in-memory alias map in the `SchemaManager` is `db -> alias -> {index_name, index_version, index_fingerprint}`. It holds live and dead entries (index dropped or replaced). Dead entries are hidden from readers, free for `FT.ALIASADD`/`FT.ALIASUPDATE`, and deleted by `FT.ALIASDEL`. Every alias write also checks access to the index of the alias's stored target name, live or not, when one exists.

An `IndexSchema` starts unstamped. Its version is set from metadata when the schema is created or updated by the metadata callback, when metadata is loaded, and when `FLUSHDB` recreates it in coordinated mode (from the stored entry, so its aliases survive the flush). An unstamped schema is never the target of a live alias, and `FT.ALIASADD`/`FT.ALIASUPDATE` against one fail with `Index version not yet known`.

# Rule for future writers of index entries

A write to an index entry changes its version and so kills every alias made against the old version. Today the only writer is `FT.CREATE`, and an index entry is otherwise only deleted. Any new path that rewrites an index entry in place (for example an `ALTER`) must re-stamp that index's aliases in the same change. A unit test checks that alias commands leave the index entry untouched.

The index fingerprint must never depend on the metadata encoding version. When reconciliation sees a stored entry with an older encoding version, it re-fingerprints it but hands the callback the proposed entry; a fingerprint that depended on the encoding would leave the schema with a different `(fingerprint, version)` from its entry after a restart, and every alias would die.

# Versions, tombstones and ties

For every other type, `CreateEntry` writes `version = old + 1`. A `vs_alias` entry is written with `version = max(old + 1, top_level_version + 1)`, so a write on a node whose metadata is ahead outranks a write or delete of the same name made on a lagging node. It does not outrank everything: a peer whose `top_level_version` is higher can have written the name at a higher version, and then the lagging node's write loses on version and is overridden on every node, also after the command replied `Unable to contact all cluster members`. `DeleteEntry` writes a tombstone at `old + 1` with no content and fingerprint 0.

Reconciliation keeps the higher version; only at equal version and encoding does it keep the higher fingerprint. The fingerprint of an alias hashes only the serialized `AliasEntry`. Ties between two concurrent writes of the same alias at the same version are therefore decided by a hash of the new value: deterministic on every node, but not last-writer-wins. Because a tombstone's fingerprint is 0, a live entry beats a delete at the same version: a delete that races a change of the same alias loses. Tombstones are kept, like index tombstones.

Drop and recreate: `FT.DROPINDEX` writes only the index tombstone (`v + 1`); a later `FT.CREATE` of the same name writes a higher version, so aliases made against `v` stay dead. Dead alias entries stay until `FT.ALIASADD`/`FT.ALIASUPDATE` reuse the name or `FT.ALIASDEL` deletes them. If two nodes create the same index name with different definitions at the same version, one wins by fingerprint, and an alias made against the loser is dead on every node.

# Version gate and old nodes

Two things make aliases unsafe while any node runs a module older than 1.4.0 (`kRelease14`):

- An alias entry is replicated as `FT.INTERNAL_UPDATE ... TYPE 1 vs_alias`. Released 1.2.x and 1.3.0 modules abort on any `FT.INTERNAL_UPDATE` with more than four arguments, so an older replica of a primary that writes an alias would crash. A released primary also re-emits entries of a type it does not know as untyped index updates, which its replicas would apply as index entries.
- The first alias entry, live or dead, raises the node's `top_level_min_version` to 1.4.0. An older node drops every broadcast and rejects every reconcile whose header floor is above its own version, including unrelated `FT.CREATE` and `FT.DROPINDEX`.

So `FT.ALIASADD` and `FT.ALIASUPDATE` start with a version fanout (`AliasVersionGateFanoutOperation`) to every node, replicas included, with no partial results. The request sets `module_version_only`; a new node answers with its `module_version` before any name lookup. An older node ignores the unknown field, looks up an empty index name and fails, or answers without the field, which reads as 0. Any answer below 1.4.0, or a lookup error, refuses the command with `FT.ALIASADD and FT.ALIASUPDATE require every node in the cluster to run search module 1.4.0 or later`, without retrying. Communication errors are retried until the timeout, which replies `Unable to contact all cluster members`. Nothing is written in either case. `FT.ALIASDEL`, reads and searches are not gated, and the gate does not apply in standalone or cluster-without-coordinator mode.

On pass, the alias is checked again and written, and the alias-exists consistency fanout continues on the same blocked client: the gate and that fanout share one `FanoutOperationBase` instantiation, so the second operation can take over the client the first one blocked. The continuation runs from a 0 ms server timer: a write replicated from an event-loop callback is not flushed to replicas, a timer callback's is. The post is always asynchronous, because with a single local target the gate completes inside its own fanout round.

Nodes added after the first alias are not covered by the gate. New nodes put their `module_version` in the metadata broadcast header. A node that holds alias entries (live or dead: both hold the 1.4.0 floor) and hears a header from a node below its floor logs one warning per peer (against the floor computed from the types that hold floor-raising entries) and keeps working. If the peer is below the higher of that floor and its advertised `top_level_min_version`, and its `top_level_version` is lower than its own, it pulls that peer's metadata anyway, once per distinct header, so the older node's index changes are not lost. The older node still ignores the newer nodes, so it does not learn changes made after the first alias until it is upgraded.

`top_level_min_version` is computed by `CreateEntry` and `DeleteEntry` and is not recomputed by reconciliation or on broadcast. `DeleteEntry` recomputes it for every type, not only aliases: deleting the last live or dead alias lowers it, and so does `FT.DROPINDEX` of the last index that needed 1.3.0 (a FILTER or a low-precision vector) on the node that runs it; a node that learns of the drop by gossip keeps its floor until its own next write. Recomputing it on broadcast would make more nodes advertise the raised floor and leave older primaries hearing nothing; recomputing it in reconciliation would spread every type's floor, not only the alias one, to the whole cluster. With the gate, every node already runs 1.4.0 when the first alias is written, so a node that learned aliases by gossip and still advertises the older floor is harmless.

# Load, replicas and AOF

The `vs_alias` callback runs on the main thread, takes the `SchemaManager` mutex and sets or erases one map entry. It fails only on an entry it cannot unpack, never checks that the target exists (liveness does that at read time), and never writes metadata. Incremental changes, including AOF replay and a replica applying `FT.INTERNAL_UPDATE ... TYPE 1 vs_alias`, reach it.

RDB load and replica full sync load metadata with callbacks off. When loading ends, after the staged index map is swapped in and schemas are stamped, `MetadataManager` runs each registered type's rebuild callback; for `vs_alias` that is `RebuildAliasesFromMetadata`, which clears the alias map and refills it from the `vs_alias` entries. The result does not depend on whether index or alias entries arrive first.

A reconcile that fails part-way stores no metadata, but the callbacks that ran before the failure have already changed the alias map. `ReconcileMetadata` then runs every registered type's rebuild callback (for `vs_alias`, `RebuildAliasesFromMetadata`) as well, so the map never holds an alias the metadata does not; otherwise a lost entry would leave an alias that is listed but cannot be deleted or re-added.

# Standalone and cluster without coordinator

Without the coordinator there is a single writer, no metadata entries and no versions. Aliases are saved in the index's RDB section as `repeated string aliases = 18` (17 is reserved). Dropping an index erases its aliases; `SWAPDB` and replica full sync move them with their indexes. An index with aliases raises the RDB's minimum module version to 1.4.0.

Mode switch: a standalone RDB loaded with the coordinator enabled ignores field 18 with one warning per alias. An RDB saved with the coordinator and loaded without it skips the metadata section, so aliases are lost.

# FT.INTERNAL_UPDATE

```
FT.INTERNAL_UPDATE <id> <metadata> <header> [KEYWORD <count> <arg> ...]
```

- `<id>` (required): the encoded entry id (`ObjName`).
- `<metadata>` (required): the serialized `GlobalMetadataEntry`.
- `<header>` (required): the serialized `GlobalMetadataVersionHeader`.
- Optional `KEYWORD <count> <arg> ...` groups follow. Unknown keywords are skipped by their count. `TYPE 1 <type_name>` selects the metadata type; without it the type is `vs_index_schema`. Index entries are replicated in the exact four-argument form, so older replicas keep accepting them; only `vs_alias` entries carry `TYPE`.

# Cost of reads

`GetAliasesForIndex` walks the database's alias map and checks liveness for each entry. Only `FT.INFO` and `FT.ALIASLIST` call it, so there is no reverse map.
