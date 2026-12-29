Aliases provide alternative names for indexes. An alias can be used in place of the index name in `FT.SEARCH`, `FT.AGGREGATE`, `FT.HYBRID`, `FT.CURSOR`, `FT.INFO` and `FT.DROPINDEX`. Multiple aliases can point to the same index.

Aliases belong to a database (`SELECT`), like indexes: the same alias name can exist in different databases. With the search coordinator enabled they are replicated to every node in the cluster. Without it they are kept per node, replicated to its replicas, and saved in the RDB.

Alias names must be non-empty strings. The target index name must refer to a real index, not another alias (alias chaining is not supported). For single-slot indexes (those with a `{hashtag}` in the name), aliases must contain the same hashtag to ensure correct cluster slot routing.

A real index always wins over an alias of the same name. Neither order is rejected: the alias is shadowed (and not listed by `FT.ALIASLIST` or `FT.INFO`) until that index is dropped. `FT.CREATE` over an existing alias logs a warning.

# FT.ALIASADD

Creates a new alias that resolves to the specified index.

```
FT.ALIASADD <alias> <index-name>
```

- `<alias>` (required): The alias name to create. Must be non-empty and must not already exist as an alias.
- `<index-name>` (required): The name of the target index. Must be an existing index (not an alias).

## Result

Returns `OK` on success or an error.

## Errors

- `Alias name cannot be empty` — the alias argument is an empty string.
- `Index name cannot be empty` — the index argument is an empty string.
- `Alias already exists` — an alias with this name is already registered.
- `Alias hashtag does not match index hashtag` — the alias does not route to the same cluster slot as the target single-slot index.
- `Unknown index name or name is an alias` — `<index-name>` is an alias, not a real index.
- `Index with name '<name>' not found in database <N>` — `<index-name>` does not exist.
- `Index version not yet known` — cluster mode: this node has not yet learned the cluster version of the target index, for example right after it loaded. Retry.
- `FT.ALIASADD and FT.ALIASUPDATE require every node in the cluster to run search module 1.4.0 or later` — cluster mode: a node runs an older module. Nothing was written. See [Versions and rollout](#versions-and-rollout).
- `Writes are paused; retry`, `Node became a replica while the command ran` — cluster mode: by the time every node had answered the version check, this node's writes were paused (`CLIENT PAUSE`, failover) or it was demoted. Nothing was written.
- `Alias or index changed while the command ran; retry` — cluster mode: during the version check the alias was moved or lost its index, or the target index was recreated, so the access checks made when the command ran no longer apply. Nothing was written. A change that makes the command fail outright (the target dropped, for `FT.ALIASADD` the alias created) gives that error instead.
- `Unable to contact all cluster members` — cluster mode: see [Cluster wait and timeout](#cluster-wait-and-timeout).

## Example

```
FT.ALIASADD product_search my_product_index
OK
```

# FT.ALIASUPDATE

Creates a new alias or reassigns an existing alias to a different index (upsert semantics). If the alias does not exist, it is created. If it already exists, it is moved to point to the new target index. If the alias already points to the specified target, the command changes nothing; in a cluster it still waits, like a change, until every node resolves the alias to that target (see [Cluster wait and timeout](#cluster-wait-and-timeout)).

```
FT.ALIASUPDATE <alias> <index-name>
```

- `<alias>` (required): The alias name to create or reassign. Must be non-empty.
- `<index-name>` (required): The name of the target index. Must be an existing index (not an alias).

## Result

Returns `OK` on success or an error.

## Errors

Same as `FT.ALIASADD`, except `Alias already exists`.

## Example

```
FT.ALIASUPDATE product_search my_new_product_index
OK
```

# FT.ALIASDEL

Removes a previously created alias. After deletion, the alias name can be reused with `FT.ALIASADD`.

```
FT.ALIASDEL <alias>
```

- `<alias>` (required): The alias name to remove. Must be non-empty and must reference an existing alias (not an index name).

## Result

Returns `OK` on success or an error.

## Errors

- `Alias name cannot be empty` — the alias argument is an empty string.
- `Alias does not exist` — no alias with this name is registered.
- `Unable to contact all cluster members` — cluster mode: see [Cluster wait and timeout](#cluster-wait-and-timeout).

## Example

```
FT.ALIASDEL product_search
OK
```

# FT.ALIASLIST

Lists the aliases that resolve to the specified index. Returns an empty set if the index has no aliases.

```
FT.ALIASLIST <index-name>
```

- `<index-name>` (required): The name of an existing index. An alias name is not resolved and is reported as a missing index.

## Result

A set of alias names (an array under RESP2), sorted lexicographically.

## Errors

- `Index with name '<name>' not found in database <N>` — the index does not exist, or the argument is an alias.

## Example

```
FT.ALIASLIST my_product_index
1) "product_search"
2) "products"
```

# Access control

`FT.ALIASADD`, `FT.ALIASUPDATE` and `FT.ALIASDEL` are in the `@search`, `@write` and `@fast` ACL categories; `FT.ALIASLIST` is in `@search`, `@read` and `@fast`.

`FT.ALIASADD` and `FT.ALIASUPDATE` need write access to the key prefixes of the target index. All three write commands also need write access to the prefixes of the index the alias currently names, live or dead, if an index of that name exists. `FT.ALIASLIST` needs read access to the prefixes of the index. A missing permission returns `The user does not have permission to access the key prefix`.

# Behaviour Notes

- Dropping an index (`FT.DROPINDEX`) makes all aliases that point to it unresolvable. They do not come back if an index with the same name is created later. With the coordinator, the aliases stay as dead entries that still need 1.4.0 until `FT.ALIASDEL` deletes them (see [Versions and rollout](#versions-and-rollout)).
- `FT.DROPINDEX` can be called with an alias name — it resolves to the underlying index and drops it (along with all of its aliases).
- `FT._LIST` returns only real index names; aliases are never included.
- `FT.INFO` can be queried via an alias and reports the aliases of the underlying index in its response.
- A cursor belongs to the index it was created on, also when the query named the index through an alias. `FT.ALIASUPDATE` and `FT.ALIASDEL` do not move or close existing cursors; after `FT.ALIASDEL`, read the cursor through an existing index name.
- `FLUSHDB` and `FLUSHALL` remove all indexes and their aliases when the search coordinator is disabled. When the coordinator is enabled (cluster mode), indexes are cluster-level objects: they are recreated empty after the flush, and their aliases are kept. Use `FT.DROPINDEX` to remove an index and its aliases.
- In standalone mode, `SWAPDB` moves aliases together with their indexes between databases.
- With the coordinator enabled, `FT.ALIASADD`, `FT.ALIASUPDATE` and `FT.ALIASDEL` are rejected inside `MULTI/EXEC` and Lua scripts; `FT.ALIASLIST` is allowed.

# Cluster wait and timeout

In a cluster, `FT.ALIASADD`, `FT.ALIASUPDATE` and `FT.ALIASDEL` wait until every node resolves the alias to the same index (same fingerprint and version) or no longer resolves it. If that takes longer than `search.ft-info-timeout-ms` (5 seconds by default), they return `Unable to contact all cluster members`; the change stays applied on this node and spreads to the others. `FT.ALIASADD` and `FT.ALIASUPDATE` spend up to one more timeout on the version check first. The wait compares the target index, not the alias entry, so right after a delete and re-add of the same alias to the same index a node may be reported as agreeing slightly early.

# Versions and rollout

Aliases need every node in the cluster, replicas included, to run search module 1.4.0 or later. `FT.ALIASADD` and `FT.ALIASUPDATE` first ask every node for its module version and refuse with `FT.ALIASADD and FT.ALIASUPDATE require every node in the cluster to run search module 1.4.0 or later` if any node is older; if a node does not answer they return `Unable to contact all cluster members`. Nothing is written in either case. Upgrade all nodes, then create aliases. `FT.ALIASDEL` is not restricted.

The first alias raises the cluster's minimum module version; a node on an older version then ignores all metadata from nodes that hold aliases, including `FT.CREATE` and `FT.DROPINDEX`. If an older primary is added to a cluster that already has aliases, the other nodes log a warning and keep accepting its index changes, but the older node does not see changes made after the first alias; upgrade it. An older replica cannot be attached to a primary that holds any alias entry, live, dead or deleted: it cannot load the primary's RDB or apply the `FT.INTERNAL_UPDATE` commands that alias writes and deletes replicate, and it aborts.

An RDB or AOF with aliases fails to load on an older module. To downgrade, delete all aliases first, while every node still runs 1.4.0 or later: an older replica aborts on the `FT.INTERNAL_UPDATE` that `FT.ALIASDEL` replicates. Delete aliases whose index was dropped too; with the coordinator they are kept as dead entries that still raise the minimum version. `FT.ALIASLIST` and `FT.INFO` do not show them, but `FT._DEBUG SHOW_METADATA` lists every `vs_alias` entry (a deleted alias is an entry without content), and `FT.ALIASDEL <name>` deletes them. An RDB saved with the coordinator enabled and loaded with it disabled keeps indexes and drops aliases. A standalone RDB loaded with the coordinator enabled keeps indexes (local only) and drops aliases with a warning.

# Concurrency and failure behavior

Each alias is its own cluster entry. Commands that run at the same time on different nodes give the results below on every node once the nodes have exchanged their changes. "Concurrent" means both commands were issued before either node heard of the other. "Sequential" means the second command was issued after the first had finished. `Unable to contact all cluster members` means the command was applied on the node that ran it and will spread unless a change with a higher entry version overrides it, but was not confirmed by all nodes.

Concurrent changes of one alias converge on every node: the higher entry version wins, then the higher hash of the entry; not the last writer. A write made on a node that is behind on cluster metadata gets a lower version, so it can be overridden on every node even after it replied `Unable to contact all cluster members`. A delete that races a change of the same alias loses: the changed alias stays. `OK` means the command was accepted on this node and confirmed by the nodes that answered; a node that has not yet seen a newer delete or change can still override it. An alias is tied to the exact version and definition of the index it was created for: dropping an index, or replacing it with a different definition (two nodes created it at the same time), makes its aliases disappear on every node, and they stay gone if an index with the same name is created later. Deleted aliases keep a small tombstone entry.

| # | Concurrent commands (client 1 / client 2) | Concurrent: result on every node | Concurrent: replies (1 / 2) | Sequential: result and replies |
|---|---|---|---|---|
| 1 | ADD p->A / ADD p->B | one of the two: the higher entry version, at equal versions the higher hash of the entry | winner `OK`, loser `Unable to contact all cluster members`; a command whose version check was still running when the other arrived: `Alias already exists`, nothing written | first wins; second `Alias already exists` |
| 2 | ADD p->A / ADD q->A | both aliases | `OK` / `OK` | both; `OK` / `OK` |
| 3 | ADD p->A / ADD q->B | both aliases | `OK` / `OK` | both; `OK` / `OK` |
| 4 | DEL p / ADD q->A (p->A exists) | p absent, q->A | `OK` / `OK` | same |
| 5 | UPDATE p->B / UPDATE p->C | one of the two by entry version, then by hash | winner `OK`, loser `Unable to contact all cluster members`; a command whose version check was still running when the other arrived: `Alias or index changed while the command ran; retry`, nothing written | the later one; `OK` / `OK` |
| 6 | UPDATE p->B / DEL p | p->B (a live entry beats a delete at equal version) | UPDATE `OK`, DEL `Unable to contact all cluster members` | the later one wins; `OK` / `OK` |
| 7 | ADD p->A / DROP A | A and p absent; the drop is not undone | ADD `Unable to contact all cluster members`, or `Index with name '<index>' not found in database <N>` if its version check was still running when the drop arrived; DROP `OK` | p and A absent; ADD after the drop: `Index with name '<index>' not found in database <N>` |
| 8 | ADD q->A / DROP A (p->A exists) | A, p, q absent | ADD `Unable to contact all cluster members`, or `Index with name '<index>' not found in database <N>` if its version check was still running when the drop arrived; DROP `OK` | same; ADD after the drop: `Index with name '<index>' not found in database <N>` |
| 9 | UPDATE p->B / DROP A (old owner) | p->B, A absent | `OK` / `OK` | same |
| 10 | UPDATE p->B / DROP B (new target) | p absent (made against the dropped B), A kept; p->A stays if UPDATE's version check was still running when the drop arrived | UPDATE `Unable to contact all cluster members`, or `Index with name '<index>' not found in database <N>` if its version check was still running when the drop arrived; DROP `OK` | UPDATE then DROP: p absent; DROP then UPDATE: `Index with name '<index>' not found in database <N>`, p->A stays |
| 11 | DEL p / DROP A (p->A exists) | p absent, A absent | `OK` / `OK` | same; DEL after the drop: `OK` (deletes the dead alias entry) |
| 15 | ADD q->A / CREATE index q | index q and alias q->A both exist; the name q resolves to the index until q is dropped | `OK` / `OK` | same, either order (no refusal) |
| 16 | DEL p / DEL p | p absent | `OK` / `OK` | second: `Alias does not exist` |
| 18 | DEL p, then ADD p->A on the same node, while a third node is cut off | p->A | DEL `Unable to contact all cluster members`; ADD `OK` (the cut-off node already resolves p to A) | same |
| 19 | A node restarts empty and re-creates index A, then ADD p->A, before it has synced | the cluster's newer A wins; p is dead | ADD `Unable to contact all cluster members` | see Limits (1) |
| 20 | ADD p->A or UPDATE p->A while any node is older than 1.4.0, or does not answer | no change | see [Versions and rollout](#versions-and-rollout) | same |

**Limits.** (1) A node restarted with no data that creates an index and an alias before it has synced from the cluster loses its alias to the cluster's newer incarnation of that index; the client sees `Unable to contact all cluster members`. Wait for the node to sync before issuing commands on it. (2) If applying an incoming change fails part-way on a node, that node keeps its metadata unchanged and rebuilds its aliases from it, so it shows none of that change until a later metadata exchange applies it. (3) If every entry in the cluster's metadata is a delete, the metadata is not saved to the RDB, so a full-cluster restart can bring a deleted entry back from a stale node. (4) `FT.ALIASADD` and `FT.ALIASUPDATE` need every node reachable.
