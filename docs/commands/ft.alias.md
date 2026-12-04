Aliases provide alternative names for indexes. Once created, an alias can be used in place of the real index name in `FT.SEARCH`, `FT.AGGREGATE`, `FT.INFO`, and `FT.DROPINDEX` commands. Multiple aliases can point to the same index. Alias definitions are global and stored as part of the aliased index definition.

Alias names must be non-empty strings. The target index name must refer to a real index, not another alias (alias chaining is not supported). For single-slot indexes (those with a `{hashtag}` in the name), aliases must contain the same hashtag to ensure correct cluster slot routing.

Name resolution always prefers a real index over an alias of the same name. This holds for both possible orderings of a name collision, and neither is rejected — the loser is a warning-logged, unreachable name until the collision is resolved:

- **Alias created first, then an index with the same name via `FT.CREATE`:** the `FT.CREATE` succeeds. A warning is logged, and the alias becomes unreachable (shadowed by the index) until it is dropped or reassigned.
- **Index created first, then an alias with the same name via `FT.ALIASADD`/`FT.ALIASUPDATE`:** the alias is registered, but the real index takes precedence during name resolution until that index is dropped, at which point the alias becomes effective.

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
- `Alias already exists` — an alias with this name is already registered.
- `Alias hashtag does not match index hashtag` — the alias does not route to the same cluster slot as the target single-slot index.
- `Unknown index name or name is an alias` — the target does not exist or is itself an alias.
- `Index with name '<name>' not found in database <N>` — the target index does not exist.
- Cluster inconsistency timeout — the fanout to verify alias propagation across all nodes timed out.

## Example

```
FT.ALIASADD product_search my_product_index
OK
```

# FT.ALIASUPDATE

Creates a new alias or reassigns an existing alias to a different index (upsert semantics). If the alias does not exist, it is created. If it already exists, it is moved to point to the new target index. If the alias already points to the specified target, the command is a no-op.

```
FT.ALIASUPDATE <alias> <index-name>
```

- `<alias>` (required): The alias name to create or reassign. Must be non-empty.
- `<index-name>` (required): The name of the target index. Must be an existing index (not an alias).

## Result

Returns `OK` on success or an error.

## Errors

- `Alias name cannot be empty` — the alias argument is an empty string.
- `Alias hashtag does not match index hashtag` — the alias does not route to the same cluster slot as the target single-slot index.
- `Unknown index name or name is an alias` — the target does not exist or is itself an alias.
- `Index with name '<name>' not found in database <N>` — the target index does not exist.
- Cluster inconsistency timeout — the fanout to verify alias propagation across all nodes timed out.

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
- Cluster inconsistency timeout — the fanout to verify alias removal across all nodes timed out.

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

# Behaviour Notes

- Creating an index (`FT.CREATE`) with a name that matches an existing alias succeeds; the alias is shadowed and unreachable until it is dropped or reassigned. A warning is logged.
- Dropping an index (`FT.DROPINDEX`) also removes all aliases that point to it.
- `FT.DROPINDEX` can be called with an alias name — it resolves to the underlying index and drops it (along with all of its aliases).
- `FT._LIST` returns only real index names; aliases are never included.
- `FT.INFO` can be queried via an alias and reports the aliases of the underlying index in its response.
- `FLUSHDB` removes all indexes and their aliases in the current database.
- `SWAPDB` moves aliases in lockstep with their indexes between databases.
- `MULTI/EXEC` and Lua scripts are not supported for alias commands in cluster mode with the coordinator enabled (CME).
