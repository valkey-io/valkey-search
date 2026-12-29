# Managed sparse vectors

Use a SPARSE field to index variable-length weighted features in HASH documents. FT.SEARCH returns the top overlapping documents by dot product. A sparse field can share a schema with existing filter and dense vector fields.

```text
FT.CREATE items ON HASH PREFIX 1 item: SCHEMA embedding SPARSE region TAG
HSET item:1 embedding <blob> region 77
FT.SEARCH items '(@region:{77})=>[KNN 100 @embedding $q AS distance]' \
  PARAMS 2 q <query-blob> RETURN 1 distance LIMIT 0 100
```

Each blob is a sequence of little-endian `(uint32 dimension, float32 weight)`
pairs, without a header. Dimensions must be strictly increasing; weights must
be finite. Signed weights are supported, zero entries are ignored. An empty
document vector is treated as a missing field. A query may use a zero-weight
entry to represent an empty vector; FT.SEARCH rejects an empty PARAMS value.
A command accepts up to 64 KiB (8,192 encoded pairs) of sparse query data in
total. Each sparse arm counts separately, even when arms reuse a parameter.
The pair count does not restrict dimension IDs, which span the full uint32 range.

The index subscribes to the normal HASH mutation lifecycle. HSET replaces the
old vector, HDEL removes the field, DEL/expiry removes its postings. Invalid
values follow the existing invalid-field policy. Schema metadata is persisted;
postings are rebuilt from the HASH values during RDB loading, like TAG/NUMERIC.

Each SPARSE field accepts up to 64 KiB (8,192 encoded pairs), including
zero-weight pairs. An oversized HSET still stores the HASH value, but removes
the old postings for that field. A subsequent valid update indexes it again.
When a reply requires content processing, the shard rechecks changed KNN hits
against the current field using the same limit. Missing, invalid and oversized
fields drop the hit. Score overflow remains an error even with partial results.
An FT.SEARCH with NOCONTENT and no SORTBY skips this check and can return a
key based on its indexed value at search time.

Filtered searches choose between scoring matching forward vectors and
accumulating the union of query posting lists. The planner compares the
filter cardinality estimate times the mean document/query vector lengths
with the number of query postings. Negated filters retain the posting path
because estimating their candidates can be expensive. KNN filters reject
`VECTOR_RANGE` predicates during parsing.
Unfiltered searches also use postings. Both select top-K with a bounded heap
and return only documents with nonzero-weight overlap. Accumulation uses double precision in increasing dimension order;
the existing query pipeline represents the final distance as FLOAT32. Distance
is **negative dot product**, sorted ascending with key-ascending ties. Overflow
outside FLOAT32 is an error even if other shards succeed and partial results
are enabled. This is exact retrieval for that declared ranking
contract; it is not WAND, ANN or a quantized/pruned search algorithm.

Queries use the existing reader thread pool and cancellation token. Index
mutations and queries share the schema's reader/writer phase synchronization;
the sparse index owns its data instead of borrowing Valkey STRING buffers.
The index uses recycled numeric document IDs, contiguous posting arrays
and forward vectors with deletion back-references. Rare posting lists accumulate scores by matched ID. Direct score arrays are
used only when a posting list already covers at least one in sixteen slots.

## When to use SPARSE

A recommendation service can store weighted feature IDs for each listing
and query with a few predicted features, optionally filtering by region.
Only listings that share a feature qualify. A listing with no shared feature
cannot displace a listing with a negative score. This differs from filling
absent dimensions with zeros and running dense KNN over every listing.

For an unfiltered query, let P be the sum of the lengths of its posting
lists and M the number of distinct documents in those lists. The index
visits P postings and considers M documents for a heap of at most K hits.
Four features with 500 postings each require 2,000 posting visits, even on a
shard with a million listings. A common feature can still reach the whole
shard. Lowering K reduces heap and result sizes but does not prune postings.

## Dense + sparse RRF

Add a normal dense VECTOR field to the same schema, then run:

```text
FT.HYBRID items \
  VSIM @embedding $s KNN 2 K 100 YIELD_SCORE_AS sparse_score \
  VSIM @dense $d KNN 2 K 100 YIELD_SCORE_AS dense_score \
  COMBINE RRF 4 CONSTANT 60 WINDOW 100 \
  LOAD 1 @__key LIMIT 0 100 PARAMS 4 s <sparse-blob> d <dense-blob>
```

The parser accepts 2–5 SEARCH/VSIM arms, with at least one VSIM. New arm
combinations support RRF; LINEAR/FUNCTION retain the original SEARCH+VSIM shape.
Each VSIM can have its own existing FILTER clause. The fusion implementation,
result projection and per-arm dispatch are reused. Sparse arm scores exposed
by YIELD_SCORE_AS are dot products. RRF depends on ranks, not score calibration.
WINDOW limits contributions per arm, not necessarily the underlying scan work.

## Compatibility

This implementation targets Valkey 9.1 or later. Sparse fields support HASH
input and KNN queries. The proposed release target is Search 2.0. This branch
uses 1.4.0-dev as a temporary development version above 1.3.x so that testing
SPARSE does not change the default compatibility mode for existing indexes.
The minimum reader for SPARSE is 1.4.0 in this build. Schemas without SPARSE
retain their existing minimum. Search 1.3.x rejects a sparse snapshot
or metadata update as a whole, so unrelated indexes in it are also unavailable
to the older reader.

Upgrade every primary, replica and replacement node before creating or
restoring a sparse schema. Keep a tested pre-activation backup. Earlier
development snapshots stamped 1.3.0 can pass the version check on a reader
without SPARSE support. Restore those on a capable build and save a new
snapshot before distributing them.

To prepare a downgrade, keep the capable build running. Stop sparse schema
creation, save the schema definitions and use `FT.DROPINDEX` for every index
containing a SPARSE field. Dropping an index leaves the source HASHes intact.
Verify the remaining schemas on every node, then create fresh persistence
artifacts and test their restore with the target binary in isolation.
Verify unrelated indexes and replication before admitting downgraded nodes.
If the restore fails, keep the capable build and investigate before proceeding.

Use RDB snapshots or AOF with `aof-use-rdb-preamble yes`. Schema metadata lives
in module RDB auxiliary sections: rewriting a pure AOF with the preamble disabled
preserves HASH data but loses the index schema. Recreate the schema with
`FT.CREATE` to backfill those HASHes if recovering from such a file.

Integration tests cover mixed HASH mutations, index recreation, RDB reload,
AOF rewrite/replay with an RDB preamble, replica full synchronization after a
restart, and writes after promotion. Qualify rolling upgrades and your managed
service's failover procedure separately before production deployment.
