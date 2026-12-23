---
title: "Valkey Search - SVS_VAMANA Vector Index"
description: Valkey Search Module SVS_VAMANA Vector Index Compression, Tuning and Behavior
---

# SVS_VAMANA vector index

`SVS_VAMANA` is a graph index from Intel's [Scalable Vector Search](https://github.com/intel/ScalableVectorSearch) (SVS) library, built on the Vamana graph. Like `HNSW` it gives approximate answers; it can also store the vectors compressed. It is available on x86_64 and aarch64 Linux builds; on other platforms `FT.CREATE` with `SVS_VAMANA` returns an error.

Its parameters and their ranges are listed under [`FT.CREATE`](../commands/ft.create.md). This page describes what the choices imply.

## Compression

`COMPRESSION` controls how SVS stores the vectors. The default is `NONE`, which stores them in the declared `TYPE`. `FP16` stores `FLOAT32` vectors as 16-bit floats, halving their memory; scores then differ slightly from the exact ones, on the order of 1e-3 for normalized vectors. `SQ8` stores each element as an 8-bit integer, using one scale and offset for the whole index, set from the smallest and largest element of the vectors the index is built from (see `TRAINING_THRESHOLD`). Each element is then off by at most half a step, where a step is that range divided by 255, so SQ8's own scores differ slightly from the exact ones. Once an index has converted to `SQ8`, a KNN search therefore asks SVS for `search.svs-sq8-rerank-candidates` candidates (default 20), or `K` if larger, and re-ranks them with exact distances from the stored vectors. The scores and order it returns are exact, and a given recall needs a much smaller search window. The search window is raised to at least the number of candidates, so an `EF_RUNTIME` below it has no effect. 0 turns the re-rank off. Range queries aren't re-ranked: their radius applies to SVS's own scores.

Element storage for each `TYPE` and `COMPRESSION`:

| `TYPE`    | `COMPRESSION NONE` | `COMPRESSION FP16` | `COMPRESSION SQ8` |
| :-------- | :----------------- | :----------------- | :---------------- |
| `FLOAT32` | 4 bytes            | 2 bytes            | 1 byte            |
| `FLOAT16` | 2 bytes            | 2 bytes            | 1 byte            |

## SQ8 training and conversion

`TRAINING_THRESHOLD` applies only to `COMPRESSION SQ8`, and is rejected with the other compressions. It is the number of vectors the index holds uncompressed before it converts to `SQ8`, so `SQ8` can set its range from all of them. The conversion keeps the graph and pauses writes and searches on the index while it runs: about 0.4 seconds for 1000000 vectors of 128 dimensions on one thread. It compresses the vectors on up to `search.svs-maintenance-threads` threads, one per 8192 vectors, so on a larger host the pause is shorter. Elements of vectors added after the conversion that fall outside the range are clamped to it, so the first vectors should be representative of the data.

## Tuning

- **`GRAPH_MAX_DEGREE`:** the maximum number of outgoing edges for each node. Higher values improve recall at the cost of memory and indexing time. Each node reserves 4 bytes per possible edge whether or not it is used, so the degree costs memory for every vector. Recall usually stops improving well below the maximum of 1024.
- **`CONSTRUCTION_WINDOW_SIZE`:** the number of candidates examined when inserting a vector. Higher values improve recall at the cost of indexing time, not memory. It must be at least `GRAPH_MAX_DEGREE`.
- **`SEARCH_WINDOW_SIZE`:** the number of candidates examined during a query. Higher values improve recall at the cost of query time. A query can override it with `EF_RUNTIME`, within the same range, and examines at least `K` candidates, so a larger `K` widens the window.
- **`ALPHA`:** the pruning parameter that decides which edges are kept when the graph is built. Moving it away from 1.0 keeps more long-range edges, which can improve recall at the cost of indexing time. With `L2`, values above 2.0 behave like 2.0, which is the maximum.
- **`INITIAL_CAP`:** the expected number of vectors; the default is 10240. It sizes the blocks SVS allocates its data and graph in: the next power of two at or above `INITIAL_CAP` × `DIM` × the stored element size, from 64 KiB up to 16 MiB, so a small index doesn't reserve a large block. The index grows past this size as needed.

## Behavior

- **Version:** `SVS_VAMANA` requires 1.3.0 or later. A module older than that refuses to load an RDB file with an `SVS_VAMANA` index.
- **Memory:** SVS allocations count toward `used_memory`, `maxmemory` and INFO SEARCH `used_memory_bytes`. On Valkey 9.2 or later they are reported as `used_memory_module_external` in `INFO debug`, and allocations of 2 MiB or more use transparent huge pages under `search.vector-chunk-huge-pages`, as the other vector indexes do. On earlier Valkey versions they are still counted, but huge pages aren't used.
- **Building:** the index is built when the first vector is added, so an empty `SVS_VAMANA` field allocates no SVS memory. With `COMPRESSION SQ8` it starts uncompressed and converts to `SQ8` once it holds `TRAINING_THRESHOLD` vectors. An index saved before its conversion loads uncompressed, and converts once the keys have loaded if it holds `TRAINING_THRESHOLD` vectors by then, or on a later add.
- **Filtered queries:** SVS applies a filter to batches of candidates after each graph traversal, rather than at every node it visits. A query with a filter can therefore return fewer than `K` results when few vectors match. For very selective filters the query planner evaluates the filter first and computes exact distances instead (see `HYBRID_POLICY` in [Search - query language](../topics/search-query.md)).
- **Vectors:** a vector with a NaN or infinite component isn't indexed (one that replaces an indexed vector removes the key from the index), and a query vector with one is rejected when the query searches the graph. A query the planner answers exactly from a filter (filter-first, as `INKEYS` is by default) doesn't check it. With `COSINE`, a zero vector is indexed and scores 1.0 against any query; with `SQ8` and the re-rank off, it is stored quantized, so a graph search scores it close to 1.0 rather than exactly.
- **Timeouts:** a running SVS search can't be interrupted, so a slow query keeps a search thread busy past `TIMEOUT` until SVS returns. The timeout itself is reported as for other indexes.
- **Persistence:** the index is saved in the RDB file. If the file was written by a different version of the SVS library, or by a build that couldn't create the index's storage, the index is rebuilt from the keyspace when it loads, with a `warning` log line. The load fails if the saved index's dimension count, `GRAPH_MAX_DEGREE`, `CONSTRUCTION_WINDOW_SIZE`, `ALPHA`, `COMPRESSION` or `TYPE` differs from its definition; only the dimension count is checked for an index without storage. An index whose compression this build doesn't know still loads: it tracks its keys and runs searches the query planner answers exactly from a filter, fails the others with the reason, which `FT.INFO` also reports as `unavailable`, and is counted in `svs_unavailable_indexes`. Its saves keep its definition but not its vectors, so a build that can create it rebuilds it from the keyspace.
