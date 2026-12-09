The `FT.CREATE` command creates an empty index and may initiate the backfill process. Each index consists of a number of
field definitions. Each field definition specifies a field name, a field type and a path within each indexed key to
locate a value of the declared type. Some field type definitions have additional sub-type specifiers.

For indexes on `HASH` keys, the default path is the same as the hash member name. The optional `AS` clause can be used to rename
the field if desired.

For indexes on `JSON` keys, the path is a `JSON` path to the data of the declared type. The `AS` clause is required in order to provide a field name without the special characters of a `JSON` path.

The same source field may be indexed more than once, for example as both `TEXT` and `TAG`, as long as each entry has a distinct `AS` alias. Aliases must be unique within an index. An alias, or the field identifier when `AS` is omitted, may not contain any of the characters `,.<>{}[]"':;!@#$%^&*()-+=~/\|?` (`_` is allowed).

```
FT.CREATE <index-name>
    [ON HASH | ON JSON]
    [PREFIX <count> <prefix> [<prefix>...]]
    [FILTER <expression>]
    [SCORE <default_score>]
    [SCORE_FIELD <field_name>]
    [LANGUAGE <language>]
    [SKIPINITIALSCAN]
    [QUERY_TIMEOUT <timeout>]
    [MINSTEMSIZE <min_stem_size>]
    [NOSTEM]
    [WITHOFFSETS | NOOFFSETS]
    [NOHL]
    [NOSTOPWORDS | STOPWORDS <count> <word> word ...]
    [PUNCTUATION <punctuation>]
    SCHEMA
        (
            <field-identifier> [AS <field-alias>]
                  NUMERIC
                | TAG [SEPARATOR <sep>] [CASESENSITIVE]
                | TEXT [NOSTEM] [WITHSUFFIXTRIE | NOSUFFIXTRIE] [WEIGHT <weight>]
                | VECTOR [HNSW | FLAT | SVS_VAMANA] <attr_count> [<attribute_name> <attribute_value>]+
            [SORTABLE [UNF]]
        )+
```

`ON`, if given, must immediately follow the index name. The other options before `SCHEMA` may appear in any order. `PREFIX` may be given only once.

- `<index-name>` (required): This is the name you give to your index. If an index with the same name exists already, an error is returned.

- `ON HASH | ON JSON` (optional): Only keys that match the specified type are included into this index. If omitted, HASH is assumed.

- `PREFIX <prefix-count> <prefix>` (optional): If this clause is specified, then only keys that begin with the same bytes as one or more of the specified prefixes will be included into this index. If this clause is omitted, all keys of the correct type will be included. A zero-length prefix would also match all keys of the correct type.

- `FILTER <expression>` (optional): A boolean expression evaluated for each candidate key during ingestion; only keys for which it evaluates to true are included in the index. An empty expression is rejected. A comparison that involves a missing field is **false**. So a key with no `status` field matches neither `@status == 'active'` nor `@status != 'active'`. Use `!(@status == 'active')` to include such keys. The number of keys excluded by the filter is reported by `FT.INFO` as `filter_rejected_keys`.

  FILTER expressions always use 1.3.0 expression semantics, regardless of `search.emulate-release`. An index with a `FILTER` records a minimum module version of 1.3.0, so a module older than 1.3.0 refuses to load it.

  ```
  FT.CREATE fr ON HASH PREFIX 1 product: FILTER "@lang == 'french'" LANGUAGE FRENCH SCHEMA title TEXT
  ```

  See [Search - expressions](../topics/search-expressions.md) for details on the expression syntax.

  For a `HASH` index, a field's value reaches the expression as its stored bytes, whatever type the `SCHEMA` declares — a `NUMERIC` field is not a number to a `FILTER`. For a `JSON` index, a `NUMERIC` field is a number, so `@price > @cost` compares numerically; the rest of this paragraph describes `HASH` indexes. A comparison is numeric only when one side really is a number, meaning a bare numeric literal such as `5` or a number-returning function such as `strlen()`. So `@price > 100` compares numerically, while `@price > '100'` and `@price > @cost` compare the values as strings, byte by byte. If one side is a number and the other is a string that is not a number, `==` is false and `!=` is true. `<`, `<=`, `>` and `>=` are an evaluation error, which rejects the key even when the comparison is negated: `!(@price > 100)` does not admit a key whose `price` is not a number.

  Field references use the `@<name>` syntax. For a `HASH` index the expression may reference a field that is **not** declared in the `SCHEMA`; its value is read directly off the key at ingestion time (an absent field makes the comparison false). Because an undeclared field name is read verbatim from the key, a **misspelled** field name does not produce an error — watch `filter_rejected_keys` in `FT.INFO` to detect this. For a `JSON` index every field referenced by the expression must be declared in the `SCHEMA`; referencing an undeclared field is rejected when the index is created.

- `LANGUAGE <language>` (optional): For `TEXT` fields, the language used to control lexical parsing and stemming. It selects the stemmer and the default punctuation and stop words. Supported values: `ENGLISH` (default), `ARABIC`, `DUTCH`, `FRENCH`, `GERMAN`, `INDONESIAN`, `ITALIAN`, `PORTUGUESE`, `RUSSIAN`, `SPANISH`, `SWEDISH`, `TURKISH`. Languages other than English require 1.3.0 or later: an index with a non-English `LANGUAGE` cannot be loaded by, or replicated to, modules before 1.3.0. `LANGUAGE_FIELD` is not supported and is rejected.

- `MINSTEMSIZE <min_stem_size>` (optional): For text fields with stemming enabled. This controls the minimum length of a word, in characters (Unicode code points), required for it to be subjected to stemming. The value must be positive; the default value is 4. On English indexes with `search.emulate-release` below 1.3.0, the length is counted in bytes (see COMPATIBILITY.md).

- `NOSTEM` (optional): Before `SCHEMA`, disables stemming for every `TEXT` field of the index.

- `WITHOFFSETS | NOOFFSETS` (optional): Enables/Disables the retention of per-word offsets within a text field. Offsets are required to perform exact phrase matching and slop-based proximity matching. Thus if offsets are disabled, those query operations will be rejected with an error. The default is `WITHOFFSETS`.

- `NOHL` (optional): This parameter is accepted for compatibility, but has no effect.

- `NOSTOPWORDS | STOPWORDS <count> <word1> <word2>...` (optional): Stop words are words which are not put into the indexes. The default value of `STOPWORDS` is language dependent. For `LANGUAGE ENGLISH` the default is: [a, an, and, are, as, at, be, but, by, for, if, in, into, is, it, no, not, of, on, or, such, that, the, their, then, there, these, they, this, to, was, will, with]. Run `FT.INFO` to see the effective `stop_words` and `punctuation` of an index.

- `PUNCTUATION <punctuation>` (optional): A string of characters that define the separation points between words, in addition to whitespace characters (spaces, tabs, newlines, carriage returns, and control characters) which always break words. Each character, including a multi-byte one such as `—`, is matched as a whole Unicode code point; before 1.3 each byte of a multi-byte character was matched separately, which also split unrelated characters sharing those bytes. The default value depends on `LANGUAGE`; for English it is `,.<>{}[]"':;!@#$%^&*()-+=~/\|?`.

- `SKIPINITIALSCAN` (optional): If specified, this option skips the normal backfill operation for an index. If this option is specified, pre-existing keys which match the `PREFIX` clause will not be loaded into the index during a backfill operation. This clause has no effect on processing of key mutations _after_ an index is created, i.e., keys which are mutated after an index is created and satisfy the data type and `PREFIX` clause will be inserted into that index.

- `QUERY_TIMEOUT <timeout>` (optional): The default timeout, in milliseconds, for `FT.SEARCH`, `FT.AGGREGATE` and `FT.HYBRID` on this index. It must be between 1 and 60000. A query's own `TIMEOUT` argument takes precedence. If this option is omitted, `search.default-timeout-ms` is used.

- `SCORE <default_score>` (optional): Sets the default document score used for text search ranking. The value must be between 0.0 and 1.0 inclusive (default 1.0). When `SCORE_FIELD` is configured, this value is used as the fallback if a document's score field is missing or cannot be parsed.

- `SCORE_FIELD <field_name>` (optional): Specifies the field whose numeric value is used as the per-document score: a hash field name for a `HASH` index, or a JSON path for a `JSON` index. The field need not be declared in `SCHEMA`. When configured, the value of this field is read during ingestion and stored as the document's relevance score for text search ranking. If the field is missing or cannot be parsed as a valid number, the index-level `SCORE` default is used. The raw value is stored without clamping. See [Search - scoring](../topics/search-scoring.md) for how it is used at query time.

## Field types

`TAG`: A tag field is a string that contains one or more tag values.

- `SEPARATOR <sep>` (optional): A single byte (one ASCII character) used to delimit individual tags. A multi-byte character is rejected. If omitted the default value is `,`.
- `CASESENSITIVE` (optional): If present, tag comparisons will be case sensitive. The default is that tag comparisons are NOT case sensitive.

See [Tag Field Format](../topics/search-data-formats.md#tag-fields) for more details and examples.

`TEXT`: A text field is a string that contains words

- `NOSTEM` (optional): If specified, stemming of words on ingestion is disabled.
- `WITHSUFFIXTRIE | NOSUFFIXTRIE` (optional): Enables/Disables the use of a suffix trie to implement suffix-based wildcard queries. If `NOSUFFIXTRIE` is specified, query strings which specify suffix-based wildcard matching will be rejected with an error. The default is `NOSUFFIXTRIE`; specify `WITHSUFFIXTRIE` to enable suffix (`*word`) queries.
- `WEIGHT <weight>` (optional): The current implementation only allows the value to be 1.0. This parameter is accepted to make valkey-search more interoperable with RediSearch. (default: 1.0)

See [Text Field Format](../topics/search-data-formats.md#text-fields) for more details and examples.

`NUMERIC`: A numeric field contains a number.

See [Numeric Field Format](../topics/search-data-formats.md#numeric-fields) for details and examples.

`VECTOR`: A vector field contains a vector. Three vector indexing algorithms are currently supported: HNSW (Hierarchical Navigable Small World), FLAT (brute force) and SVS_VAMANA (a Vamana graph index from Intel's Scalable Vector Search library). Each algorithm has a set of additional attributes, some required and other optional.

- `FLAT:` This algorithm provides exact answers, but has runtime proportional to the number of indexed vectors and thus may not be appropriate for large data sets.
  - `DIM <number>` (required): Specifies the number of dimensions in a vector, from 1 to `search.max-vector-dimensions` (default 32768).
  - `TYPE [FLOAT32 | FLOAT16 | BFLOAT16]` (required): Element data type. `FLOAT16` and `BFLOAT16` halve the memory used per vector at some cost in precision; see [Supported Data Types](../topics/search-data-formats.md#supported-data-types).
  - `DISTANCE_METRIC [L2 | IP | COSINE]` (required): Specifies the distance algorithm
  - `INITIAL_CAP <size>` (optional): Initial index size. The default is 10240; the range is 1 to 10000000.
  - `BLOCK_SIZE <size>` (optional): Number of vectors by which the index capacity grows when it is full. The default is 1024; the range is 1 to 10000000.
- `HNSW:` The HNSW algorithm provides approximate answers, but operates substantially faster than `FLAT`.
  - `DIM <number>` (required): Specifies the number of dimensions in a vector, from 1 to `search.max-vector-dimensions` (default 32768).
  - `TYPE [FLOAT32 | FLOAT16 | BFLOAT16]` (required): Element data type. `FLOAT16` and `BFLOAT16` halve the memory used per vector at some cost in precision; see [Supported Data Types](../topics/search-data-formats.md#supported-data-types).
  - `INITIAL_CAP <size>` (optional): Initial index size. The default is 10240; the range is 1 to 10000000.
  - `M <number>` (optional): Number of maximum allowed outgoing edges for each node in the graph in each layer. on layer zero the maximal number of outgoing edges will be 2\*M. Default is 16, the minimum is 2. The maximum is set by `search.max-vector-m`.
  - `EF_CONSTRUCTION <number>` (optional): controls the number of vectors examined during index construction. Higher values for this parameter will improve recall ratio at the expense of longer index creation times. The default value is 200. The maximum is set by `search.max-vector-ef-construction`.
  - `EF_RUNTIME <number>` (optional): Controls HNSW search effort. Higher values can improve recall at the expense of longer query times. The default is 10. The maximum is set by `search.max-vector-ef-runtime`. A query can override the field value.
  - `DISTANCE_METRIC [L2 | IP | COSINE]` (required): Specifies the distance algorithm.
- `SVS_VAMANA:` A graph index from Intel's [Scalable Vector Search](https://github.com/intel/ScalableVectorSearch) (SVS) library. Like `HNSW` it provides approximate answers, and it can also store the vectors compressed. It requires an x86_64 or aarch64 Linux build; on other platforms `FT.CREATE` with `SVS_VAMANA` returns an error.
  - `DIM <number>` (required): Specifies the number of dimensions in a vector.
  - `TYPE [FLOAT32 | FLOAT16]` (required): Element data type. `BFLOAT16` is not supported.
  - `DISTANCE_METRIC [L2 | IP | COSINE]` (required): Specifies the distance algorithm.
  - `INITIAL_CAP <size>` (optional): Expected number of vectors; the default is 10240. It sizes the blocks SVS allocates its data and graph in: the next power of two at or above `INITIAL_CAP` × `DIM` × the stored element size, from 64 KiB up to 16 MiB, so a small index doesn't reserve a large block. The index grows past this size as needed.
  - `GRAPH_MAX_DEGREE <number>` (optional): Maximum number of outgoing edges for each node in the graph. Higher values improve recall at the cost of memory and indexing time. The default is 64 and the minimum is 2.
  - `CONSTRUCTION_WINDOW_SIZE <number>` (optional): Number of candidates examined when inserting a vector. Higher values improve recall at the cost of indexing time. The default is 128. It must be at least `GRAPH_MAX_DEGREE`.
  - `SEARCH_WINDOW_SIZE <number>` (optional): Number of candidates examined during a query. The default is 10. A query can override it with `EF_RUNTIME`. A query examines at least `K` candidates, so a larger `K` widens the window. Higher values increase query times, but improve query recall.
  - `ALPHA <number>` (optional): Pruning parameter that decides which edges are kept when the graph is built. It must be at least 1.0 for `L2` and in (0, 1.0] for `IP` and `COSINE`; the defaults are 1.2 and 0.95. Moving it away from 1.0 keeps more long-range edges, which can improve recall at the cost of memory.
  - `COMPRESSION [NONE | FP16 | SQ8]` (optional): How SVS stores the vectors. The default is `NONE`, which stores them in the declared `TYPE`. `FP16` stores `FLOAT32` vectors as 16-bit floats, halving their memory; scores then differ slightly from the exact ones, on the order of 1e-3 for normalized vectors. `SQ8` stores each element as an 8-bit integer, using one scale and offset for the whole index, set from the smallest and largest element of the vectors the index is built from (see `TRAINING_THRESHOLD`). Each element is then off by at most half a step, where a step is that range divided by 255, so scores differ slightly from the exact ones.
  - `TRAINING_THRESHOLD <number>` (optional): Only for `COMPRESSION SQ8`; rejected with the other compressions. The number of vectors the index holds uncompressed before it converts to `SQ8`, so `SQ8` can set its range from all of them. The minimum is 64, the default 1024 and the maximum 1000000. The conversion keeps the graph and pauses writes and searches on the index while it runs: about 0.4 seconds for 1000000 vectors of 128 dimensions on one thread. It compresses the vectors on up to `search.svs-maintenance-threads` threads, one per 8192 vectors, so on a larger host the pause is shorter. Elements of vectors added after the conversion that fall outside the range are clamped to it, so the first vectors should be representative of the data.

  The upper bounds of `GRAPH_MAX_DEGREE`, `CONSTRUCTION_WINDOW_SIZE` and `SEARCH_WINDOW_SIZE` are set by the configs `search.max-vector-m`, `search.max-vector-ef-construction` and `search.max-vector-ef-runtime`, which also bound `HNSW`'s `M`, `EF_CONSTRUCTION` and `EF_RUNTIME`.

  Element storage for each `TYPE` and `COMPRESSION`:

  | `TYPE`    | `COMPRESSION NONE` | `COMPRESSION FP16` | `COMPRESSION SQ8` |
  | :-------- | :----------------- | :----------------- | :---------------- |
  | `FLOAT32` | 4 bytes            | 2 bytes            | 1 byte            |
  | `FLOAT16` | 2 bytes            | 2 bytes            | 1 byte            |

See [SVS_VAMANA notes](#svs_vamana-notes) for behavior specific to this algorithm.

See [Vector Field Format](../topics/search-data-formats.md#vector-fields) for more details and examples.

The KNN search algorithm finds the vectors nearest to the query vector, which are the vectors with the smallest distance.
For the distance formula of each metric, see [Vector Distance](../topics/search-scoring.md#vector-distance).

### SVS_VAMANA notes

- **Version:** `SVS_VAMANA` requires 1.3.0 or later. A module older than that refuses to load an RDB file with an `SVS_VAMANA` index.
- **Memory:** SVS allocations count toward `used_memory`, `maxmemory` and INFO SEARCH `used_memory_bytes`. On Valkey 9.2 or later they are reported as `used_memory_module_external` in `INFO debug`, and allocations of 2 MiB or more try huge pages first. On earlier Valkey versions they are still counted, but huge pages aren't used.
- **Building:** the index is built when the first vector is added, so an empty `SVS_VAMANA` field allocates no SVS memory. With `COMPRESSION SQ8` it starts uncompressed and converts to `SQ8` once it holds `TRAINING_THRESHOLD` vectors. An index saved before its conversion loads uncompressed, and converts once the keys have loaded if it holds `TRAINING_THRESHOLD` vectors by then, or on a later add.
- **Filtered queries:** SVS applies a filter to batches of candidates after each graph traversal, rather than at every node it visits. A query with a filter can therefore return fewer than `K` results when few vectors match. For very selective filters the query planner evaluates the filter first and computes exact distances instead (see `HYBRID_POLICY` in [Search - query language](../topics/search-query.md)).
- **Vectors:** a vector with a NaN or infinite component isn't indexed (one that replaces an indexed vector removes the key from the index), and a query vector with one is rejected when the query searches the graph. A query the planner answers exactly from a filter (filter-first, as `INKEYS` is by default) doesn't check it. With `COSINE`, a zero vector is indexed and scores 1.0 against any query; with `SQ8` it is stored quantized, so a graph search scores it close to 1.0 rather than exactly.
- **Timeouts:** a running SVS search can't be interrupted, so a slow query keeps a search thread busy past `TIMEOUT` until SVS returns. The timeout itself is reported as for other indexes.
- **Persistence:** the index is saved in the RDB file. If the file was written by a different version of the SVS library, or by a build that couldn't create the index's storage, the index is rebuilt from the keyspace when it loads, with a `warning` log line. The load fails if the saved index's dimension count, `GRAPH_MAX_DEGREE`, `CONSTRUCTION_WINDOW_SIZE`, `ALPHA`, `COMPRESSION` or `TYPE` differs from its definition; only the dimension count is checked for an index without storage. An index whose compression this build doesn't know still loads: it tracks its keys and runs searches the query planner answers exactly from a filter, fails the others with the reason, which `FT.INFO` also reports as `unavailable`, and is counted in `svs_unavailable_indexes`. Its saves keep its definition but not its vectors, so a build that can create it rebuilds it from the keyspace.
- **Logging:** SVS's own messages go to the Valkey log as `SVS[<field>] <message>`, where `<field>` is the hash field or JSON path, not the `AS` alias: SVS trace and debug messages at `debug`, info at `verbose`, and warnings and errors at `warning`, so at the default `notice` level only SVS warnings appear. Each load from RDB also logs `SVS index loaded: attribute=<field>, num_elements=<n>, compression=<kind>, load_ms=<t>` at `notice`. Each background consolidation logs `SVS index consolidated: attribute=<field>, deleted=<n>, consolidate_ms=<t>, compact_ms=<t>` at `verbose`.

### Field options

`SORTABLE` (optional): This parameter is not required. Any field may be used with `SORTBY` whether or not it is declared `SORTABLE`. It is recorded on the attribute and reported by [`FT.INFO`](ft.info.md), but does not otherwise affect indexing or query behavior. `SORTABLE` on a `VECTOR` field is accepted but has no effect and is not reported.

- `UNF` (optional): Only valid immediately after `SORTABLE`. In RediSearch this keeps the sort value of a `SORTABLE` field in its original form instead of converting it to lowercase. `SORTBY` never converts the sort value to lowercase, so this has no effect beyond being reported by [`FT.INFO`](ft.info.md). It is accepted on any field type, but reported by `FT.INFO` only for `TAG` and `TEXT`.

## Reply

`OK`.

If an error occurs during the index creation, an error is returned.

## Examples

### HNSW example:

```
FT.CREATE my_index_name SCHEMA my_hash_field_key VECTOR HNSW 10 TYPE FLOAT32 DIM 20 DISTANCE_METRIC COSINE M 4 EF_CONSTRUCTION 100
```

Result:

```
OK
```

### SVS_VAMANA example:

```
FT.CREATE my_index_name SCHEMA my_hash_field_key VECTOR SVS_VAMANA 10 TYPE FLOAT32 DIM 20 DISTANCE_METRIC COSINE GRAPH_MAX_DEGREE 32 COMPRESSION FP16
```

Result:

```
OK
```

### FLAT example:

```
FT.CREATE my_index_name SCHEMA my_hash_field_key VECTOR FLAT 8 TYPE FLOAT32 DIM 20 DISTANCE_METRIC COSINE INITIAL_CAP 15000
```

Result:

```
OK
```

### Same field indexed as TEXT and TAG:

```
FT.CREATE my_index_name SCHEMA sku AS sku_text TEXT sku AS sku_tag TAG
```

Result:

```
OK
```

### HNSW example with a numeric field:

```
FT.CREATE my_index_name SCHEMA my_vector_field_key VECTOR HNSW 10 TYPE FLOAT32 DIM 20 DISTANCE_METRIC COSINE M 4 EF_CONSTRUCTION 100 my_numeric_field_key NUMERIC
```

Result:

```
OK
```

### HNSW example with multiple tag and numeric fields

```
FT.CREATE my_index_name SCHEMA my_vector_field_key VECTOR HNSW          \
    10 TYPE FLOAT32 DIM 20 DISTANCE_METRIC COSINE M 4 EF_CONSTRUCTION   \
    100 my_tag_field_key_1 TAG SEPARATOR '@' CASESENSITIVE              \
    my_numeric_field_key_1 NUMERIC my_numeric_field_key_2 NUMERIC my_tag_field_key_2 TAG
```

Result:

```
OK
```
