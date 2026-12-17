---
RFC: (PR number)
Status: Draft
---

# Pluggable vector algorithms

## Abstract

Vector algorithms (today `HNSW` and `FLAT`) become entries in one explicit
registry. Each entry is a singleton derived from a `VectorAlgorithm` base
class that owns the algorithm's `FT.CREATE` parameters and builds its index,
empty or from RDB. The rest of the module looks an algorithm up in the
registry instead of switching on it. Adding an algorithm then means writing
its index class, its parameters message, its build fragment and one registry
line, with no edits to the FT.CREATE parser or the index schema. Commands,
replies, configs and the RDB format do not change.

## Motivation

Knowledge of the vector algorithms is spread across the module. To add one, a
contributor edits, at least:

| Place | What it holds |
|---|---|
| `src/indexes/vector_base.h`, `kVectorAlgoByStr` | The FT.CREATE algorithm names |
| `src/commands/ft_create_parser.{h,cc}` | Each algorithm's parameter struct, parser, checks and limit configs, and the `if` that picks one |
| `src/index_schema.cc`, `IndexFactory` | The `switch` that builds each algorithm's index, empty or from RDB |
| `src/indexes/index_base.h`, `IndexerType` | One enumerator per algorithm, tested by name in `IsVectorIndex`, the aggregate, hybrid and filter parsers, the planner, `search.cc` and the ingest metrics |
| `src/indexes/vector_hnsw.cc`, `vector_flat.cc` | The FT.INFO algorithm name, looked up in `kVectorAlgoByStr` |

Any algorithm onboarding must change these places, and more. Besides its own
files, adding a third algorithm changes about twenty shared files. Most of
those changes add a third arm to a two-way choice: a name in
`kVectorAlgoByStr`, a parameter struct in `ft_create_parser`, a `case` in
`IndexFactory`, a new `IndexerType` enumerator that every `kHNSW || kFlat`
test then has to list, an epsilon check in `filter_parser.cc`, a planner
branch, a latency sampler in `search.cc`, and load hooks in `VectorBase` for
an index whose saved content does not hold its vectors.

The cost grows with every algorithm, and each one spreads the contract for a
vector index further across the module. This RFC proposes an architecture
that keeps onboarding a future algorithm to a known, small set of changes:

- vector algorithms are created from a table;
- a base class has virtual parsers, so that FT.CREATE calls the parser of the
  chosen algorithm for its parameters;
- load and save are defined by the base class API, instead of following
  HNSW;
- code that belongs in the vector base class is consolidated there, so the
  contract for a new algorithm is written in one place.

It comes with a reference implementation for `HNSW` and `FLAT`, so reviewers
can judge the design against real code before it is merged.

## Design considerations

- **Explicit registry, not self-registration.** One constructor lists every
  algorithm. Self-registration through static initializers is not used:
  valkey-search is built from static libraries, and a translation unit that
  nothing references is dropped at link time together with its registration,
  so an algorithm could silently disappear. An explicit list also shows every
  algorithm in one place and makes their order fixed.
- **No cost on the data path.** The registry is used only to parse FT.CREATE,
  to build or load an index and to name the algorithm in FT.INFO. Searches,
  writes and saves keep calling `VectorBase` virtual functions as they do
  today.
- **No format change.** `VectorIndex.algorithm` stays a protobuf `oneof`, with
  one message per algorithm. The `oneof` case is the registry's key on load, so
  existing RDBs and index metadata load unchanged.
- **No user-visible change.** FT.CREATE syntax, defaults and error messages,
  FT.INFO output and config names stay the same.
- **Algorithm-owned code lives with the algorithm.** An algorithm's parameter
  struct, parser, checks and limit configs move next to its index class. The
  parameters every vector field shares (`DIM`, `TYPE`, `DISTANCE_METRIC`,
  `INITIAL_CAP`) are parsed and checked once, by shared code.
- **Similar designs.** The RediSearch VectorSimilarity library builds indexes
  through per-algorithm factories (`src/VecSim/index_factories/`) selected by
  an algorithm enum. Faiss builds indexes from a factory string. Both keep the
  algorithm list in one place.

## Specification

### The `VectorAlgorithm` base class

`src/indexes/vector_algorithm.h`:

```cpp
class VectorAlgorithm {
 public:
  virtual ~VectorAlgorithm() = default;

  // The FT.CREATE name, also reported by FT.INFO, e.g. "HNSW".
  virtual absl::string_view Name() const = 0;
  // The VectorIndex.algorithm case this algorithm owns.
  virtual data_model::VectorIndex::AlgorithmCase ProtoCase() const = 0;

  // Parses the attribute's parameter block, the shared parameters included,
  // and returns the checked VectorIndex message.
  virtual absl::StatusOr<std::unique_ptr<data_model::VectorIndex>>
  ParseParameters(vmsdk::ArgsIterator &itr) const = 0;

  // Builds an empty index.
  virtual absl::StatusOr<std::shared_ptr<VectorBase>> Create(
      const data_model::VectorIndex &proto,
      absl::string_view attribute_identifier,
      data_model::AttributeDataType attribute_data_type,
      int db_num) const = 0;

  // Builds an index from its RDB section.
  virtual absl::StatusOr<std::shared_ptr<VectorBase>> LoadFromRDB(
      ValkeyModuleCtx *ctx, const AttributeDataType *attribute_data_type,
      const data_model::VectorIndex &proto,
      absl::string_view attribute_identifier,
      SupplementalContentChunkIter &&iter, int db_num,
      TrackedKeys *key_labels) const = 0;
};
```

Each algorithm has one instance, built on first use and never destroyed. The
instance, the algorithm's parameter struct, parser, checks and limit configs
live in `vector_<algorithm>_algorithm.{h,cc}` next to the index class, for
example `HnswVectorAlgorithm()` in `vector_hnsw_algorithm.cc`. They are kept
out of `vector_hnsw.cc` because that file must include hnswlib last, after the
memory allocation overrides.

The base header also holds what every algorithm shares:

- `FTCreateVectorParameters`, the shared parameters and their checks, and
  `AddSharedVectorParamParsers()`, which adds them to an algorithm's parser;
- `CreateForVectorDataType<AlgoT>()` and `LoadForVectorDataType<AlgoT>()`,
  which pick the storage type from `VectorIndex.vector_data_type` (`FLOAT32`,
  `FLOAT16`, `BFLOAT16`, with the BFLOAT16 CPU check), so an algorithm's
  `Create` and `LoadFromRDB` are one line each.

### The registry

`src/indexes/vector_algorithm_registry.{h,cc}` follows the existing
`LanguageRegistry` (`src/indexes/text/language_registry.h`): a singleton whose
constructor is the only list of algorithms.

```cpp
class VectorAlgorithmRegistry {
 public:
  static const VectorAlgorithmRegistry &Instance();
  // Every registered algorithm.
  absl::Span<const VectorAlgorithm *const> All() const;
  // Case-insensitive lookup by FT.CREATE name.
  absl::StatusOr<const VectorAlgorithm *> Find(absl::string_view name) const;
  // Lookup by VectorIndex.algorithm case.
  absl::StatusOr<const VectorAlgorithm *> Find(
      data_model::VectorIndex::AlgorithmCase proto_case) const;
  ...
};

VectorAlgorithmRegistry::VectorAlgorithmRegistry()
    : algorithms_{
          &HnswVectorAlgorithm(),
          &FlatVectorAlgorithm(),
      } { ... }
```

It differs from `LanguageRegistry` in two ways. Its lookups return a status
rather than `nullptr`, so both fail with the messages users get today:
``Unknown argument `<name>` `` from FT.CREATE, and `Unsupported algorithm.`
when index metadata names no known algorithm. And it has two lookups, by name
for FT.CREATE and by `oneof` case for index creation and RDB load.

### Build

Each algorithm's library is defined in its own CMake fragment,
`src/indexes/vector_<algorithm>.cmake`, which lists the algorithm's sources
and links and appends the library to `VECTOR_ALGORITHM_LIBRARIES`.
`src/indexes/CMakeLists.txt` includes one fragment per algorithm and links the
registry against that list:

```cmake
set(VECTOR_ALGORITHM_LIBRARIES "")
include(${CMAKE_CURRENT_LIST_DIR}/vector_hnsw.cmake)
include(${CMAKE_CURRENT_LIST_DIR}/vector_flat.cmake)
...
target_link_libraries(vector_algorithm_registry
                      PUBLIC ${VECTOR_ALGORITHM_LIBRARIES})
```

Fragments are listed by hand, not globbed, for the same reason the registry is
explicit. An algorithm missing from the fragments fails to link, and one
missing from the registry fails the registry test, so neither list drifts
unnoticed.

### Flows

- **FT.CREATE:** `ParseVector` reads the algorithm name and parameter count,
  looks the name up in the registry, and calls the algorithm's
  `ParseParameters` on the parameter block.
- **Index creation and RDB load:** `IndexFactory` looks up
  `vector_index().algorithm_case()` and calls `Create`, or `LoadFromRDB` when
  the index has saved content.
- **Save:** unchanged. `VectorBase::SaveIndex` calls the index's
  `SaveIndexImpl`, as today.
- **FT.INFO:** each index reports `Name()` of its algorithm.

### The index contract (`VectorBase`)

The instance side of an algorithm is its `VectorBase` subclass. The functions
it implements today stay as they are: `Search`, `SearchRange`,
`AddRecordImpl`, `RemoveRecordImpl`, `ModifyRecordImpl`, `SaveIndexImpl`,
`ToProtoImpl`, `RespondWithInfoImpl`, `GetCapacity` and the vector accessors.

The next step, after this RFC is accepted, moves the remaining
algorithm-by-name checks into that contract. In valkey-search today:

| Today | Proposed |
|---|---|
| `IndexerType::kHNSW` / `kFlat`, listed together in `IsVectorIndex`, `index_schema.cc`, `ft_aggregate_parser.cc`, `ft_hybrid_parser.cc` and `search.cc` to mean "a vector field" | `IsVectorIndex()` at those sites; one `IndexerType::kVector` if open question 1 agrees |
| `filter_parser.cc` accepts `$EPSILON` only for `kHNSW` | A `VectorBase` capability, e.g. `SupportsRangeEpsilon()` |
| `planner.cc` always pre-filters `kFlat`, costs `kHNSW` as a graph, and `search.cc` passes `kHNSW` to the planner | A `VectorBase` capability for the planner's cost choice |
| `search.cc` picks the search latency sampler with a `switch` on `IndexerType` that fails a `CHECK` for anything else | The index, or its algorithm, names its sampler |
| `LoadTrackedKeys` assumes the index content holds every node's vector | Load hooks in the base class, for indexes that rebuild their records from the keyspace |
| The minimum-version stamp in `index_schema.cc` lists algorithms that need a newer module | A per-algorithm minimum version |
| `ft_search_parser.cc`, `ft_hybrid_parser.cc` and `filter_parser.cc` check a query's `EF_RUNTIME` against the HNSW limit `max-vector-ef-runtime`, so they include `vector_hnsw_algorithm.h` | The algorithm checks its own query-time parameters, so a new algorithm's query knobs add no checks to the query parsers. Open: the check needs the field's index, which is resolved after parsing today |

Each row is a separate, behavior-neutral change, so each can be reviewed on
its own. The reference implementation does not include them. With it, no
core header names an algorithm, the FT.CREATE parser and `IndexFactory` reach
algorithms only through the registry, and the last row's three query parsers
are the only core files that include an algorithm header. The `IndexerType`
names in the first row remain until that row lands.

### Configuration

No config is added, renamed or removed. The HNSW limit configs
(`max-vector-m`, `max-vector-ef-construction`, `max-vector-ef-runtime`) move
from `ft_create_parser.cc` to `vector_hnsw_algorithm.cc`, and
`max-vector-dimensions` moves to `vector_algorithm.cc`. Their names, defaults
and ranges do not change, and their `options::` accessors keep the same
signatures.

### RDB

No change. Index metadata still stores `VectorIndex`, and the `algorithm`
`oneof` case selects the algorithm on load. An RDB written with this change
loads in a module without it, and the other way round.

### Commands, cluster mode, replication

No change. Each node parses FT.CREATE and loads metadata through the same
registry, and the metadata sent between nodes is the same `VectorIndex`
message.

### Testing

- The existing unit and integration tests run unchanged. They check FT.CREATE
  parsing and errors, FT.INFO output and save and load for both algorithms.
- A new unit test covers the registry: case-insensitive lookup by name; the
  unknown-name error; lookup by `oneof` case; and that every
  `VectorIndex.algorithm` case has exactly one entry, so adding an algorithm
  to the proto without a registry entry fails a test.

### Adding an algorithm after this change

1. Add its parameters message to the `VectorIndex.algorithm` `oneof`.
2. Write its `VectorBase` subclass and its `VectorAlgorithm` singleton,
   including its parameter parser.
3. Add its CMake fragment, `vector_<algorithm>.cmake`, and one `include()`
   line in `src/indexes/CMakeLists.txt`.
4. Add one line to the `VectorAlgorithmRegistry` constructor.
5. Add its tests and docs.

## Open questions

1. Should `IndexerType` keep one enumerator per algorithm, or move to a
   single `kVector` (see the follow-up table above)? The single enumerator
   removes the most edits, but `IndexerType` is also used by the aggregate
   and filter parsers to name field types.
2. Should the next step land as one PR or as one PR per row?
3. Should the FT.CREATE help text and `ft.create.json` be generated from the
   registry, or stay hand-written?
4. Should an algorithm that is compiled in but cannot run on the current
   CPU or build be in the registry, and report why in FT.INFO, or be left
   out?
5. Should each algorithm move to its own directory, for example
   `src/indexes/vector/hnsw/`, holding its sources and a `CMakeLists.txt`
   added with `add_subdirectory()`? It puts everything for an algorithm in
   one place. The costs: the `#include` paths of the moved headers change (14
   files in `src/` and `testing/` include `vector_hnsw.h` or `vector_flat.h`),
   branches in flight rebase across the moves, and because
   `add_subdirectory()` scopes variables, the library list has to travel
   through a global property or `PARENT_SCOPE`. This RFC keeps the files in
   place and uses `include()` fragments instead.
