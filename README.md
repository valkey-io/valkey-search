# valkey-search

**Valkey-Search** (BSD-3-Clause), provided as a Valkey module, is a high-performance Search engine
optimized for AI-driven / Search / Analytics / Recommendation System related workloads. It delivers single-digit millisecond
latency and high QPS, capable of handling billions of vectors with over 99% recall as part of vector searches. It also provides
support for hybrid / pure non vector workloads including Numeric, Tag, and Full-text searches.

Valkey-Search allows users to create indexes and perform searches, incorporating complex filters.
Users can index data using either **[Valkey Hash](https://valkey.io/topics/hashes/)** or **[Valkey-JSON](https://valkey.io/topics/valkey-json/)** data types.
The vector queries support Approximate Nearest Neighbor (ANN) search with HNSW and SVS_VAMANA and exact matching using K-Nearest Neighbors (KNN).

valkey-search requires Valkey 9.1.0 or later.

## Supported Commands

```plaintext
FT.CREATE
FT.DROPINDEX
FT.INFO
FT._LIST
FT.SEARCH
FT.AGGREGATE
FT.HYBRID
FT.CURSOR
```

For a detailed description of the supported commands and configuration options, see the [Command Reference](https://valkey.io/commands/#search).

For comprehensive examples, refer to the [Quick Start Guide](https://github.com/valkey-io/valkey-search/blob/main/QUICK_START.md).

## Scaling

valkey-search supports both **Standalone** and **Cluster** modes. Query processing and ingestion scale linearly with CPU cores in both modes. For large storage requirements, users can leverage Cluster mode for horizontal scaling of the keyspace.

If replica lag is acceptable, users can achieve horizontal query scaling by directing clients to read from replicas.

## Performance

valkey-search achieves high performance by storing vectors in-memory and applying optimizations throughout the stack to efficiently utilize the host resources, such as:

- **Parallelism:**  Threading model that enables lock-free execution in the read path.
- **CPU Cache Efficiency:** Designed to promote efficient use of CPU cache.
- **SIMD Optimizations:** Leveraging SIMD (Single Instruction, Multiple Data) for enhanced vector processing.

## Hybrid Queries

valkey-search supports hybrid queries, combining Vector Similarity Search with filtering on indexed fields, such as **Numeric**, **Tag**, and **Text indexes**.

This section describes filtered vector search with `FT.SEARCH`. To fuse the results of a text search and a vector search into one ranked list, see [`FT.HYBRID`](docs/commands/ft.hybrid.md).

There are two primary approaches to hybrid queries:

- **Pre-filtering:** Begin by filtering the dataset and then perform an exact similarity search. This works well when the filtered result set is small but can be costly with larger datasets.
- **Post-filtering:** Perform the similarity search first, then filter the results. This is suitable when the filter-qualified result set is large but may lead to empty or lower than expected amount of results.

valkey-search uses a **hybrid approach** with a query planner that selects the most efficient query execution path between:

- **Pre-filtering**
- **Inline-filtering:** Filters results during the similarity search process.

## Skip Index on RDB Load

valkey-search includes an operational feature to mitigate issues in indexes. If set to true, index schema is loaded from rdb, but indexes are not loaded, they are created empty and will be re-filled by the backfill process.

### Configuration

Set the config when the search module is loaded. It takes effect the next time an RDB is loaded.
```sh
valkey-server --loadmodule /path/to/libsearch.so --skip-rdb-load yes
```

### Benefits

- **Index consistency**: Recover from corrupted or inconsistent vector indexes
- **Deleted Memory reclaim**: If index has many deleted vectors rebuilding the index during startup will free this memory

When enabled, vector indexes are rebuilt via the backfill process while non-vector indexes (TAG, NUMERIC) continue to work immediately. 

## Build Instructions

### Install basic tools

#### Ubuntu / Debian

```sh
sudo apt update
sudo apt install -y clangd          \
                    build-essential \
                    g++             \
                    cmake           \
                    libgtest-dev    \
                    ninja-build     \
                    libssl-dev      \
                    clang-tidy      \
                    clang-format    \
                    libsystemd-dev
```


**IMPORTANT**: building valkey-search requires GCC version 13 or higher, or Clang version 16 or higher. For Debian/Ubuntu, in case a lower version of GCC is installed, you may upgrade to gcc/g++ 13 with:

```sh
sudo apt update
sudo apt install -y gcc-13 g++-13
sudo update-alternatives --install /usr/bin/g++ g++ /usr/bin/g++-13 1000
sudo update-alternatives --install /usr/bin/gcc gcc /usr/bin/gcc-13 1000
```

#### Red Hat / CentOS / Amazon Linux

```sh
sudo yum update
sudo yum install -y gcc             \
                    gcc-c++         \
                    cmake           \
                    gtest           \
                    gtest-devel     \
                    ninja-build     \
                    openssl-devel   \
                    clang-tidy      \
                    clang-format    \
                    systemd-devel
```

### Build the module

valkey-search uses **CMake** for its build system. To simplify, a build script is provided. To build the module, run:

```sh
./build.sh
```

On x86_64 and aarch64 Linux the build includes the `SVS_VAMANA` vector algorithm, compiled from the `third_party/svs` git submodule. `build.sh` initializes the submodule in a git checkout. GitHub's source archives don't include submodules, so build from a clone (or run `git submodule update --init third_party/svs` in one). The first configure also downloads SVS's dependencies (eve, fmt, spdlog, toml++, robin-map), so it needs network access.

To view the available arguments, use:

```sh
./build.sh --help
```

Run unit tests with:

```sh
./build.sh --run-tests
```

#### Integration Tests

Install required dependencies (Ubuntu / Debian):

```sh
sudo apt update
sudo apt install -y lsb-release      \
                     curl            \
                     coreutils       \
                     libsystemd-dev  \
                     python3-pip     \
                     python3.12-venv \
                     locales-all     \
                     locales         \
                     build-essential \
                     autoconf        \
                     automake        \
                     pkg-config      \
                     libevent-dev    \
                     zlib1g-dev      \
                     libssl-dev
```

Build `memtier_benchmark` from the source release pinned in
[.devcontainer/Dockerfile](.devcontainer/Dockerfile) (`MEMTIER_COMMIT` and
`MEMTIER_SHA256`):

```sh
MEMTIER_COMMIT=ffcaed71e557d033b7c798577198025cbffd3ae5
MEMTIER_SHA256=7df5a76c9dffe66041f42cf9e414fea0b77245fc2a504183f5be982a875346a8
MEMTIER_DIR=$(mktemp -d) &&
  curl -fsSL "https://github.com/RedisLabs/memtier_benchmark/archive/${MEMTIER_COMMIT}.tar.gz" -o "${MEMTIER_DIR}/memtier.tar.gz" &&
  echo "${MEMTIER_SHA256}  ${MEMTIER_DIR}/memtier.tar.gz" | sha256sum -c - &&
  mkdir "${MEMTIER_DIR}/src" &&
  tar -xzf "${MEMTIER_DIR}/memtier.tar.gz" -C "${MEMTIER_DIR}/src" --strip-components=1 &&
  (cd "${MEMTIER_DIR}/src" && autoreconf -ivf && ./configure && make -j"$(nproc)" && sudo make install)
```

If you previously added the Redis APT repository for `memtier-benchmark`,
remove it:

```sh
sudo rm -f /etc/apt/sources.list.d/redis.list /usr/share/keyrings/redis-archive-keyring.gpg
```

Run the integration tests with:

```sh
./build.sh --run-integration-tests
```

## Load the Module

To start Valkey with the module, use the `--loadmodule` option:

```sh
valkey-server --loadmodule /path/to/libsearch.so
```

To enable JSON support, load the JSON module as well:

```sh
valkey-server --loadmodule /path/to/libsearch.so --loadmodule /path/to/libjson.so
```

For optimal performance, valkey-search will match the number of worker threads to the number of CPU cores on the host. You can override this with:

```sh
valkey-server "--loadmodule /path/to/libsearch.so --reader-threads 64 --writer-threads 64"
```

## Development Environment

For development purposes, it is recommended to use <b>VSCode</b>, which is already configured to run within a Docker container and is integrated with clang-tidy and clang-format. Follow these steps to set up your environment:

1. <b>Install VSCode Extensions:</b>
    - Install the `Dev Containers` extension by Microsoft in VSCode.
    - Note: Building the code may take some time, and it is important to use a host with decent CPU capacity. If you prefer, you can use a remote host. In that case, also install the following extensions:
      - `Remote - SSH` by Microsoft
      - `Remote Explorer` by Microsoft

2. <b>Run the dev container setup script</b>
    - Issue the following command from the cloned repo root directory:
        ```sh
        .devcontainer/setup.sh
        ```

3. <b>Open the Repository in VSCode:</b>
    - On your local machine, open the root directory of the cloned valkey-search repository in VSCode.
    - If the repository is located on a remote host:
      1. Press Ctrl+Shift+P (Windows/Linux) or Cmd+Shift+P (macOS) to open the Command Palette.
      2. Type Remote-SSH: Connect to Host and select it.
      3. Choose the appropriate host and provide any necessary authentication details.

       Once connected, VSCode will open the repository in the context of the remote host.

