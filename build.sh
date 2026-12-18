#!/bin/bash -e
set -e

BUILD_CONFIG=release
RUN_CMAKE="no"
ROOT_DIR=$(readlink -f "$(dirname "$0")")
VERBOSE="no"
VERBOSE_ARGS=""
CMAKE_TARGETS=()
CLEAN_BUILD="no"
CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS:-}"
_CALLER_CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS}"
FORMAT="no"
RUN_TEST=""
RUN_BUILD="yes"
DUMP_TEST_ERRORS_STDOUT="no"
INTEGRATION_TEST="no"
SAN_BUILD="no"
COVERAGE_BUILD="no"
ENABLE_LTO="AUTO"
VALKEY_SEARCH_LINKER="default"
LINKER_EXPLICIT="no"
ENABLE_CCACHE="ON"
if [ -n "${VALKEY_SEARCH_BUILD_PROFILE:-}" ]; then
    PROFILE_SOURCE="VALKEY_SEARCH_BUILD_PROFILE env"
else
    PROFILE_SOURCE="default"
fi
VALKEY_SEARCH_BUILD_PROFILE="${VALKEY_SEARCH_BUILD_PROFILE:-verify}"
USE_SYSTEM_MODULES="auto"
ARGV=$@
EXIT_CODE=0
INTEG_RETRIES=1
JOBS="${VALKEY_SEARCH_JOBS:-}"
CMAKE_GENERATOR=${CMAKE_GENERATOR:-"Ninja"}

echo "Root directory: ${ROOT_DIR}"

function print_usage() {
    cat <<EOF
Usage: build.sh [options...]

    --help | -h                       Print this help message and exit.
    --configure                       Run cmake stage (aka configure stage).
    --verbose | -v                    Run verbose build.
    --debug                           Build for debug version.
    --clean                           Clean the current build configuration (debug or release).
    --format                          Applies clang-format. (Run in dev container environment to ensure correct clang-format version)
    --run-tests                       Run all tests. Optionally, pass a test name to run: "--run-tests=<test-name>".
    --test-verbose                    Enable verbose test output (sets TEST_VERBOSE=1).
    --no-build                        By default, build.sh always triggers a build. This option disables this behavior.
    --fast                            Fast inner-loop profile (no LTO, Linux auto-lld, separate -fast build dir).
    --no-lto                          Disable LTO for Release builds.
    --linker=<default|ld|lld|mold>    Select linker (default preserves stock linker).
    --no-ccache                       Disable ccache compiler launcher.
    --target=<name>                   Build specific target(s) (repeatable; incompatible with --clean).
    --test-errors-stdout              When a test fails, dump the captured tests output to stdout.
    --run-integration-tests[=pattern] Run integration tests.
    --parallel[=N] | -j[=N]           Run integration tests in parallel with N workers (default: all CPU cores).
    --no-system-modules               Disable system dependencies and force building from submodules.
    --asan                            Build with address sanitizer enabled.
    --tsan                            Build with thread sanitizer enabled.
    --coverage                        Build with code coverage instrumentation enabled.
    --retries=N                       Attempt to run integration tests N times. Default is 1.
    --jobs=N                          Limit the build workers to N. Default: use all available cores.

Example usage:

    # Build the release configuration, run cmake if needed
    ./build.sh

    # Force run cmake and build the debug configuration
    ./build.sh --configure --debug

    # Build debug version and run all unit tests
    ./build.sh --debug --run-tests

    # Run a specific unit test suite
    ./build.sh --debug --run-tests=query_test

    # Run unit tests matching a regex pattern
    ./build.sh --debug --run-tests="index.*"

    # Run unit tests with verbose debug traces enabled
    ./build.sh --debug --run-tests --test-verbose

EOF
}

function is_valid_parallel_workers() {
    local val="$1"
    [[ "$val" == "auto" || "$val" == "logical" || "$val" =~ ^[0-9]+$ ]]
}

PARALLEL_WORKERS="${PARALLEL_WORKERS:=auto}"
if ! is_valid_parallel_workers "${PARALLEL_WORKERS}"; then
    echo "ERROR: Invalid PARALLEL_WORKERS environment variable: '${PARALLEL_WORKERS}'. Supported values: 0, auto, logical, or positive integer." >&2
    exit 1
fi

## Parse command line arguments
while [ $# -gt 0 ]; do
    arg=$1
    case $arg in
    --clean)
        shift || true
        CLEAN_BUILD="yes"
        if [[ "${CMAKE_GENERATOR}" == "Ninja" ]]; then
            echo "Will run 'ninja clean'"
        else
            echo "Will run 'make clean'"
        fi
        ;;
    --debug)
        shift || true
        BUILD_CONFIG="debug"
        echo "Building in Debug mode"
        ;;
    --configure)
        shift || true
        RUN_CMAKE="yes"
        echo "Running cmake: true"
        ;;
    --no-build)
        shift || true
        RUN_BUILD="no"
        echo "Running build: no"
        ;;
    --fast)
        shift || true
        VALKEY_SEARCH_BUILD_PROFILE="fast"
        PROFILE_SOURCE="--fast flag"
        ;;
    --no-lto)
        shift || true
        ENABLE_LTO="OFF"
        echo "LTO: disabled"
        ;;
    --linker=*)
        VALKEY_SEARCH_LINKER="${1#*=}"
        LINKER_EXPLICIT="yes"
        case "${VALKEY_SEARCH_LINKER}" in
            default|ld|lld|mold) ;;
            *)
                echo "Error: invalid --linker value '${VALKEY_SEARCH_LINKER}'. Expected one of: default, ld, lld, mold." >&2
                exit 2
                ;;
        esac
        shift || true
        echo "Linker: ${VALKEY_SEARCH_LINKER}"
        ;;
    --no-ccache)
        shift || true
        ENABLE_CCACHE="OFF"
        echo "ccache: disabled"
        ;;
    --target=*)
        _vs_target="${1#*=}"
        if [ -z "${_vs_target}" ] || [[ "${_vs_target}" == -* ]]; then
            echo "Error: --target requires a non-empty target name that does not start with '-'." >&2
            exit 2
        fi
        CMAKE_TARGETS+=("${_vs_target}")
        unset _vs_target
        shift || true
        echo "Target: ${CMAKE_TARGETS[${#CMAKE_TARGETS[@]}-1]}"
        ;;
    --format)
        FORMAT="yes"
        shift || true
        ;;
    --run-tests)
        RUN_TEST="all"
        shift || true
        echo "Running all tests"
        ;;
    --run-tests=*)
        RUN_TEST=${1#*=}
        if [ -z "${RUN_TEST}" ]; then
            echo "Error: --run-tests= requires a non-empty test filter; use --run-tests to run all tests." >&2
            exit 2
        fi
        shift || true
        echo "Running test ${RUN_TEST}"
        ;;
    --unittest-output=*)
        UNITTEST_OUTPUT="${arg#*=}"
        shift || true
        # echo "Unit Test Output Directory: ${UNITTEST_OUTPUT} ** not yet implemented **"
        # Not currently implemented in build.sh, but used by upstream build_ubuntu.sh
        ;;
    --run-integration-tests)
        INTEGRATION_TEST="yes"
        shift || true
        echo "Running integration tests (all)"
        ;;
    --integration-output=*)
        INTEGRATION_OUTPUT="${arg#*=}"
        shift || true
        # echo "Integration Test Output Directory: ${INTEGRATION_OUTPUT} ** not yet implemented **"
        # Not currently implemented in build.sh, but used by upstream build_ubuntu.sh
        ;;
    --run-integration-tests=*)
        INTEGRATION_TEST="yes"
        TEST_PATTERN=${1#*=}
        shift || true
        echo "Running integration tests with pattern=${TEST_PATTERN}"
        ;;
    --parallel | -j)
        shift || true
        if [[ $# -gt 0 && ! "$1" =~ ^- ]]; then
            if is_valid_parallel_workers "$1"; then
                PARALLEL_WORKERS="$1"
                shift || true
            else
                echo "ERROR: Invalid value for --parallel: '$1'. Supported values: 0, auto, logical, or positive integer." >&2
                exit 1
            fi
        else
            PARALLEL_WORKERS="auto"
        fi
        echo "Running integration tests in parallel (workers=${PARALLEL_WORKERS})"
        ;;
    --parallel=* | -j=*)
        PARALLEL_WORKERS="${1#*=}"
        shift || true
        if ! is_valid_parallel_workers "${PARALLEL_WORKERS}"; then
            echo "ERROR: Invalid value for --parallel: '${PARALLEL_WORKERS}'. Supported values: 0, auto, logical, or positive integer." >&2
            exit 1
        fi
        echo "Running integration tests in parallel (workers=${PARALLEL_WORKERS})"
        ;;
    --retries=*)
        INTEG_RETRIES=${1#*=}
        shift || true
        ;;
    --test-errors-stdout)
        DUMP_TEST_ERRORS_STDOUT="yes"
        shift || true
        echo "Write test errors to stdout on failure"
        ;;
    --no-system-modules)
        USE_SYSTEM_MODULES="no"
        shift || true
        ;;
    --asan)
        CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DSAN_BUILD=address"
        SAN_BUILD="address"
        export ASAN_BUILD=1
        shift || true
        echo "Using extra cmake arguments: ${CMAKE_EXTRA_ARGS}"
        ;;
    --tsan)
        CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DSAN_BUILD=thread"
        SAN_BUILD="thread"
        export TSAN_BUILD=1
        shift || true
        echo "Using extra cmake arguments: ${CMAKE_EXTRA_ARGS}"
        ;;
    --coverage)
        CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DENABLE_COVERAGE=ON"
        COVERAGE_BUILD="yes"
        shift || true
        echo "Using extra cmake arguments: ${CMAKE_EXTRA_ARGS}"
        ;;
    --jobs=*)
        JOBS="${1#*=}"
        if [[ -z "${JOBS}" ]]; then
            echo "Error: --jobs requires a value" >&2
            print_usage
            exit 1
        fi
        shift || true
        ;;
    --jobs)
        if [[ -z "${2:-}" || "$2" =~ ^- ]]; then
            echo "Error: --jobs requires a value" >&2
            print_usage
            exit 1
        fi
        shift
        JOBS="$1"
        shift || true
        ;;
    --verbose | -v)
        shift || true
        VERBOSE="yes"
        echo "Verbose build: true"
        ;;
    --test-verbose)
        export TEST_VERBOSE=1
        shift || true
        echo "Verbose test output: true"
        ;;
    --help | -h)
        print_usage
        exit 0
        ;;
    *)
        echo "Unknown argument: ${arg}"
        print_usage
        exit 1
        ;;
    esac
done

if [[ "${CLEAN_BUILD}" == "yes" ]] && [ ${#CMAKE_TARGETS[@]} -gt 0 ]; then
    echo "Error: --clean cannot be combined with --target" >&2
    exit 2
fi

if [[ "${CMAKE_GENERATOR}" != "Ninja" ]]; then
    for _vs_t in ${CMAKE_TARGETS[@]+"${CMAKE_TARGETS[@]}"}; do
        if [[ "${_vs_t}" == *=* ]]; then
            echo "Error: --target='${_vs_t}' contains '=', which Make treats as a variable assignment rather than a target." >&2
            exit 2
        fi
    done
    unset _vs_t
fi

if [ -n "${RUN_TEST}" ] || [[ "${INTEGRATION_TEST:-no}" == "yes" ]]; then
    if [[ "${CLEAN_BUILD}" == "yes" ]]; then
        echo "Error: --clean cannot be combined with --run-tests or --run-integration-tests." >&2
        exit 2
    fi
    for _vs_t in ${CMAKE_TARGETS[@]+"${CMAKE_TARGETS[@]}"}; do
        if [[ "${_vs_t}" == "clean" ]]; then
            echo "Error: --target=clean cannot be combined with --run-tests or --run-integration-tests." >&2
            exit 2
        fi
    done
    unset _vs_t
fi

if [ -n "${JOBS}" ] && [[ ! "${JOBS}" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: invalid jobs value '${JOBS}' (expected a positive integer)." >&2
    exit 2
fi

if [ ${#CMAKE_TARGETS[@]} -gt 0 ] && [[ "${RUN_TEST}" == "all" ]]; then
    echo "Warning: --target combined with --run-tests (all) may execute stale or unbuilt test binaries; consider --run-tests=<pattern>." >&2
fi

case "${VALKEY_SEARCH_BUILD_PROFILE}" in
    verify|fast) ;;
    *)
        echo "Error: invalid VALKEY_SEARCH_BUILD_PROFILE='${VALKEY_SEARCH_BUILD_PROFILE}'. Expected 'verify' or 'fast'." >&2
        exit 2
        ;;
esac

if [[ "${VALKEY_SEARCH_BUILD_PROFILE}" == "fast" ]]; then
    if [[ "${BUILD_DIR_SUFFIX:-}" != *-fast ]]; then
        BUILD_DIR_SUFFIX="${BUILD_DIR_SUFFIX:-}-fast"
    fi
    if [[ "${LINKER_EXPLICIT}" == "no" ]]; then
        if [[ "$(uname -s)" == "Linux" ]] && command -v ld.lld >/dev/null 2>&1; then
            VALKEY_SEARCH_LINKER="lld"
        else
            VALKEY_SEARCH_LINKER="default"
        fi
    fi
    echo "================================================================================"
    echo " WARNING: Build profile 'fast' active (source: ${PROFILE_SOURCE})"
    echo " LTO is DISABLED (linker: ${VALKEY_SEARCH_LINKER})."
    echo " Not valid for presubmit, performance, or release verification."
    echo "================================================================================"
fi

CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DENABLE_LTO=${ENABLE_LTO} -DVALKEY_SEARCH_LINKER=${VALKEY_SEARCH_LINKER} -DENABLE_CCACHE=${ENABLE_CCACHE} -DVALKEY_SEARCH_BUILD_PROFILE=${VALKEY_SEARCH_BUILD_PROFILE}"

if [[ "${CLEAN_BUILD}" == "yes" ]]; then
    CMAKE_TARGETS=("clean")
fi

if [[ "${COVERAGE_BUILD}" == "yes" ]]; then
    export CC=gcc CXX=g++
fi

# Make relative PATH entries and compiler paths absolute once, before any
# directory change, so the configure fingerprint and CMake resolve the same
# compiler from every working directory. Bare compiler names stay bare.
_vs_inv_pwd=$(pwd -P 2>/dev/null || true)
if [ -n "${PATH+x}" ] && [ -n "${_vs_inv_pwd}" ] && [[ "${_vs_inv_pwd}" != *:* ]]; then
    _vs_abs_path=""
    _vs_path_rest="${PATH}"
    while :; do
        _vs_path_entry="${_vs_path_rest%%:*}"
        if [ -z "${_vs_path_entry}" ]; then
            _vs_path_entry="${_vs_inv_pwd}"
        elif [[ "${_vs_path_entry}" != /* && "${_vs_path_entry}" != "~" && "${_vs_path_entry}" != "~/"* ]]; then
            _vs_path_entry="${_vs_inv_pwd}/${_vs_path_entry}"
        fi
        _vs_abs_path="${_vs_abs_path:+${_vs_abs_path}:}${_vs_path_entry}"
        [[ "${_vs_path_rest}" == *:* ]] || break
        _vs_path_rest="${_vs_path_rest#*:}"
    done
    export PATH="${_vs_abs_path}"
    unset _vs_abs_path _vs_path_rest _vs_path_entry
fi
for _vs_cc_var in CC CXX; do
    _vs_cc_val="${!_vs_cc_var:-}"
    if [[ -n "${_vs_inv_pwd}" && -n "${_vs_cc_val}" && "${_vs_cc_val}" == */* && "${_vs_cc_val}" != /* && "${_vs_cc_val}" != *[[:space:]]* ]]; then
        export "${_vs_cc_var}=${_vs_inv_pwd}/${_vs_cc_val}"
    fi
done
unset _vs_inv_pwd _vs_cc_var _vs_cc_val

if [[ "${USE_SYSTEM_MODULES}" != "no" ]]; then
    san_suffix=""
    if [[ "${SAN_BUILD}" == "address" ]]; then
        san_suffix="-asan"
    elif [[ "${SAN_BUILD}" == "thread" ]]; then
        san_suffix="-tsan"
    fi
    DEPS_DIR="/opt/valkey-search-deps${san_suffix}"
    if [ -d "${DEPS_DIR}" ] && [ -f "${DEPS_DIR}/bin/grpc_cpp_plugin" ]; then
        CMAKE_DIR="${DEPS_DIR}/lib/cmake"
        export CMAKE_PREFIX_PATH="${CMAKE_DIR}/protobuf:${CMAKE_DIR}/absl:${CMAKE_DIR}/grpc:${CMAKE_DIR}/GTest:${CMAKE_DIR}/utf8_range:${CMAKE_DIR}/benchmark:${DEPS_DIR}${CMAKE_PREFIX_PATH:+:${CMAKE_PREFIX_PATH}}"
        if [[ "${CMAKE_EXTRA_ARGS}" != *"-DWITH_SUBMODULES_SYSTEM"* ]]; then
            CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DWITH_SUBMODULES_SYSTEM=ON"
        fi
        echo "Auto-detected system dependencies from ${DEPS_DIR}"
    fi
fi

# Import our functions, needs to be done after parsing the command line arguments
_CALLER_ASAN_OPTIONS_SET="${ASAN_OPTIONS+yes}"
_CALLER_ASAN_OPTIONS="${ASAN_OPTIONS:-}"
export SAN_BUILD
if [[ "${SAN_BUILD}" == "address" ]]; then
    export ASAN_BUILD=1
elif [[ "${SAN_BUILD}" == "thread" ]]; then
    export TSAN_BUILD=1
fi
export ROOT_DIR
export BUILD_DIR_SUFFIX
. "${ROOT_DIR}/scripts/common.rc"

if [[ "${CMAKE_GENERATOR}" == "Ninja" ]]; then
  BUILD_TOOL="ninja"
else
  BUILD_TOOL="make"
fi

function determine_ninja() {
    local os_name=$(uname -s)
    if [[ "${os_name}" == "Darwin" ]]; then
        # ninja can be installed via "brew"
        echo "ninja"
    else
        # Check for ninja. On RedHat based Linux, it is called ninja-build, while on Debian based Linux, it is simply ninja
        # Ubuntu / Mint et al will report "ID_LIKE=debian"
        local debian_output=$(cat /etc/*-release 2>/dev/null | grep -i debian | wc -l)
        if [ ${debian_output} -gt 0 ]; then
            echo "ninja"
        else
            echo "ninja-build"
        fi
    fi
}

function check_subcommand_dependencies() {
    local subcommands=()
    if [[ "${INTEGRATION_TEST}" == "yes" ]]; then
        subcommands+=("--run-integration-tests")
    fi
    if [[ -n "${RUN_TEST}" ]]; then
        subcommands+=("--run-tests")
    fi
    if [[ "${RUN_BUILD}" == "yes" && ${#subcommands[@]} -eq 0 ]]; then
        subcommands+=("build")
    fi

    if [[ ${#subcommands[@]} -eq 0 ]]; then
        return 0
    fi

    local build_tool=$(determine_ninja)
    if [[ "${BUILD_TOOL}" =~ make ]]; then
        build_tool="make"
    fi

    local missing=()

    # Build tools needed for compilation
    if ! command -v cmake &>/dev/null; then
        missing+=("cmake")
    fi
    if ! command -v "${build_tool}" &>/dev/null && ! command -v ninja &>/dev/null && ! command -v ninja-build &>/dev/null && ! command -v make &>/dev/null; then
        missing+=("${build_tool}")
    fi
    if ! command -v git &>/dev/null; then
        missing+=("git")
    fi

    local has_c_compiler=false
    for c_comp in gcc clang cc; do
        if command -v "${c_comp}" &>/dev/null; then
            has_c_compiler=true
            break
        fi
    done
    if [[ "${has_c_compiler}" == "false" ]]; then
        missing+=("gcc or clang")
    fi

    local has_cxx_compiler=false
    for cxx_comp in g++ clang++ c++; do
        if command -v "${cxx_comp}" &>/dev/null; then
            has_cxx_compiler=true
            break
        fi
    done
    if [[ "${has_cxx_compiler}" == "false" ]]; then
        missing+=("g++ or clang++")
    fi

    # Integration test specific external dependencies
    if [[ "${INTEGRATION_TEST}" == "yes" ]]; then
        if ! command -v python3 &>/dev/null; then
            missing+=("python3")
        fi
        if ! command -v memtier_benchmark &>/dev/null; then
            missing+=("memtier_benchmark")
        fi
        if ! command -v script &>/dev/null; then
            missing+=("script")
        fi
    fi

    if [[ ${#missing[@]} -gt 0 ]]; then
        echo "" >&2
        printf "${RED}ERROR: Missing required CLI binaries for %s:${RESET}\n" "${subcommands[*]}" >&2
        for tool in "${missing[@]}"; do
            printf "  ${RED}- %s${RESET}\n" "${tool}" >&2
        done
        echo "" >&2
        printf "${YELLOW}Note: It is strongly recommended to run within the repository devcontainer where all dependencies are pre-installed:${RESET}\n" >&2
        local run_cmd=".devcontainer/run_in_docker.sh ./build.sh"
        if [ -n "${ARGV}" ]; then
            run_cmd="${run_cmd} ${ARGV}"
        fi
        printf "    ${GREEN}%s${RESET}\n\n" "${run_cmd}" >&2
        exit 1
    fi
}

check_subcommand_dependencies

function build_icu_if_needed() {
    printf "${BOLD_PINK}Checking ICU dependencies...${RESET}\n"
    
    local ICU_SOURCE_DIR="${ROOT_DIR}/third_party/icu/source"
    local ICU_BUILD_DIR="${BUILD_DIR}/icu"
    
    # ICU source is committed to repository - no download needed
    if [ ! -d "${ICU_SOURCE_DIR}" ]; then
        printf "${RED}ERROR: ICU source not found in third_party/icu/source${RESET}\n"
        printf "ICU source should be committed to the repository.\n"
        exit 1
    fi
    
    # Check if ICU static libraries exist in build directory (clean approach)
    if [ -f "${ICU_BUILD_DIR}/install/lib/libicudata.a" ] && \
       [ -f "${ICU_BUILD_DIR}/install/lib/libicui18n.a" ] && \
       [ -f "${ICU_BUILD_DIR}/install/lib/libicuuc.a" ]; then
        printf "${GREEN}ICU static libraries found in build directory${RESET}\n"
        return 0
    fi
    
    printf "${BOLD_PINK}Building ICU with static data packaging...${RESET}\n"
    
    # Create clean build directory (out-of-tree build)
    rm -rf "${ICU_BUILD_DIR}"
    mkdir -p "${ICU_BUILD_DIR}"
    cd "${ICU_BUILD_DIR}"
    
    printf "Configuring ICU for static linking with embedded data...\n"
    
    local ICU_LOG="${ICU_BUILD_DIR}/icu-build.log"

    # Configure with static data packaging (output saved to log file)
    if ! "${ICU_SOURCE_DIR}/configure" \
        --enable-static \
        --disable-shared \
        --with-data-packaging=static \
        --disable-extras \
        --disable-icuio \
        --disable-layout \
        --disable-tests \
        --disable-samples \
        --enable-tools \
        --prefix="${ICU_BUILD_DIR}/install" \
        CFLAGS="-O2 -fPIC" \
        CXXFLAGS="-O2 -fPIC" > "${ICU_LOG}" 2>&1; then
        printf "${RED}ICU configure failed. See ${ICU_LOG}${RESET}\n"
        tail -30 "${ICU_LOG}"
        exit 1
    fi
    
    printf "Building ICU static libraries...\n"
    
    # Build with static data mode (output saved to log file)
    if ! make PKGDATA_MODE=static -j$(num_proc) >> "${ICU_LOG}" 2>&1; then
        printf "${RED}ICU build failed. See ${ICU_LOG}${RESET}\n"
        tail -50 "${ICU_LOG}"
        exit 1
    fi
    
    printf "Installing ICU libraries...\n"
    
    # Install to build directory
    if ! make install PKGDATA_MODE=static >> "${ICU_LOG}" 2>&1; then
        printf "${RED}ICU install failed. See ${ICU_LOG}${RESET}\n"
        tail -30 "${ICU_LOG}"
        exit 1
    fi
    
    cd "${ROOT_DIR}"
    
    # Verify libraries were created in build directory
    if [ -f "${ICU_BUILD_DIR}/install/lib/libicudata.a" ] && \
       [ -f "${ICU_BUILD_DIR}/install/lib/libicui18n.a" ] && \
       [ -f "${ICU_BUILD_DIR}/install/lib/libicuuc.a" ]; then
        printf "${GREEN}SUCCESS: ICU static libraries built successfully${RESET}\n"
        printf "Libraries created in build directory:\n"
        ls -lh "${ICU_BUILD_DIR}/install/lib/"*.a
        printf "Source directory kept clean\n"
    else
        printf "${RED}ERROR: ICU static libraries not found after build${RESET}\n"
        exit 1
    fi
}


function resolve_physical_abs_path() {
    local p="$1"
    if [[ "${p}" != /* ]] || [[ "${p}" == *$'\n'* || "${p}" == *$'\r'* ]]; then
        return 1
    fi
    if command -v realpath >/dev/null 2>&1; then
        local rp
        if rp=$(realpath -m -- "${p}" 2>/dev/null && printf x); then
            rp="${rp%x}"
            rp="${rp%$'\n'}"
            if [[ "${rp}" == *$'\n'* || "${rp}" == *$'\r'* ]]; then
                return 1
            fi
            printf '%s' "${rp}"
            return 0
        fi
    fi
    # Portable fallback without GNU realpath -m: walk component by component,
    # resolving every existing component physically before collapsing '..'.
    local IFS='/'
    local -a parts=()
    local part cur="/" next resolved
    read -r -d '' -a parts < <(printf '%s\0' "${p}")
    for part in "${parts[@]}"; do
        case "${part}" in
            ""|".")
                ;;
            "..")
                if [ "${cur}" != "/" ]; then
                    cur="${cur%/*}"
                    cur="${cur:-/}"
                fi
                ;;
            *)
                next="${cur%/}/${part}"
                if [ -d "${next}" ] && resolved=$(cd -P -- "${next}" 2>/dev/null && { pwd -P && printf x; }); then
                    resolved="${resolved%x}"
                    resolved="${resolved%$'\n'}"
                    if [[ "${resolved}" == *$'\n'* || "${resolved}" == *$'\r'* ]]; then
                        return 1
                    fi
                    cur="${resolved:-/}"
                elif [ -e "${next}" ] && command -v readlink >/dev/null 2>&1 && resolved=$(readlink -f -- "${next}" 2>/dev/null && printf x); then
                    resolved="${resolved%x}"
                    resolved="${resolved%$'\n'}"
                    if [[ "${resolved}" == *$'\n'* || "${resolved}" == *$'\r'* ]]; then
                        return 1
                    fi
                    cur="${resolved:-/}"
                else
                    cur="${next}"
                fi
                ;;
        esac
    done
    printf '%s' "${cur}"
}

function resolve_vs_ccache_config() {
    local flavor="default"
    if [[ "${SAN_BUILD}" == "address" ]]; then
        flavor="asan"
    elif [[ "${SAN_BUILD}" == "thread" ]]; then
        flavor="tsan"
    elif [[ "${COVERAGE_BUILD}" == "yes" ]]; then
        flavor="coverage"
    fi

    local norm_home=""
    if [ -n "${HOME:-}" ]; then
        norm_home=$(resolve_physical_abs_path "${HOME}" 2>/dev/null || true)
    fi

    local root=""
    local arg prev_arg="" eff_arg
    for arg in ${CMAKE_EXTRA_ARGS}; do
        eff_arg="${arg}"
        if [[ "${prev_arg}" == "-D" ]]; then
            eff_arg="-D${arg}"
        fi
        case "${eff_arg}" in
            -DVALKEY_SEARCH_CCACHE_ROOT=*|-DVALKEY_SEARCH_CCACHE_ROOT:*=*)
                root="${eff_arg#*=}"
                ;;
        esac
        prev_arg="${arg}"
    done
    if [ -z "${root}" ] && [ -n "${VALKEY_SEARCH_CCACHE_ROOT:-}" ]; then
        root="${VALKEY_SEARCH_CCACHE_ROOT}"
    fi
    if [ -z "${root}" ] && [ -f "${ROOT_DIR}/.ccache-root" ] && [ ! -d "${ROOT_DIR}/.ccache-root" ]; then
        # Trust .ccache-root only when git confirms it is an untracked local file.
        if command -v git >/dev/null 2>&1 \
            && git -C "${ROOT_DIR}" rev-parse --is-inside-work-tree >/dev/null 2>&1 \
            && { git -C "${ROOT_DIR}" ls-files --error-unmatch .ccache-root >/dev/null 2>&1; [ $? -eq 1 ]; }; then
            root=$(head -n 1 "${ROOT_DIR}/.ccache-root" | tr -d '\r' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
        else
            echo "WARNING: ignoring '${ROOT_DIR}/.ccache-root' because git can't confirm it is untracked; using default ccache root." >&2
        fi
    fi

    if [ -n "${root}" ]; then
        local norm_root=""
        norm_root=$(resolve_physical_abs_path "${root}" 2>/dev/null || true)
        if [ -n "${norm_root}" ] && [ "${norm_root}" != "/" ] && [[ "${root}" != *[\;\[\]\\]* && "${norm_root}" != *[\;\[\]\\]* ]] && { [ -z "${norm_home}" ] || [ "${norm_root}" != "${norm_home}" ]; }; then
            printf 'flavored|%s/%s' "${norm_root}" "${flavor}"
        else
            printf 'flavored|invalid:%s/%s' "${root}" "${flavor}"
        fi
        return 0
    fi

    local ci_lower=""
    if [ -n "${CI:-}" ]; then
        ci_lower=$(printf '%s' "${CI}" | tr '[:upper:]' '[:lower:]' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
    fi
    if [[ "${ci_lower}" == "true" || "${ci_lower}" == "1" ]] && [ -n "${CCACHE_DIR:-}" ]; then
        local norm_ccache=""
        norm_ccache=$(resolve_physical_abs_path "${CCACHE_DIR}" 2>/dev/null || true)
        if [ -n "${norm_ccache}" ] && [ "${norm_ccache}" != "/" ] && [[ "${CCACHE_DIR}" != *[\;\[\]\\]* && "${norm_ccache}" != *[\;\[\]\\]* ]] && { [ -z "${norm_home}" ] || [ "${norm_ccache}" != "${norm_home}" ]; }; then
            printf 'direct|%s' "${norm_ccache}"
            return 0
        else
            echo "WARNING: Invalid CI CCACHE_DIR='${CCACHE_DIR}' (must be an absolute path other than '/' or HOME, and must not contain ';', '[', ']', or '\\'); falling back to default ccache root." >&2
        fi
    fi

    if [ -n "${norm_home}" ] && [ "${norm_home}" != "/" ]; then
        printf 'flavored|%s/.ccache-valkey-search/%s' "${norm_home}" "${flavor}"
    else
        printf 'flavored|'
    fi
}

function compute_config_fingerprint() {
    local cc_bin cxx_bin cc_inv cxx_inv cc_resolved cxx_resolved vs_ccache_cfg vs_ccache_mode vs_ccache_dir
    local cflags_val cxxflags_val ldflags_val arg prev_arg eff_arg payload
    cc_bin=$(command -v "${CC:-cc}" 2>/dev/null || true)
    cxx_bin=$(command -v "${CXX:-c++}" 2>/dev/null || true)
    if [ -n "${cc_bin}" ] && [[ "${cc_bin}" == */* ]]; then
        cc_inv="$(cd "$(dirname -- "${cc_bin}")" 2>/dev/null && pwd -P || dirname -- "${cc_bin}")/$(basename -- "${cc_bin}")"
    else
        cc_inv="${cc_bin:-${CC:-cc}}"
    fi
    if [ -n "${cxx_bin}" ] && [[ "${cxx_bin}" == */* ]]; then
        cxx_inv="$(cd "$(dirname -- "${cxx_bin}")" 2>/dev/null && pwd -P || dirname -- "${cxx_bin}")/$(basename -- "${cxx_bin}")"
    else
        cxx_inv="${cxx_bin:-${CXX:-c++}}"
    fi
    cc_resolved=$( [ -n "${cc_bin}" ] && readlink -f "${cc_bin}" 2>/dev/null || printf '%s' "${CC:-cc}" )
    cxx_resolved=$( [ -n "${cxx_bin}" ] && readlink -f "${cxx_bin}" 2>/dev/null || printf '%s' "${CXX:-c++}" )
    vs_ccache_cfg=$(resolve_vs_ccache_config)
    vs_ccache_mode="${vs_ccache_cfg%%|*}"
    vs_ccache_dir="${vs_ccache_cfg#*|}"
    cflags_val="${CFLAGS:-}"
    cxxflags_val="${CXXFLAGS:-}"
    ldflags_val="${LDFLAGS:-}"
    prev_arg=""
    for arg in ${CMAKE_EXTRA_ARGS}; do
        eff_arg="${arg}"
        if [[ "${prev_arg}" == "-D" ]]; then
            eff_arg="-D${arg}"
        fi
        case "${eff_arg}" in
            -DCMAKE_C_FLAGS=*|-DCMAKE_C_FLAGS:*=*)
                cflags_val="<overridden>"
                ;;
            -DCMAKE_CXX_FLAGS=*|-DCMAKE_CXX_FLAGS:*=*)
                cxxflags_val="<overridden>"
                ;;
        esac
        prev_arg="${arg}"
    done
    payload=$(cat <<EOF
BUILD_CONFIG=${BUILD_CONFIG}
SAN_BUILD=${SAN_BUILD}
COVERAGE_BUILD=${COVERAGE_BUILD}
ENABLE_LTO=${ENABLE_LTO}
VALKEY_SEARCH_LINKER=${VALKEY_SEARCH_LINKER}
ENABLE_CCACHE=${ENABLE_CCACHE}
VALKEY_SEARCH_BUILD_PROFILE=${VALKEY_SEARCH_BUILD_PROFILE}
USE_SYSTEM_MODULES=${USE_SYSTEM_MODULES}
CC_BIN=${cc_inv}
CXX_BIN=${cxx_inv}
CC=${cc_resolved}
CXX=${cxx_resolved}
CFLAGS=${cflags_val}
CXXFLAGS=${cxxflags_val}
LDFLAGS=${ldflags_val}
CMAKE_EXTRA_ARGS=${CMAKE_EXTRA_ARGS}
CMAKE_PREFIX_PATH=${CMAKE_PREFIX_PATH:-}
VS_CCACHE_MODE=${vs_ccache_mode}
VS_CCACHE_DIR=${vs_ccache_dir}
EOF
)
    local hash_out="" digest=""
    if command -v sha256sum >/dev/null 2>&1; then
        hash_out=$(printf '%s\n' "${payload}" | sha256sum) || {
            echo "ERROR: sha256sum failed while computing build configuration fingerprint." >&2
            return 1
        }
    elif command -v shasum >/dev/null 2>&1; then
        hash_out=$(printf '%s\n' "${payload}" | shasum -a 256) || {
            echo "ERROR: shasum failed while computing build configuration fingerprint." >&2
            return 1
        }
    else
        echo "ERROR: neither sha256sum nor shasum is available to compute build configuration fingerprint." >&2
        return 1
    fi
    digest="${hash_out%%[[:space:]]*}"
    if [[ ! "${digest}" =~ ^[0-9a-fA-F]{64}$ ]]; then
        echo "ERROR: invalid build configuration fingerprint '${digest}'." >&2
        return 1
    fi
    printf '%s\n' "${digest}"
}

function configure() {
    printf "${BOLD_PINK}Running cmake...${RESET}\n"
    printf "Generating ${GREEN}${CMAKE_GENERATOR}${RESET} build files\n"
    mkdir -p "${BUILD_DIR}"
    cd "${BUILD_DIR}"
    local BUILD_TYPE=$(capitalize_string ${BUILD_CONFIG})
    local stamp_file="${BUILD_DIR}/.cmake_config.sha256"
    local expected_hash
    expected_hash=$(compute_config_fingerprint) || return 1
    if [[ "${RUN_CMAKE}" == "yes" ]] || [ ! -f "${stamp_file}" ] || [ "$(cat "${stamp_file}" 2>/dev/null || true)" != "${expected_hash}" ]; then
        rm -rf CMakeCache.txt CMakeFiles "${stamp_file}"
    else
        rm -f CMakeCache.txt "${stamp_file}"
    fi
    printf "Running: cmake .. -DCMAKE_BUILD_TYPE=${BUILD_TYPE} -DCMAKE_POLICY_VERSION_MINIMUM=3.5 -DBUILD_UNIT_TESTS=ON -Wno-dev -G"${CMAKE_GENERATOR}" ${CMAKE_EXTRA_ARGS}\n"
    cmake .. -DCMAKE_BUILD_TYPE=${BUILD_TYPE} -DCMAKE_POLICY_VERSION_MINIMUM=3.5 -DBUILD_UNIT_TESTS=ON -Wno-dev -G"${CMAKE_GENERATOR}" ${CMAKE_EXTRA_ARGS}
    local tmp_stamp
    tmp_stamp=$(mktemp "${stamp_file}.tmp.XXXXXX")
    if ! printf '%s\n' "${expected_hash}" > "${tmp_stamp}" || ! mv -f "${tmp_stamp}" "${stamp_file}"; then
        rm -f "${tmp_stamp}"
        return 1
    fi
    cd "${ROOT_DIR}"
}

function build() {
    printf "${BOLD_PINK}Building${RESET}\n"
    if [ -d "${BUILD_DIR}" ]; then
        cd "${BUILD_DIR}"
        local -a target_args=()
        if [ ${#CMAKE_TARGETS[@]} -gt 0 ]; then
            target_args=(-- "${CMAKE_TARGETS[@]}")
        fi
        ${BUILD_TOOL} -j "${JOBS:-$(num_proc)}" ${VERBOSE_ARGS} ${target_args[@]+"${target_args[@]}"}
        cd "${ROOT_DIR}"

        printf "\n${GREEN}Build Successful!${RESET}\n\n"
        printf "${BOLD_PINK}Module path:${RESET} ${BUILD_DIR}/libsearch.${MODULE_EXT}\n\n"

        if [ -z "${RUN_TEST}" ]; then
            printf "You may want to run the unit tests by executing:\n"
            printf "    ./build.sh ${ARGV} --run-tests\n\n"
        fi

        printf "To load the module, execute the following command:\n"
        printf "    valkey-server --loadmodule ${BUILD_DIR}/libsearch.${MODULE_EXT}\n\n"
    fi
}

function format() {
    cd "${ROOT_DIR}"
    printf "Formatting...\n"
    find src testing vmsdk/src vmsdk/testing \
        -type d -name '.build*' -prune -o \
        \( -name "*.h" -o -name "*.cc" \) -print | grep -v '^src/indexes/text/rax/' | xargs clang-format -i
    printf "Applied clang-format\n"
}

function check_and_clean_on_branch_change() {
    local current_branch=$(git -C "${ROOT_DIR}" rev-parse --abbrev-ref HEAD 2>/dev/null || echo "unknown")
    local branch_stamp="${BUILD_DIR}/.last_build_branch"
    if [ -d "${BUILD_DIR}" ] && [ -f "${branch_stamp}" ] && [ "$(cat "${branch_stamp}")" != "${current_branch}" ]; then
        printf "${BOLD_PINK}Notice: Branch changed from $(cat "${branch_stamp}") to ${current_branch}. Cleaning stale protobuf artifacts...${RESET}\n"
        rm -f "${BUILD_DIR}"/src/*.pb.* 2>/dev/null || true
    fi
    mkdir -p "${BUILD_DIR}"
    local tmp_stamp
    tmp_stamp=$(mktemp "${branch_stamp}.XXXXXX")
    if ! printf '%s\n' "${current_branch}" > "${tmp_stamp}" || ! mv -f "${tmp_stamp}" "${branch_stamp}"; then
        rm -f "${tmp_stamp}"
        return 1
    fi
}

# If any of the CMake files is newer than our "build.ninja" file, force "cmake" before building
function is_configure_required() {
    if [[ "${BUILD_TOOL}" =~ ninja ]]; then
      local top_level_build_file=${BUILD_DIR}/build.ninja
    else
      local top_level_build_file=${BUILD_DIR}/Makefile
    fi

    if [[ "${RUN_CMAKE}" == "yes" ]]; then
        # User asked for configure
        echo "yes"
        return
    fi

    if [ ! -f "${top_level_build_file}" ] || [ ! -f "${BUILD_DIR}/CMakeCache.txt" ]; then
        echo "yes"
        return
    fi

    local stamp_file="${BUILD_DIR}/.cmake_config.sha256"
    local expected_hash
    expected_hash=$(compute_config_fingerprint) || return 1
    if [ ! -f "${stamp_file}" ] || [ "$(cat "${stamp_file}" 2>/dev/null || true)" != "${expected_hash}" ]; then
        echo "yes"
        return
    fi

    local build_file_lastmodified=$(get_file_last_modified "${top_level_build_file}")
    local IFS=$'\n'
    local cmake_files=$(find "${ROOT_DIR}" -name "CMakeLists.txt" -o -name "*.cmake" | grep -v "\.build-")
    for cmake_file in $cmake_files; do
        local cmake_file_modified=$(get_file_last_modified "${cmake_file}")
        if [ "${cmake_file_modified}" -gt "${build_file_lastmodified}" ]; then
            echo "yes"
            return
        fi
    done
    echo "no"
}

cleanup() {
    rm -f "${ROOT_DIR}/.compile_commands.json.tmp.$$"
    cd "${ROOT_DIR}"
}

if [[ "${CMAKE_GENERATOR}" == "Ninja" ]]; then
  # Using Ninja (the default)
  BUILD_TOOL=$(determine_ninja)
  if [[ "${VERBOSE}" == "yes" ]]; then
    VERBOSE_ARGS="-v"
  fi
else
  # Using Makefile
  BUILD_TOOL="make"
  if [[ "${VERBOSE}" == "yes" ]]; then
    VERBOSE_ARGS="VERBOSE=1"
  fi
fi

# Ensure cleanup runs on exit
trap cleanup EXIT
export CMAKE_POLICY_VERSION_MINIMUM=3.5

if [[ "${FORMAT}" == "yes" ]]; then
    format
fi

BUILD_DIR=${ROOT_DIR}/.build-${BUILD_CONFIG}${BUILD_DIR_SUFFIX:-}
if [[ "${SAN_BUILD}" != "no" ]]; then
    printf "${BOLD_PINK}${SAN_BUILD} sanitizer build is enabled${RESET}\n"
    if [[ "${SAN_BUILD}" == "address" ]]; then
        BUILD_DIR=${BUILD_DIR}-asan
    else
        BUILD_DIR=${BUILD_DIR}-tsan
    fi
fi
if [ -n "${_CALLER_CMAKE_EXTRA_ARGS:-}" ]; then
    _vs_caller_extra_arr=()
    IFS=$' \t\n' read -r -d '' -a _vs_caller_extra_arr <<< "${_CALLER_CMAKE_EXTRA_ARGS}" || true
    _vs_prev_tok=""
    for _vs_tok in "${_vs_caller_extra_arr[@]}"; do
        _vs_eff_tok="${_vs_tok}"
        if [[ "${_vs_prev_tok}" == "-D" ]]; then
            _vs_eff_tok="-D${_vs_tok}"
        fi
        case "${_vs_eff_tok}" in
            -DENABLE_COVERAGE=*|-DENABLE_COVERAGE:*=*)
                echo "ERROR: Do not pass ENABLE_COVERAGE via CMAKE_EXTRA_ARGS; use --coverage instead." >&2
                exit 1
                ;;
        esac
        _vs_prev_tok="${_vs_tok}"
    done
    unset _vs_caller_extra_arr _vs_prev_tok _vs_eff_tok
fi
if [ -n "${CMAKE_EXTRA_ARGS:-}" ]; then
    _vs_extra_arr=()
    IFS=$' \t\n' read -r -d '' -a _vs_extra_arr <<< "${CMAKE_EXTRA_ARGS}" || true
    for _vs_tok in "${_vs_extra_arr[@]}"; do
        case "${_vs_tok}" in
            -B|-B*)
                echo "ERROR: build.sh sets the CMake build directory. Do not pass -B via CMAKE_EXTRA_ARGS." >&2
                exit 1
                ;;
        esac
    done
fi

if [[ "${COVERAGE_BUILD}" == "yes" ]]; then
    printf "${BOLD_PINK}coverage build is enabled${RESET}\n"
    BUILD_DIR=${BUILD_DIR}-coverage
    _vs_env_profile_re='(^|[[:space:]"'\''])-fprofile-(dir(=|[[:space:]"'\'']|$)|(generate|use|note)=)'
    _vs_tok_profile_re='(^|[[:space:]"'\''=;])-fprofile-(dir(=|[[:space:]"'\'';]|$)|(generate|use|note)=)'
    for _vs_env_flags in "${CFLAGS:-}" "${CXXFLAGS:-}"; do
        if [[ "${_vs_env_flags}" =~ ${_vs_env_profile_re} ]]; then
            echo "ERROR: --coverage does not support -fprofile-dir, -fprofile-generate=, -fprofile-use=, or -fprofile-note= in CFLAGS/CXXFLAGS because coverage counters (.gcda/.gcno) must remain inside the build directory." >&2
            exit 1
        fi
    done
    if [ -n "${CMAKE_EXTRA_ARGS:-}" ]; then
        for _vs_tok in "${_vs_extra_arr[@]}"; do
            if [[ "${_vs_tok}" =~ ${_vs_tok_profile_re} ]]; then
                echo "ERROR: --coverage does not support -fprofile-dir, -fprofile-generate=, -fprofile-use=, or -fprofile-note= in CMAKE_EXTRA_ARGS because coverage counters (.gcda/.gcno) must remain inside the build directory." >&2
                exit 1
            fi
        done
    fi
fi

if [[ "${RUN_BUILD}" == "yes" ]]; then
    check_and_clean_on_branch_change
fi

printf "Checking if configure is required..."

FORCE_CMAKE=$(is_configure_required) || exit 1
printf "${GREEN}${FORCE_CMAKE}${RESET}\n"

START_TIME=$(date +%s)

# Build ICU dependencies before configuring cmake
build_icu_if_needed

if [[ "${RUN_CMAKE}" == "yes" ]] || [[ "${FORCE_CMAKE}" == "yes" ]]; then
    configure
fi

local_build_dir="${BUILD_DIR#${ROOT_DIR}/}"
if [ -f "${BUILD_DIR}/compile_commands.json" ]; then
    cc_link="${ROOT_DIR}/compile_commands.json"
    if [ -d "${cc_link}" ] && [ ! -L "${cc_link}" ]; then
        echo "ERROR: '${cc_link}' is a directory; refusing to overwrite with compilation database symlink." >&2
        exit 1
    fi
    tmp_cc_link="${ROOT_DIR}/.compile_commands.json.tmp.$$"
    rm -f "${tmp_cc_link}"
    if ! ln -s "${local_build_dir}/compile_commands.json" "${tmp_cc_link}"; then
        rm -f "${tmp_cc_link}"
        exit 1
    fi
    if mv -fT "${tmp_cc_link}" "${cc_link}" 2>/dev/null; then
        :
    elif [ -L "${cc_link}" ] && mv -fh "${tmp_cc_link}" "${cc_link}" 2>/dev/null; then
        :
    elif [ ! -e "${cc_link}" ] && [ ! -L "${cc_link}" ] && mv -f "${tmp_cc_link}" "${cc_link}"; then
        :
    elif [ -f "${cc_link}" ] && mv -f "${tmp_cc_link}" "${cc_link}"; then
        :
    else
        rm -f "${tmp_cc_link}"
        echo "ERROR: Failed to replace '${cc_link}' atomically." >&2
        exit 1
    fi
fi

if [[ "${RUN_BUILD}" == "yes" ]]; then
    # Integration tests only load the module, so don't build the unit tests for them.
    # With explicit targets, still build the module the integration tests load.
    if [[ "${INTEGRATION_TEST}" == "yes" && -z "${RUN_TEST}" && ${#CMAKE_TARGETS[@]} -eq 0 ]]; then
        CMAKE_TARGETS=("libsearch")
    elif [[ "${INTEGRATION_TEST}" == "yes" && "${CLEAN_BUILD}" != "yes" && ${#CMAKE_TARGETS[@]} -gt 0 && " ${CMAKE_TARGETS[*]} " != *" libsearch "* ]]; then
        CMAKE_TARGETS+=("libsearch")
    fi
    build
fi

END_TIME=$(date +%s)
BUILD_RUNTIME=$((END_TIME - START_TIME))

START_TIME=$(date +%s)

if [[ "${SAN_BUILD}" == "address" ]]; then
    if [[ ":${ASAN_OPTIONS:-}:" != *:detect_odr_violation=* ]]; then
        export ASAN_OPTIONS="${ASAN_OPTIONS:+${ASAN_OPTIONS}:}detect_odr_violation=0"
    fi
    if [ -n "${_CALLER_ASAN_OPTIONS}" ]; then
        export ASAN_OPTIONS="${ASAN_OPTIONS:+${ASAN_OPTIONS}:}${_CALLER_ASAN_OPTIONS}"
    fi
elif [[ "${SAN_BUILD}" == "thread" ]]; then
    if [ -n "${_CALLER_ASAN_OPTIONS_SET}" ]; then
        export ASAN_OPTIONS="${_CALLER_ASAN_OPTIONS}"
    else
        unset ASAN_OPTIONS
    fi
fi

# Clear stale coverage counters so each coverage test run, unit or
# integration, leaves only its own execution data for the reporter. Callers
# run this after their argument validation passes.
function reset_coverage_counters() {
    if [[ "${COVERAGE_BUILD}" != "yes" ]]; then
        return 0
    fi
    if [ -n "${GCOV_PREFIX:-}" ]; then
        printf 'ERROR: GCOV_PREFIX cannot be set during --coverage test runs because coverage counters must be written into '\''%s'\''.\n' "${BUILD_DIR}" >&2
        exit 1
    fi
    unset GCOV_PREFIX_STRIP GCOV_ERROR_FILE
    find "${BUILD_DIR}" -name "*.gcda" -delete
}

if [ -n "${RUN_TEST}" ]; then
    test_filter_args=()
    if [[ "${RUN_TEST}" != "all" ]]; then
        test_filter_args=(-R "${RUN_TEST}")
    fi
    if ! ctest_list_out=$(LC_ALL=C ctest --test-dir "${BUILD_DIR}" ${test_filter_args[@]+"${test_filter_args[@]}"} -N 2>&1); then
        printf '%s\n' "${ctest_list_out}" >&2
        printf 'ERROR: Failed to enumerate CTest unit tests in '\''%s'\''.\n' "${BUILD_DIR}" >&2
        exit 1
    fi
    matched_tests=$(printf '%s\n' "${ctest_list_out}" | sed -n 's/^Total Tests: \([0-9][0-9]*\)$/\1/p' | tail -n 1)
    if [ -z "${matched_tests}" ] || [ "${matched_tests}" -eq 0 ]; then
        printf '%s\n' "${ctest_list_out}" >&2
        printf 'ERROR: No CTest unit tests matched '\''%s'\'' in '\''%s'\''.\n' "${RUN_TEST}" "${BUILD_DIR}" >&2
        exit 1
    fi
    reset_coverage_counters
    test_jobs=${JOBS:-$(num_proc)}
    test_timeout=${TEST_TIMEOUT:-60}
    if [[ ( "${SAN_BUILD}" != "no" || "${COVERAGE_BUILD}" == "yes" ) && -z "${TEST_TIMEOUT}" ]]; then
        test_timeout=120
    fi
    printf '%b%s%b\n' "${BOLD_PINK}" \
        "Running unit tests (-j ${test_jobs}, timeout ${test_timeout}s)..." \
        "${RESET}"
    set -o pipefail
    if ! GTEST_COLOR=yes CLICOLOR_FORCE=1 ctest --test-dir "${BUILD_DIR}" ${test_filter_args[@]+"${test_filter_args[@]}"} -j ${test_jobs} --timeout "${test_timeout}" --no-tests=error --output-on-failure 2>&1 | tee "${BUILD_DIR}/tests.out"; then
        EXIT_CODE=1
        if [ -f "${BUILD_DIR}/Testing/Temporary/LastTest.log" ]; then
            sed -i -r "s/\x1B\[[0-9;]*[a-zA-Z]//g" "${BUILD_DIR}/Testing/Temporary/LastTest.log"
            printf "\n${RED}======================= FAILED TEST DETAILS =======================${RESET}\n"
            grep -E -B 2 -A 25 -i "(: Failure|==[0-9]+==ERROR: |SUMMARY: .*Sanitizer|\[  FAILED  \]|Check failed:|Assertion \`.*\' failed)" "${BUILD_DIR}/Testing/Temporary/LastTest.log" || true
            printf "${RED}===================================================================${RESET}\n"
        fi
    elif [ -f "${BUILD_DIR}/Testing/Temporary/LastTest.log" ]; then
        sed -i -r "s/\x1B\[[0-9;]*[a-zA-Z]//g" "${BUILD_DIR}/Testing/Temporary/LastTest.log"
    fi
    if [[ "${COVERAGE_BUILD}" == "yes" && "${EXIT_CODE}" -eq 0 ]] && [ -f "${BUILD_DIR}/Testing/Temporary/LastTest.log" ]; then
        if grep -Eq '(^|[^[:alnum:]_])profiling( error)?:.*\.gcda:' "${BUILD_DIR}/Testing/Temporary/LastTest.log"; then
            printf 'ERROR: GCC reported a coverage profile write error (.gcda) during test execution:\n' >&2
            grep -E '(^|[^[:alnum:]_])profiling( error)?:.*\.gcda:' "${BUILD_DIR}/Testing/Temporary/LastTest.log" >&2 || true
            EXIT_CODE=1
        fi
    fi
    if [ -f "${BUILD_DIR}/tests.out" ]; then
        sed -i -r "s/\x1B\[[0-9;]*[a-zA-Z]//g" "${BUILD_DIR}/tests.out"
    fi
    printf "\n${BLUE}Test output can be found in:${RESET} ${BUILD_DIR}/tests.out\n"
    printf "${BLUE}Detailed CTest logs can be found in:${RESET} ${BUILD_DIR}/Testing/Temporary/LastTest.log\n\n"
elif [[ "${INTEGRATION_TEST}" == "yes" ]]; then
    reset_coverage_counters
    export COVERAGE_BUILD="${COVERAGE_BUILD}"
    params=""
    if [[ "${DUMP_TEST_ERRORS_STDOUT}" == "yes" ]]; then
        params=" --test-errors-stdout"
    fi
    if [[ "${BUILD_CONFIG}" == "debug" ]]; then
        params="${params} --debug"
    fi

    if [[ "${SAN_BUILD}" == "address" ]]; then
        params="${params} --asan"
    fi
    if [[ "${SAN_BUILD}" == "thread" ]]; then
        params="${params} --tsan"
    fi

    if [ ! -z "${TEST_PATTERN}" ]; then
        echo ""
        LOG_WARNING " ** TEST_PATTERN is found, skipping Abseil based integration tests **"
        echo ""
    else
        # Abseil based tests do not support filtering tests based on "-k" flag
        # so when the TEST_PATTERN env variable is found, skip Abseil based tests
        absl_params="${params}"
        if [[ -n "${PARALLEL_WORKERS}" ]]; then
            absl_params="${absl_params} --parallel=${PARALLEL_WORKERS}"
        fi
        export MODULE_PATH=${BUILD_DIR}/libsearch.${MODULE_EXT}
        pushd testing/integration >/dev/null
        ./run.sh ${absl_params} || EXIT_CODE=1
        popd >/dev/null
    fi

    # Run OSS integration tests
    if [[ ${EXIT_CODE} -ne 0 ]]; then
        echo ""
        LOG_ERROR " ** Abseil based integration tests failed, skipping OSS integration tests **"
        echo ""
    else
        pushd integration >/dev/null
        if [[ "${TEST_PATTERN}" == "oss" ]]; then
            TEST_PATTERN=""
        fi
        export TEST_PATTERN=${TEST_PATTERN}
        export INTEG_RETRIES=${INTEG_RETRIES}
        export MODULE_PATH=${BUILD_DIR}/libsearch.${MODULE_EXT}
        integ_params="${params}"
        if [[ -n "${PARALLEL_WORKERS}" ]]; then
            integ_params="${integ_params} --parallel=${PARALLEL_WORKERS}"
        fi
        # Run will run ASan or normal tests based on the environment variable SAN_BUILD
        ./run.sh ${integ_params} || EXIT_CODE=1
        popd >/dev/null
    fi
fi

END_TIME=$(date +%s)
TEST_RUNTIME=$((END_TIME - START_TIME))
if [[ "${INTEGRATION_TEST}" == "yes" ]]; then
    printf "\n${GREEN}Total integration tests execution time: %dm %ds (${TEST_RUNTIME}s)${RESET}\n\n" $((TEST_RUNTIME / 60)) $((TEST_RUNTIME % 60))
elif [ -n "${RUN_TEST}" ]; then
    printf "\n${GREEN}Unit tests execution time: %dm %ds (${TEST_RUNTIME}s)${RESET}\n\n" $((TEST_RUNTIME / 60)) $((TEST_RUNTIME % 60))
fi
exit ${EXIT_CODE}
