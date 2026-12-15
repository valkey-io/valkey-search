#!/bin/bash -e
set -e

INVOCATION_DIR="$(pwd)"
ROOT_DIR=$(readlink -f $(dirname $0))
WORKSPACE_HOME=$(readlink -f ${ROOT_DIR}/../..)

BUILD_CONFIG=release
START_TIME=$(date +%s)
# TEST=all
TEST=vector_search_integration
CLEAN="no"
VALKEY_VERSION="9.2.0-rc2"
VALKEY_JSON_VERSION="unstable"
DUMP_TEST_ERRORS_STDOUT="no"

# Constants
BOLD_PINK='\e[35;1m'
RESET='\e[0m'
GREEN='\e[32;1m'
RED='\e[31;1m'
BLUE='\e[34;1m'
GRAY='\e[90;1m'

echo "Root directory: ${ROOT_DIR}"
echo "WORKSPACE_HOME directory: ${WORKSPACE_HOME}"

function print_usage() {
cat<<EOF
Usage: test.sh [options...]

    --help | -h              Print this help message and exit.
    --clean                  Clean the current build configuration.
    --debug                  Build for debug version.
    --test                   Specify the test name [stability|vector_search_integration]. Default all.
    --test-errors-stdout     When a test fails, dump the captured tests output to stdout.
    --asan                   Build the ASan version of the module.
    --tsan                   Build the TSan version of the module.
    --parallel[=N] | -j[=N]  Run tests in parallel with N workers (default: all CPU cores).

EOF
}
SAN_BUILD="no"
san_suffix=""
function is_valid_parallel_workers() {
    local val="$1"
    [[ "$val" == "auto" || "$val" == "logical" || "$val" =~ ^[0-9]+$ ]]
}

PARALLEL_WORKERS="${PARALLEL_WORKERS:=auto}"
if ! is_valid_parallel_workers "${PARALLEL_WORKERS}"; then
    printf "\n${RED}ERROR: Invalid PARALLEL_WORKERS environment variable: '${PARALLEL_WORKERS}'. Supported values: 0, auto, logical, or positive integer.${RESET}\n\n" >&2
    exit 1
fi
## Parse command line arguments
while [[ $# -gt 0 ]]; do
  case "$1" in
    --clean)
        shift || true
        CLEAN="yes"
        ;;
    --asan)
        shift || true
        SAN_BUILD="address"
        san_suffix="-asan"
        export ASAN_BUILD=1
        ;;
    --tsan)
        shift || true
        SAN_BUILD="thread"
        san_suffix="-tsan"
        export TSAN_BUILD=1
        ;;
    --parallel | -j)
        shift || true
        if [[ $# -gt 0 && ! "$1" =~ ^- ]]; then
            if is_valid_parallel_workers "$1"; then
                PARALLEL_WORKERS="$1"
                shift || true
            else
                printf "\n${RED}ERROR: Invalid value for --parallel: '$1'. Supported values: 0, auto, logical, or positive integer.${RESET}\n\n" >&2
                exit 1
            fi
        else
            PARALLEL_WORKERS="auto"
        fi
        ;;
    --parallel=* | -j=*)
        PARALLEL_WORKERS="${1#*=}"
        shift || true
        if ! is_valid_parallel_workers "${PARALLEL_WORKERS}"; then
            printf "\n${RED}ERROR: Invalid value for --parallel: '${PARALLEL_WORKERS}'. Supported values: 0, auto, logical, or positive integer.${RESET}\n\n" >&2
            exit 1
        fi
        ;;
    --test)
        if [[ $# -lt 2 || "$2" =~ ^- ]]; then
            printf "\n${RED}ERROR: Option --test requires an argument.${RESET}\n\n" >&2
            exit 1
        fi
        TEST="$2"
        shift 2
        ;;
    --test=*)
        TEST="${1#*=}"
        shift || true
        ;;
   --debug)
        shift || true
        BUILD_CONFIG="debug"
        echo "Building in Debug mode"
        ;;
    --test-errors-stdout)
        shift || true
        DUMP_TEST_ERRORS_STDOUT="yes"
        ;;
    --help|-h)
        print_usage
        exit 0
        ;;
    *)
        printf "\n${RED}Unknown argument: $1${RESET}\n\n" >&2
        print_usage
        exit 1
        ;;
    esac
done

export SAN_BUILD
if [[ "${SAN_BUILD}" == "address" ]]; then
    export ASAN_BUILD=1
elif [[ "${SAN_BUILD}" == "thread" ]]; then
    export TSAN_BUILD=1
fi

# Source the common.rc after we setup our environment variables
. ${WORKSPACE_HOME}/scripts/common.rc

if [[ ! "${TEST}" == "stability" ]] && [[ ! "${TEST}" == "vector_search_integration" ]] && [[ ! "${TEST}" == "all" ]]; then
    printf "\n${RED}Invalid test value: ${TEST}${RESET}\n\n" >&2
    print_usage
    exit 1
fi


if [[ "${SAN_BUILD}" != "no" ]]; then
    TEST="vector_search_integration" # for now, we only support this test with sanitizer
    printf "${GREEN}Running integration tests with ${SAN_BUILD} sanitizer support${RESET}\n"
fi

function is_cmake_required() {
    if [ ! -f ${BUILD_DIR}/CTestTestfile.cmake ]; then
        echo "yes"
        return
    fi
    local build_file_lastmodified=$(get_file_last_modified ${ROOT_DIR}/CMakeLists.txt)
    local cmake_cache_modified=$(get_file_last_modified ${BUILD_DIR}/CTestTestfile.cmake)
    if [ ${build_file_lastmodified} -gt ${cmake_cache_modified} ]; then
        echo "yes"
        return
    fi
    local req_file_lastmodified=$(get_file_last_modified ${ROOT_DIR}/requirements.txt)
    if [ ${req_file_lastmodified} -gt ${cmake_cache_modified} ]; then
        echo "yes"
        return
    fi
    echo "no"
}

function configure() {
    printf "Checking if cmake configure is required..."
    RUN_CMAKE=$(is_cmake_required)
    printf "${GREEN}${RUN_CMAKE}${RESET}\n"

    local BUILD_TYPE=$(capitalize_string ${BUILD_CONFIG})

    if [[ "${RUN_CMAKE}" == "yes" ]]; then
        printf "${BOLD_PINK}Running cmake...${RESET}\n"
        mkdir -p ${BUILD_DIR}
        cd $_
        cmake .. -DCMAKE_BUILD_TYPE=${BUILD_TYPE}
        cd ${ROOT_DIR}
    fi
  
    setup_valkey_server
    setup_json_module

    # If the binary is already there, do not rebuild it
    printf "Checking for ${VALKEY_SEARCH_PATH}"
    if [ ! -f "${VALKEY_SEARCH_PATH}" ]; then
        printf "... ${RED}not found${RESET}\n"
        printf "\n${RED} Please build ${VALKEY_SEARCH_PATH} and try again${RESET}\n\n";
        exit 1
    else
        printf "... ${GREEN}found${RESET}\n"
    fi
}

function build() {
    cd ${BUILD_DIR}
    source venv/bin/activate
    if ! python3 -c "import pytest, xdist" 2>/dev/null; then
        pip install -r ${ROOT_DIR}/requirements.txt
    fi
    make
}

function resolve_canonical_path() {
    local p="$1"
    if [[ "${p}" != /* ]]; then
        p="${INVOCATION_DIR}/${p}"
    fi
    if command -v realpath >/dev/null 2>&1; then
        realpath -m -- "${p}" 2>/dev/null && return 0
    fi
    local tail="" cur="${p}"
    while [ ! -d "${cur}" ] && [ "${cur}" != "/" ] && [ "${cur}" != "." ]; do
        local base
        base=$(basename -- "${cur}")
        tail="${base}${tail:+/${tail}}"
        cur=$(dirname -- "${cur}")
    done
    local prefix=""
    if [ -d "${cur}" ]; then
        prefix=$(cd "${cur}" 2>/dev/null && { pwd -P; printf x; } || true)
        prefix="${prefix%x}"
        prefix="${prefix%$'\n'}"
    fi
    local combined="${prefix:+${prefix%/}/${tail}}"
    combined="${combined:-${p}}"
    local IFS='/'
    local -a parts=() stack=()
    local part
    read -r -d '' -a parts < <(printf '%s\0' "${combined}")
    for part in "${parts[@]}"; do
        case "${part}" in
            ""|".") ;;
            "..")
                if [ ${#stack[@]} -gt 0 ]; then
                    stack=("${stack[@]:0:${#stack[@]}-1}")
                fi
                ;;
            *) stack+=("${part}") ;;
        esac
    done
    if [ ${#stack[@]} -eq 0 ]; then
        printf '/\n'
    else
        local out=""
        for part in "${stack[@]}"; do
            out="${out}/${part}"
        done
        printf '%s\n' "${out}"
    fi
}

function paths_overlap() {
    local a="$1"
    local b="$2"
    if [ "${a}" = "${b}" ] || [ "${a}" = "/" ] || [ "${b}" = "/" ]; then
        return 0
    fi
    [[ "${a}" == "${b}/"* ]] || [[ "${b}" == "${a}/"* ]]
}

_CALLER_TEST_TMPDIR="${TEST_TMPDIR:-}"
_CALLER_TEST_UNDECLARED_OUTPUTS_DIR="${TEST_UNDECLARED_OUTPUTS_DIR:-}"
BUILD_DIR_BASENAME=.build-${BUILD_CONFIG}${BUILD_DIR_SUFFIX:-}${san_suffix}
BUILD_DIR=${ROOT_DIR}/${BUILD_DIR_BASENAME}
VALKEY_SEARCH_PATH=${VALKEY_SEARCH_PATH:-${MODULE_PATH:-${MODULE_ROOT}/${BUILD_DIR_BASENAME}/libsearch.${MODULE_EXT}}}

if [[ "${CLEAN}" == "yes" ]]; then
    rm -rf "${BUILD_DIR}"
    exit 0
fi

function validate_caller_dir_root() {
    local var_name="$1"
    local dir_path="$2"
    local cur="${dir_path}"
    if [[ "${cur}" != /* ]]; then
        cur="${INVOCATION_DIR}/${cur}"
    fi
    while [[ "${cur}" == */ && "${cur}" != "/" ]]; do
        cur="${cur%/}"
    done
    while [ "${cur}" != "/" ] && [ "${cur}" != "." ]; do
        if [ -e "${cur}" ] || [ -L "${cur}" ]; then
            if [ ! -d "${cur}" ]; then
                printf "\n${RED}ERROR: %s ('%s') cannot be used because '%s' exists and is not a directory.${RESET}\n\n" \
                    "${var_name}" "${dir_path}" "${cur}" >&2
                return 1
            fi
            return 0
        fi
        cur=$(dirname -- "${cur}")
    done
}

# Reject newlines/CR, dangling symlinks, and Valkey glob characters before
# command substitution strips trailing newlines or realpath resolves symlinks,
# and again after canonicalizing.
for _caller_var in TEST_TMPDIR TEST_UNDECLARED_OUTPUTS_DIR; do
    _caller_val_name="_CALLER_${_caller_var}"
    if [[ "${!_caller_val_name}" == *$'\n'* || "${!_caller_val_name}" == *$'\r'* ]]; then
        printf "\n${RED}ERROR: %s must not contain newline or carriage-return characters.${RESET}\n\n" \
            "${_caller_var}" >&2
        exit 1
    fi
    if [ -n "${!_caller_val_name}" ]; then
        validate_caller_dir_root "${_caller_var}" "${!_caller_val_name}" || exit 1
    fi
done
if [ -n "${_CALLER_TEST_TMPDIR}" ]; then
    _CALLER_TEST_TMPDIR=$(resolve_canonical_path "${_CALLER_TEST_TMPDIR}"; printf x)
    _CALLER_TEST_TMPDIR="${_CALLER_TEST_TMPDIR%x}"
    _CALLER_TEST_TMPDIR="${_CALLER_TEST_TMPDIR%$'\n'}"
fi
if [ -n "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}" ]; then
    _CALLER_TEST_UNDECLARED_OUTPUTS_DIR=$(resolve_canonical_path "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}"; printf x)
    _CALLER_TEST_UNDECLARED_OUTPUTS_DIR="${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR%x}"
    _CALLER_TEST_UNDECLARED_OUTPUTS_DIR="${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR%$'\n'}"
fi
if [ -n "${_CALLER_TEST_TMPDIR}" ] && [ -n "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}" ]; then
    if paths_overlap "${_CALLER_TEST_TMPDIR}" "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}"; then
        printf "\n${RED}ERROR: TEST_TMPDIR ('%s') and TEST_UNDECLARED_OUTPUTS_DIR ('%s') must not be equal or overlap.${RESET}\n\n" \
            "${_CALLER_TEST_TMPDIR}" "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}" >&2
        exit 1
    fi
fi
# Valkey expands '[', '*', and '?' in a config file path as a glob, so a
# server started from such a directory loads no config.
for _caller_var in TEST_TMPDIR TEST_UNDECLARED_OUTPUTS_DIR; do
    _caller_val_name="_CALLER_${_caller_var}"
    if [ -n "${!_caller_val_name}" ]; then
        if [[ "${!_caller_val_name}" == *[][*?]* ]] || [[ "${!_caller_val_name}" == *$'\n'* || "${!_caller_val_name}" == *$'\r'* ]]; then
            printf "\n${RED}ERROR: %s ('%s') must not contain '[', ']', '*', '?', or newline characters.${RESET}\n\n" \
                "${_caller_var}" "${!_caller_val_name}" >&2
            exit 1
        fi
        validate_caller_dir_root "${_caller_var}" "${!_caller_val_name}" || exit 1
    fi
done
unset _caller_var _caller_val_name

if [[ "${SAN_BUILD}" != "no" ]]; then
    validate_sanitizer_options || exit 1
fi

_OWNED_TEST_TMPDIR=""
_OWNED_TEST_OUTPUT_DIR=""
TEST_TMPDIR=""

function cleanup() {
    local exit_code=$1
    printf "Cleanup before exit..."
    if [ -n "${TEST_TMPDIR:-}" ]; then
        pkill -9 -f "valkey-server.*$(ere_escape "${TEST_TMPDIR}")" 2>/dev/null || true
    fi
    deactivate >/dev/null 2>&1 || true
    if [ -n "${san_marker:-}" ]; then
        rm -f -- "${san_marker}"
    fi
    if [ "${exit_code}" -eq 0 ]; then
        if [ -z "${_CALLER_TEST_TMPDIR}" ] && [ -n "${_OWNED_TEST_TMPDIR:-}" ]; then
            rm -rf -- "${_OWNED_TEST_TMPDIR}"
        fi
        if [ -z "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}" ] && [ -n "${_OWNED_TEST_OUTPUT_DIR:-}" ]; then
            rm -rf -- "${_OWNED_TEST_OUTPUT_DIR}"
        fi
    fi
    cd "${ROOT_DIR}"
    printf "${GREEN}done${RESET}\n"
    if [[ $exit_code -ne 0 ]]; then
        printf "${RED}Script exit with error code ${exit_code}${RESET}\n"
    else
        printf "${GREEN}Script completed successfully${RESET}\n"
    fi
}

# Ensure cleanup runs once on exit. INT and TERM exit non-zero so a cancelled
# run keeps its owned logs; only a successful run removes them.
trap 'exit_code=$?; cleanup ${exit_code}; exit $exit_code' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [ -n "${_CALLER_TEST_TMPDIR}" ]; then
    mkdir -p "${_CALLER_TEST_TMPDIR}"
    TEST_TMPDIR=$(mktemp -d "${_CALLER_TEST_TMPDIR}/run.XXXXXX")
else
    mkdir -p "${BUILD_DIR}"
    TEST_TMPDIR=$(mktemp -d "${BUILD_DIR}/stest-tmp.XXXXXX")
fi
_OWNED_TEST_TMPDIR="${TEST_TMPDIR}"
export TEST_TMPDIR
if [[ "${SAN_BUILD}" != "no" ]]; then
    scope_sanitizer_log_paths "$(basename -- "${TEST_TMPDIR}")"
fi

# Early sanity check for required external CLI binaries
missing=()
if ! command -v memtier_benchmark &>/dev/null; then
    missing+=("memtier_benchmark")
fi
if ! command -v python3 &>/dev/null; then
    missing+=("python3")
fi
if ! command -v cmake &>/dev/null; then
    missing+=("cmake")
fi
if [[ ${#missing[@]} -gt 0 ]]; then
    printf "\n${RED}ERROR: Missing required CLI binaries for integration tests:${RESET}\n" >&2
    for tool in "${missing[@]}"; do
        printf "  ${RED}- %s${RESET}\n" "${tool}" >&2
    done
    printf "\n${YELLOW}Note: It is strongly recommended to run within the repository devcontainer where all dependencies are pre-installed:${RESET}\n" >&2
    printf "    ${GREEN}.devcontainer/run_in_docker.sh ./build.sh --run-integration-tests${RESET}\n\n" >&2
    exit 1
fi

configure
build

export MEMTIER_PATH=memtier_benchmark
export VALKEY_SEARCH_PATH="${VALKEY_SEARCH_PATH}"
if [ -n "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}" ]; then
    # Write into a fresh per-run child so the sanitizer scan below never sees
    # logs left by earlier or concurrent runs. The caller's directory and its
    # existing files are kept.
    mkdir -p "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}"
    TEST_UNDECLARED_OUTPUTS_DIR=$(mktemp -d "${_CALLER_TEST_UNDECLARED_OUTPUTS_DIR}/run.XXXXXX")
else
    mkdir -p "${BUILD_DIR}"
    TEST_UNDECLARED_OUTPUTS_DIR=$(mktemp -d "${BUILD_DIR}/stest-output.XXXXXX")
    _OWNED_TEST_OUTPUT_DIR="${TEST_UNDECLARED_OUTPUTS_DIR}"
fi
export TEST_UNDECLARED_OUTPUTS_DIR

print_environment_var VALKEY_SERVER_PATH "${VALKEY_SERVER_PATH}"
print_environment_var VALKEY_CLI_PATH "${VALKEY_CLI_PATH}"
print_environment_var MEMTIER_PATH "${MEMTIER_PATH}"
print_environment_var VALKEY_SEARCH_PATH "${VALKEY_SEARCH_PATH}"
print_environment_var VALKEY_JSON_PATH "${VALKEY_JSON_PATH}"
print_environment_var TEST_UNDECLARED_OUTPUTS_DIR "${TEST_UNDECLARED_OUTPUTS_DIR}"
print_environment_var TEST_TMPDIR "${TEST_TMPDIR}"

if [ -n "${TEST_TMPDIR:-}" ]; then
    pkill -9 -f "valkey-server.*$(ere_escape "${TEST_TMPDIR}")" 2>/dev/null || true
fi

# Ensure virtual environment is active
if [ -f "${BUILD_DIR}/venv/bin/activate" ]; then
    source "${BUILD_DIR}/venv/bin/activate"
fi

PARALLEL_WORKERS="${PARALLEL_WORKERS:=auto}"
if [ -n "${PARALLEL_WORKERS}" ] && [ "${PARALLEL_WORKERS}" != "0" ] && [ "${PARALLEL_WORKERS}" != "1" ]; then
    if [ "${PARALLEL_WORKERS}" == "auto" ] || [ "${PARALLEL_WORKERS}" == "logical" ]; then
        PARALLEL_WORKERS=$(num_proc)
        if [ ${PARALLEL_WORKERS} -gt 32 ]; then
            PARALLEL_WORKERS=32
        elif [ ${PARALLEL_WORKERS} -lt 1 ]; then
            PARALLEL_WORKERS=1
        fi
    fi
fi

ALL_FILES="vector_search_integration_test.py stability_test.py"

# Reports redirected by a caller log_path are found by age relative to this
# marker, so the scan only sees reports written during this run.
san_marker=""
if [[ "${SAN_BUILD}" != "no" ]]; then
    san_marker=$(mktemp "${BUILD_DIR}/san-start.XXXXXX")
fi

if [ -n "${PARALLEL_WORKERS}" ] && [ "${PARALLEL_WORKERS}" != "0" ] && [ "${PARALLEL_WORKERS}" != "1" ]; then
    XDIST_ARGS="-n ${PARALLEL_WORKERS} --dist=load"
    echo "Running integration tests in parallel with ${PARALLEL_WORKERS} workers"
    if [[ "${TEST}" == "all" ]]; then
        python3 -m pytest ${XDIST_ARGS} -rfE -v "${ROOT_DIR}/vector_search_integration_test.py" "${ROOT_DIR}/stability_test.py"
    else
        python3 -m pytest ${XDIST_ARGS} -rfE -v "${ROOT_DIR}/${TEST}_test.py"
    fi
else
    if [[ "${TEST}" == "all" ]]; then
        for file in $ALL_FILES; do
            python3 "${ROOT_DIR}/${file}"
        done
    else
        python3 "${ROOT_DIR}/${TEST}_test.py"
    fi
fi

if [[ "${SAN_BUILD}" != "no" || "${COVERAGE_BUILD:-no}" == "yes" ]]; then
    printf "Checking for errors...\n"
    # Terminate valkey-server so sanitizer/coverage logs are flushed
    if [ -n "${TEST_TMPDIR:-}" ]; then
        pkill -f "valkey-server.*$(ere_escape "${TEST_TMPDIR}")" 2>/dev/null || true
    fi
    # Wait for 3 seconds making sure the processes terminated
    sleep 3
    if [[ "${SAN_BUILD}" != "no" ]]; then
        san_files=()
        san_list=$(mktemp "${BUILD_DIR}/san-logs.XXXXXX")
        if ! find "${TEST_UNDECLARED_OUTPUTS_DIR}" -name "*_stdout.txt" ! -name "valkey_cli_stdout.txt" -print0 > "${san_list}"; then
            rm -f -- "${san_list}"
            printf "${RED}ERROR: Could not list sanitizer logs under '%s'.${RESET}\n" "${TEST_UNDECLARED_OUTPUTS_DIR}" >&2
            exit 1
        fi
        if ! find_redirected_sanitizer_reports "${san_marker}" >> "${san_list}"; then
            rm -f -- "${san_list}"
            exit 1
        fi
        while IFS= read -r -d '' san_file; do
            san_files+=("${san_file}")
        done < "${san_list}"
        rm -f -- "${san_list}"
        if [ ${#san_files[@]} -gt 0 ]; then
            check_for_san_errors "${san_files[@]}"
        fi
    fi
    if [[ "${COVERAGE_BUILD:-no}" == "yes" ]]; then
        cov_files=()
        cov_list=$(mktemp "${BUILD_DIR}/cov-logs.XXXXXX")
        if ! find "${TEST_UNDECLARED_OUTPUTS_DIR}" -type f \( -name "*_stdout.txt" -o -name "*_stderr.txt" -o -name "*.log" \) -print0 > "${cov_list}"; then
            rm -f -- "${cov_list}"
            printf "${RED}ERROR: Could not list coverage logs under '%s'.${RESET}\n" "${TEST_UNDECLARED_OUTPUTS_DIR}" >&2
            exit 1
        fi
        while IFS= read -r -d '' cov_file; do
            cov_files+=("${cov_file}")
        done < "${cov_list}"
        rm -f -- "${cov_list}"
        if [ ${#cov_files[@]} -gt 0 ]; then
            check_for_coverage_errors "${cov_files[@]}"
        fi
    fi
fi

END_TIME=$(date +%s)
TEST_RUNTIME=$((END_TIME - START_TIME))
printf "\n${GREEN}Integration tests execution time: %dm %ds (${TEST_RUNTIME}s)${RESET}\n\n" $((TEST_RUNTIME / 60)) $((TEST_RUNTIME % 60))
