#!/bin/bash -e
set -e

# CI verification always runs with the canonical verify profile (LTO enabled).
export VALKEY_SEARCH_BUILD_PROFILE=verify
# Preserve CI CCACHE_DIR direct mode in Docker workflows that set CCACHE_DIR without CI=true.
export CI="${CI:-true}"

INVOCATION_DIR="$(pwd)"
CI_DIR=$(readlink -f "$(dirname "$0")")
ROOT_DIR=$(readlink -f "${CI_DIR}/..")
BUILD_SH_ARGS=()
WGET="wget -q"
HOSTADDR="https://github.com/valkey-io/valkey-search/releases/download/1.0.0-rc1"

function resolve_canonical_path() {
    local p="$1"
    if [[ "${p}" != /* ]]; then
        p="${INVOCATION_DIR}/${p}"
    fi
    if command -v realpath >/dev/null 2>&1; then
        realpath -m -- "${p}" 2>/dev/null && return 0
    fi
    # Portable fallback without GNU realpath -m: walk component by component,
    # resolving every existing component physically before collapsing '..'.
    local IFS='/'
    local -a parts=()
    local part cur="/" next resolved
    read -r -d '' -a parts < <(printf '%s\0' "${p}")
    for part in "${parts[@]}"; do
        case "${part}" in
            ""|".") ;;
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
                        printf '%s\n' "${resolved}"
                        return 1
                    fi
                    cur="${resolved:-/}"
                elif [ -e "${next}" ] && command -v readlink >/dev/null 2>&1 && resolved=$(readlink -f -- "${next}" 2>/dev/null && printf x); then
                    resolved="${resolved%x}"
                    resolved="${resolved%$'\n'}"
                    if [[ "${resolved}" == *$'\n'* || "${resolved}" == *$'\r'* ]]; then
                        printf '%s\n' "${resolved}"
                        return 1
                    fi
                    cur="${resolved:-/}"
                else
                    cur="${next}"
                fi
                ;;
        esac
    done
    printf '%s\n' "${cur}"
}

function is_strict_ancestor_path() {
    local parent="$1"
    local child="$2"
    if [ "${parent}" = "${child}" ]; then
        return 1
    fi
    if [ "${parent}" = "/" ]; then
        return 0
    fi
    [[ "${child}" == "${parent}/"* ]]
}

# Constants
RESET='\e[0m'
GREEN='\e[32;1m'
RED='\e[31;1m'

BUILD_CONFIG="release"
san_suffix=""
coverage_suffix=""
INTEGRATION_OUTPUT=""
UNITTEST_OUTPUT=""
## Search for --asan/--tsan/--debug/--coverage
while [ $# -gt 0 ]
do
    arg=$1
    case $arg in
    --debug)
        BUILD_CONFIG="debug"
        BUILD_SH_ARGS+=("$arg")
        shift || true
        echo "Building in debug mode"
        ;;
    --asan)
        SAN_BUILD="address"
        BUILD_SH_ARGS+=("$arg")
        shift || true
        san_suffix="-asan"
        echo "Building with ASAN enabled"
        ;;
    --tsan)
        SAN_BUILD="thread"
        BUILD_SH_ARGS+=("$arg")
        shift || true
        san_suffix="-tsan"
        echo "Building with TSAN enabled"
        ;;
    --coverage)
        coverage_suffix="-coverage"
        BUILD_SH_ARGS+=("$arg")
        shift || true
        echo "Building with coverage enabled"
        ;;
    --integration-output=*)
        INTEGRATION_OUTPUT="${arg#*=}"
        shift || true
        echo "Integration Test Output Directory: ${INTEGRATION_OUTPUT}"
        ;;
    --unittest-output=*)
        UNITTEST_OUTPUT="${arg#*=}"
        shift || true
        echo "Unit Test Output Directory: ${UNITTEST_OUTPUT}"
        ;;
    --skip-prepare-env)
        SKIP_PREPARE_ENV="1"
        shift || true
        ;;
    --fast|--fast=*)
        echo "ERROR: ci/build_ubuntu.sh runs the verify profile and does not support --fast. Use ./build.sh --fast directly for local development." >&2
        exit 1
        ;;
    *)
        BUILD_SH_ARGS+=("$arg")
        shift || true
        ;;
    esac
done

for _ci_path_var in INTEGRATION_OUTPUT UNITTEST_OUTPUT LOGS_DIR TEST_UNDECLARED_OUTPUTS_DIR TEST_TMPDIR; do
    if [[ "${!_ci_path_var:-}" == *$'\n'* || "${!_ci_path_var:-}" == *$'\r'* ]]; then
        echo "ERROR: ${_ci_path_var} must not contain newline or carriage-return characters." >&2
        exit 1
    fi
done
unset _ci_path_var

function _resolve_ci_path_var() {
    local var_name="$1"
    local val="${!var_name:-}"
    [ -n "${val}" ] || return 0
    local resolved
    resolved=$(resolve_canonical_path "${val}"; printf x)
    resolved="${resolved%x}"
    resolved="${resolved%$'\n'}"
    if [[ "${resolved}" == *$'\n'* || "${resolved}" == *$'\r'* ]]; then
        echo "ERROR: ${var_name} resolves to a path containing newline or carriage-return characters." >&2
        exit 1
    fi
    printf -v "${var_name}" '%s' "${resolved}"
}

if [ -n "${INTEGRATION_OUTPUT}" ]; then
    _resolve_ci_path_var INTEGRATION_OUTPUT
    # Collection replaces fixed children of this directory, so refuse roots
    # that hold unrelated data under those names or are not directories.
    if [ "${INTEGRATION_OUTPUT}" = "/" ] || { [ -n "${HOME:-}" ] && [ "${INTEGRATION_OUTPUT}" = "$(resolve_canonical_path "${HOME}")" ]; }; then
        echo "ERROR: --integration-output must not be '/' or HOME; use a dedicated directory." >&2
        exit 1
    fi
    if [ -e "${INTEGRATION_OUTPUT}" ] && [ ! -d "${INTEGRATION_OUTPUT}" ]; then
        echo "ERROR: --integration-output ('${INTEGRATION_OUTPUT}') exists and is not a directory." >&2
        exit 1
    fi
fi
if [ -n "${UNITTEST_OUTPUT}" ]; then
    _resolve_ci_path_var UNITTEST_OUTPUT
fi
if [ -n "${LOGS_DIR:-}" ]; then
    _resolve_ci_path_var LOGS_DIR
    export LOGS_DIR
fi
if [ -n "${TEST_UNDECLARED_OUTPUTS_DIR:-}" ]; then
    _resolve_ci_path_var TEST_UNDECLARED_OUTPUTS_DIR
    export TEST_UNDECLARED_OUTPUTS_DIR
fi
if [ -n "${TEST_TMPDIR:-}" ]; then
    _resolve_ci_path_var TEST_TMPDIR
    export TEST_TMPDIR
fi


function LOG_INFO() {
    printf "${GREEN}INFO ${RESET} $1\n"
}

function LOG_ERROR() {
    printf "${RED}ERROR${RESET} $1\n"
}

# Marks a directory written by save_integration_output.
COLLECTED_MARKER=".valkey-search-collected"
_CI_ACTIVE_STAGE_DIR=""

function is_empty_dir() {
    local dir="$1"
    [ -d "${dir}" ] && [ ! -L "${dir}" ] && [ -r "${dir}" ] || return 1
    local first
    first=$(find "${dir}" -mindepth 1 -maxdepth 1 -print -quit 2>/dev/null) || return 1
    [ -z "${first}" ]
}

function validate_collection_destination() {
    local dst="$1"
    if [ -e "${dst}" ] && [ ! -L "${dst}" ] && [ ! -f "${dst}/${COLLECTED_MARKER}" ] && ! is_empty_dir "${dst}"; then
        # Replace only what an earlier collection wrote (or an empty dir); never unrelated data.
        LOG_ERROR "Refusing artifact collection: '${dst}' exists and was not written by an earlier collection. Remove it or use a dedicated --integration-output directory."
        return 1
    fi
    return 0
}

if [ -n "${INTEGRATION_OUTPUT}" ]; then
    for _ci_dst_name in valkey-test-framework output tmp; do
        validate_collection_destination "${INTEGRATION_OUTPUT%/}/${_ci_dst_name}" || exit 1
    done
    unset _ci_dst_name
    _ci_out_root="${INTEGRATION_OUTPUT%/}"
    _ci_out_fw="${_ci_out_root}/valkey-test-framework"
    _ci_out_stest="${_ci_out_root}/output"
    _ci_out_tmp="${_ci_out_root}/tmp"
    for _ci_chk_other in "${_ci_out_stest}" "${_ci_out_tmp}"; do
        if [ -n "${LOGS_DIR:-}" ] && { [ "${LOGS_DIR}" = "${_ci_chk_other}" ] || is_strict_ancestor_path "${_ci_chk_other}" "${LOGS_DIR}"; }; then
            LOG_ERROR "LOGS_DIR ('${LOGS_DIR}') overlaps another collection destination ('${_ci_chk_other}')." >&2
            exit 1
        fi
    done
    for _ci_chk_other in "${_ci_out_fw}" "${_ci_out_tmp}"; do
        if [ -n "${TEST_UNDECLARED_OUTPUTS_DIR:-}" ] && { [ "${TEST_UNDECLARED_OUTPUTS_DIR}" = "${_ci_chk_other}" ] || is_strict_ancestor_path "${_ci_chk_other}" "${TEST_UNDECLARED_OUTPUTS_DIR}"; }; then
            LOG_ERROR "TEST_UNDECLARED_OUTPUTS_DIR ('${TEST_UNDECLARED_OUTPUTS_DIR}') overlaps another collection destination ('${_ci_chk_other}')." >&2
            exit 1
        fi
    done
    for _ci_chk_other in "${_ci_out_fw}" "${_ci_out_stest}"; do
        if [ -n "${TEST_TMPDIR:-}" ] && { [ "${TEST_TMPDIR}" = "${_ci_chk_other}" ] || is_strict_ancestor_path "${_ci_chk_other}" "${TEST_TMPDIR}"; }; then
            LOG_ERROR "TEST_TMPDIR ('${TEST_TMPDIR}') overlaps another collection destination ('${_ci_chk_other}')." >&2
            exit 1
        fi
    done
    unset _ci_out_root _ci_out_fw _ci_out_stest _ci_out_tmp _ci_chk_other
fi

function get_deb_suffix() {
    local ARCH=""
    local uname_m=$(uname -m)
    if [[ "${uname_m}" == "x86_64" ]]; then
        ARCH="amd64"
    else
        ARCH="arm64"
    fi

    if [ ! -f /usr/bin/lsb_release ]; then
        DISTRO="linux"
    else
        CODENAME=$(lsb_release -c|cut -d":" -f2)
        DISTRO_ID=$(lsb_release -i|cut -d":" -f2)
        CODENAME=${CODENAME#[$'\r\t\n ']}
        DISTRO_ID=${DISTRO_ID#[$'\r\t\n ']}
        DISTRO=${DISTRO_ID}-${CODENAME}
        DISTRO=$(echo "$DISTRO" | tr '[:upper:]' '[:lower:]')
    fi
    echo valkey-search-deps-${DISTRO}${san_suffix}-${ARCH}.deb
}

function download_deb() {
    local deb_package=$1
    LOG_INFO "Downloading ${HOSTADDR}/${deb_package}"
    ${WGET} ${HOSTADDR}/${deb_package} -O ${ROOT_DIR}/debs/${deb_package}
}

# Prepare the environment before getting started
function prepare_env() {
    local deb_package=$(get_deb_suffix)
    if [ ! -d /opt/valkey-search-deps${san_suffix}/ ]; then
        # Fetch the deb from github
        download_deb ${deb_package}
        LOG_INFO "Installing ${ROOT_DIR}/debs/${deb_package}"
        sudo dpkg -i ${ROOT_DIR}/debs/${deb_package}
    else
        LOG_INFO "Debian file: '${deb_package}' is already installed"
    fi
}

_CI_OWNED_LOGS_DIR=""
_CI_OWNED_TEST_OUTPUT_DIR=""
_CI_OWNED_TEST_TMPDIR=""
# Exact directories this run's tests write to; the collector copies only these.
_CI_COLLECT_LOGS_DIR=""
_CI_COLLECT_TEST_OUTPUT_DIR=""
_CI_COLLECT_TEST_TMPDIR=""

# Print the directory a runner should write to for one artifact source.
# Without a caller value, or when the caller root is the collection destination
# itself, stage under the default base so older files stay out of the bundle
# and collection always writes its marker. With any other caller root, create a
# new child under it.
function make_run_dir() {
    local caller="$1" base="$2" prefix="$3" dst="$4"
    if [ -z "${caller}" ] || [ "${caller}" = "${dst}" ]; then
        mkdir -p -- "${base}" && mktemp -d "${base}/${prefix}.XXXXXX"
    else
        mkdir -p -- "${caller}" && mktemp -d "${caller}/ci.XXXXXX"
    fi
}

# Save integration test artifacts and logs to INTEGRATION_OUTPUT
function save_integration_output() {
    echo "Saving integration test output to ${INTEGRATION_OUTPUT}"
    mkdir -p -- "${INTEGRATION_OUTPUT}" || return 1
    local artifacts_dir="${ROOT_DIR}/.build-${BUILD_CONFIG}${BUILD_DIR_SUFFIX:-}${san_suffix}${coverage_suffix}"
    local third_party_dir="${ROOT_DIR}/.build-release${BUILD_DIR_SUFFIX:-}${san_suffix}"
    local status=0
    echo "Saving build artifacts from ${artifacts_dir}"
    if [ -f "${artifacts_dir}/valkey-json/build/src/libjson.so" ]; then
        cp -- "${artifacts_dir}/valkey-json/build/src/libjson.so" "${INTEGRATION_OUTPUT}" || status=1
    elif [ -f "${third_party_dir}/valkey-json/build/src/libjson.so" ]; then
        cp -- "${third_party_dir}/valkey-json/build/src/libjson.so" "${INTEGRATION_OUTPUT}" || status=1
    else
        LOG_ERROR "Missing module artifact: libjson.so"
        status=1
    fi
    if [ -f "${artifacts_dir}/valkey-server/.build-${BUILD_CONFIG}/bin/valkey-server" ]; then
        cp -- "${artifacts_dir}/valkey-server/.build-${BUILD_CONFIG}/bin/valkey-server" "${INTEGRATION_OUTPUT}" || status=1
    elif [ -f "${third_party_dir}/valkey-server/.build-release/bin/valkey-server" ]; then
        cp -- "${third_party_dir}/valkey-server/.build-release/bin/valkey-server" "${INTEGRATION_OUTPUT}" || status=1
    else
        LOG_ERROR "Missing artifact: valkey-server"
        status=1
    fi
    if [ -f "${artifacts_dir}/libsearch.so" ]; then
        cp -- "${artifacts_dir}/libsearch.so" "${INTEGRATION_OUTPUT}" || status=1
    else
        LOG_ERROR "Missing module artifact: ${artifacts_dir}/libsearch.so"
        status=1
    fi
    local integ_out_canon
    integ_out_canon=$(resolve_canonical_path "${INTEGRATION_OUTPUT}")
    # Sweep orphaned hidden staging directories left by an earlier interrupted collection,
    # skipping any stage owned by a still-running collector PID.
    local stale_name stale_stage stage_rest stage_pid
    for stale_name in valkey-test-framework output tmp; do
        for stale_stage in "${integ_out_canon%/}/.${stale_name}.stage."*; do
            [ -d "${stale_stage}" ] && [ ! -L "${stale_stage}" ] || continue
            stage_rest="${stale_stage##*.stage.}"
            stage_pid="${stage_rest%%.*}"
            if [[ "${stage_rest}" == *.* && "${stage_pid}" =~ ^[0-9]+$ ]] && { kill -0 "${stage_pid}" 2>/dev/null || [ -d "/proc/${stage_pid}" ]; }; then
                continue
            fi
            if [ -f "${stale_stage}/${COLLECTED_MARKER}" ] || is_empty_dir "${stale_stage}"; then
                rm -rf -- "${stale_stage}" || true
            fi
        done
    done
    # Keep names, sources, and destinations in parallel arrays so paths that
    # contain delimiter characters stay intact.
    local -a candidate_names=(LOGS_DIR TEST_UNDECLARED_OUTPUTS_DIR TEST_TMPDIR)
    local -a candidate_srcs=("${_CI_COLLECT_LOGS_DIR:-}" "${_CI_COLLECT_TEST_OUTPUT_DIR:-}" "${_CI_COLLECT_TEST_TMPDIR:-}")
    local -a candidate_dst_names=(valkey-test-framework output tmp)
    local -a active_names=() active_srcs=() active_dsts=() active_dst_names=() active_skips=()
    local k candidate_src candidate_dst
    for ((k = 0; k < ${#candidate_names[@]}; k++)); do
        candidate_src="${candidate_srcs[$k]}"
        # The destination is always a direct child of the canonical output
        # root. Never resolve it: an existing symlink there must be replaced,
        # not followed, so collection cannot delete data outside the root.
        candidate_dst="${integ_out_canon%/}/${candidate_dst_names[$k]}"
        if [ -n "${candidate_src}" ] && [ -d "${candidate_src}" ]; then
            active_names+=("${candidate_names[$k]}")
            active_srcs+=("$(resolve_canonical_path "${candidate_src}")")
            active_dsts+=("${candidate_dst}")
            active_dst_names+=("${candidate_dst_names[$k]}")
            active_skips+=(0)
        fi
    done

    local i j src_i dst_i src_j
    for ((i = 0; i < ${#active_srcs[@]}; i++)); do
        src_i="${active_srcs[$i]}"
        dst_i="${active_dsts[$i]}"
        if [ "${src_i}" = "${dst_i}" ]; then
            active_skips[$i]=1
        elif is_strict_ancestor_path "${src_i}" "${dst_i}" || is_strict_ancestor_path "${dst_i}" "${src_i}"; then
            LOG_ERROR "Refusing artifact collection: ${active_names[$i]} ('${src_i}') overlaps destination '${dst_i}'."
            return 1
        elif ! validate_collection_destination "${dst_i}"; then
            return 1
        fi
        for ((j = 0; j < ${#active_srcs[@]}; j++)); do
            if [ "$i" -eq "$j" ]; then
                continue
            fi
            src_j="${active_srcs[$j]}"
            if [ "${dst_i}" = "${src_j}" ] || is_strict_ancestor_path "${dst_i}" "${src_j}"; then
                LOG_ERROR "Refusing artifact collection: destination '${dst_i}' would overwrite or delete ${active_names[$j]} ('${src_j}')."
                return 1
            fi
        done
    done

    echo "Results Directory is ${LOGS_DIR:-}"
    echo "Stest Output Directory is ${TEST_UNDECLARED_OUTPUTS_DIR:-}"
    echo "Stest Tmp Directory is ${TEST_TMPDIR:-}"
    for ((i = 0; i < ${#active_srcs[@]}; i++)); do
        src_i="${active_srcs[$i]}"
        dst_i="${active_dsts[$i]}"
        if [ "${active_skips[$i]}" -eq 1 ]; then
            echo "${active_names[$i]} is already at destination '${dst_i}'; skipping copy."
            continue
        fi
        # Stage the copy with its ownership marker in a sibling temp dir first
        # so the published destination never exists unmarked.
        local stage_parent stage_dir
        stage_parent=$(dirname -- "${dst_i}")
        stage_dir=$(mktemp -d "${stage_parent}/.${active_dst_names[$i]}.stage.$$.XXXXXX") || {
            if [ -d "${dst_i}" ] && [ ! -L "${dst_i}" ] && [ -f "${dst_i}/${COLLECTED_MARKER}" ]; then
                rm -rf -- "${dst_i}" || true
                LOG_ERROR "Could not create staging directory for '${dst_i}'; removed stale collected destination."
            else
                LOG_ERROR "Could not create staging directory for '${dst_i}'."
            fi
            status=1
            continue
        }
        _CI_ACTIVE_STAGE_DIR="${stage_dir}"
        chmod 0755 "${stage_dir}" || true
        if ! : > "${stage_dir}/${COLLECTED_MARKER}" \
            || ! cp -r -P -- "${src_i}/." "${stage_dir}/" \
            || ! rm -f -- "${stage_dir}/${COLLECTED_MARKER}" \
            || ! : > "${stage_dir}/${COLLECTED_MARKER}"; then
            rm -rf -- "${stage_dir}"
            _CI_ACTIVE_STAGE_DIR=""
            if [ -d "${dst_i}" ] && [ ! -L "${dst_i}" ] && [ -f "${dst_i}/${COLLECTED_MARKER}" ]; then
                rm -rf -- "${dst_i}" || true
                LOG_ERROR "Could not stage '${dst_i}' from ${active_names[$i]} ('${src_i}'); removed stale collected destination."
            else
                LOG_ERROR "Could not stage '${dst_i}' from ${active_names[$i]} ('${src_i}')."
            fi
            status=1
            continue
        fi
        # Use atomic rmdir for an empty unmarked destination; use rm -rf for a
        # symlink (removes only the link itself) or a marked prior collection.
        local rm_failed=0
        if [ -d "${dst_i}" ] && [ ! -L "${dst_i}" ] && [ ! -f "${dst_i}/${COLLECTED_MARKER}" ]; then
            if ! rmdir -- "${dst_i}" || [ -e "${dst_i}" ] || [ -L "${dst_i}" ]; then
                rm_failed=1
            fi
        elif ! rm -rf -- "${dst_i}" || [ -e "${dst_i}" ] || [ -L "${dst_i}" ]; then
            rm_failed=1
        fi
        if [ "${rm_failed}" -ne 0 ]; then
            rm -rf -- "${stage_dir}"
            _CI_ACTIVE_STAGE_DIR=""
            LOG_ERROR "Could not remove destination '${dst_i}'; keeping ${active_names[$i]} ('${src_i}') and skipping its copy."
            status=1
            continue
        fi
        if [ -e "${dst_i}" ] || [ -L "${dst_i}" ] || ! mv -T -- "${stage_dir}" "${dst_i}"; then
            rm -rf -- "${stage_dir}"
            _CI_ACTIVE_STAGE_DIR=""
            LOG_ERROR "Could not publish staged destination '${dst_i}'."
            status=1
            continue
        fi
        _CI_ACTIVE_STAGE_DIR=""
    done
    return "${status}"
}

# Save unit test binaries and output logs to UNITTEST_OUTPUT
function save_unittest_output() {
    echo "Saving unit test output to ${UNITTEST_OUTPUT}"
    mkdir -p -- "${UNITTEST_OUTPUT}" || return 1
    local result_dir="${ROOT_DIR}/.build-${BUILD_CONFIG}${BUILD_DIR_SUFFIX:-}${san_suffix}${coverage_suffix}"
    local status=0
    echo "Results Directory is ${result_dir}"
    if [ -d "${result_dir}/tests" ]; then
        ls -l "${result_dir}/tests" || status=1
        cp -r -P -- "${result_dir}/tests" "${UNITTEST_OUTPUT}" || status=1
    else
        LOG_ERROR "Missing unit test directory: ${result_dir}/tests"
        status=1
    fi
    if [ -f "${result_dir}/tests.out" ]; then
        cp -- "${result_dir}/tests.out" "${UNITTEST_OUTPUT}" || status=1
    fi
    return "${status}"
}

# Clean up and save requested test outputs before script exit
function cleanup() {
    # This method is called just before the script exits
    local exit_code=$?
    local cleanup_status=0
    trap 'if [ -n "${_CI_ACTIVE_STAGE_DIR:-}" ]; then rm -rf -- "${_CI_ACTIVE_STAGE_DIR}"; _CI_ACTIVE_STAGE_DIR=""; fi; exit 130' INT
    trap 'if [ -n "${_CI_ACTIVE_STAGE_DIR:-}" ]; then rm -rf -- "${_CI_ACTIVE_STAGE_DIR}"; _CI_ACTIVE_STAGE_DIR=""; fi; exit 143' TERM
    LOG_INFO "Cleaning up before exit"
    if [[ -n "$INTEGRATION_OUTPUT" ]]; then
       save_integration_output || cleanup_status=$?
       if [[ $exit_code -eq 0 && $cleanup_status -ne 0 ]]; then
           exit_code=$cleanup_status
       fi
    fi
    if [[ -n "$UNITTEST_OUTPUT" ]]; then
       cleanup_status=0
       save_unittest_output || cleanup_status=$?
       if [[ $exit_code -eq 0 && $cleanup_status -ne 0 ]]; then
           exit_code=$cleanup_status
       fi
    fi
    if [[ $exit_code -eq 0 ]]; then
        [ -n "${_CI_OWNED_LOGS_DIR:-}" ] && rm -rf -- "${_CI_OWNED_LOGS_DIR}"
        [ -n "${_CI_OWNED_TEST_OUTPUT_DIR:-}" ] && rm -rf -- "${_CI_OWNED_TEST_OUTPUT_DIR}"
        [ -n "${_CI_OWNED_TEST_TMPDIR:-}" ] && rm -rf -- "${_CI_OWNED_TEST_TMPDIR}"
    fi
    if [[ $exit_code -ne 0 ]]; then
        LOG_ERROR "Script ended with error code ${exit_code}"
        exit "${exit_code}"
    else
        LOG_INFO "Script completed successfully"
    fi
}

# Configure environment and invoke build.sh with forwarded arguments
function build_and_run_tests() {
    local DEPS_DIR=/opt/valkey-search-deps${san_suffix}
    local CMAKE_DIR=${DEPS_DIR}/lib/cmake
    # Let CMake find <Package>-config.cmake files by updating the CMAKE_PREFIX_PATH variable
    export CMAKE_PREFIX_PATH=${CMAKE_DIR}/protobuf:${CMAKE_DIR}/absl:${CMAKE_DIR}/grpc:${CMAKE_DIR}/GTest:${CMAKE_DIR}/utf8_range:${CMAKE_DIR}/benchmark:${DEPS_DIR}
    # enable core dumps if building and sudo is available without password
    if [[ "${BUILD_SH_ARGS[*]}" != *"--no-build"* ]] && sudo -n true 2>/dev/null; then
        echo Enabling core dumps
        ulimit -c unlimited || true
        echo 'core.%p' | sudo -n tee /proc/sys/kernel/core_pattern || true
    fi

    # Skip building C++ test binaries for integration tests (they only need libsearch.so)
    if [[ "${BUILD_SH_ARGS[*]}" == *"--run-integration-tests"* ]] && [[ "${BUILD_SH_ARGS[*]}" != *"--run-tests"* ]]; then
        export CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DBUILD_UNIT_TESTS=OFF"
    fi

    if [ -n "${INTEGRATION_OUTPUT:-}" ]; then
        local fw_base="${ROOT_DIR}/.build-${BUILD_CONFIG}${BUILD_DIR_SUFFIX:-}${san_suffix}/integration"
        local stest_base="${ROOT_DIR}/testing/integration/.build-${BUILD_CONFIG}${BUILD_DIR_SUFFIX:-}${san_suffix}"
        local out_root="${INTEGRATION_OUTPUT%/}"
        local caller_logs="${LOGS_DIR:-}"
        local caller_output="${TEST_UNDECLARED_OUTPUTS_DIR:-}"
        local caller_tmp="${TEST_TMPDIR:-}"
        LOGS_DIR=$(make_run_dir "${caller_logs}" "${fw_base}" .valkey-test-framework "${out_root}/valkey-test-framework") || return 1
        TEST_UNDECLARED_OUTPUTS_DIR=$(make_run_dir "${caller_output}" "${stest_base}" output "${out_root}/output") || return 1
        TEST_TMPDIR=$(make_run_dir "${caller_tmp}" "${stest_base}" tmp "${out_root}/tmp") || return 1
        if [ -z "${caller_logs}" ] || [ "${caller_logs}" = "${out_root}/valkey-test-framework" ]; then
            _CI_OWNED_LOGS_DIR="${LOGS_DIR}"
        fi
        if [ -z "${caller_output}" ] || [ "${caller_output}" = "${out_root}/output" ]; then
            _CI_OWNED_TEST_OUTPUT_DIR="${TEST_UNDECLARED_OUTPUTS_DIR}"
        fi
        if [ -z "${caller_tmp}" ] || [ "${caller_tmp}" = "${out_root}/tmp" ]; then
            _CI_OWNED_TEST_TMPDIR="${TEST_TMPDIR}"
        fi
        _CI_COLLECT_LOGS_DIR="${LOGS_DIR}"
        _CI_COLLECT_TEST_OUTPUT_DIR="${TEST_UNDECLARED_OUTPUTS_DIR}"
        _CI_COLLECT_TEST_TMPDIR="${TEST_TMPDIR}"
        export LOGS_DIR TEST_UNDECLARED_OUTPUTS_DIR TEST_TMPDIR
    fi

    (cd "${ROOT_DIR}" && ./build.sh --test-errors-stdout "${BUILD_SH_ARGS[@]}")
}

# Write a success or error message on exit
trap cleanup EXIT

cd "${CI_DIR}"

if [[ -z "${SKIP_PREPARE_ENV}" ]]; then
    prepare_env
fi
build_and_run_tests

