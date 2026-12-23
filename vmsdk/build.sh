#!/bin/bash -e
set -e

BUILD_CONFIG=release
RUN_CMAKE="no"
INVOCATION_DIR=$(pwd)
ROOT_DIR=$(readlink -f "$(dirname "$0")")
VERBOSE="no"
CMAKE_TARGET=""
USER_CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS:-}"
CMAKE_EXTRA_ARGS="${USER_CMAKE_EXTRA_ARGS}"
CMAKE_PASSTHROUGH_ARGS=()
FORMAT="no"
RUN_TEST=""
UNITTEST_OUTPUT=""
RUN_BUILD="yes"
DUMP_TEST_ERRORS_STDOUT="no"
SAN_BUILD="no"
COVERAGE_BUILD="no"
ARGV=""
for _arg in "$@"; do
    printf -v _quoted_arg '%q' "${_arg}"
    ARGV+="${ARGV:+ }${_quoted_arg}"
done
unset _arg _quoted_arg
EXIT_CODE=0
JOBS=""
CMAKE_GENERATOR=${CMAKE_GENERATOR:-"Ninja"}

# --- Embedded Colors & Shell Helpers ---
BOLD_PINK='\e[35;1m'
RESET='\e[0m'
GREEN='\e[32;1m'
RED='\e[31;1m'
BLUE='\e[34;1m'
YELLOW='\e[33;1m'
UNAME_S=$(uname -s)

if [[ "${UNAME_S}" == "Darwin" ]]; then
  export MODULE_EXT="dylib"
else
  export MODULE_EXT="so"
fi

function num_proc() {
  if [[ "${UNAME_S}" == "Darwin" ]]; then
    sysctl -n hw.ncpu
  else
    nproc
  fi
}

function capitalize_string() {
  local string=$1
  local first_char=${string:0:1}
  local remainder=${string:1}
  first_char=$(echo "${first_char}" | tr '[:lower:]' '[:upper:]')
  remainder=$(echo "${remainder}" | tr '[:upper:]' '[:lower:]')
  echo "${first_char}${remainder}"
}

function get_file_last_modified() {
  if [[ "${UNAME_S}" == "Darwin" ]]; then
    stat -f %m "${1}"
  else
    date -r "${1}" +%s
  fi
}

echo "Root directory: ${ROOT_DIR}"

function print_usage() {
    cat <<EOF
Usage: build.sh [options...] [-- <cmake-args...>]

    --help | -h                       Print this help message and exit.
    --configure                       Run cmake stage (aka configure stage).
    --verbose | -v                    Run verbose build.
    --debug                           Build for debug version.
    --clean                           Clean the current build configuration (debug or release).
    --format                          Applies clang-format.
    --run-tests                       Run all tests. Optionally, pass a test name to run: "--run-tests=<test-name>".
    --unittest-output=DIR             Write GTest XML reports into DIR.
    --no-build                        By default, build.sh always triggers a build. This option disables this behavior.
    --test-errors-stdout              When a test fails, dump the captured tests output to stdout.
    --asan                            Build with address sanitizer enabled.
    --tsan                            Build with thread sanitizer enabled.
    --coverage                        Build with code coverage instrumentation (uses GCC at -O0).
    --jobs=N                          Limit the build workers to N. Default: use all available cores.
    -- <cmake-args...>                Forward remaining arguments verbatim to cmake (preserving spaces/quoting).

Example usage:

    # Build the release configuration, run cmake if needed
    ./build.sh

    # Force run cmake and build the debug configuration
    ./build.sh --configure --debug

    # Build and run all unit tests with ASan
    ./build.sh --asan --run-tests

EOF
}

## Parse command line arguments
while [ $# -gt 0 ]; do
    arg=$1
    case $arg in
    --clean)
        shift || true
        CMAKE_TARGET="clean"
        echo "Will run clean target"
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
        if [[ -z "${RUN_TEST}" ]]; then
            echo "ERROR: --run-tests= requires a non-empty test name; use --run-tests to run all tests." >&2
            exit 1
        fi
        shift || true
        echo "Running test ${RUN_TEST}"
        ;;
    --unittest-output=*)
        UNITTEST_OUTPUT="${1#*=}"
        if [[ -z "${UNITTEST_OUTPUT}" ]]; then
            echo "ERROR: --unittest-output= requires a non-empty directory." >&2
            exit 1
        fi
        shift || true
        echo "Unit Test Output Directory: ${UNITTEST_OUTPUT}"
        ;;
    --use-system-modules)
        # No-op in standalone vmsdk, kept for compatibility with parent scripts
        shift || true
        ;;
    --test-errors-stdout)
        DUMP_TEST_ERRORS_STDOUT="yes"
        shift || true
        echo "Write test errors to stdout on failure"
        ;;
    --asan)
        if [[ "${SAN_BUILD}" == "thread" ]]; then
            echo "ERROR: Cannot combine --asan and --tsan." >&2
            exit 1
        fi
        if [[ "${SAN_BUILD}" != "address" ]]; then
            CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DSAN_BUILD=address"
            SAN_BUILD="address"
        fi
        shift || true
        echo "Using extra cmake arguments: ${CMAKE_EXTRA_ARGS}"
        ;;
    --tsan)
        if [[ "${SAN_BUILD}" == "address" ]]; then
            echo "ERROR: Cannot combine --asan and --tsan." >&2
            exit 1
        fi
        if [[ "${SAN_BUILD}" != "thread" ]]; then
            CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DSAN_BUILD=thread"
            SAN_BUILD="thread"
        fi
        shift || true
        echo "Using extra cmake arguments: ${CMAKE_EXTRA_ARGS}"
        ;;
    --coverage)
        if [[ "${COVERAGE_BUILD}" != "yes" ]]; then
            CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DENABLE_COVERAGE=ON"
            COVERAGE_BUILD="yes"
        fi
        # ci/generate_coverage_report.py runs GNU gcov, which needs
        # GCC-generated coverage data, so coverage builds always use GCC.
        export CC=gcc CXX=g++
        shift || true
        echo "Code coverage build is enabled (CC=gcc, CXX=g++)"
        ;;
    --jobs=*)
        JOBS=${1#*=}
        if [[ -z "${JOBS}" ]]; then
            echo "ERROR: --jobs= requires a positive integer." >&2
            exit 1
        fi
        shift || true
        ;;
    --verbose | -v)
        shift || true
        VERBOSE="yes"
        echo "Verbose build: true"
        ;;
    --help | -h)
        print_usage
        exit 0
        ;;
    --)
        shift || true
        CMAKE_PASSTHROUGH_ARGS=("$@")
        break
        ;;
    *)
        echo "Unknown argument: ${arg}"
        print_usage
        exit 1
        ;;
    esac
done

if [[ "${SAN_BUILD}" != "no" && "${COVERAGE_BUILD}" == "yes" ]]; then
    echo "ERROR: --coverage cannot be combined with --asan or --tsan." >&2
    exit 1
fi

if [[ "${COVERAGE_BUILD}" == "yes" ]]; then
    BUILD_CONFIG="release"
fi

if [ -n "${JOBS}" ] && ! [[ "${JOBS}" =~ ^[1-9][0-9]*$ ]]; then
    echo "ERROR: --jobs must be a positive integer, got '${JOBS}'." >&2
    exit 1
fi

if [ -n "${UNITTEST_OUTPUT}" ] && [[ "${UNITTEST_OUTPUT}" != /* ]]; then
    UNITTEST_OUTPUT="${INVOCATION_DIR}/${UNITTEST_OUTPUT}"
fi

function validate_user_cmake_args() {
    local user_extra_arr=()
    if [ -n "${USER_CMAKE_EXTRA_ARGS}" ]; then
        IFS=$' \t\n' read -r -d '' -a user_extra_arr <<< "${USER_CMAKE_EXTRA_ARGS}" || true
    fi
    local tokens=()
    if [ ${#user_extra_arr[@]} -gt 0 ]; then
        tokens+=("${user_extra_arr[@]}")
    fi
    if [ ${#CMAKE_PASSTHROUGH_ARGS[@]} -gt 0 ]; then
        tokens+=("${CMAKE_PASSTHROUGH_ARGS[@]}")
    fi

    if [[ "${COVERAGE_BUILD}" == "yes" ]]; then
        local env_profile_re='(^|[[:space:]"'\''])-fprofile-(dir(=|[[:space:]"'\'']|$)|(generate|use|note)=)'
        local tok_profile_re='(^|[[:space:]"'\''=;])-fprofile-(dir(=|[[:space:]"'\'';]|$)|(generate|use|note)=)'
        local env_flags
        for env_flags in "${CFLAGS:-}" "${CXXFLAGS:-}"; do
            if [[ "${env_flags}" =~ ${env_profile_re} ]]; then
                echo "ERROR: --coverage does not support -fprofile-dir, -fprofile-generate=, -fprofile-use=, or -fprofile-note= in CFLAGS/CXXFLAGS because coverage counters (.gcda/.gcno) must remain inside the build directory." >&2
                exit 1
            fi
        done
        local t
        for t in "${tokens[@]}"; do
            if [[ "${t}" =~ ${tok_profile_re} ]]; then
                echo "ERROR: --coverage does not support -fprofile-dir, -fprofile-generate=, -fprofile-use=, or -fprofile-note= because coverage counters (.gcda/.gcno) must remain inside the build directory." >&2
                exit 1
            fi
        done
    fi

    local i=0
    local tok next_tok unset_pat
    while [ "${i}" -lt "${#tokens[@]}" ]; do
        tok="${tokens[${i}]}"
        if [[ "${tok}" == "-B" || "${tok}" == -B* ]]; then
            echo "ERROR: build.sh sets the CMake build directory. Do not pass -B via CMAKE_EXTRA_ARGS or --." >&2
            exit 1
        fi
        if [[ "${tok}" == "-G" ]]; then
            echo "ERROR: Use the CMAKE_GENERATOR environment variable instead of passing -G or CMAKE_GENERATOR via CMAKE_EXTRA_ARGS or --." >&2
            exit 1
        fi
        if [[ "${tok}" == -G* ]]; then
            echo "ERROR: Use the CMAKE_GENERATOR environment variable instead of passing -G or CMAKE_GENERATOR via CMAKE_EXTRA_ARGS or --." >&2
            exit 1
        fi
        if [[ "${tok}" =~ ^-D(SAN_BUILD|ENABLE_COVERAGE)([:=].*)?$ ]]; then
            echo "ERROR: Use --asan, --tsan, or --coverage instead of passing SAN_BUILD or ENABLE_COVERAGE via CMAKE_EXTRA_ARGS or --." >&2
            exit 1
        fi
        if [[ "${tok}" =~ ^-DCMAKE_GENERATOR([:=].*)?$ ]]; then
            echo "ERROR: Use the CMAKE_GENERATOR environment variable instead of passing -G or CMAKE_GENERATOR via CMAKE_EXTRA_ARGS or --." >&2
            exit 1
        fi
        if [[ "${tok}" == -U* && "${tok}" != "-U" ]]; then
            unset_pat="${tok#-U}"
            # shellcheck disable=SC2053
            if [[ -n "${unset_pat}" && ( "SAN_BUILD" == ${unset_pat} || "ENABLE_COVERAGE" == ${unset_pat} ) ]]; then
                echo "ERROR: Use --asan, --tsan, or --coverage instead of passing SAN_BUILD or ENABLE_COVERAGE via CMAKE_EXTRA_ARGS or --." >&2
                exit 1
            fi
            # shellcheck disable=SC2053
            if [[ -n "${unset_pat}" && "CMAKE_GENERATOR" == ${unset_pat} ]]; then
                echo "ERROR: Use the CMAKE_GENERATOR environment variable instead of passing -G or CMAKE_GENERATOR via CMAKE_EXTRA_ARGS or --." >&2
                exit 1
            fi
            i=$((i + 1))
            continue
        fi
        if [[ "${tok}" == "-D" ]]; then
            next_tok="${tokens[$((i + 1))]:-}"
            if [[ "${next_tok}" =~ ^(SAN_BUILD|ENABLE_COVERAGE)([:=].*)?$ ]]; then
                echo "ERROR: Use --asan, --tsan, or --coverage instead of passing SAN_BUILD or ENABLE_COVERAGE via CMAKE_EXTRA_ARGS or --." >&2
                exit 1
            fi
            if [[ "${next_tok}" =~ ^CMAKE_GENERATOR([:=].*)?$ ]]; then
                echo "ERROR: Use the CMAKE_GENERATOR environment variable instead of passing -G or CMAKE_GENERATOR via CMAKE_EXTRA_ARGS or --." >&2
                exit 1
            fi
            i=$((i + 2))
            continue
        fi
        if [[ "${tok}" == "-U" ]]; then
            next_tok="${tokens[$((i + 1))]:-}"
            # shellcheck disable=SC2053
            if [[ -n "${next_tok}" && ( "SAN_BUILD" == ${next_tok} || "ENABLE_COVERAGE" == ${next_tok} ) ]]; then
                echo "ERROR: Use --asan, --tsan, or --coverage instead of passing SAN_BUILD or ENABLE_COVERAGE via CMAKE_EXTRA_ARGS or --." >&2
                exit 1
            fi
            # shellcheck disable=SC2053
            if [[ -n "${next_tok}" && "CMAKE_GENERATOR" == ${next_tok} ]]; then
                echo "ERROR: Use the CMAKE_GENERATOR environment variable instead of passing -G or CMAKE_GENERATOR via CMAKE_EXTRA_ARGS or --." >&2
                exit 1
            fi
            i=$((i + 2))
            continue
        fi
        case "${tok}" in
            --version|-version|/V|--help|--help-*|-help|-usage|-h|-H|'/?'|-E|-P|-P*|--build|--install|--open|-N|--find-package|--system-information|--workflow|--list-presets|--list-presets=*)
                printf "ERROR: Non-configure CMake option '%s' is not supported by build.sh.\n" "${tok}" >&2
                exit 1
                ;;
        esac
        i=$((i + 1))
    done
}

function extract_cmake_var_override() {
    local target_var=$1
    local user_extra_arr=()
    if [ -n "${USER_CMAKE_EXTRA_ARGS}" ]; then
        IFS=$' \t\n' read -r -d '' -a user_extra_arr <<< "${USER_CMAKE_EXTRA_ARGS}" || true
    fi
    local tokens=()
    if [ ${#user_extra_arr[@]} -gt 0 ]; then
        tokens+=("${user_extra_arr[@]}")
    fi
    if [ ${#CMAKE_PASSTHROUGH_ARGS[@]} -gt 0 ]; then
        tokens+=("${CMAKE_PASSTHROUGH_ARGS[@]}")
    fi

    local result=""
    local i=0
    local tok def unset_pat
    while [ "${i}" -lt "${#tokens[@]}" ]; do
        tok="${tokens[${i}]}"
        if [[ "${tok}" == "-D" ]]; then
            def="${tokens[$((i + 1))]:-}"
            if [[ "${def}" =~ ^${target_var}(:[^=]*)?=(.*)$ ]]; then
                result="${BASH_REMATCH[2]}"
            fi
            i=$((i + 2))
            continue
        elif [[ "${tok}" == -D* ]]; then
            def="${tok#-D}"
            if [[ "${def}" =~ ^${target_var}(:[^=]*)?=(.*)$ ]]; then
                result="${BASH_REMATCH[2]}"
            fi
        elif [[ "${tok}" == "-U" ]]; then
            unset_pat="${tokens[$((i + 1))]:-}"
            # shellcheck disable=SC2053
            if [[ -n "${unset_pat}" && "${target_var}" == ${unset_pat} ]]; then
                result=""
            fi
            i=$((i + 2))
            continue
        elif [[ "${tok}" == -U* ]]; then
            unset_pat="${tok#-U}"
            # shellcheck disable=SC2053
            if [[ -n "${unset_pat}" && "${target_var}" == ${unset_pat} ]]; then
                result=""
            fi
        fi
        i=$((i + 1))
    done
    printf '%s' "${result}"
}

function has_cmake_var_override() {
    local target_var=$1
    local user_extra_arr=()
    if [ -n "${USER_CMAKE_EXTRA_ARGS}" ]; then
        IFS=$' \t\n' read -r -d '' -a user_extra_arr <<< "${USER_CMAKE_EXTRA_ARGS}" || true
    fi
    local tokens=()
    if [ ${#user_extra_arr[@]} -gt 0 ]; then
        tokens+=("${user_extra_arr[@]}")
    fi
    if [ ${#CMAKE_PASSTHROUGH_ARGS[@]} -gt 0 ]; then
        tokens+=("${CMAKE_PASSTHROUGH_ARGS[@]}")
    fi

    local found=0
    local i=0
    local tok def unset_pat
    while [ "${i}" -lt "${#tokens[@]}" ]; do
        tok="${tokens[${i}]}"
        if [[ "${tok}" == "-D" ]]; then
            def="${tokens[$((i + 1))]:-}"
            if [[ "${def}" =~ ^${target_var}([:=].*)?$ ]]; then
                found=1
            fi
            i=$((i + 2))
            continue
        elif [[ "${tok}" == -D* ]]; then
            def="${tok#-D}"
            if [[ "${def}" =~ ^${target_var}([:=].*)?$ ]]; then
                found=1
            fi
        elif [[ "${tok}" == "-U" ]]; then
            unset_pat="${tokens[$((i + 1))]:-}"
            # shellcheck disable=SC2053
            if [[ -n "${unset_pat}" && "${target_var}" == ${unset_pat} ]]; then
                found=0
            fi
            i=$((i + 2))
            continue
        elif [[ "${tok}" == -U* ]]; then
            unset_pat="${tok#-U}"
            # shellcheck disable=SC2053
            if [[ -n "${unset_pat}" && "${target_var}" == ${unset_pat} ]]; then
                found=0
            fi
        fi
        i=$((i + 1))
    done
    [ "${found}" -eq 1 ]
}

validate_user_cmake_args
EFFECTIVE_C_COMPILER_OVERRIDE=$(extract_cmake_var_override "CMAKE_C_COMPILER")
EFFECTIVE_CXX_COMPILER_OVERRIDE=$(extract_cmake_var_override "CMAKE_CXX_COMPILER")
HAS_C_FLAGS_OVERRIDE="no"
if has_cmake_var_override "CMAKE_C_FLAGS"; then
    HAS_C_FLAGS_OVERRIDE="yes"
fi
HAS_CXX_FLAGS_OVERRIDE="no"
if has_cmake_var_override "CMAKE_CXX_FLAGS"; then
    HAS_CXX_FLAGS_OVERRIDE="yes"
fi

function serialize_cmake_args() {
    printf 'extra:%q\n' "${CMAKE_EXTRA_ARGS}"
    if [ -n "${EFFECTIVE_C_COMPILER_OVERRIDE}" ]; then
        printf 'cc:override\n'
    else
        printf 'cc:env:%q\n' "${CC:-}"
    fi
    if [ -n "${EFFECTIVE_CXX_COMPILER_OVERRIDE}" ]; then
        printf 'cxx:override\n'
    else
        printf 'cxx:env:%q\n' "${CXX:-}"
    fi
    if [[ "${HAS_C_FLAGS_OVERRIDE}" == "yes" ]]; then
        printf 'cflags:override\n'
    else
        printf 'ENV:CFLAGS=%q\n' "${CFLAGS:-}"
    fi
    if [[ "${HAS_CXX_FLAGS_OVERRIDE}" == "yes" ]]; then
        printf 'cxxflags:override\n'
    else
        printf 'ENV:CXXFLAGS=%q\n' "${CXXFLAGS:-}"
    fi
    printf 'passthrough_count:%d\n' "${#CMAKE_PASSTHROUGH_ARGS[@]}"
    if [ ${#CMAKE_PASSTHROUGH_ARGS[@]} -gt 0 ]; then
        local arg
        for arg in "${CMAKE_PASSTHROUGH_ARGS[@]}"; do
            printf 'arg:%q\n' "${arg}"
        done
    fi
}

function effective_build_mode_matches() {
    local report_errors=${1:-no}
    local expected_san=""
    if [[ "${SAN_BUILD}" != "no" ]]; then
        expected_san="${SAN_BUILD}"
    fi
    local expected_cov="OFF"
    if [[ "${COVERAGE_BUILD}" == "yes" ]]; then
        expected_cov="ON"
    fi
    local expected_build_type
    expected_build_type=$(capitalize_string "${BUILD_CONFIG}")

    if [ ! -f "${BUILD_DIR}/CMakeCache.txt" ] \
       || ! grep -q '^_VMSDK_EFFECTIVE_SAN_BUILD:INTERNAL=' "${BUILD_DIR}/CMakeCache.txt" \
       || ! grep -q '^_VMSDK_EFFECTIVE_ENABLE_COVERAGE:INTERNAL=' "${BUILD_DIR}/CMakeCache.txt" \
       || ! grep -q '^_VMSDK_EFFECTIVE_BUILD_TYPE:INTERNAL=' "${BUILD_DIR}/CMakeCache.txt"; then
        if [[ "${report_errors}" == "yes" ]]; then
            echo "ERROR: CMakeCache.txt is missing effective vmsdk build mode markers." >&2
        fi
        return 1
    fi
    local actual_san actual_cov actual_build_type
    actual_san=$(sed -n 's/^_VMSDK_EFFECTIVE_SAN_BUILD:INTERNAL=//p' "${BUILD_DIR}/CMakeCache.txt" | tail -n 1)
    actual_cov=$(sed -n 's/^_VMSDK_EFFECTIVE_ENABLE_COVERAGE:INTERNAL=//p' "${BUILD_DIR}/CMakeCache.txt" | tail -n 1)
    actual_build_type=$(sed -n 's/^_VMSDK_EFFECTIVE_BUILD_TYPE:INTERNAL=//p' "${BUILD_DIR}/CMakeCache.txt" | tail -n 1)
    if [ "${actual_san}" != "${expected_san}" ] \
       || [ "${actual_cov}" != "${expected_cov}" ] \
       || [ "${actual_build_type}" != "${expected_build_type}" ]; then
        if [[ "${report_errors}" == "yes" ]]; then
            echo "ERROR: Effective CMake build mode (SAN_BUILD='${actual_san}', ENABLE_COVERAGE='${actual_cov}', CMAKE_BUILD_TYPE='${actual_build_type}') does not match build.sh mode (SAN_BUILD='${expected_san}', ENABLE_COVERAGE='${expected_cov}', CMAKE_BUILD_TYPE='${expected_build_type}'); check -C, toolchain files, or CMake overrides." >&2
        fi
        return 1
    fi
    return 0
}

function configure() {
    printf '%bRunning cmake...%b\n' "${BOLD_PINK}" "${RESET}"
    printf 'Generating %b%s%b build files\n' "${GREEN}" "${CMAKE_GENERATOR}" "${RESET}"
    mkdir -p "${BUILD_DIR}"
    cd "${BUILD_DIR}"
    local BUILD_TYPE=$(capitalize_string "${BUILD_CONFIG}")
    rm -rf CMakeCache.txt CMakeFiles .cmake_extra_args tests build.ninja Makefile
    local sub sub_gen
    for sub in _deps/*-subbuild; do
        [ -f "${sub}/CMakeCache.txt" ] || continue
        sub_gen=$(sed -n 's/^CMAKE_GENERATOR:[A-Z]*=//p' "${sub}/CMakeCache.txt" | tail -n 1)
        if [ "${sub_gen}" != "${CMAKE_GENERATOR}" ]; then
            rm -rf "${sub}" "${sub%-subbuild}-build"
        fi
    done
    local extra_args_arr=()
    if [ -n "${CMAKE_EXTRA_ARGS}" ]; then
        IFS=$' \t\n' read -r -d '' -a extra_args_arr <<< "${CMAKE_EXTRA_ARGS}" || true
    fi
    local cmake_args=(
        ..
        "-DCMAKE_BUILD_TYPE=${BUILD_TYPE}"
        -DCMAKE_POLICY_VERSION_MINIMUM=3.5
        -DVMSDK_BUILD_TESTS=ON
        -Wno-dev
        -G
        "${CMAKE_GENERATOR}"
    )
    if [ ${#extra_args_arr[@]} -gt 0 ]; then
        cmake_args+=("${extra_args_arr[@]}")
    fi
    if [ ${#CMAKE_PASSTHROUGH_ARGS[@]} -gt 0 ]; then
        cmake_args+=("${CMAKE_PASSTHROUGH_ARGS[@]}")
    fi
    local cmake_cmd_display="cmake"
    local arg quoted_arg
    for arg in "${cmake_args[@]}"; do
        printf -v quoted_arg '%q' "${arg}"
        cmake_cmd_display+=" ${quoted_arg}"
    done
    printf 'Running: %s\n' "${cmake_cmd_display}"
    cmake "${cmake_args[@]}"
    local expected_build_file="${BUILD_DIR}/Makefile"
    if [[ "${CMAKE_GENERATOR}" == "Ninja" ]]; then
        expected_build_file="${BUILD_DIR}/build.ninja"
    fi
    if [ ! -f "${BUILD_DIR}/CMakeCache.txt" ] || [ ! -f "${expected_build_file}" ]; then
        echo "ERROR: CMake did not generate expected build files ('${BUILD_DIR}/CMakeCache.txt' and '${expected_build_file}')." >&2
        return 1
    fi
    local cached_generator
    cached_generator=$(sed -n 's/^CMAKE_GENERATOR:[A-Z]*=//p' "${BUILD_DIR}/CMakeCache.txt" | tail -n 1)
    if [ "${cached_generator}" != "${CMAKE_GENERATOR}" ]; then
        echo "ERROR: Effective CMake generator ('${cached_generator}') does not match CMAKE_GENERATOR ('${CMAKE_GENERATOR}'); check -C, toolchain files, or CMake overrides." >&2
        return 1
    fi
    if ! effective_build_mode_matches yes; then
        return 1
    fi
    local stamp_tmp serialized_args
    stamp_tmp=$(mktemp "${BUILD_DIR}/.cmake_extra_args.XXXXXX")
    serialized_args=$(serialize_cmake_args)
    if ! printf '%s' "${serialized_args}" > "${stamp_tmp}" || ! mv -f "${stamp_tmp}" "${BUILD_DIR}/.cmake_extra_args"; then
        rm -f "${stamp_tmp}"
        return 1
    fi
    cd "${ROOT_DIR}"
}

function build() {
    printf '%bBuilding%b\n' "${BOLD_PINK}" "${RESET}"
    if [ -d "${BUILD_DIR}" ]; then
        local build_args=(--build "${BUILD_DIR}" --parallel "${JOBS:-$(num_proc)}")
        if [[ "${VERBOSE}" == "yes" ]]; then
            build_args+=(--verbose)
        fi
        if [ -n "${CMAKE_TARGET}" ]; then
            build_args+=(--target "${CMAKE_TARGET}")
        fi
        cmake "${build_args[@]}"

        printf '\n%bBuild Successful!%b\n\n' "${GREEN}" "${RESET}"
        printf '%bLibrary path:%b %s/src/libvmsdklib.a\n\n' "${BOLD_PINK}" "${RESET}" "${BUILD_DIR}"

        if [ -z "${RUN_TEST}" ]; then
            printf 'You may want to run the unit tests by executing:\n'
            if [ -n "${ARGV}" ]; then
                printf '    ./build.sh --run-tests %s\n\n' "${ARGV}"
            else
                printf '    ./build.sh --run-tests\n\n'
            fi
        fi
    fi
}

function format() {
    cd "${ROOT_DIR}"
    printf 'Formatting...\n'
    find src testing \( -name "*.h" -o -name "*.cc" \) -print0 | xargs -0 clang-format -i
    printf 'Applied clang-format\n'
}

function print_test_prefix() {
    printf '%bRunning:%b %s' "${BOLD_PINK}" "${RESET}" "$1"
}

function print_test_ok() {
    printf ' ... %bok%b\n' "${GREEN}" "${RESET}"
}

function print_test_skipped() {
    printf ' ... %bskipped (0 tests)%b\n' "${YELLOW}" "${RESET}"
}

function print_test_summary() {
    printf '%bTest output can be found here:%b %s\n' "${BLUE}" "${RESET}" "${TEST_OUTPUT_FILE}"
}

function print_test_error_and_exit() {
    printf ' ... %bfailed%b\n' "${RED}" "${RESET}"
    if [[ "${DUMP_TEST_ERRORS_STDOUT}" == "yes" ]]; then
        if [ -f "${CURRENT_TEST_OUTPUT_FILE}" ]; then
            cat "${CURRENT_TEST_OUTPUT_FILE}"
        fi
    fi

    if [[ "${SAN_BUILD}" == "no" ]]; then
        print_test_summary
        exit 1
    else
        EXIT_CODE=1
    fi
}

function validate_junit_xml() {
    local xml_path=$1
    if [ ! -s "${xml_path}" ]; then
        echo "ERROR: Expected non-empty GoogleTest XML report at '${xml_path}'."
        return 1
    fi
    if command -v python3 >/dev/null 2>&1; then
        python3 - "${xml_path}" <<'PYEOF'
import sys
import xml.etree.ElementTree as ET

path = sys.argv[1]
try:
    root = ET.parse(path).getroot()
except Exception as exc:
    print(f"ERROR: Invalid GoogleTest XML report '{path}': {exc}")
    sys.exit(1)

if root.tag not in {"testsuites", "testsuite"}:
    print(f"ERROR: Unexpected XML root tag '{root.tag}' in '{path}'.")
    sys.exit(1)

tests_attr = root.attrib.get("tests")
try:
    tests_val = int(tests_attr) if tests_attr is not None else -1
except ValueError:
    tests_val = -1

if tests_val < 0:
    print(f"ERROR: Missing or invalid 'tests' attribute ({tests_attr!r}) in '{path}'.")
    sys.exit(1)
PYEOF
    elif command -v xmllint >/dev/null 2>&1; then
        if ! xmllint --noout "${xml_path}" 2>&1; then
            echo "ERROR: Invalid GoogleTest XML report '${xml_path}'."
            return 1
        fi
    else
        echo "ERROR: Cannot validate GoogleTest XML report '${xml_path}': neither python3 nor xmllint is available."
        return 1
    fi
}

function run_single_test() {
    local test_bin=$1
    local xml_name=$2
    echo "==> Running executable: ${test_bin}" >> "${TEST_OUTPUT_FILE}"
    echo "" >> "${TEST_OUTPUT_FILE}"
    rm -f "${CURRENT_TEST_OUTPUT_FILE}"
    print_test_prefix "${test_bin}"

    local xml_path=""
    local gtest_args=("--gtest_brief=1")
    if [ -n "${UNITTEST_OUTPUT:-}" ]; then
        mkdir -p "${UNITTEST_OUTPUT}"
        xml_path="${UNITTEST_OUTPUT}/${xml_name}.xml"
        rm -f "${xml_path}"
        gtest_args+=("--gtest_output=xml:${xml_path}")
    fi

    if "${test_bin}" "${gtest_args[@]}" > "${CURRENT_TEST_OUTPUT_FILE}" 2>&1; then
        cat "${CURRENT_TEST_OUTPUT_FILE}" >> "${TEST_OUTPUT_FILE}"
        if [ -n "${xml_path}" ]; then
            local xml_err=""
            if ! xml_err=$(validate_junit_xml "${xml_path}" 2>&1); then
                printf '%s\n' "${xml_err}" >> "${CURRENT_TEST_OUTPUT_FILE}"
                printf '%s\n' "${xml_err}" >> "${TEST_OUTPUT_FILE}"
                print_test_error_and_exit
                return
            fi
        fi

        local esc summary_line executed_tests
        esc=$(printf '\033')
        if [[ "${COVERAGE_BUILD}" == "yes" ]]; then
            if sed -E "s/${esc}\[[0-9;]*m//g" "${CURRENT_TEST_OUTPUT_FILE}" \
                | grep -Eq '(^|[^[:alnum:]_])profiling( error)?:.*\.gcda:'; then
                local gcov_err="ERROR: GCC reported a coverage profile write error (.gcda) during test execution."
                printf '%s\n' "${gcov_err}" >> "${CURRENT_TEST_OUTPUT_FILE}"
                printf '%s\n' "${gcov_err}" >> "${TEST_OUTPUT_FILE}"
                print_test_error_and_exit
                return
            fi
        fi
        summary_line=$(sed -E "s/${esc}\[[0-9;]*m//g" "${CURRENT_TEST_OUTPUT_FILE}" \
            | grep -E '^\[==========\] [0-9]+ tests? from [0-9]+ test (suites?|cases?) ran\.' \
            | tail -n 1 || true)
        if [[ "${summary_line}" =~ ^\[==========\]\ ([0-9]+)\ tests?\ from\ [0-9]+\ test\ (suites?|cases?)\ ran\. ]]; then
            executed_tests="${BASH_REMATCH[1]}"
        else
            local parse_err="ERROR: Could not parse GoogleTest executed test count from '${test_bin}' output."
            printf '%s\n' "${parse_err}" >> "${CURRENT_TEST_OUTPUT_FILE}"
            printf '%s\n' "${parse_err}" >> "${TEST_OUTPUT_FILE}"
            print_test_error_and_exit
            return
        fi

        TOTAL_TESTS_EXECUTED=$((TOTAL_TESTS_EXECUTED + executed_tests))

        if [ "${executed_tests}" -eq 0 ]; then
            if [[ "${RUN_TEST}" == "all" ]] && { [ -n "${GTEST_FILTER:-}" ] || [ -n "${GTEST_TOTAL_SHARDS:-}" ]; }; then
                print_test_skipped
            else
                local zero_err="ERROR: GoogleTest executed 0 test cases in '${test_bin}'."
                printf '%s\n' "${zero_err}" >> "${CURRENT_TEST_OUTPUT_FILE}"
                printf '%s\n' "${zero_err}" >> "${TEST_OUTPUT_FILE}"
                print_test_error_and_exit
                return
            fi
        else
            print_test_ok
        fi
    else
        cat "${CURRENT_TEST_OUTPUT_FILE}" >> "${TEST_OUTPUT_FILE}"
        print_test_error_and_exit
    fi
}

function run_tests() {
    local effective_build_tests=""
    if [ -f "${BUILD_DIR}/CMakeCache.txt" ]; then
        effective_build_tests=$(sed -n 's/^_VMSDK_EFFECTIVE_BUILD_TESTS:INTERNAL=//p' "${BUILD_DIR}/CMakeCache.txt" | tail -n 1)
    fi
    if [ "${effective_build_tests}" != "ON" ]; then
        echo "ERROR: Current CMake configuration in '${BUILD_DIR}' does not have tests enabled." >&2
        exit 1
    fi

    TOTAL_TESTS_EXECUTED=0
    if [[ "${SAN_BUILD}" == "address" ]]; then
        export ASAN_OPTIONS="${ASAN_OPTIONS:+${ASAN_OPTIONS}:}detect_odr_violation=0"
    fi

    if [ ! -d "${TESTS_DIR}" ]; then
        echo "ERROR: Tests directory '${TESTS_DIR}' does not exist." >&2
        exit 1
    fi

    local test_binaries=()
    local test_bin
    if [[ "${RUN_TEST}" == "all" ]]; then
        local found_tests
        if ! found_tests=$(find "${TESTS_DIR}" -maxdepth 1 -name "*_test" -type f); then
            echo "ERROR: Failed to discover test binaries in '${TESTS_DIR}'." >&2
            exit 1
        fi
        while IFS= read -r line; do
            [ -n "${line}" ] && test_binaries+=("${line}")
        done < <(printf '%s\n' "${found_tests}" | sort)

        if [ ${#test_binaries[@]} -eq 0 ]; then
            echo "ERROR: No test binaries (*_test) found in '${TESTS_DIR}'." >&2
            exit 1
        fi
        for test_bin in "${test_binaries[@]}"; do
            if [ ! -x "${test_bin}" ]; then
                echo "ERROR: Test binary '${test_bin}' is not executable." >&2
                exit 1
            fi
        done
    else
        test_bin="${TESTS_DIR}/${RUN_TEST}"
        if [ ! -f "${test_bin}" ] || [ ! -x "${test_bin}" ]; then
            echo "ERROR: Test binary '${test_bin}' does not exist or is not executable." >&2
            exit 1
        fi
        test_binaries=("${test_bin}")
    fi

    if [[ "${COVERAGE_BUILD}" == "yes" ]]; then
        if [ -n "${GCOV_PREFIX:-}" ]; then
            echo "ERROR: GCOV_PREFIX cannot be set during --coverage --run-tests because coverage counters must be written into '${BUILD_DIR}'." >&2
            exit 1
        fi
    fi

    if [ -n "${UNITTEST_OUTPUT:-}" ]; then
        if { [ -e "${UNITTEST_OUTPUT}" ] || [ -L "${UNITTEST_OUTPUT}" ]; } && [ ! -d "${UNITTEST_OUTPUT}" ]; then
            echo "ERROR: --unittest-output path '${UNITTEST_OUTPUT}' exists and is not a directory." >&2
            exit 1
        fi
        mkdir -p "${UNITTEST_OUTPUT}"
        if [ ! -w "${UNITTEST_OUTPUT}" ]; then
            echo "ERROR: --unittest-output directory '${UNITTEST_OUTPUT}' is not writable." >&2
            exit 1
        fi
        local xml_target
        if [[ "${RUN_TEST}" == "all" ]]; then
            for test_bin in "${test_binaries[@]}"; do
                xml_target="${UNITTEST_OUTPUT}/$(basename "${test_bin}").xml"
                if [ -d "${xml_target}" ]; then
                    echo "ERROR: XML output path '${xml_target}' is a directory." >&2
                    exit 1
                fi
            done
            for test_bin in "${test_binaries[@]}"; do
                rm -f "${UNITTEST_OUTPUT}/$(basename "${test_bin}").xml"
            done
        else
            xml_target="${UNITTEST_OUTPUT}/${RUN_TEST}.xml"
            if [ -d "${xml_target}" ]; then
                echo "ERROR: XML output path '${xml_target}' is a directory." >&2
                exit 1
            fi
            rm -f "${xml_target}"
        fi
    fi

    if [[ "${COVERAGE_BUILD}" == "yes" ]]; then
        unset GCOV_PREFIX_STRIP GCOV_ERROR_FILE
        # Clear stale coverage counters so reused coverage trees don't accumulate
        # execution counts across runs.
        find "${BUILD_DIR}" -name "*.gcda" -delete
    fi

    rm -f "${TEST_OUTPUT_FILE}"

    if [[ "${RUN_TEST}" == "all" ]]; then
        for test_bin in "${test_binaries[@]}"; do
            run_single_test "${test_bin}" "$(basename "${test_bin}")"
        done
    else
        run_single_test "${test_binaries[0]}" "${RUN_TEST}"
    fi

    rm -f "${CURRENT_TEST_OUTPUT_FILE}"
    if [ "${TOTAL_TESTS_EXECUTED}" -eq 0 ] && [ "${EXIT_CODE}" -eq 0 ]; then
        echo "ERROR: GoogleTest executed 0 test cases across all test binaries." >&2
        print_test_summary
        EXIT_CODE=1
        return
    fi
    print_test_summary
}

function check_tool() {
    local tool_name=$1
    local message=${2:-}
    printf 'Checking for %s...' "${tool_name}"
    command -v "${tool_name}" >/dev/null ||
        (printf "%bfailed%b.\n%bERROR%b - could not locate tool '%s'. %s\n" "${RED}" "${RESET}" "${RED}" "${RESET}" "${tool_name}" "${message}" && exit 1)
    printf '%bok%b\n' "${GREEN}" "${RESET}"
}

function check_tools() {
    check_tool "cmake"
}

function is_configure_required() {
    if [[ "${CMAKE_GENERATOR}" == "Ninja" ]]; then
      local top_level_build_file=${BUILD_DIR}/build.ninja
    else
      local top_level_build_file=${BUILD_DIR}/Makefile
    fi

    if [[ "${RUN_CMAKE}" == "yes" ]]; then
        echo "yes"
        return
    fi

    if [ ! -f "${top_level_build_file}" ] || [ ! -f "${BUILD_DIR}/CMakeCache.txt" ]; then
        echo "yes"
        return
    fi

    if [ ! -f "${BUILD_DIR}/compile_commands.json" ] || ! grep -q '^CMAKE_EXPORT_COMPILE_COMMANDS:[A-Z]*=ON$' "${BUILD_DIR}/CMakeCache.txt"; then
        echo "yes"
        return
    fi

    # Reconfigure when the CMake generator changed (e.g. Ninja vs Unix Makefiles).
    local cached_generator
    cached_generator=$(sed -n 's/^CMAKE_GENERATOR:[A-Z]*=//p' "${BUILD_DIR}/CMakeCache.txt")
    if [ "${cached_generator}" != "${CMAKE_GENERATOR}" ]; then
        echo "yes"
        return
    fi

    # Reconfigure when effective CMake arguments changed (or stamp is missing).
    local extra_args_stamp="${BUILD_DIR}/.cmake_extra_args"
    if [ ! -f "${extra_args_stamp}" ]; then
        echo "yes"
        return
    fi
    local cached_extra_args=""
    IFS= read -r -d '' cached_extra_args < "${extra_args_stamp}" || true
    local expected_extra_args
    expected_extra_args=$(serialize_cmake_args)
    if [ "${cached_extra_args}" != "${expected_extra_args}" ]; then
        echo "yes"
        return
    fi

    # Reconfigure when a direct cmake invocation mutated effective build mode
    # (e.g. CMAKE_BUILD_TYPE, SAN_BUILD, or ENABLE_COVERAGE) inside BUILD_DIR.
    if ! effective_build_mode_matches; then
        echo "yes"
        return
    fi

    local build_file_lastmodified=$(get_file_last_modified "${top_level_build_file}")
    local IFS=$'\n'
    local cmake_files=$(find "${ROOT_DIR}" -path "${ROOT_DIR}/.build-*" -prune -o \( -name "CMakeLists.txt" -o -name "*.cmake" \) -print)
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
    rm -f "${CURRENT_TEST_OUTPUT_FILE:-}"
    cd "${ROOT_DIR}"
}

case "${CMAKE_GENERATOR}" in
    "Ninja" | "Unix Makefiles")
        ;;
    *)
        echo "ERROR: Unsupported CMAKE_GENERATOR '${CMAKE_GENERATOR}'. Supported generators are 'Ninja' and 'Unix Makefiles'." >&2
        exit 1
        ;;
esac

trap cleanup EXIT
export CMAKE_POLICY_VERSION_MINIMUM=3.5

if [[ "${FORMAT}" == "yes" ]]; then
    format
fi

BUILD_DIR=${ROOT_DIR}/.build-${BUILD_CONFIG}
if [[ "${SAN_BUILD}" != "no" ]]; then
    printf '%b%s sanitizer build is enabled%b\n' "${BOLD_PINK}" "${SAN_BUILD}" "${RESET}"
    if [[ "${SAN_BUILD}" == "address" ]]; then
        BUILD_DIR=${BUILD_DIR}-asan
    else
        BUILD_DIR=${BUILD_DIR}-tsan
    fi
elif [[ "${COVERAGE_BUILD}" == "yes" ]]; then
    printf '%bcode coverage build is enabled%b\n' "${BOLD_PINK}" "${RESET}"
    BUILD_DIR=${BUILD_DIR}-coverage
fi

TESTS_DIR=${BUILD_DIR}/tests
TEST_OUTPUT_FILE=${BUILD_DIR}/tests.$$.out
CURRENT_TEST_OUTPUT_FILE=${BUILD_DIR}/current_test.$$.out

printf 'Checking if configure is required...'

FORCE_CMAKE=$(is_configure_required)
printf '%b%s%b\n' "${GREEN}" "${FORCE_CMAKE}" "${RESET}"
check_tools

START_TIME=$(date +%s)

if [[ "${RUN_CMAKE}" == "yes" ]] || [[ "${FORCE_CMAKE}" == "yes" ]]; then
    configure
fi

if [[ "${RUN_BUILD}" == "yes" ]]; then
    build
fi

END_TIME=$(date +%s)
BUILD_RUNTIME=$((END_TIME - START_TIME))

START_TIME=$(date +%s)

if [ -n "${RUN_TEST}" ]; then
    run_tests
fi

END_TIME=$(date +%s)
TEST_RUNTIME=$((END_TIME - START_TIME))
exit ${EXIT_CODE}
