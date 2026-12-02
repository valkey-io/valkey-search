#!/bin/bash -e

BUILD_CONFIG=release
RUN_CMAKE="no"
ROOT_DIR=$(readlink -f "$(dirname "$0")")
VERBOSE_ARGS=""
CMAKE_TARGET=""
CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS:-}"
FORMAT="no"
RUN_TEST=""
RUN_BUILD="yes"
DUMP_TEST_ERRORS_STDOUT="no"
SAN_BUILD="no"
COVERAGE_BUILD="no"
ARGV=$@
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
    echo $(sysctl -n hw.ncpu)
  else
    echo $(nproc)
  fi
}

function capitalize_string() {
  local string=$1
  local first_char=${string:0:1}
  local remainder=${string:1}
  first_char=$(echo "${first_char}" | tr '[:lower:]' '[:upper:]')
  remainder=$(echo "${remainder}" | tr '[:upper:]' '[:lower:]')
  echo ${first_char}${remainder}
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
Usage: build.sh [options...]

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
    --presubmit                       Run presubmit verification script under ci/ (must be the first argument).
    --jobs=N                          Limit the build workers to N. Default: use all available cores.

Example usage:

    # Build the release configuration, run cmake if needed
    ./build.sh

    # Force run cmake and build the debug configuration
    ./build.sh --configure --debug

    # Build and run all unit tests with ASan
    ./build.sh --asan --run-tests

EOF
}

if [[ "${1:-}" == "--presubmit" ]]; then
    shift || true
    if [ -x "${ROOT_DIR}/ci/presubmit.sh" ]; then
        exec "${ROOT_DIR}/ci/presubmit.sh" "$@"
    fi
    echo "ERROR: No executable presubmit script found at ${ROOT_DIR}/ci/presubmit.sh." >&2
    exit 1
fi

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
        shift || true
        echo "Running test ${RUN_TEST}"
        ;;
    --unittest-output=*)
        UNITTEST_OUTPUT="${1#*=}"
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
        CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DSAN_BUILD=address"
        SAN_BUILD="address"
        shift || true
        echo "Using extra cmake arguments: ${CMAKE_EXTRA_ARGS}"
        ;;
    --tsan)
        CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DSAN_BUILD=thread"
        SAN_BUILD="thread"
        shift || true
        echo "Using extra cmake arguments: ${CMAKE_EXTRA_ARGS}"
        ;;
    --coverage)
        CMAKE_EXTRA_ARGS="${CMAKE_EXTRA_ARGS} -DENABLE_COVERAGE=ON"
        COVERAGE_BUILD="yes"
        # ci/generate_coverage_report.py runs GNU gcov, which needs
        # GCC-generated coverage data, so coverage builds always use GCC.
        export CC=gcc CXX=g++
        shift || true
        echo "Code coverage build is enabled (CC=gcc, CXX=g++)"
        ;;
    --presubmit)
        echo "ERROR: --presubmit must be the first argument; pass presubmit options after it." >&2
        print_usage >&2
        exit 1
        ;;
    --jobs=*)
        JOBS=${1#*=}
        shift || true
        ;;
    --verbose | -v)
        shift || true
        VERBOSE_ARGS="-v"
        echo "Verbose build: true"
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

if [[ "${SAN_BUILD}" != "no" && "${COVERAGE_BUILD}" == "yes" ]]; then
    echo "ERROR: --coverage cannot be combined with --asan or --tsan." >&2
    exit 1
fi

if [[ "${CMAKE_GENERATOR}" == "Ninja" ]]; then
  BUILD_TOOL="ninja"
else
  BUILD_TOOL="make -j$(num_proc)"
fi

function configure() {
    printf "${BOLD_PINK}Running cmake...${RESET}\n"
    printf "Generating ${GREEN}${CMAKE_GENERATOR}${RESET} build files\n"
    mkdir -p "${BUILD_DIR}"
    cd "${BUILD_DIR}"
    local BUILD_TYPE=$(capitalize_string ${BUILD_CONFIG})
    rm -rf CMakeCache.txt CMakeFiles
    printf "Running: cmake .. -DCMAKE_BUILD_TYPE=${BUILD_TYPE} -DCMAKE_POLICY_VERSION_MINIMUM=3.5 -DBUILD_UNIT_TESTS=ON -Wno-dev -G${CMAKE_GENERATOR} ${CMAKE_EXTRA_ARGS}\n"
    cmake .. -DCMAKE_BUILD_TYPE=${BUILD_TYPE} -DCMAKE_POLICY_VERSION_MINIMUM=3.5 -DBUILD_UNIT_TESTS=ON -Wno-dev -G"${CMAKE_GENERATOR}" ${CMAKE_EXTRA_ARGS}
    cd "${ROOT_DIR}"
}

function build() {
    printf "${BOLD_PINK}Building${RESET}\n"
    if [ -d "${BUILD_DIR}" ]; then
        cd "${BUILD_DIR}"
        if [ -z "${JOBS}" ]; then
            ${BUILD_TOOL} ${VERBOSE_ARGS} ${CMAKE_TARGET}
        else
            ${BUILD_TOOL} -j ${JOBS} ${VERBOSE_ARGS} ${CMAKE_TARGET}
        fi
        cd "${ROOT_DIR}"

        printf "\n${GREEN}Build Successful!${RESET}\n\n"
        printf "${BOLD_PINK}Library path:${RESET} ${BUILD_DIR}/src/libvmsdklib.a\n\n"

        if [ -z "${RUN_TEST}" ]; then
            printf "You may want to run the unit tests by executing:\n"
            printf "    ./build.sh ${ARGV} --run-tests\n\n"
        fi
    fi
}

function format() {
    cd "${ROOT_DIR}"
    printf "Formatting...\n"
    find src testing -name "*.h" -o -name "*.cc" | xargs clang-format -i
    printf "Applied clang-format\n"
}

function print_test_prefix() {
    printf "${BOLD_PINK}Running:${RESET} $1"
}

function print_test_ok() {
    printf " ... ${GREEN}ok${RESET}\n"
}

function print_test_summary() {
    printf "${BLUE}Test output can be found here:${RESET} ${TEST_OUTPUT_FILE}\n"
}

function print_test_error_and_exit() {
    printf " ... ${RED}failed${RESET}\n"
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

function check_tool() {
    local tool_name=$1
    local message=$2
    printf "Checking for ${tool_name}..."
    command -v "${tool_name}" >/dev/null ||
        (printf "${RED}failed${RESET}.\n${RED}ERROR${RESET} - could not locate tool '${tool_name}'. ${message}\n" && exit 1)
    printf "${GREEN}ok${RESET}\n"
}

function determine_ninja() {
    local os_name=$(uname -s)
    if [[ "${os_name}" == "Darwin" ]]; then
        echo "ninja"
    else
        local debian_output=$(cat /etc/*-release | grep -i debian | wc -l)
        if [ ${debian_output} -gt 0 ]; then
            echo "ninja"
        else
            echo "ninja-build"
        fi
    fi
}

function check_tools() {
    local tools="cmake ${CC:-gcc} ${CXX:-g++}"
    for tool in $tools; do
        check_tool ${tool}
    done

    local build_tool=$(determine_ninja)
    if [[ "${BUILD_TOOL}" =~ make ]]; then
        build_tool="make"
    fi
    check_tool ${build_tool}
}

function is_configure_required() {
    if [[ "${BUILD_TOOL}" =~ ninja ]]; then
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

    # Reconfigure when CXX names a different compiler than the cached one
    # (e.g. a coverage directory previously configured with Clang).
    local wanted_cxx
    wanted_cxx=$(command -v "${CXX:-}" 2>/dev/null || true)
    if [ -n "${wanted_cxx}" ]; then
        local cached_cxx
        cached_cxx=$(sed -n 's/^CMAKE_CXX_COMPILER:[A-Z]*=//p' "${BUILD_DIR}/CMakeCache.txt")
        if [ -z "${cached_cxx}" ] || [ "$(readlink -f "${wanted_cxx}")" != "$(readlink -f "${cached_cxx}")" ]; then
            echo "yes"
            return
        fi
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
    cd "${ROOT_DIR}"
}

if [[ "${CMAKE_GENERATOR}" == "Ninja" ]]; then
  BUILD_TOOL=$(determine_ninja)
else
  BUILD_TOOL="make -j$(num_proc)"
fi

trap cleanup EXIT
export CMAKE_POLICY_VERSION_MINIMUM=3.5

if [[ "${FORMAT}" == "yes" ]]; then
    format
fi

BUILD_DIR=${ROOT_DIR}/.build-${BUILD_CONFIG}
if [[ "${SAN_BUILD}" != "no" ]]; then
    printf "${BOLD_PINK}${SAN_BUILD} sanitizer build is enabled${RESET}\n"
    if [[ "${SAN_BUILD}" == "address" ]]; then
        BUILD_DIR=${BUILD_DIR}-asan
    else
        BUILD_DIR=${BUILD_DIR}-tsan
    fi
elif [[ "${COVERAGE_BUILD}" == "yes" ]]; then
    printf "${BOLD_PINK}code coverage build is enabled${RESET}\n"
    BUILD_DIR=${BUILD_DIR}-coverage
fi

TESTS_DIR=${BUILD_DIR}/tests
TEST_OUTPUT_FILE=${BUILD_DIR}/tests.out

printf "Checking if configure is required..."

FORCE_CMAKE=$(is_configure_required)
printf "${GREEN}${FORCE_CMAKE}${RESET}\n"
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

if [[ "${SAN_BUILD}" == "address" ]]; then
    export ASAN_OPTIONS="${ASAN_OPTIONS:+${ASAN_OPTIONS}:}detect_odr_violation=0"
fi

if [ -n "${RUN_TEST}" ] && [[ "${COVERAGE_BUILD}" == "yes" ]]; then
    # Clear stale coverage counters so reused coverage trees don't accumulate
    # execution counts across runs.
    find "${BUILD_DIR}" -name "*.gcda" -delete
fi

if [[ "${RUN_TEST}" == "all" ]]; then
    rm -f "${TEST_OUTPUT_FILE}"
    CURRENT_TEST_OUTPUT_FILE="${BUILD_DIR}/current_test.out"
    while read -r test; do
        echo "==> Running executable: ${test}" >> "${TEST_OUTPUT_FILE}"
        echo "" >> "${TEST_OUTPUT_FILE}"
        rm -f "${CURRENT_TEST_OUTPUT_FILE}"
        print_test_prefix "${test}"

        gtest_args="--gtest_brief=1"
        if [ -n "${UNITTEST_OUTPUT:-}" ]; then
            mkdir -p "${UNITTEST_OUTPUT}"
            gtest_args="${gtest_args} --gtest_output=xml:${UNITTEST_OUTPUT}/$(basename "${test}").xml"
        fi

        ("${test}" ${gtest_args} > "${CURRENT_TEST_OUTPUT_FILE}" 2>&1 && cat "${CURRENT_TEST_OUTPUT_FILE}" >> "${TEST_OUTPUT_FILE}" && print_test_ok) || { cat "${CURRENT_TEST_OUTPUT_FILE}" >> "${TEST_OUTPUT_FILE}"; print_test_error_and_exit; }
    done < <(find "${TESTS_DIR}" -maxdepth 1 -name "*_test" -type f)
    rm -f "${CURRENT_TEST_OUTPUT_FILE}"
    print_test_summary
elif [ -n "${RUN_TEST}" ]; then
    rm -f "${TEST_OUTPUT_FILE}"
    CURRENT_TEST_OUTPUT_FILE="${BUILD_DIR}/current_test.out"
    echo "==> Running executable: ${TESTS_DIR}/${RUN_TEST}" >> "${TEST_OUTPUT_FILE}"
    echo "" >> "${TEST_OUTPUT_FILE}"
    rm -f "${CURRENT_TEST_OUTPUT_FILE}"
    print_test_prefix "${TESTS_DIR}/${RUN_TEST}"

    gtest_args="--gtest_brief=1"
    if [ -n "${UNITTEST_OUTPUT:-}" ]; then
        mkdir -p "${UNITTEST_OUTPUT}"
        gtest_args="${gtest_args} --gtest_output=xml:${UNITTEST_OUTPUT}/${RUN_TEST}.xml"
    fi

    ("${TESTS_DIR}/${RUN_TEST}" ${gtest_args} > "${CURRENT_TEST_OUTPUT_FILE}" 2>&1 && cat "${CURRENT_TEST_OUTPUT_FILE}" >> "${TEST_OUTPUT_FILE}" && print_test_ok) || { cat "${CURRENT_TEST_OUTPUT_FILE}" >> "${TEST_OUTPUT_FILE}"; print_test_error_and_exit; }
    rm -f "${CURRENT_TEST_OUTPUT_FILE}"
    print_test_summary
fi

END_TIME=$(date +%s)
TEST_RUNTIME=$((END_TIME - START_TIME))
exit ${EXIT_CODE}
