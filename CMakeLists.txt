cmake_minimum_required(VERSION 3.16)

# Project definition

project(
  ValkeySearch
  LANGUAGES C CXX)
list(APPEND CMAKE_MODULE_PATH "${CMAKE_SOURCE_DIR}/cmake/Modules/")

# This project can only compile macOS / Linux, we can use the UNIX predefined
# variable to test this
if(NOT UNIX)
  message(FATAL_ERROR "valkey-search can only be built on Linux or macOS")
endif()

# Options
option(BUILD_UNIT_TESTS "Build valkey-search unit tests" ON)
option(WITH_SUBMODULES_SYSTEM "Use system submodules" OFF)
option(ENABLE_COVERAGE "Enable code coverage instrumentation" OFF)

set(SAN_BUILD
    ""
    CACHE STRING "Sanitizer to enable: 'address' or 'thread'")
if(SAN_BUILD AND NOT SAN_BUILD STREQUAL "address" AND NOT SAN_BUILD STREQUAL "thread")
  message(FATAL_ERROR "Supported sanitizers are 'address' or 'thread'")
endif()

if(BUILD_UNIT_TESTS)
  set(_VS_EFFECTIVE_BUILD_UNIT_TESTS ON CACHE INTERNAL
      "Effective BUILD_UNIT_TESTS value from last configure")
else()
  set(_VS_EFFECTIVE_BUILD_UNIT_TESTS OFF CACHE INTERNAL
      "Effective BUILD_UNIT_TESTS value from last configure")
endif()

if(ENABLE_COVERAGE)
  if(SAN_BUILD STREQUAL "address" OR SAN_BUILD STREQUAL "thread")
    message(FATAL_ERROR
      "ENABLE_COVERAGE cannot be combined with SAN_BUILD=${SAN_BUILD}.")
  endif()
  set(_vs_cov_flag_vars
      CMAKE_C_FLAGS
      CMAKE_CXX_FLAGS
      CMAKE_C_FLAGS_INIT
      CMAKE_CXX_FLAGS_INIT
      CMAKE_C_COMPILER_ARG1
      CMAKE_CXX_COMPILER_ARG1)
  if(CMAKE_BUILD_TYPE)
    string(TOUPPER "${CMAKE_BUILD_TYPE}" _vs_bt_upper)
    list(APPEND _vs_cov_flag_vars
         "CMAKE_C_FLAGS_${_vs_bt_upper}"
         "CMAKE_CXX_FLAGS_${_vs_bt_upper}")
  endif()
  if(CMAKE_CONFIGURATION_TYPES)
    foreach(_vs_cfg IN LISTS CMAKE_CONFIGURATION_TYPES)
      string(TOUPPER "${_vs_cfg}" _vs_cfg_upper)
      list(APPEND _vs_cov_flag_vars
           "CMAKE_C_FLAGS_${_vs_cfg_upper}"
           "CMAKE_CXX_FLAGS_${_vs_cfg_upper}")
    endforeach()
  endif()
  list(REMOVE_DUPLICATES _vs_cov_flag_vars)
  foreach(_vs_fvar IN LISTS _vs_cov_flag_vars)
    if(DEFINED ${_vs_fvar}
       AND "${${_vs_fvar}}" MATCHES "(^|[ \t;\"'])-fprofile-(dir(=|[ \t;\"']|$)|(generate|use|note)=)")
      message(FATAL_ERROR
        "ENABLE_COVERAGE does not support -fprofile-dir, -fprofile-generate=, -fprofile-use=, "
        "or -fprofile-note= (found in ${_vs_fvar}) because coverage counters (.gcda/.gcno) "
        "must remain inside the build directory.")
    endif()
  endforeach()
  get_directory_property(_vs_cov_dir_opts COMPILE_OPTIONS)
  if(_vs_cov_dir_opts
     AND "${_vs_cov_dir_opts}" MATCHES "(^|[ \t;\"'])-fprofile-(dir(=|[ \t;\"']|$)|(generate|use|note)=)")
    message(FATAL_ERROR
      "ENABLE_COVERAGE does not support -fprofile-dir, -fprofile-generate=, -fprofile-use=, "
      "or -fprofile-note= (found in COMPILE_OPTIONS) because coverage counters (.gcda/.gcno) "
      "must remain inside the build directory.")
  endif()
  if(NOT CMAKE_C_COMPILER_ID STREQUAL "GNU" OR NOT CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    message(FATAL_ERROR
      "ENABLE_COVERAGE requires GNU GCC/G++ (got C=${CMAKE_C_COMPILER_ID}, CXX=${CMAKE_CXX_COMPILER_ID}).")
  endif()
  string(REGEX MATCH "^([0-9]+)" _vs_c_major "${CMAKE_C_COMPILER_VERSION}")
  string(REGEX MATCH "^([0-9]+)" _vs_cxx_major "${CMAKE_CXX_COMPILER_VERSION}")
  if(NOT _vs_c_major OR NOT _vs_cxx_major OR NOT "${_vs_c_major}" STREQUAL "${_vs_cxx_major}")
    message(FATAL_ERROR
      "ENABLE_COVERAGE requires matching GNU GCC/G++ major versions "
      "(got C=${CMAKE_C_COMPILER_VERSION}, CXX=${CMAKE_CXX_COMPILER_VERSION}).")
  endif()
  set(_vs_gcc_major "${_vs_cxx_major}")
  set(_vs_cxx_base_cmd "${CMAKE_CXX_COMPILER}")
  set(_vs_cxx_arg1 "")
  if(CMAKE_CXX_COMPILER_ARG1)
    separate_arguments(_vs_cxx_arg1 UNIX_COMMAND "${CMAKE_CXX_COMPILER_ARG1}")
    list(APPEND _vs_cxx_base_cmd ${_vs_cxx_arg1})
  endif()

  set(_vs_gcov_candidates "")
  execute_process(
    COMMAND ${_vs_cxx_base_cmd} -print-prog-name=gcov
    OUTPUT_VARIABLE _vs_cc_gcov
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET
    RESULT_VARIABLE _vs_cc_gcov_rc)
  if(_vs_cc_gcov_rc EQUAL 0 AND _vs_cc_gcov MATCHES "/" AND EXISTS "${_vs_cc_gcov}")
    get_filename_component(_vs_cc_gcov_abs "${_vs_cc_gcov}" ABSOLUTE)
    list(APPEND _vs_gcov_candidates "${_vs_cc_gcov_abs}")
  endif()

  set(_vs_cxx_dirs "")
  if(_vs_cxx_arg1)
    list(GET _vs_cxx_arg1 0 _vs_cxx_first_arg)
    if(NOT _vs_cxx_first_arg MATCHES "^-")
      set(_vs_wrapped_cxx "")
      if(EXISTS "${_vs_cxx_first_arg}" AND NOT IS_DIRECTORY "${_vs_cxx_first_arg}")
        get_filename_component(_vs_wrapped_cxx "${_vs_cxx_first_arg}" ABSOLUTE)
      else()
        unset(_vs_wrapped_cxx_prog CACHE)
        find_program(_vs_wrapped_cxx_prog NAMES "${_vs_cxx_first_arg}")
        if(_vs_wrapped_cxx_prog)
          get_filename_component(_vs_wrapped_cxx "${_vs_wrapped_cxx_prog}" ABSOLUTE)
        endif()
        unset(_vs_wrapped_cxx_prog CACHE)
      endif()
      if(_vs_wrapped_cxx)
        get_filename_component(_vs_wrapped_cxx_dir "${_vs_wrapped_cxx}" DIRECTORY)
        list(APPEND _vs_cxx_dirs "${_vs_wrapped_cxx_dir}")
      endif()
    endif()
  endif()
  get_filename_component(_vs_cxx_dir "${CMAKE_CXX_COMPILER}" DIRECTORY)
  list(APPEND _vs_cxx_dirs "${_vs_cxx_dir}")
  list(REMOVE_DUPLICATES _vs_cxx_dirs)
  foreach(_vs_dir IN LISTS _vs_cxx_dirs)
    if(EXISTS "${_vs_dir}/gcov-${_vs_gcc_major}")
      get_filename_component(_vs_cand_abs "${_vs_dir}/gcov-${_vs_gcc_major}" ABSOLUTE)
      list(APPEND _vs_gcov_candidates "${_vs_cand_abs}")
    endif()
    if(EXISTS "${_vs_dir}/gcov")
      get_filename_component(_vs_cand_abs "${_vs_dir}/gcov" ABSOLUTE)
      list(APPEND _vs_gcov_candidates "${_vs_cand_abs}")
    endif()
  endforeach()
  unset(_vs_gcov_ver_prog CACHE)
  find_program(_vs_gcov_ver_prog NAMES "gcov-${_vs_gcc_major}")
  if(_vs_gcov_ver_prog)
    get_filename_component(_vs_cand_abs "${_vs_gcov_ver_prog}" ABSOLUTE)
    list(APPEND _vs_gcov_candidates "${_vs_cand_abs}")
  endif()
  unset(_vs_gcov_ver_prog CACHE)
  unset(_vs_gcov_default_prog CACHE)
  find_program(_vs_gcov_default_prog NAMES gcov)
  if(_vs_gcov_default_prog)
    get_filename_component(_vs_cand_abs "${_vs_gcov_default_prog}" ABSOLUTE)
    list(APPEND _vs_gcov_candidates "${_vs_cand_abs}")
  endif()
  unset(_vs_gcov_default_prog CACHE)
  list(REMOVE_DUPLICATES _vs_gcov_candidates)

  set(_vs_gcov_probe_dir "${CMAKE_BINARY_DIR}/.vs_gcov_probe")
  file(REMOVE_RECURSE "${_vs_gcov_probe_dir}")
  file(MAKE_DIRECTORY "${_vs_gcov_probe_dir}")
  file(WRITE "${_vs_gcov_probe_dir}/probe_c.c"
    "int vs_gcov_probe_c(void) { return 0; }\n")
  file(WRITE "${_vs_gcov_probe_dir}/probe_cxx.cc"
    "int vs_gcov_probe_cxx() { return 0; }\n")

  set(_vs_c_probe_cmd "${CMAKE_C_COMPILER}")
  if(CMAKE_C_COMPILER_ARG1)
    separate_arguments(_vs_c_arg1 UNIX_COMMAND "${CMAKE_C_COMPILER_ARG1}")
    list(APPEND _vs_c_probe_cmd ${_vs_c_arg1})
  endif()
  list(APPEND _vs_c_probe_cmd --coverage -c "${_vs_gcov_probe_dir}/probe_c.c"
      -o "${_vs_gcov_probe_dir}/probe_c.o")
  execute_process(
    COMMAND ${_vs_c_probe_cmd}
    WORKING_DIRECTORY "${_vs_gcov_probe_dir}"
    OUTPUT_QUIET
    ERROR_VARIABLE _vs_c_probe_err
    RESULT_VARIABLE _vs_c_probe_rc)
  if(NOT _vs_c_probe_rc EQUAL 0 OR NOT EXISTS "${_vs_gcov_probe_dir}/probe_c.gcno")
    file(REMOVE_RECURSE "${_vs_gcov_probe_dir}")
    message(FATAL_ERROR
      "ENABLE_COVERAGE failed to compile C coverage probe with ${CMAKE_C_COMPILER}: ${_vs_c_probe_err}")
  endif()

  set(_vs_cxx_probe_cmd ${_vs_cxx_base_cmd} --coverage -c "${_vs_gcov_probe_dir}/probe_cxx.cc"
      -o "${_vs_gcov_probe_dir}/probe_cxx.o")
  execute_process(
    COMMAND ${_vs_cxx_probe_cmd}
    WORKING_DIRECTORY "${_vs_gcov_probe_dir}"
    OUTPUT_QUIET
    ERROR_VARIABLE _vs_cxx_probe_err
    RESULT_VARIABLE _vs_cxx_probe_rc)
  if(NOT _vs_cxx_probe_rc EQUAL 0 OR NOT EXISTS "${_vs_gcov_probe_dir}/probe_cxx.gcno")
    file(REMOVE_RECURSE "${_vs_gcov_probe_dir}")
    message(FATAL_ERROR
      "ENABLE_COVERAGE failed to compile C++ coverage probe with ${CMAKE_CXX_COMPILER}: ${_vs_cxx_probe_err}")
  endif()

  set(_vs_matched_gcov "")
  foreach(_vs_gcov_cand IN LISTS _vs_gcov_candidates)
    execute_process(
      COMMAND "${CMAKE_COMMAND}" -E env LC_ALL=C "${_vs_gcov_cand}" --version
      OUTPUT_VARIABLE _vs_gcov_ver_out
      ERROR_QUIET
      RESULT_VARIABLE _vs_gcov_rc)
    if(NOT _vs_gcov_rc EQUAL 0)
      continue()
    endif()
    string(REGEX REPLACE "\r?\n.*" "" _vs_gcov_first_line "${_vs_gcov_ver_out}")
    set(_vs_gcov_major "")
    if(_vs_gcov_first_line MATCHES "\\)[ \t]+([0-9]+)")
      set(_vs_gcov_major "${CMAKE_MATCH_1}")
    elseif(_vs_gcov_first_line MATCHES "([0-9]+)\\.[0-9]+")
      set(_vs_gcov_major "${CMAKE_MATCH_1}")
    endif()
    if(NOT "${_vs_gcov_major}" STREQUAL "${_vs_gcc_major}")
      continue()
    endif()

    set(_vs_cand_format_ok TRUE)
    foreach(_vs_probe_pair IN ITEMS "probe_c.gcno:probe_c.c" "probe_cxx.gcno:probe_cxx.cc")
      string(REGEX REPLACE ":.*" "" _vs_p_gcno "${_vs_probe_pair}")
      string(REGEX REPLACE "^[^:]*:" "" _vs_p_src "${_vs_probe_pair}")
      set(_vs_p_out "${_vs_gcov_probe_dir}/out_${_vs_p_gcno}")
      file(REMOVE_RECURSE "${_vs_p_out}")
      file(MAKE_DIRECTORY "${_vs_p_out}")
      execute_process(
        COMMAND "${CMAKE_COMMAND}" -E env LC_ALL=C "${_vs_gcov_cand}" -j -o
                "${_vs_gcov_probe_dir}/${_vs_p_gcno}" "${_vs_p_src}"
        WORKING_DIRECTORY "${_vs_p_out}"
        OUTPUT_QUIET
        ERROR_VARIABLE _vs_p_err
        RESULT_VARIABLE _vs_p_rc)
      string(REPLACE "[" "[[]" _vs_p_out_glob "${_vs_p_out}")
      string(REPLACE "*" "[*]" _vs_p_out_glob "${_vs_p_out_glob}")
      string(REPLACE "?" "[?]" _vs_p_out_glob "${_vs_p_out_glob}")
      file(GLOB _vs_p_jsons "${_vs_p_out_glob}/*.gcov.json.gz")
      if(NOT _vs_p_rc EQUAL 0 OR NOT _vs_p_jsons)
        set(_vs_cand_format_ok FALSE)
        break()
      endif()
      if(_vs_p_err)
        string(REPLACE "\r\n" "\n" _vs_p_err_norm "${_vs_p_err}")
        string(REPLACE ";" "\\;" _vs_p_err_norm "${_vs_p_err_norm}")
        string(REPLACE "\n" ";" _vs_p_err_lines "${_vs_p_err_norm}")
        foreach(_vs_p_line IN LISTS _vs_p_err_lines)
          string(STRIP "${_vs_p_line}" _vs_p_trim)
          if("${_vs_p_trim}" STREQUAL ""
             OR _vs_p_trim MATCHES "cannot open data file, assuming not executed"
             OR _vs_p_trim MATCHES "no functions found")
            continue()
          endif()
          set(_vs_cand_format_ok FALSE)
          break()
        endforeach()
        if(NOT _vs_cand_format_ok)
          break()
        endif()
      endif()
    endforeach()
    if(_vs_cand_format_ok)
      set(_vs_matched_gcov "${_vs_gcov_cand}")
      break()
    endif()
  endforeach()
  file(REMOVE_RECURSE "${_vs_gcov_probe_dir}")
  if(NOT _vs_matched_gcov)
    message(FATAL_ERROR
      "ENABLE_COVERAGE requires a gcov binary compatible with GCC ${CMAKE_CXX_COMPILER_VERSION} "
      "(major ${_vs_gcc_major}) profile format, but no compatible gcov binary was found.")
  endif()
  get_filename_component(_vs_matched_gcov "${_vs_matched_gcov}" ABSOLUTE)
  set(_VS_COVERAGE_GCC_MAJOR "${_vs_gcc_major}" CACHE INTERNAL
      "GCC major version used for coverage instrumentation")
  set(_VS_COVERAGE_GCOV "${_vs_matched_gcov}" CACHE INTERNAL
      "gcov binary matched to GCC during coverage configure")
  set(_VS_EFFECTIVE_ENABLE_COVERAGE ON CACHE INTERNAL
      "Effective ENABLE_COVERAGE value from last configure")
else()
  unset(_VS_COVERAGE_GCC_MAJOR CACHE)
  unset(_VS_COVERAGE_GCOV CACHE)
  set(_VS_EFFECTIVE_ENABLE_COVERAGE OFF CACHE INTERNAL
      "Effective ENABLE_COVERAGE value from last configure")
endif()

include(ccache)
include(linker)

if(APPLE)
  add_compile_options(-Wno-defaulted-function-deleted)
endif()

# Initialise submodules (gRPC, Protobuf, GTest & Abseil)
add_subdirectory(submodules)

if(SAN_BUILD STREQUAL "address" OR SAN_BUILD STREQUAL "thread")
  message(STATUS "${SAN_BUILD} sanitizer is enabled")
endif()

message(STATUS "GRPC_CPP_PLUGIN_PATH is set to ${GRPC_CPP_PLUGIN_PATH}")
message(STATUS "protoc_EXE is set to ${protoc_EXE}")
message(STATUS "highwayhash include path: ${HIGHWAY_HASH_INCLUDE_PATH}")

if(ENABLE_COVERAGE)
  message(STATUS "Code coverage instrumentation enabled")
  add_compile_options(--coverage -g -O0)
  add_link_options(--coverage)
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

include_directories(${CMAKE_SOURCE_DIR})
include_directories(${CMAKE_BINARY_DIR}/.deps/install/include)
include_directories(${CMAKE_SOURCE_DIR}/third_party/icu/source/common)
include_directories(${CMAKE_SOURCE_DIR}/third_party/icu/source/i18n)

include(valkey_search)

# Before any add_subdirectory() that defines tests: add_test() is ignored
# until enable_testing() has run, and vmsdk/testing defines tests too.
if(BUILD_UNIT_TESTS)
  enable_testing()
endif()

add_subdirectory(vmsdk)
add_subdirectory(third_party)
add_subdirectory(src)

if(BUILD_UNIT_TESTS)
  message(STATUS "Building tests")
  add_subdirectory(testing)
  add_subdirectory(integration)
endif()

# Atomically update the root compile_commands.json symlink (portable Linux + macOS)
file(RELATIVE_PATH REL_COMPILE_COMMANDS "${CMAKE_SOURCE_DIR}" "${CMAKE_BINARY_DIR}/compile_commands.json")
string(MD5 _VS_BUILD_DIR_HASH "${CMAKE_BINARY_DIR}")
string(SUBSTRING "${_VS_BUILD_DIR_HASH}" 0 8 _VS_BUILD_DIR_HASH)
string(RANDOM LENGTH 8 _VS_CC_RAND)
set(_VS_CC_TMP "${CMAKE_SOURCE_DIR}/.compile_commands.json.tmp.${_VS_BUILD_DIR_HASH}.${_VS_CC_RAND}")
execute_process(
  COMMAND "${CMAKE_COMMAND}" -E create_symlink "${REL_COMPILE_COMMANDS}" "${_VS_CC_TMP}"
  RESULT_VARIABLE _VS_CC_LINK_RC)
if(_VS_CC_LINK_RC EQUAL 0)
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -E rename "${_VS_CC_TMP}" "${CMAKE_SOURCE_DIR}/compile_commands.json"
    RESULT_VARIABLE _VS_CC_RENAME_RC)
  if(NOT _VS_CC_RENAME_RC EQUAL 0)
    file(REMOVE "${_VS_CC_TMP}")
  endif()
endif()

# Ensure every build atomically updates the root symlink to this build directory
add_custom_target(
  update_compile_commands ALL
  COMMAND
    /bin/sh -c
    "tmp=\"$1.$$\"; trap 'rm -f \"$tmp\"' EXIT; \"$2\" -E create_symlink \"$3\" \"$tmp\" && \"$2\" -E rename \"$tmp\" \"$4\""
    _ "${CMAKE_SOURCE_DIR}/.compile_commands.json.tmp.${_VS_BUILD_DIR_HASH}"
    "${CMAKE_COMMAND}" "${REL_COMPILE_COMMANDS}"
    "${CMAKE_SOURCE_DIR}/compile_commands.json"
  VERBATIM
  COMMENT "Updating compile_commands.json symlink to ${REL_COMPILE_COMMANDS}")

