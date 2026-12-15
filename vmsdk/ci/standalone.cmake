# CMake configuration for building and testing vmsdk outside the parent
# valkey-search CMake project (both standalone and as an add_subdirectory()
# submodule in an external CMake project).

if(_vmsdk_in_valkey_search)
  return()
endif()

get_filename_component(VMSDK_ROOT "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)

if(_vmsdk_is_standalone)
  set(SAN_BUILD "" CACHE STRING "Sanitizer to enable: 'address' or 'thread'")
endif()

# Require a separate build tree when switching SAN_BUILD (e.g. normal <->
# address <-> thread) so cached <pkg>_DIR entries, FetchContent trees, and
# compiled objects cannot mix instrumented and uninstrumented artifacts.
# Checked before mutating any standalone coverage or effective-mode cache
# entries so a rejected sanitizer switch leaves an existing build tree intact.
if(DEFINED _VMSDK_PREV_SAN_BUILD AND NOT "${_VMSDK_PREV_SAN_BUILD}" STREQUAL "${SAN_BUILD}")
  message(FATAL_ERROR
    "Changing SAN_BUILD from '${_VMSDK_PREV_SAN_BUILD}' to '${SAN_BUILD}' in an "
    "existing build directory is not supported. Use a separate build directory "
    "(or clean the cache) when switching sanitizer mode.")
endif()

if(_vmsdk_is_standalone)
  set(CMAKE_CXX_STANDARD 20)
  set(CMAKE_CXX_STANDARD_REQUIRED ON)
  set(CMAKE_CXX_EXTENSIONS OFF)
  set(CMAKE_EXPORT_COMPILE_COMMANDS ON CACHE BOOL "Export compile_commands.json" FORCE)

  if(SAN_BUILD STREQUAL "address" OR SAN_BUILD STREQUAL "thread")
    message(STATUS "${SAN_BUILD} sanitizer is enabled")
    add_compile_options("-fsanitize=${SAN_BUILD}" -fno-omit-frame-pointer)
    add_link_options("-fsanitize=${SAN_BUILD}")
    add_compile_definitions("SAN_BUILD=${SAN_BUILD}")
  elseif(SAN_BUILD)
    message(FATAL_ERROR "Supported sanitizers are 'address' or 'thread'")
  endif()

  option(ENABLE_COVERAGE "Enable code coverage instrumentation" OFF)
  if(ENABLE_COVERAGE)
    if(SAN_BUILD STREQUAL "address" OR SAN_BUILD STREQUAL "thread")
      message(FATAL_ERROR
        "ENABLE_COVERAGE cannot be combined with SAN_BUILD=${SAN_BUILD}.")
    endif()
    set(_vmsdk_cov_flag_vars
        CMAKE_C_FLAGS
        CMAKE_CXX_FLAGS
        CMAKE_C_FLAGS_INIT
        CMAKE_CXX_FLAGS_INIT
        CMAKE_C_COMPILER_ARG1
        CMAKE_CXX_COMPILER_ARG1)
    if(CMAKE_BUILD_TYPE)
      string(TOUPPER "${CMAKE_BUILD_TYPE}" _vmsdk_bt_upper)
      list(APPEND _vmsdk_cov_flag_vars
           "CMAKE_C_FLAGS_${_vmsdk_bt_upper}"
           "CMAKE_CXX_FLAGS_${_vmsdk_bt_upper}")
    endif()
    if(CMAKE_CONFIGURATION_TYPES)
      foreach(_vmsdk_cfg IN LISTS CMAKE_CONFIGURATION_TYPES)
        string(TOUPPER "${_vmsdk_cfg}" _vmsdk_cfg_upper)
        list(APPEND _vmsdk_cov_flag_vars
             "CMAKE_C_FLAGS_${_vmsdk_cfg_upper}"
             "CMAKE_CXX_FLAGS_${_vmsdk_cfg_upper}")
      endforeach()
    endif()
    list(REMOVE_DUPLICATES _vmsdk_cov_flag_vars)
    foreach(_vmsdk_fvar IN LISTS _vmsdk_cov_flag_vars)
      if(DEFINED ${_vmsdk_fvar}
         AND "${${_vmsdk_fvar}}" MATCHES "(^|[ \t;\"'])-fprofile-(dir(=|[ \t;\"']|$)|(generate|use|note)=)")
        message(FATAL_ERROR
          "ENABLE_COVERAGE does not support -fprofile-dir, -fprofile-generate=, -fprofile-use=, "
          "or -fprofile-note= (found in ${_vmsdk_fvar}) because coverage counters (.gcda/.gcno) "
          "must remain inside the build directory.")
      endif()
    endforeach()
    get_directory_property(_vmsdk_cov_dir_opts COMPILE_OPTIONS)
    if(_vmsdk_cov_dir_opts
       AND "${_vmsdk_cov_dir_opts}" MATCHES "(^|[ \t;\"'])-fprofile-(dir(=|[ \t;\"']|$)|(generate|use|note)=)")
      message(FATAL_ERROR
        "ENABLE_COVERAGE does not support -fprofile-dir, -fprofile-generate=, -fprofile-use=, "
        "or -fprofile-note= (found in COMPILE_OPTIONS) because coverage counters (.gcda/.gcno) "
        "must remain inside the build directory.")
    endif()
    if(NOT CMAKE_C_COMPILER_ID STREQUAL "GNU" OR NOT CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
      message(FATAL_ERROR
        "ENABLE_COVERAGE requires GNU GCC/G++ (got C=${CMAKE_C_COMPILER_ID}, CXX=${CMAKE_CXX_COMPILER_ID}).")
    endif()
    string(REGEX MATCH "^([0-9]+)" _vmsdk_c_major "${CMAKE_C_COMPILER_VERSION}")
    string(REGEX MATCH "^([0-9]+)" _vmsdk_cxx_major "${CMAKE_CXX_COMPILER_VERSION}")
    if(NOT _vmsdk_c_major OR NOT _vmsdk_cxx_major OR NOT "${_vmsdk_c_major}" STREQUAL "${_vmsdk_cxx_major}")
      message(FATAL_ERROR
        "ENABLE_COVERAGE requires matching GNU GCC/G++ major versions "
        "(got C=${CMAKE_C_COMPILER_VERSION}, CXX=${CMAKE_CXX_COMPILER_VERSION}).")
    endif()
    set(_vmsdk_gcc_major "${_vmsdk_cxx_major}")
    set(_vmsdk_cxx_base_cmd "${CMAKE_CXX_COMPILER}")
    set(_vmsdk_cxx_arg1 "")
    if(CMAKE_CXX_COMPILER_ARG1)
      separate_arguments(_vmsdk_cxx_arg1 UNIX_COMMAND "${CMAKE_CXX_COMPILER_ARG1}")
      list(APPEND _vmsdk_cxx_base_cmd ${_vmsdk_cxx_arg1})
    endif()

    set(_vmsdk_gcov_candidates "")
    execute_process(
      COMMAND ${_vmsdk_cxx_base_cmd} -print-prog-name=gcov
      OUTPUT_VARIABLE _vmsdk_cc_gcov
      OUTPUT_STRIP_TRAILING_WHITESPACE
      ERROR_QUIET
      RESULT_VARIABLE _vmsdk_cc_gcov_rc)
    if(_vmsdk_cc_gcov_rc EQUAL 0 AND _vmsdk_cc_gcov MATCHES "/" AND EXISTS "${_vmsdk_cc_gcov}")
      get_filename_component(_vmsdk_cc_gcov_abs "${_vmsdk_cc_gcov}" ABSOLUTE)
      list(APPEND _vmsdk_gcov_candidates "${_vmsdk_cc_gcov_abs}")
    endif()

    set(_vmsdk_cxx_dirs "")
    if(_vmsdk_cxx_arg1)
      list(GET _vmsdk_cxx_arg1 0 _vmsdk_cxx_first_arg)
      if(NOT _vmsdk_cxx_first_arg MATCHES "^-")
        set(_vmsdk_wrapped_cxx "")
        if(EXISTS "${_vmsdk_cxx_first_arg}" AND NOT IS_DIRECTORY "${_vmsdk_cxx_first_arg}")
          get_filename_component(_vmsdk_wrapped_cxx "${_vmsdk_cxx_first_arg}" ABSOLUTE)
        else()
          unset(_vmsdk_wrapped_cxx_prog CACHE)
          find_program(_vmsdk_wrapped_cxx_prog NAMES "${_vmsdk_cxx_first_arg}")
          if(_vmsdk_wrapped_cxx_prog)
            get_filename_component(_vmsdk_wrapped_cxx "${_vmsdk_wrapped_cxx_prog}" ABSOLUTE)
          endif()
          unset(_vmsdk_wrapped_cxx_prog CACHE)
        endif()
        if(_vmsdk_wrapped_cxx)
          get_filename_component(_vmsdk_wrapped_cxx_dir "${_vmsdk_wrapped_cxx}" DIRECTORY)
          list(APPEND _vmsdk_cxx_dirs "${_vmsdk_wrapped_cxx_dir}")
        endif()
      endif()
    endif()
    get_filename_component(_vmsdk_cxx_dir "${CMAKE_CXX_COMPILER}" DIRECTORY)
    list(APPEND _vmsdk_cxx_dirs "${_vmsdk_cxx_dir}")
    list(REMOVE_DUPLICATES _vmsdk_cxx_dirs)
    foreach(_vmsdk_dir IN LISTS _vmsdk_cxx_dirs)
      if(EXISTS "${_vmsdk_dir}/gcov-${_vmsdk_gcc_major}")
        get_filename_component(_vmsdk_cand_abs "${_vmsdk_dir}/gcov-${_vmsdk_gcc_major}" ABSOLUTE)
        list(APPEND _vmsdk_gcov_candidates "${_vmsdk_cand_abs}")
      endif()
      if(EXISTS "${_vmsdk_dir}/gcov")
        get_filename_component(_vmsdk_cand_abs "${_vmsdk_dir}/gcov" ABSOLUTE)
        list(APPEND _vmsdk_gcov_candidates "${_vmsdk_cand_abs}")
      endif()
    endforeach()
    unset(_vmsdk_gcov_ver_prog CACHE)
    find_program(_vmsdk_gcov_ver_prog NAMES "gcov-${_vmsdk_gcc_major}")
    if(_vmsdk_gcov_ver_prog)
      get_filename_component(_vmsdk_cand_abs "${_vmsdk_gcov_ver_prog}" ABSOLUTE)
      list(APPEND _vmsdk_gcov_candidates "${_vmsdk_cand_abs}")
    endif()
    unset(_vmsdk_gcov_ver_prog CACHE)
    unset(_vmsdk_gcov_default_prog CACHE)
    find_program(_vmsdk_gcov_default_prog NAMES gcov)
    if(_vmsdk_gcov_default_prog)
      get_filename_component(_vmsdk_cand_abs "${_vmsdk_gcov_default_prog}" ABSOLUTE)
      list(APPEND _vmsdk_gcov_candidates "${_vmsdk_cand_abs}")
    endif()
    unset(_vmsdk_gcov_default_prog CACHE)
    list(REMOVE_DUPLICATES _vmsdk_gcov_candidates)

    set(_vmsdk_gcov_probe_dir "${CMAKE_BINARY_DIR}/.vmsdk_gcov_probe")
    file(REMOVE_RECURSE "${_vmsdk_gcov_probe_dir}")
    file(MAKE_DIRECTORY "${_vmsdk_gcov_probe_dir}")
    file(WRITE "${_vmsdk_gcov_probe_dir}/probe_c.c"
      "int vmsdk_gcov_probe_c(void) { return 0; }\n")
    file(WRITE "${_vmsdk_gcov_probe_dir}/probe_cxx.cc"
      "int vmsdk_gcov_probe_cxx() { return 0; }\n")

    set(_vmsdk_c_probe_cmd "${CMAKE_C_COMPILER}")
    if(CMAKE_C_COMPILER_ARG1)
      separate_arguments(_vmsdk_c_arg1 UNIX_COMMAND "${CMAKE_C_COMPILER_ARG1}")
      list(APPEND _vmsdk_c_probe_cmd ${_vmsdk_c_arg1})
    endif()
    list(APPEND _vmsdk_c_probe_cmd --coverage -c "${_vmsdk_gcov_probe_dir}/probe_c.c"
        -o "${_vmsdk_gcov_probe_dir}/probe_c.o")
    execute_process(
      COMMAND ${_vmsdk_c_probe_cmd}
      WORKING_DIRECTORY "${_vmsdk_gcov_probe_dir}"
      OUTPUT_QUIET
      ERROR_VARIABLE _vmsdk_c_probe_err
      RESULT_VARIABLE _vmsdk_c_probe_rc)
    if(NOT _vmsdk_c_probe_rc EQUAL 0 OR NOT EXISTS "${_vmsdk_gcov_probe_dir}/probe_c.gcno")
      file(REMOVE_RECURSE "${_vmsdk_gcov_probe_dir}")
      message(FATAL_ERROR
        "ENABLE_COVERAGE failed to compile C coverage probe with ${CMAKE_C_COMPILER}: ${_vmsdk_c_probe_err}")
    endif()

    set(_vmsdk_cxx_probe_cmd ${_vmsdk_cxx_base_cmd} --coverage -c "${_vmsdk_gcov_probe_dir}/probe_cxx.cc"
        -o "${_vmsdk_gcov_probe_dir}/probe_cxx.o")
    execute_process(
      COMMAND ${_vmsdk_cxx_probe_cmd}
      WORKING_DIRECTORY "${_vmsdk_gcov_probe_dir}"
      OUTPUT_QUIET
      ERROR_VARIABLE _vmsdk_cxx_probe_err
      RESULT_VARIABLE _vmsdk_cxx_probe_rc)
    if(NOT _vmsdk_cxx_probe_rc EQUAL 0 OR NOT EXISTS "${_vmsdk_gcov_probe_dir}/probe_cxx.gcno")
      file(REMOVE_RECURSE "${_vmsdk_gcov_probe_dir}")
      message(FATAL_ERROR
        "ENABLE_COVERAGE failed to compile C++ coverage probe with ${CMAKE_CXX_COMPILER}: ${_vmsdk_cxx_probe_err}")
    endif()

    set(_vmsdk_matched_gcov "")
    foreach(_vmsdk_gcov_cand IN LISTS _vmsdk_gcov_candidates)
      execute_process(
        COMMAND "${CMAKE_COMMAND}" -E env LC_ALL=C "${_vmsdk_gcov_cand}" --version
        OUTPUT_VARIABLE _vmsdk_gcov_ver_out
        ERROR_QUIET
        RESULT_VARIABLE _vmsdk_gcov_rc)
      if(NOT _vmsdk_gcov_rc EQUAL 0)
        continue()
      endif()
      string(REGEX REPLACE "\r?\n.*" "" _vmsdk_gcov_first_line "${_vmsdk_gcov_ver_out}")
      set(_vmsdk_gcov_major "")
      if(_vmsdk_gcov_first_line MATCHES "\\)[ \t]+([0-9]+)")
        set(_vmsdk_gcov_major "${CMAKE_MATCH_1}")
      elseif(_vmsdk_gcov_first_line MATCHES "([0-9]+)\\.[0-9]+")
        set(_vmsdk_gcov_major "${CMAKE_MATCH_1}")
      endif()
      if(NOT "${_vmsdk_gcov_major}" STREQUAL "${_vmsdk_gcc_major}")
        continue()
      endif()

      set(_vmsdk_cand_format_ok TRUE)
      foreach(_vmsdk_probe_pair IN ITEMS "probe_c.gcno:probe_c.c" "probe_cxx.gcno:probe_cxx.cc")
        string(REGEX REPLACE ":.*" "" _vmsdk_p_gcno "${_vmsdk_probe_pair}")
        string(REGEX REPLACE "^[^:]*:" "" _vmsdk_p_src "${_vmsdk_probe_pair}")
        set(_vmsdk_p_out "${_vmsdk_gcov_probe_dir}/out_${_vmsdk_p_gcno}")
        file(REMOVE_RECURSE "${_vmsdk_p_out}")
        file(MAKE_DIRECTORY "${_vmsdk_p_out}")
        execute_process(
          COMMAND "${CMAKE_COMMAND}" -E env LC_ALL=C "${_vmsdk_gcov_cand}" -j -o
                  "${_vmsdk_gcov_probe_dir}/${_vmsdk_p_gcno}" "${_vmsdk_p_src}"
          WORKING_DIRECTORY "${_vmsdk_p_out}"
          OUTPUT_QUIET
          ERROR_VARIABLE _vmsdk_p_err
          RESULT_VARIABLE _vmsdk_p_rc)
        string(REPLACE "[" "[[]" _vmsdk_p_out_glob "${_vmsdk_p_out}")
        string(REPLACE "*" "[*]" _vmsdk_p_out_glob "${_vmsdk_p_out_glob}")
        string(REPLACE "?" "[?]" _vmsdk_p_out_glob "${_vmsdk_p_out_glob}")
        file(GLOB _vmsdk_p_jsons "${_vmsdk_p_out_glob}/*.gcov.json.gz")
        if(NOT _vmsdk_p_rc EQUAL 0 OR NOT _vmsdk_p_jsons)
          set(_vmsdk_cand_format_ok FALSE)
          break()
        endif()
        if(_vmsdk_p_err)
          string(REPLACE "\r\n" "\n" _vmsdk_p_err_norm "${_vmsdk_p_err}")
          string(REPLACE ";" "\\;" _vmsdk_p_err_norm "${_vmsdk_p_err_norm}")
          string(REPLACE "\n" ";" _vmsdk_p_err_lines "${_vmsdk_p_err_norm}")
          foreach(_vmsdk_p_line IN LISTS _vmsdk_p_err_lines)
            string(STRIP "${_vmsdk_p_line}" _vmsdk_p_trim)
            if("${_vmsdk_p_trim}" STREQUAL ""
               OR _vmsdk_p_trim MATCHES "cannot open data file, assuming not executed"
               OR _vmsdk_p_trim MATCHES "no functions found")
              continue()
            endif()
            set(_vmsdk_cand_format_ok FALSE)
            break()
          endforeach()
          if(NOT _vmsdk_cand_format_ok)
            break()
          endif()
        endif()
      endforeach()
      if(_vmsdk_cand_format_ok)
        set(_vmsdk_matched_gcov "${_vmsdk_gcov_cand}")
        break()
      endif()
    endforeach()
    file(REMOVE_RECURSE "${_vmsdk_gcov_probe_dir}")
    if(NOT _vmsdk_matched_gcov)
      message(FATAL_ERROR
        "ENABLE_COVERAGE requires a gcov binary compatible with GCC ${CMAKE_CXX_COMPILER_VERSION} "
        "(major ${_vmsdk_gcc_major}) profile format, but no compatible gcov binary was found.")
    endif()
    get_filename_component(_vmsdk_matched_gcov "${_vmsdk_matched_gcov}" ABSOLUTE)
    set(_VMSDK_COVERAGE_GCC_MAJOR "${_vmsdk_gcc_major}" CACHE INTERNAL
        "GCC major version used for coverage instrumentation")
    set(_VMSDK_COVERAGE_GCOV "${_vmsdk_matched_gcov}" CACHE INTERNAL
        "gcov binary matched to GCC during coverage configure")
    message(STATUS "Code coverage instrumentation enabled (gcov: ${_vmsdk_matched_gcov})")
    add_compile_options(--coverage -O0 -g)
    add_link_options(--coverage)
  else()
    unset(_VMSDK_COVERAGE_GCC_MAJOR CACHE)
    unset(_VMSDK_COVERAGE_GCOV CACHE)
  endif()

  set(_VMSDK_EFFECTIVE_SAN_BUILD "${SAN_BUILD}" CACHE INTERNAL "Effective SAN_BUILD")
  if(ENABLE_COVERAGE)
    set(_VMSDK_EFFECTIVE_ENABLE_COVERAGE "ON" CACHE INTERNAL "Effective ENABLE_COVERAGE")
  else()
    set(_VMSDK_EFFECTIVE_ENABLE_COVERAGE "OFF" CACHE INTERNAL "Effective ENABLE_COVERAGE")
  endif()
  set(_VMSDK_EFFECTIVE_BUILD_TYPE "${CMAKE_BUILD_TYPE}" CACHE INTERNAL "Effective CMAKE_BUILD_TYPE")
  if(_vmsdk_build_tests)
    set(_VMSDK_EFFECTIVE_BUILD_TESTS "ON" CACHE INTERNAL "Effective _vmsdk_build_tests")
  else()
    set(_VMSDK_EFFECTIVE_BUILD_TESTS "OFF" CACHE INTERNAL "Effective _vmsdk_build_tests")
  endif()
endif()

# Enable PIC for vmsdk targets and FetchContent/bundled dependencies in both
# standalone and external submodule builds so static archives can be linked
# into shared Valkey modules. Because ci/standalone.cmake is included in
# vmsdk's subdirectory scope, this normal variable does not leak into the
# parent project's own targets.
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Sanitizer package isolation applies in BOTH standalone and external submodule
# mode: avoid linking uninstrumented system libraries (e.g. /usr/lib GTest or
# highwayhash) while still honoring CMAKE_PREFIX_PATH / ENV{CMAKE_PREFIX_PATH}.
set(VMSDK_FIND_PACKAGE_ARGS "")
if("${SAN_BUILD}" STREQUAL "address" OR "${SAN_BUILD}" STREQUAL "thread")
  set(VMSDK_FIND_PACKAGE_ARGS
      NO_CMAKE_SYSTEM_PATH
      NO_SYSTEM_ENVIRONMENT_PATH
      NO_CMAKE_PACKAGE_REGISTRY
      NO_CMAKE_SYSTEM_PACKAGE_REGISTRY)
endif()

set(_VMSDK_PREV_SAN_BUILD "${SAN_BUILD}" CACHE INTERNAL
    "Sanitizer mode locked for this build directory")

include(FetchContent)

function(_vmsdk_is_pkg_dir_set pkg out_var)
  if(DEFINED ${pkg}_DIR
     AND NOT "${${pkg}_DIR}" STREQUAL ""
     AND NOT "${${pkg}_DIR}" MATCHES "-NOTFOUND$")
    set(${out_var} TRUE PARENT_SCOPE)
  else()
    set(${out_var} FALSE PARENT_SCOPE)
  endif()
endfunction()

# Check whether a candidate directory is excluded by CMAKE_IGNORE_PREFIX_PATH
# (prefix subtree match) or CMAKE_IGNORE_PATH (exact directory match).
function(_vmsdk_is_path_ignored cand_dir ignored_prefixes ignored_paths out_var)
  get_filename_component(_cand_clean "${cand_dir}" ABSOLUTE)
  string(REGEX REPLACE "/+$" "" _cand_clean "${_cand_clean}")
  if("${_cand_clean}" STREQUAL "")
    set(_cand_clean "/")
  endif()
  foreach(_ign_path IN LISTS ignored_paths)
    if("${_cand_clean}" STREQUAL "${_ign_path}")
      set(${out_var} TRUE PARENT_SCOPE)
      return()
    endif()
  endforeach()
  foreach(_ign_prefix IN LISTS ignored_prefixes)
    if("${_ign_prefix}" STREQUAL "/" OR "${_cand_clean}" STREQUAL "${_ign_prefix}")
      set(${out_var} TRUE PARENT_SCOPE)
      return()
    endif()
    string(FIND "${_cand_clean}" "${_ign_prefix}/" _ign_pos)
    if(_ign_pos EQUAL 0)
      set(${out_var} TRUE PARENT_SCOPE)
      return()
    endif()
  endforeach()
  set(${out_var} FALSE PARENT_SCOPE)
endfunction()

# Reroot a list of paths against _target_roots / _staging_clean using the active
# CMAKE_FIND_ROOT_PATH_MODE_PACKAGE mode (ONLY, BOTH, NEVER).
function(_vmsdk_reroot_path_list raw_paths target_roots staging_clean root_mode out_var)
  set(_result "")
  if(target_roots AND (root_mode STREQUAL "ONLY" OR root_mode STREQUAL "BOTH"))
    foreach(_root IN LISTS target_roots)
      if("${_root}" STREQUAL "")
        continue()
      endif()
      get_filename_component(_root_clean "${_root}" ABSOLUTE)
      string(REGEX REPLACE "/+$" "" _root_clean "${_root_clean}")
      if("${_root_clean}" STREQUAL "")
        set(_root_clean "/")
      endif()
      foreach(_p IN LISTS raw_paths)
        if("${_p}" STREQUAL "")
          continue()
        endif()
        get_filename_component(_p_clean "${_p}" ABSOLUTE)
        string(REGEX REPLACE "/+$" "" _p_clean "${_p_clean}")
        if("${_p_clean}" STREQUAL "")
          set(_p_clean "/")
        endif()
        set(_under_staging FALSE)
        if(staging_clean)
          if("${staging_clean}" STREQUAL "/")
            set(_under_staging TRUE)
          else()
            string(FIND "${_p_clean}" "${staging_clean}/" _stage_pos)
            if("${_p_clean}" STREQUAL "${staging_clean}" OR _stage_pos EQUAL 0)
              set(_under_staging TRUE)
            endif()
          endif()
        endif()
        set(_under_root FALSE)
        if("${_root_clean}" STREQUAL "/" OR "${_p_clean}" STREQUAL "${_root_clean}")
          set(_under_root TRUE)
        else()
          string(FIND "${_p_clean}" "${_root_clean}/" _root_pos)
          if(_root_pos EQUAL 0)
            set(_under_root TRUE)
          endif()
        endif()
        if(_under_staging OR _under_root)
          list(APPEND _result "${_p_clean}")
        else()
          string(REGEX REPLACE "^/+" "" _p_rel "${_p_clean}")
          if("${_p_rel}" STREQUAL "")
            list(APPEND _result "${_root_clean}")
          elseif("${_root_clean}" STREQUAL "/")
            list(APPEND _result "/${_p_rel}")
          else()
            list(APPEND _result "${_root_clean}/${_p_rel}")
          endif()
        endif()
      endforeach()
    endforeach()
  endif()
  if(NOT root_mode STREQUAL "ONLY")
    foreach(_p IN LISTS raw_paths)
      if("${_p}" STREQUAL "")
        continue()
      endif()
      get_filename_component(_p_clean "${_p}" ABSOLUTE)
      string(REGEX REPLACE "/+$" "" _p_clean "${_p_clean}")
      if("${_p_clean}" STREQUAL "")
        set(_p_clean "/")
      endif()
      list(APPEND _result "${_p_clean}")
    endforeach()
  endif()
  if(_result)
    list(REMOVE_DUPLICATES _result)
  endif()
  set(${out_var} "${_result}" PARENT_SCOPE)
endfunction()

# Config file pre-probe helper matching find_package()'s hint precedence and
# CMAKE_FIND_ROOT_PATH_MODE_PACKAGE (ONLY, BOTH, NEVER). Returns all matching
# config files in priority order so callers can inspect and skip incompatible
# candidates before falling back to FetchContent.
function(_vmsdk_find_config_candidates pkg config_names out_files_var)
  if(CMAKE_DISABLE_FIND_PACKAGE_${pkg})
    set(${out_files_var} "" PARENT_SCOPE)
    return()
  endif()

  set(_raw_ignored_prefixes "")
  if(CMAKE_IGNORE_PREFIX_PATH)
    list(APPEND _raw_ignored_prefixes ${CMAKE_IGNORE_PREFIX_PATH})
  endif()
  if(CMAKE_SYSTEM_IGNORE_PREFIX_PATH)
    list(APPEND _raw_ignored_prefixes ${CMAKE_SYSTEM_IGNORE_PREFIX_PATH})
  endif()
  set(_raw_ignored_paths "")
  if(CMAKE_IGNORE_PATH)
    list(APPEND _raw_ignored_paths ${CMAKE_IGNORE_PATH})
  endif()
  if(CMAKE_SYSTEM_IGNORE_PATH)
    list(APPEND _raw_ignored_paths ${CMAKE_SYSTEM_IGNORE_PATH})
  endif()

  set(_explicit_prefixes "")
  set(_pkg_dir_hint "")
  _vmsdk_is_pkg_dir_set("${pkg}" _has_pkg_dir)
  if(_has_pkg_dir)
    get_filename_component(_pkg_dir_hint "${${pkg}_DIR}" ABSOLUTE)
    string(REGEX REPLACE "/+$" "" _pkg_dir_hint "${_pkg_dir_hint}")
    if("${_pkg_dir_hint}" STREQUAL "")
      set(_pkg_dir_hint "/")
    endif()
    list(APPEND _explicit_prefixes "${${pkg}_DIR}")
  endif()
  set(_use_pkg_root TRUE)
  if(DEFINED CMAKE_FIND_USE_PACKAGE_ROOT_PATH AND NOT CMAKE_FIND_USE_PACKAGE_ROOT_PATH)
    set(_use_pkg_root FALSE)
  endif()
  if(POLICY CMP0074)
    cmake_policy(GET CMP0074 _cmp0074)
    if(NOT "${_cmp0074}" STREQUAL "NEW")
      set(_use_pkg_root FALSE)
    endif()
  endif()
  if(_use_pkg_root)
    set(_pkg_root_names "${pkg}")
    if(POLICY CMP0144)
      cmake_policy(GET CMP0144 _cmp0144)
      if("${_cmp0144}" STREQUAL "NEW")
        string(TOUPPER "${pkg}" _pkg_upper)
        if(NOT "${_pkg_upper}" STREQUAL "${pkg}")
          list(APPEND _pkg_root_names "${_pkg_upper}")
        endif()
      endif()
    endif()
    foreach(_rname IN LISTS _pkg_root_names)
      if(DEFINED ${_rname}_ROOT
         AND NOT "${${_rname}_ROOT}" STREQUAL ""
         AND NOT "${${_rname}_ROOT}" MATCHES "-NOTFOUND$")
        list(APPEND _explicit_prefixes ${${_rname}_ROOT})
      endif()
    endforeach()
    foreach(_rname IN LISTS _pkg_root_names)
      if(NOT "$ENV{${_rname}_ROOT}" STREQUAL "")
        set(_env_pkg_root "$ENV{${_rname}_ROOT}")
        if(UNIX)
          string(REPLACE ":" ";" _env_pkg_root "${_env_pkg_root}")
        endif()
        list(APPEND _explicit_prefixes ${_env_pkg_root})
      endif()
    endforeach()
  endif()
  if(NOT DEFINED CMAKE_FIND_USE_CMAKE_PATH OR CMAKE_FIND_USE_CMAKE_PATH)
    if(CMAKE_PREFIX_PATH)
      list(APPEND _explicit_prefixes ${CMAKE_PREFIX_PATH})
    endif()
  endif()
  if(NOT DEFINED CMAKE_FIND_USE_CMAKE_ENVIRONMENT_PATH OR CMAKE_FIND_USE_CMAKE_ENVIRONMENT_PATH)
    if(NOT "$ENV{${pkg}_DIR}" STREQUAL "")
      list(APPEND _explicit_prefixes "$ENV{${pkg}_DIR}")
    endif()
    if(NOT "$ENV{CMAKE_PREFIX_PATH}" STREQUAL "")
      set(_env_prefix_path "$ENV{CMAKE_PREFIX_PATH}")
      if(UNIX)
        string(REPLACE ":" ";" _env_prefix_path "${_env_prefix_path}")
      endif()
      list(APPEND _explicit_prefixes ${_env_prefix_path})
    endif()
  endif()

  set(_staging_clean "")
  if(CMAKE_STAGING_PREFIX)
    get_filename_component(_staging_clean "${CMAKE_STAGING_PREFIX}" ABSOLUTE)
    string(REGEX REPLACE "/+$" "" _staging_clean "${_staging_clean}")
    if("${_staging_clean}" STREQUAL "")
      set(_staging_clean "/")
    endif()
  endif()

  set(_install_clean "")
  if(CMAKE_INSTALL_PREFIX)
    get_filename_component(_install_clean "${CMAKE_INSTALL_PREFIX}" ABSOLUTE)
    string(REGEX REPLACE "/+$" "" _install_clean "${_install_clean}")
    if("${_install_clean}" STREQUAL "")
      set(_install_clean "/")
    endif()
  endif()

  set(_use_install_prefix TRUE)
  if(DEFINED CMAKE_FIND_USE_INSTALL_PREFIX)
    if(NOT CMAKE_FIND_USE_INSTALL_PREFIX)
      set(_use_install_prefix FALSE)
    endif()
  elseif(CMAKE_FIND_NO_INSTALL_PREFIX)
    set(_use_install_prefix FALSE)
  endif()

  set(_use_system_env_path FALSE)
  if("${VMSDK_FIND_PACKAGE_ARGS}" STREQUAL ""
     AND (NOT DEFINED CMAKE_FIND_USE_SYSTEM_ENVIRONMENT_PATH OR CMAKE_FIND_USE_SYSTEM_ENVIRONMENT_PATH))
    set(_use_system_env_path TRUE)
  endif()
  set(_system_env_prefixes "")
  if(_use_system_env_path AND NOT "$ENV{PATH}" STREQUAL "")
    set(_env_path "$ENV{PATH}")
    if(UNIX)
      string(REPLACE ":" ";" _env_path "${_env_path}")
    endif()
    foreach(_pe IN LISTS _env_path)
      if("${_pe}" STREQUAL "")
        continue()
      endif()
      get_filename_component(_pe_clean "${_pe}" ABSOLUTE)
      string(REGEX REPLACE "/+$" "" _pe_clean "${_pe_clean}")
      if("${_pe_clean}" STREQUAL "")
        set(_pe_clean "/")
      elseif(_pe_clean MATCHES "/(bin|sbin)$")
        string(REGEX REPLACE "/(bin|sbin)$" "" _pe_stripped "${_pe_clean}")
        if("${_pe_stripped}" STREQUAL "")
          set(_pe_clean "/")
        else()
          set(_pe_clean "${_pe_stripped}")
        endif()
      endif()
      list(APPEND _system_env_prefixes "${_pe_clean}")
    endforeach()
  endif()

  set(_use_system_path FALSE)
  if("${VMSDK_FIND_PACKAGE_ARGS}" STREQUAL ""
     AND (NOT DEFINED CMAKE_FIND_USE_CMAKE_SYSTEM_PATH OR CMAKE_FIND_USE_CMAKE_SYSTEM_PATH))
    set(_use_system_path TRUE)
  endif()
  set(_system_prefixes "")
  if(_use_system_path AND CMAKE_SYSTEM_PREFIX_PATH)
    set(_excluded_sys_prefixes "")
    if(NOT _use_install_prefix)
      foreach(_ep IN ITEMS "${_staging_clean}" "${_install_clean}")
        if(_ep
           AND NOT "${_ep}" STREQUAL "/"
           AND NOT "${_ep}" STREQUAL "/usr"
           AND NOT "${_ep}" STREQUAL "/usr/local"
           AND NOT "${_ep}" STREQUAL "/usr/X11R6"
           AND NOT "${_ep}" STREQUAL "/usr/pkg"
           AND NOT "${_ep}" STREQUAL "/opt")
          list(APPEND _excluded_sys_prefixes "${_ep}")
        endif()
      endforeach()
    endif()
    if(_excluded_sys_prefixes)
      foreach(_sp IN LISTS CMAKE_SYSTEM_PREFIX_PATH)
        if("${_sp}" STREQUAL "")
          continue()
        endif()
        get_filename_component(_sp_clean "${_sp}" ABSOLUTE)
        string(REGEX REPLACE "/+$" "" _sp_clean "${_sp_clean}")
        if("${_sp_clean}" STREQUAL "")
          set(_sp_clean "/")
        endif()
        list(FIND _excluded_sys_prefixes "${_sp_clean}" _excl_idx)
        if(NOT _excl_idx EQUAL -1)
          continue()
        endif()
        list(APPEND _system_prefixes "${_sp}")
      endforeach()
    else()
      list(APPEND _system_prefixes ${CMAKE_SYSTEM_PREFIX_PATH})
    endif()
  endif()

  set(_root_mode "${CMAKE_FIND_ROOT_PATH_MODE_PACKAGE}")
  if(NOT _root_mode STREQUAL "ONLY" AND NOT _root_mode STREQUAL "NEVER")
    set(_root_mode "BOTH")
  endif()

  set(_target_roots "")
  if(CMAKE_FIND_ROOT_PATH)
    list(APPEND _target_roots ${CMAKE_FIND_ROOT_PATH})
  endif()
  if(CMAKE_SYSROOT)
    list(APPEND _target_roots "${CMAKE_SYSROOT}")
  endif()
  if(CMAKE_SYSROOT_COMPILE)
    list(APPEND _target_roots "${CMAKE_SYSROOT_COMPILE}")
  endif()
  if(CMAKE_SYSROOT_LINK)
    list(APPEND _target_roots "${CMAKE_SYSROOT_LINK}")
  endif()
  if(NOT _target_roots)
    set(_root_mode "NEVER")
  endif()

  _vmsdk_reroot_path_list("${_raw_ignored_prefixes}" "${_target_roots}" "${_staging_clean}" "${_root_mode}" _ignored_prefixes)
  _vmsdk_reroot_path_list("${_raw_ignored_paths}" "${_target_roots}" "${_staging_clean}" "${_root_mode}" _ignored_paths)

  set(_found_files "")
  if(_pkg_dir_hint)
    set(_check_direct_pkg_dir FALSE)
    if(NOT _root_mode STREQUAL "ONLY")
      set(_check_direct_pkg_dir TRUE)
    elseif(_target_roots)
      if(_staging_clean)
        if("${_staging_clean}" STREQUAL "/")
          set(_check_direct_pkg_dir TRUE)
        else()
          string(FIND "${_pkg_dir_hint}" "${_staging_clean}/" _pkg_stage_pos)
          if("${_pkg_dir_hint}" STREQUAL "${_staging_clean}" OR _pkg_stage_pos EQUAL 0)
            set(_check_direct_pkg_dir TRUE)
          endif()
        endif()
      endif()
      if(NOT _check_direct_pkg_dir)
        foreach(_root IN LISTS _target_roots)
          if("${_root}" STREQUAL "")
            continue()
          endif()
          get_filename_component(_rc "${_root}" ABSOLUTE)
          string(REGEX REPLACE "/+$" "" _rc "${_rc}")
          if("${_rc}" STREQUAL "")
            set(_rc "/")
          endif()
          if("${_rc}" STREQUAL "/" OR "${_pkg_dir_hint}" STREQUAL "${_rc}")
            set(_check_direct_pkg_dir TRUE)
            break()
          endif()
          string(FIND "${_pkg_dir_hint}" "${_rc}/" _pkg_root_pos)
          if(_pkg_root_pos EQUAL 0)
            set(_check_direct_pkg_dir TRUE)
            break()
          endif()
        endforeach()
      endif()
    endif()
    if(_check_direct_pkg_dir)
      foreach(_name IN LISTS config_names)
        if("${_pkg_dir_hint}" STREQUAL "/")
          set(_candidate_file "/${_name}")
        else()
          set(_candidate_file "${_pkg_dir_hint}/${_name}")
        endif()
        if(EXISTS "${_candidate_file}" AND NOT IS_DIRECTORY "${_candidate_file}")
          get_filename_component(_found_file "${_candidate_file}" ABSOLUTE)
          list(APPEND _found_files "${_found_file}")
        endif()
      endforeach()
    endif()
  endif()

  set(_search_prefixes "")
  list(APPEND _search_prefixes ${_explicit_prefixes} ${_system_env_prefixes} ${_system_prefixes})

  set(_hints "")
  if(_target_roots AND (_root_mode STREQUAL "ONLY" OR _root_mode STREQUAL "BOTH"))
    foreach(_root IN LISTS _target_roots)
      if("${_root}" STREQUAL "")
        continue()
      endif()
      get_filename_component(_root_clean "${_root}" ABSOLUTE)
      string(REGEX REPLACE "/+$" "" _root_clean "${_root_clean}")
      if("${_root_clean}" STREQUAL "")
        set(_root_clean "/")
      endif()
      foreach(_p IN LISTS _search_prefixes)
        if("${_p}" STREQUAL "")
          continue()
        endif()
        get_filename_component(_p_clean "${_p}" ABSOLUTE)
        string(REGEX REPLACE "/+$" "" _p_clean "${_p_clean}")
        if("${_p_clean}" STREQUAL "")
          set(_p_clean "/")
        endif()
        set(_under_staging FALSE)
        if(_staging_clean)
          if("${_staging_clean}" STREQUAL "/")
            set(_under_staging TRUE)
          else()
            string(FIND "${_p_clean}" "${_staging_clean}/" _stage_pos)
            if("${_p_clean}" STREQUAL "${_staging_clean}" OR _stage_pos EQUAL 0)
              set(_under_staging TRUE)
            endif()
          endif()
        endif()
        set(_under_root FALSE)
        if("${_root_clean}" STREQUAL "/" OR "${_p_clean}" STREQUAL "${_root_clean}")
          set(_under_root TRUE)
        else()
          string(FIND "${_p_clean}" "${_root_clean}/" _root_pos)
          if(_root_pos EQUAL 0)
            set(_under_root TRUE)
          endif()
        endif()
        if(_under_staging OR _under_root)
          list(APPEND _hints "${_p_clean}")
        else()
          string(REGEX REPLACE "^/+" "" _p_rel "${_p_clean}")
          if("${_p_rel}" STREQUAL "")
            list(APPEND _hints "${_root_clean}")
          elseif("${_root_clean}" STREQUAL "/")
            list(APPEND _hints "/${_p_rel}")
          else()
            list(APPEND _hints "${_root_clean}/${_p_rel}")
          endif()
        endif()
      endforeach()
      if(_use_system_path AND _use_install_prefix AND _staging_clean)
        list(APPEND _hints "${_staging_clean}")
      endif()
    endforeach()
  endif()

  if(NOT _root_mode STREQUAL "ONLY")
    list(APPEND _hints ${_search_prefixes})
    if(_use_system_path AND _use_install_prefix AND _staging_clean)
      list(APPEND _hints "${_staging_clean}")
    endif()
  endif()

  set(_norm_hints "")
  foreach(_raw_hint IN LISTS _hints)
    if("${_raw_hint}" STREQUAL "")
      continue()
    endif()
    get_filename_component(_clean_hint "${_raw_hint}" ABSOLUTE)
    string(REGEX REPLACE "/+$" "" _clean_hint "${_clean_hint}")
    if("${_clean_hint}" STREQUAL "")
      set(_clean_hint "/")
    endif()
    list(APPEND _norm_hints "${_clean_hint}")
  endforeach()
  set(_hints "${_norm_hints}")
  if(NOT _hints)
    if(_found_files)
      list(REMOVE_DUPLICATES _found_files)
    endif()
    set(${out_files_var} "${_found_files}" PARENT_SCOPE)
    return()
  endif()
  list(REMOVE_DUPLICATES _hints)

  set(_lib_bases "")
  if(CMAKE_LIBRARY_ARCHITECTURE)
    list(APPEND _lib_bases "lib/${CMAKE_LIBRARY_ARCHITECTURE}")
  endif()
  list(APPEND _lib_bases "lib" "lib64" "share")
  string(TOLOWER "${pkg}" _pkg_lower)
  set(_pkg_names "${pkg}")
  if(NOT "${_pkg_lower}" STREQUAL "${pkg}")
    list(APPEND _pkg_names "${_pkg_lower}")
  endif()

  set(_suffixes ".")
  foreach(_pname IN LISTS _pkg_names)
    list(APPEND _suffixes
        "${_pname}"
        "${_pname}/cmake"
        "${_pname}/CMake"
        "cmake/${_pname}"
        "CMake/${_pname}")
    foreach(_lbase IN LISTS _lib_bases)
      list(APPEND _suffixes
          "${_lbase}/cmake/${_pname}"
          "${_lbase}/CMake/${_pname}"
          "${_lbase}/${_pname}"
          "${_lbase}/${_pname}/cmake"
          "${_lbase}/${_pname}/CMake")
      foreach(_sub_pname IN LISTS _pkg_names)
        list(APPEND _suffixes
            "${_pname}/${_lbase}/cmake/${_sub_pname}"
            "${_pname}/${_lbase}/CMake/${_sub_pname}"
            "${_pname}/${_lbase}/${_sub_pname}"
            "${_pname}/${_lbase}/${_sub_pname}/cmake"
            "${_pname}/${_lbase}/${_sub_pname}/CMake")
      endforeach()
    endforeach()
  endforeach()
  list(REMOVE_DUPLICATES _suffixes)

  set(_ver_parents "." "cmake" "CMake")
  foreach(_lbase IN LISTS _lib_bases)
    list(APPEND _ver_parents
        "${_lbase}"
        "${_lbase}/cmake"
        "${_lbase}/CMake")
  endforeach()
  list(REMOVE_DUPLICATES _ver_parents)

  foreach(_hint IN LISTS _hints)
    foreach(_suffix IN LISTS _suffixes)
      if("${_suffix}" STREQUAL ".")
        set(_candidate_dir "${_hint}")
      elseif("${_hint}" STREQUAL "/")
        set(_candidate_dir "/${_suffix}")
      else()
        set(_candidate_dir "${_hint}/${_suffix}")
      endif()
      _vmsdk_is_path_ignored("${_candidate_dir}" "${_ignored_prefixes}" "${_ignored_paths}" _cand_ignored)
      if(_cand_ignored)
        continue()
      endif()
      foreach(_name IN LISTS config_names)
        if("${_candidate_dir}" STREQUAL "/")
          set(_candidate_file "/${_name}")
        else()
          set(_candidate_file "${_candidate_dir}/${_name}")
        endif()
        if(EXISTS "${_candidate_file}" AND NOT IS_DIRECTORY "${_candidate_file}")
          get_filename_component(_found_file "${_candidate_file}" ABSOLUTE)
          list(APPEND _found_files "${_found_file}")
        endif()
      endforeach()
    endforeach()

    foreach(_vp IN LISTS _ver_parents)
      if("${_vp}" STREQUAL ".")
        set(_vp_dir "${_hint}")
      elseif("${_hint}" STREQUAL "/")
        set(_vp_dir "/${_vp}")
      else()
        set(_vp_dir "${_hint}/${_vp}")
      endif()
      if(NOT IS_DIRECTORY "${_vp_dir}")
        continue()
      endif()
      string(REPLACE "[" "[[]" _vp_glob "${_vp_dir}")
      string(REPLACE "*" "[*]" _vp_glob "${_vp_glob}")
      string(REPLACE "?" "[?]" _vp_glob "${_vp_glob}")
      if("${_vp_glob}" STREQUAL "/")
        set(_vp_glob_prefix "")
      else()
        set(_vp_glob_prefix "${_vp_glob}")
      endif()
      set(_ver_globs "${_vp_glob_prefix}/${pkg}-*")
      if(NOT "${_pkg_lower}" STREQUAL "${pkg}")
        list(APPEND _ver_globs "${_vp_glob_prefix}/${_pkg_lower}-*")
      endif()
      file(GLOB _ver_entries LIST_DIRECTORIES true ${_ver_globs})
      set(_ver_dirs "")
      foreach(_entry IN LISTS _ver_entries)
        if(IS_DIRECTORY "${_entry}")
          list(APPEND _ver_dirs "${_entry}")
        endif()
      endforeach()
      if(NOT _ver_dirs)
        continue()
      endif()
      list(REMOVE_DUPLICATES _ver_dirs)
      if(CMAKE_VERSION VERSION_LESS 3.18)
        list(SORT _ver_dirs)
        list(REVERSE _ver_dirs)
      else()
        list(SORT _ver_dirs COMPARE NATURAL ORDER DESCENDING)
      endif()
      foreach(_ver_dir IN LISTS _ver_dirs)
        set(_ver_sub_dirs "${_ver_dir}" "${_ver_dir}/cmake" "${_ver_dir}/CMake")
        if("${_vp}" STREQUAL ".")
          foreach(_lbase IN LISTS _lib_bases)
            foreach(_pname IN LISTS _pkg_names)
              list(APPEND _ver_sub_dirs
                  "${_ver_dir}/${_lbase}/cmake/${_pname}"
                  "${_ver_dir}/${_lbase}/CMake/${_pname}"
                  "${_ver_dir}/${_lbase}/${_pname}"
                  "${_ver_dir}/${_lbase}/${_pname}/cmake"
                  "${_ver_dir}/${_lbase}/${_pname}/CMake")
            endforeach()
          endforeach()
        endif()
        foreach(_candidate_dir IN LISTS _ver_sub_dirs)
          _vmsdk_is_path_ignored("${_candidate_dir}" "${_ignored_prefixes}" "${_ignored_paths}" _cand_ignored)
          if(_cand_ignored)
            continue()
          endif()
          foreach(_name IN LISTS config_names)
            set(_candidate_file "${_candidate_dir}/${_name}")
            if(EXISTS "${_candidate_file}" AND NOT IS_DIRECTORY "${_candidate_file}")
              get_filename_component(_found_file "${_candidate_file}" ABSOLUTE)
              list(APPEND _found_files "${_found_file}")
            endif()
          endforeach()
        endforeach()
      endforeach()
    endforeach()
  endforeach()

  if(_found_files)
    list(REMOVE_DUPLICATES _found_files)
  endif()
  set(${out_files_var} "${_found_files}" PARENT_SCOPE)
endfunction()

# Probe a GoogleTest config file in an isolated CMake sub-invocation so we
# observe the exact targets it defines under the current configure state without
# polluting the parent build with partial GTest::* targets.
function(_vmsdk_probe_gtest_candidate cfg_dir cfg_name out_ok_var out_targets_var out_err_var)
  set(_probe_root "${CMAKE_BINARY_DIR}/.vmsdk_gtest_probe")
  set(_probe_src "${_probe_root}/src")
  set(_probe_bin "${_probe_root}/build")
  set(_probe_init "${_probe_root}/init.cmake")
  file(REMOVE_RECURSE "${_probe_root}")
  file(MAKE_DIRECTORY "${_probe_src}")
  file(MAKE_DIRECTORY "${_probe_bin}")

  set(_probe_langs "CXX")
  if(CMAKE_C_COMPILER)
    set(_probe_langs "C CXX")
  endif()

  set(_probe_policy_lines "")
  foreach(_pol IN ITEMS CMP0074 CMP0144)
    if(POLICY ${_pol})
      cmake_policy(GET ${_pol} _pol_val)
      if(_pol_val STREQUAL "NEW" OR _pol_val STREQUAL "OLD")
        string(APPEND _probe_policy_lines
          "if(POLICY ${_pol})\n  cmake_policy(SET ${_pol} ${_pol_val})\nendif()\n")
      endif()
    endif()
  endforeach()

  file(WRITE "${_probe_src}/CMakeLists.txt"
    "cmake_minimum_required(VERSION 3.12)\n"
    "${_probe_policy_lines}"
    "project(vmsdk_gtest_probe LANGUAGES ${_probe_langs})\n"
    "unset(GTest_DIR)\n"
    "find_package(GTest CONFIG QUIET NO_DEFAULT_PATH NO_CMAKE_FIND_ROOT_PATH\n"
    "  PATHS \"\${_VMSDK_PROBE_DIR}\"\n"
    "  CONFIGS \"\${_VMSDK_PROBE_CFG}\")\n"
    "set(_found_targets \"\")\n"
    "foreach(_t IN ITEMS GTest::gtest GTest::gmock GTest::gtest_main)\n"
    "  if(TARGET \${_t})\n"
    "    list(APPEND _found_targets \"\${_t}\")\n"
    "  endif()\n"
    "endforeach()\n"
    "file(WRITE \"\${CMAKE_BINARY_DIR}/probe_targets.txt\" \"\${_found_targets}\")\n"
  )

  set(_init_vars
      CMAKE_BUILD_TYPE
      CMAKE_C_FLAGS
      CMAKE_CXX_FLAGS
      CMAKE_EXE_LINKER_FLAGS
      CMAKE_C_COMPILER_ARG1
      CMAKE_CXX_COMPILER_ARG1
      CMAKE_C_COMPILER_TARGET
      CMAKE_CXX_COMPILER_TARGET
      CMAKE_C_COMPILER_EXTERNAL_TOOLCHAIN
      CMAKE_CXX_COMPILER_EXTERNAL_TOOLCHAIN
      CMAKE_SYSROOT
      CMAKE_SYSROOT_COMPILE
      CMAKE_SYSROOT_LINK
      CMAKE_FIND_ROOT_PATH
      CMAKE_STAGING_PREFIX
      CMAKE_FIND_ROOT_PATH_MODE_PACKAGE
      CMAKE_FIND_ROOT_PATH_MODE_LIBRARY
      CMAKE_FIND_ROOT_PATH_MODE_INCLUDE
      CMAKE_FIND_ROOT_PATH_MODE_PROGRAM
      CMAKE_MODULE_PATH
      CMAKE_PREFIX_PATH
      CMAKE_SYSTEM_PREFIX_PATH
      CMAKE_FIND_PACKAGE_PREFER_CONFIG
      CMAKE_FIND_USE_PACKAGE_ROOT_PATH
      CMAKE_FIND_USE_CMAKE_PATH
      CMAKE_FIND_USE_CMAKE_ENVIRONMENT_PATH
      CMAKE_FIND_USE_SYSTEM_ENVIRONMENT_PATH
      CMAKE_FIND_USE_CMAKE_SYSTEM_PATH
      CMAKE_FIND_NO_INSTALL_PREFIX
      CMAKE_FIND_USE_INSTALL_PREFIX
      CMAKE_IGNORE_PREFIX_PATH
      CMAKE_IGNORE_PATH
      CMAKE_SYSTEM_IGNORE_PREFIX_PATH
      CMAKE_SYSTEM_IGNORE_PATH
      CMAKE_TRY_COMPILE_TARGET_TYPE
      CMAKE_POLICY_VERSION_MINIMUM
      CMAKE_DISABLE_FIND_PACKAGE_absl
      CMAKE_DISABLE_FIND_PACKAGE_re2
      CMAKE_DISABLE_FIND_PACKAGE_Threads
      absl_DIR
      absl_ROOT
      ABSL_ROOT
      re2_DIR
      re2_ROOT
      RE2_ROOT)

  set(_init_lines "")
  foreach(_v IN LISTS _init_vars)
    if(DEFINED ${_v} AND NOT "${${_v}}" STREQUAL "" AND NOT "${${_v}}" MATCHES "-NOTFOUND$")
      set(_val "${${_v}}")
      string(REPLACE "\\" "\\\\" _val "${_val}")
      string(REPLACE "\"" "\\\"" _val "${_val}")
      string(REPLACE "$" "\\$" _val "${_val}")
      string(APPEND _init_lines "set(${_v} \"${_val}\" CACHE STRING \"\" FORCE)\n")
    endif()
  endforeach()
  file(WRITE "${_probe_init}" "${_init_lines}")

  set(_probe_cmd "${CMAKE_COMMAND}")
  if(CMAKE_GENERATOR)
    list(APPEND _probe_cmd -G "${CMAKE_GENERATOR}")
  endif()
  if(CMAKE_GENERATOR_PLATFORM)
    list(APPEND _probe_cmd -A "${CMAKE_GENERATOR_PLATFORM}")
  endif()
  if(CMAKE_GENERATOR_TOOLSET)
    list(APPEND _probe_cmd -T "${CMAKE_GENERATOR_TOOLSET}")
  endif()
  list(APPEND _probe_cmd -C "${_probe_init}")
  if(CMAKE_MAKE_PROGRAM AND NOT "${CMAKE_MAKE_PROGRAM}" MATCHES "-NOTFOUND$")
    list(APPEND _probe_cmd "-DCMAKE_MAKE_PROGRAM=${CMAKE_MAKE_PROGRAM}")
  endif()
  if(CMAKE_TOOLCHAIN_FILE)
    list(APPEND _probe_cmd "-DCMAKE_TOOLCHAIN_FILE=${CMAKE_TOOLCHAIN_FILE}")
  endif()
  if(CMAKE_C_COMPILER)
    list(APPEND _probe_cmd "-DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}")
  endif()
  if(CMAKE_CXX_COMPILER)
    list(APPEND _probe_cmd "-DCMAKE_CXX_COMPILER=${CMAKE_CXX_COMPILER}")
  endif()
  list(APPEND _probe_cmd
    "-D_VMSDK_PROBE_DIR=${cfg_dir}"
    "-D_VMSDK_PROBE_CFG=${cfg_name}"
    "${_probe_src}")

  execute_process(
    COMMAND ${_probe_cmd}
    WORKING_DIRECTORY "${_probe_bin}"
    RESULT_VARIABLE _probe_rc
    OUTPUT_QUIET
    ERROR_VARIABLE _probe_err)

  set(_probe_ok FALSE)
  set(_probe_targets "")
  set(_probe_err_summary "")
  if(_probe_rc EQUAL 0 AND EXISTS "${_probe_bin}/probe_targets.txt")
    set(_probe_ok TRUE)
    file(READ "${_probe_bin}/probe_targets.txt" _probe_targets)
  elseif(_probe_err)
    string(REPLACE "\r\n" "\n" _probe_err_norm "${_probe_err}")
    string(REPLACE ";" "\\;" _probe_err_norm "${_probe_err_norm}")
    string(REPLACE "\n" ";" _probe_err_lines "${_probe_err_norm}")
    set(_capture_next FALSE)
    set(_fallback_line "")
    foreach(_err_line IN LISTS _probe_err_lines)
      string(STRIP "${_err_line}" _err_trimmed)
      if("${_err_trimmed}" STREQUAL "" OR _err_trimmed MATCHES "^-- Configuring incomplete")
        continue()
      endif()
      set(_fallback_line "${_err_trimmed}")
      if(_capture_next)
        string(APPEND _probe_err_summary " ${_err_trimmed}")
        break()
      endif()
      if(_err_trimmed MATCHES "^CMake Error")
        set(_probe_err_summary "${_err_trimmed}")
        if(NOT _err_trimmed MATCHES ":$")
          break()
        endif()
        set(_capture_next TRUE)
      endif()
    endforeach()
    if("${_probe_err_summary}" STREQUAL "")
      set(_probe_err_summary "${_fallback_line}")
    endif()
    string(REPLACE "\\;" ";" _probe_err_summary "${_probe_err_summary}")
  endif()
  file(REMOVE_RECURSE "${_probe_root}")

  set(${out_ok_var} "${_probe_ok}" PARENT_SCOPE)
  set(${out_targets_var} "${_probe_targets}" PARENT_SCOPE)
  set(${out_err_var} "${_probe_err_summary}" PARENT_SCOPE)
endfunction()

# Bind find_package() strictly to the inspected config file and directory
# regardless of any pre-existing <pkg>_DIR variable or cache entry, restoring
# any pre-existing <pkg>_DIR afterward and caching auto-discovered directories.
macro(_vmsdk_find_package_in_dir pkg dir config_name)
  set(_vmsdk_fp_had_normal FALSE)
  if(DEFINED ${pkg}_DIR)
    if(NOT DEFINED CACHE{${pkg}_DIR})
      set(_vmsdk_fp_had_normal TRUE)
      set(_vmsdk_fp_saved_normal "${${pkg}_DIR}")
    elseif(NOT "$CACHE{${pkg}_DIR}" STREQUAL "${${pkg}_DIR}")
      set(_vmsdk_fp_had_normal TRUE)
      set(_vmsdk_fp_saved_normal "${${pkg}_DIR}")
    endif()
  endif()
  set(_vmsdk_fp_had_cache FALSE)
  if(DEFINED CACHE{${pkg}_DIR}
     AND NOT "$CACHE{${pkg}_DIR}" STREQUAL ""
     AND NOT "$CACHE{${pkg}_DIR}" MATCHES "-NOTFOUND$")
    set(_vmsdk_fp_had_cache TRUE)
  endif()
  set(${pkg}_DIR "${dir}")
  find_package(${pkg} CONFIG CONFIGS "${config_name}" PATHS "${dir}" NO_DEFAULT_PATH NO_CMAKE_FIND_ROOT_PATH QUIET)
  if(_vmsdk_fp_had_normal)
    set(${pkg}_DIR "${_vmsdk_fp_saved_normal}")
  else()
    unset(${pkg}_DIR)
    if(${pkg}_FOUND AND NOT _vmsdk_fp_had_cache)
      set(${pkg}_DIR "${dir}" CACHE PATH
          "The directory containing a CMake configuration file for ${pkg}." FORCE)
    endif()
  endif()
  unset(_vmsdk_fp_had_normal)
  unset(_vmsdk_fp_saved_normal)
  unset(_vmsdk_fp_had_cache)
endmacro()

# FetchContent helper for Abseil. Runs in function scope with CMP0077=NEW so
# local normal variables override Abseil's option() defaults without mutating
# the parent project's CMake cache (e.g. -DABSL_PROPAGATE_CXX_STD=OFF).
function(_vmsdk_fetch_abseil)
  set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
  set(FETCHCONTENT_TRY_FIND_PACKAGE_MODE "NEVER")
  set(CMAKE_DISABLE_FIND_PACKAGE_abseil-cpp ON)
  if(NOT CMAKE_CXX_STANDARD OR CMAKE_CXX_STANDARD EQUAL 98 OR CMAKE_CXX_STANDARD LESS 20)
    set(CMAKE_CXX_STANDARD 20)
  endif()
  set(CMAKE_CXX_STANDARD_REQUIRED ON)
  set(CMAKE_CXX_EXTENSIONS OFF)
  set(ABSL_PROPAGATE_CXX_STD ON)
  FetchContent_Declare(
    abseil-cpp
    GIT_REPOSITORY https://github.com/abseil/abseil-cpp.git
    GIT_TAG        20240722.0
  )
  FetchContent_MakeAvailable(abseil-cpp)
  if(NOT TARGET absl::no_destructor OR NOT TARGET absl::strings)
    message(FATAL_ERROR
      "FetchContent for abseil-cpp completed, but required targets "
      "(absl::no_destructor, absl::strings) are missing.")
  endif()
endfunction()

# 1. Abseil dependency (>= 20240116 for absl::no_destructor; pre-probed because
#    abslConfigVersion.cmake uses ExactVersion and rejects newer versions if a
#    minimum version is passed to find_package).
if(NOT TARGET absl::no_destructor)
  if(TARGET absl::base)
    message(FATAL_ERROR
      "An existing Abseil target (absl::base) is already defined in the parent project, "
      "but absl::no_destructor is missing. vmsdk requires Abseil >= 20240116.")
  endif()

  _vmsdk_find_config_candidates(absl "abslConfig.cmake;absl-config.cmake" _vmsdk_absl_candidates)
  set(_vmsdk_absl_loaded_dir "")
  foreach(_vmsdk_absl_cfg IN LISTS _vmsdk_absl_candidates)
    get_filename_component(_vmsdk_absl_dir "${_vmsdk_absl_cfg}" DIRECTORY)
    get_filename_component(_vmsdk_absl_cfg_name "${_vmsdk_absl_cfg}" NAME)
    set(_vmsdk_absl_ver_path "")
    if(_vmsdk_absl_cfg_name STREQUAL "abslConfig.cmake")
      if(EXISTS "${_vmsdk_absl_dir}/abslConfigVersion.cmake")
        set(_vmsdk_absl_ver_path "${_vmsdk_absl_dir}/abslConfigVersion.cmake")
      elseif(EXISTS "${_vmsdk_absl_dir}/absl-config-version.cmake")
        set(_vmsdk_absl_ver_path "${_vmsdk_absl_dir}/absl-config-version.cmake")
      endif()
    else()
      if(EXISTS "${_vmsdk_absl_dir}/absl-config-version.cmake")
        set(_vmsdk_absl_ver_path "${_vmsdk_absl_dir}/absl-config-version.cmake")
      elseif(EXISTS "${_vmsdk_absl_dir}/abslConfigVersion.cmake")
        set(_vmsdk_absl_ver_path "${_vmsdk_absl_dir}/abslConfigVersion.cmake")
      endif()
    endif()
    if(NOT _vmsdk_absl_ver_path)
      message(STATUS "Ignoring Abseil at ${_vmsdk_absl_dir} (missing version file)")
      continue()
    endif()
    file(READ "${_vmsdk_absl_ver_path}" _vmsdk_absl_ver_file)
    if(_vmsdk_absl_ver_file MATCHES "set\\([ \t]*PACKAGE_VERSION[ \t]+\"?([0-9]+(\\.[0-9]+)*)\"?[ \t]*\\)")
      set(_vmsdk_absl_ver "${CMAKE_MATCH_1}")
      if(_vmsdk_absl_ver VERSION_GREATER_EQUAL "20240116")
        set(_vmsdk_absl_loaded_dir "${_vmsdk_absl_dir}")
        _vmsdk_find_package_in_dir(absl "${_vmsdk_absl_dir}" "${_vmsdk_absl_cfg_name}")
        if(TARGET absl::no_destructor OR TARGET absl::base)
          break()
        endif()
        message(STATUS "Ignoring Abseil at ${_vmsdk_absl_cfg} (config did not load required targets)")
      else()
        message(STATUS "Ignoring Abseil ${_vmsdk_absl_ver} at ${_vmsdk_absl_cfg} (requires >= 20240116)")
      endif()
    else()
      message(STATUS "Ignoring Abseil at ${_vmsdk_absl_dir} (unrecognized version format)")
    endif()
  endforeach()

  if(NOT TARGET absl::no_destructor)
    if(TARGET absl::base)
      message(FATAL_ERROR
        "Loaded Abseil from ${_vmsdk_absl_loaded_dir}, but absl::no_destructor is missing. "
        "vmsdk requires Abseil >= 20240116.")
    endif()
    message(STATUS "absl >= 20240116 not found, downloading via FetchContent...")
    _vmsdk_fetch_abseil()
  endif()
endif()

# FetchContent helper for GoogleTest/GoogleMock. Runs in function scope with
# CMP0077=NEW so local normal variables override GoogleTest's option() defaults
# without mutating the parent project's CMake cache (e.g. -DBUILD_GMOCK=OFF).
function(_vmsdk_fetch_googletest)
  set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
  set(FETCHCONTENT_TRY_FIND_PACKAGE_MODE "NEVER")
  set(CMAKE_DISABLE_FIND_PACKAGE_googletest ON)
  if(NOT CMAKE_CXX_STANDARD OR CMAKE_CXX_STANDARD EQUAL 98 OR CMAKE_CXX_STANDARD LESS 20)
    set(CMAKE_CXX_STANDARD 20)
  endif()
  set(CMAKE_CXX_STANDARD_REQUIRED ON)
  set(CMAKE_CXX_EXTENSIONS OFF)
  set(INSTALL_GTEST OFF)
  set(gtest_force_shared_crt ON)
  if(_vmsdk_build_tests)
    set(BUILD_GMOCK ON)
  endif()
  FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        v1.15.2
  )
  FetchContent_MakeAvailable(googletest)
  set(_missing_fc_gtest "")
  if(NOT TARGET GTest::gtest)
    list(APPEND _missing_fc_gtest "GTest::gtest")
  endif()
  if(_vmsdk_build_tests AND NOT TARGET GTest::gmock)
    list(APPEND _missing_fc_gtest "GTest::gmock")
  endif()
  if(_vmsdk_need_gtest_main AND NOT TARGET GTest::gtest_main)
    list(APPEND _missing_fc_gtest "GTest::gtest_main")
  endif()
  if(_missing_fc_gtest)
    string(JOIN ", " _missing_fc_gtest_str ${_missing_fc_gtest})
    message(FATAL_ERROR
      "FetchContent for googletest completed, but required target(s) are missing: ${_missing_fc_gtest_str}.")
  endif()
endfunction()

# 2. GTest (+ GMock and gtest_main when tests are enabled) dependency
#    (pre-probed before calling find_package when building tests so an
#    incomplete installation does not define partial targets and collide with
#    FetchContent).
set(_vmsdk_need_gtest_main FALSE)
if(_vmsdk_build_tests AND NOT COMMAND finalize_test_flags)
  set(_vmsdk_need_gtest_main TRUE)
endif()

if(NOT TARGET GTest::gtest
   OR (_vmsdk_build_tests AND NOT TARGET GTest::gmock)
   OR (_vmsdk_need_gtest_main AND NOT TARGET GTest::gtest_main))
  if(TARGET GTest::gtest OR TARGET GTest::gmock OR TARGET GTest::gtest_main)
    set(_vmsdk_missing_gtest_targets "")
    if(NOT TARGET GTest::gtest)
      list(APPEND _vmsdk_missing_gtest_targets "GTest::gtest")
    endif()
    if(_vmsdk_build_tests AND NOT TARGET GTest::gmock)
      list(APPEND _vmsdk_missing_gtest_targets "GTest::gmock")
    endif()
    if(_vmsdk_need_gtest_main AND NOT TARGET GTest::gtest_main)
      list(APPEND _vmsdk_missing_gtest_targets "GTest::gtest_main")
    endif()
    string(JOIN ", " _vmsdk_missing_gtest_str ${_vmsdk_missing_gtest_targets})
    message(FATAL_ERROR
      "An existing GTest target is already defined in the parent project, "
      "but required target(s) are missing: ${_vmsdk_missing_gtest_str}.")
  else()
    _vmsdk_find_config_candidates(GTest "GTestConfig.cmake;gtest-config.cmake" _vmsdk_gtest_candidates)
    set(_vmsdk_gtest_loaded_dir "")
    foreach(_vmsdk_gtest_cfg IN LISTS _vmsdk_gtest_candidates)
      get_filename_component(_vmsdk_gtest_dir "${_vmsdk_gtest_cfg}" DIRECTORY)
      get_filename_component(_vmsdk_gtest_cfg_name "${_vmsdk_gtest_cfg}" NAME)
      _vmsdk_probe_gtest_candidate("${_vmsdk_gtest_dir}" "${_vmsdk_gtest_cfg_name}"
          _vmsdk_gtest_probe_ok _vmsdk_gtest_probe_targets _vmsdk_gtest_probe_err)

      set(_vmsdk_gtest_missing_probe "")
      if(_vmsdk_gtest_probe_ok)
        list(FIND _vmsdk_gtest_probe_targets "GTest::gtest" _vmsdk_gt_idx)
        if(_vmsdk_gt_idx EQUAL -1)
          list(APPEND _vmsdk_gtest_missing_probe "GTest::gtest")
        endif()
        if(_vmsdk_build_tests)
          list(FIND _vmsdk_gtest_probe_targets "GTest::gmock" _vmsdk_gm_idx)
          if(_vmsdk_gm_idx EQUAL -1)
            list(APPEND _vmsdk_gtest_missing_probe "GTest::gmock")
          endif()
        endif()
        if(_vmsdk_need_gtest_main)
          list(FIND _vmsdk_gtest_probe_targets "GTest::gtest_main" _vmsdk_gmain_idx)
          if(_vmsdk_gmain_idx EQUAL -1)
            list(APPEND _vmsdk_gtest_missing_probe "GTest::gtest_main")
          endif()
        endif()
      endif()

      if(_vmsdk_gtest_probe_ok AND NOT _vmsdk_gtest_missing_probe)
        set(_vmsdk_gtest_loaded_dir "${_vmsdk_gtest_dir}")
        _vmsdk_find_package_in_dir(GTest "${_vmsdk_gtest_dir}" "${_vmsdk_gtest_cfg_name}")
        if(TARGET GTest::gtest OR TARGET GTest::gmock OR TARGET GTest::gtest_main)
          break()
        endif()
        message(STATUS "Ignoring GTest at ${_vmsdk_gtest_cfg} (config did not load required targets)")
      elseif(NOT _vmsdk_gtest_probe_ok)
        if(_vmsdk_gtest_probe_err)
          message(STATUS "Ignoring GTest at ${_vmsdk_gtest_cfg} (isolated probe failed: ${_vmsdk_gtest_probe_err})")
        else()
          message(STATUS "Ignoring GTest at ${_vmsdk_gtest_cfg} (isolated probe failed)")
        endif()
      else()
        string(JOIN ", " _vmsdk_gtest_missing_probe_str ${_vmsdk_gtest_missing_probe})
        message(STATUS "Ignoring GTest at ${_vmsdk_gtest_cfg} (missing ${_vmsdk_gtest_missing_probe_str})")
      endif()
    endforeach()

    if(NOT TARGET GTest::gtest
       OR (_vmsdk_build_tests AND NOT TARGET GTest::gmock)
       OR (_vmsdk_need_gtest_main AND NOT TARGET GTest::gtest_main))
      if(TARGET GTest::gtest OR TARGET GTest::gmock OR TARGET GTest::gtest_main)
        set(_vmsdk_missing_loaded "")
        if(NOT TARGET GTest::gtest)
          list(APPEND _vmsdk_missing_loaded "GTest::gtest")
        endif()
        if(_vmsdk_build_tests AND NOT TARGET GTest::gmock)
          list(APPEND _vmsdk_missing_loaded "GTest::gmock")
        endif()
        if(_vmsdk_need_gtest_main AND NOT TARGET GTest::gtest_main)
          list(APPEND _vmsdk_missing_loaded "GTest::gtest_main")
        endif()
        string(JOIN ", " _vmsdk_missing_loaded_str ${_vmsdk_missing_loaded})
        message(FATAL_ERROR
          "Loaded GTest from ${_vmsdk_gtest_loaded_dir}, but required target(s) are missing: ${_vmsdk_missing_loaded_str}.")
      endif()
      if(_vmsdk_build_tests)
        message(STATUS "GTest with GMock not found, downloading via FetchContent...")
      else()
        message(STATUS "GTest not found, downloading via FetchContent...")
      endif()
      _vmsdk_fetch_googletest()
    endif()
  endif()
endif()

# FetchContent helper for HighwayHash. Runs in function scope with CMP0077=NEW
# and find_package disabled so FetchContent_MakeAvailable cannot reselect an
# uninstrumented or parent-declared find_package(highwayhash) installation.
function(_vmsdk_fetch_highwayhash)
  set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
  set(FETCHCONTENT_TRY_FIND_PACKAGE_MODE "NEVER")
  set(CMAKE_DISABLE_FIND_PACKAGE_highwayhash ON)
  FetchContent_Declare(
    highwayhash
    GIT_REPOSITORY https://github.com/google/highwayhash.git
    GIT_TAG        f8381f3331d9c56a9792f9b4a35f61c41108c39e
  )
  FetchContent_MakeAvailable(highwayhash)
  if(NOT TARGET highwayhash)
    message(FATAL_ERROR
      "FetchContent for highwayhash completed, but required target (highwayhash) is missing.")
  endif()
  FetchContent_GetProperties(highwayhash SOURCE_DIR _hh_src_dir)
  get_target_property(_hh_alias highwayhash ALIASED_TARGET)
  if(_hh_src_dir AND NOT _hh_alias)
    target_include_directories(highwayhash INTERFACE "${_hh_src_dir}")
  endif()
endfunction()

# 3. HighwayHash dependency (with automatic FetchContent fallback)
if(NOT TARGET highwayhash)
  find_package(highwayhash CONFIG ${VMSDK_FIND_PACKAGE_ARGS} QUIET)
  if(NOT TARGET highwayhash)
    message(STATUS "highwayhash not found, downloading via FetchContent...")
    _vmsdk_fetch_highwayhash()
  endif()
endif()

# Default CTest registration to ON standalone and OFF in external submodule
# mode so external parents retain sole ownership of CTest registration.
if(NOT DEFINED VMSDK_REGISTER_CTESTS)
  if(_vmsdk_is_standalone)
    set(VMSDK_REGISTER_CTESTS ON)
  else()
    set(VMSDK_REGISTER_CTESTS OFF)
  endif()
endif()

# Helper fallbacks (defined after Abseil/GTest/HighwayHash resolution and
# before adding hdrhistogram_c, and only when not already provided by a parent).
if(NOT COMMAND vmsdk_add_static_library)
  function(vmsdk_add_static_library name sources)
    message(STATUS "Adding static library ${name} (vmsdk)")
    add_library(${name} STATIC ${sources})
    target_compile_options(${name} PRIVATE -falign-functions=5)
    target_link_libraries(${name} PRIVATE GTest::gtest)
  endfunction()
endif()

if(NOT COMMAND valkey_search_add_static_library)
  function(valkey_search_add_static_library name sources)
    vmsdk_add_static_library(${name} "${sources}")
  endfunction()
endif()

if(NOT COMMAND finalize_test_flags)
  macro(finalize_test_flags __TARGET)
    if(UNIX AND NOT APPLE)
      target_link_options(${__TARGET} PRIVATE "LINKER:--start-group" "LINKER:--allow-multiple-definition")
    endif()

    if(NOT ENABLE_COVERAGE)
      target_compile_options(${__TARGET} PRIVATE -O1)
    endif()
    set_target_properties(${__TARGET} PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/tests")

    target_link_libraries(${__TARGET} PRIVATE GTest::gtest GTest::gtest_main GTest::gmock)

    if(UNIX AND NOT APPLE)
      target_link_options(${__TARGET} PRIVATE "LINKER:--end-group")
    endif()

    if(VMSDK_REGISTER_CTESTS)
      add_test(NAME ${__TARGET} COMMAND ${__TARGET})
    endif()
  endmacro()
endif()

# 4. hdrhistogram_c subdirectory (bundled inside vmsdk or sibling in parent repo)
set(_vmsdk_extra_inc "")
get_filename_component(_vmsdk_real_root "${VMSDK_ROOT}" REALPATH)
get_filename_component(_vmsdk_sibling_root "${_vmsdk_real_root}/.." ABSOLUTE)
if(NOT EXISTS "${VMSDK_ROOT}/third_party/CMakeLists.txt"
   AND EXISTS "${_vmsdk_sibling_root}/third_party/hdrhistogram_c/CMakeLists.txt")
  list(APPEND _vmsdk_extra_inc "${_vmsdk_sibling_root}")
endif()
if(NOT TARGET hdrhistogram_c)
  if(NOT CMAKE_C_COMPILER_LOADED)
    enable_language(C)
  endif()
  if(EXISTS "${VMSDK_ROOT}/third_party/CMakeLists.txt")
    add_subdirectory("${VMSDK_ROOT}/third_party"
                     "${CMAKE_CURRENT_BINARY_DIR}/third_party")
  elseif(EXISTS "${_vmsdk_sibling_root}/third_party/hdrhistogram_c/CMakeLists.txt")
    add_subdirectory("${_vmsdk_sibling_root}/third_party/hdrhistogram_c"
                     "${CMAKE_CURRENT_BINARY_DIR}/third_party/hdrhistogram_c")
  else()
    message(FATAL_ERROR
      "hdrhistogram_c not found in ${VMSDK_ROOT}/third_party or "
      "${_vmsdk_sibling_root}/third_party/hdrhistogram_c")
  endif()
  if(TARGET hdrhistogram_c)
    get_target_property(_vmsdk_hdr_alias hdrhistogram_c ALIASED_TARGET)
    if(NOT _vmsdk_hdr_alias)
      get_target_property(_vmsdk_hdr_inc hdrhistogram_c INTERFACE_INCLUDE_DIRECTORIES)
      if(_vmsdk_hdr_inc)
        set_property(TARGET hdrhistogram_c APPEND PROPERTY
                     INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${_vmsdk_hdr_inc}")
      endif()
    endif()
  endif()
endif()

function(vmsdk_configure_external_targets)
  get_filename_component(_vmsdk_dir_name "${VMSDK_ROOT}" NAME)
  if(_vmsdk_dir_name STREQUAL "vmsdk")
    get_filename_component(_vmsdk_parent_inc "${VMSDK_ROOT}/.." ABSOLUTE)
  else()
    set(_vmsdk_parent_inc "${CMAKE_CURRENT_BINARY_DIR}/_vmsdk_inc")
    file(MAKE_DIRECTORY "${_vmsdk_parent_inc}")
    execute_process(
      COMMAND "${CMAKE_COMMAND}" -E create_symlink
              "${VMSDK_ROOT}" "${_vmsdk_parent_inc}/vmsdk"
      RESULT_VARIABLE _vmsdk_symlink_res)
    if(NOT _vmsdk_symlink_res EQUAL 0)
      message(FATAL_ERROR
        "Failed to create vmsdk include symlink at ${_vmsdk_parent_inc}/vmsdk -> ${VMSDK_ROOT}")
    endif()
  endif()

  set(_vmsdk_lib_inc "${_vmsdk_parent_inc}" "${VMSDK_ROOT}")
  if(_vmsdk_extra_inc)
    list(APPEND _vmsdk_lib_inc ${_vmsdk_extra_inc})
  endif()
  list(REMOVE_DUPLICATES _vmsdk_lib_inc)

  target_compile_features(vmsdklib PUBLIC cxx_std_20)
  target_include_directories(vmsdklib PUBLIC ${_vmsdk_lib_inc})
  target_link_libraries(vmsdklib PUBLIC
    GTest::gtest
    hdrhistogram_c
    highwayhash
    absl::algorithm
    absl::any_invocable
    absl::base
    absl::btree
    absl::check
    absl::core_headers
    absl::flat_hash_map
    absl::flat_hash_set
    absl::inlined_vector
    absl::log
    absl::log_globals
    absl::log_sink
    absl::no_destructor
    absl::random_random
    absl::raw_hash_set
    absl::status
    absl::statusor
    absl::str_format
    absl::strings
    absl::synchronization
    absl::time)

  if(TARGET vmsdk_testing_infra)
    target_compile_features(vmsdk_testing_infra PUBLIC cxx_std_20)
    target_include_directories(vmsdk_testing_infra PUBLIC "${_vmsdk_parent_inc}")
    target_link_libraries(vmsdk_testing_infra PUBLIC
      vmsdklib
      valkey_module
      GTest::gtest)
    if(TARGET GTest::gmock)
      target_link_libraries(vmsdk_testing_infra PUBLIC GTest::gmock)
    endif()
  endif()
endfunction()
