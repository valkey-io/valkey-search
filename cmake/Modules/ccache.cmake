# Flavor-isolated ccache compiler launcher for valkey-search.
# Must be included BEFORE add_subdirectory(submodules) so both in-tree and
# nested submodule builds benefit from isolated ccache directories.

option(ENABLE_CCACHE "Use ccache compiler launcher when available" ON)
set(VALKEY_SEARCH_BUILD_PROFILE
    "verify"
    CACHE STRING "Build profile: verify or fast")
if(NOT VALKEY_SEARCH_BUILD_PROFILE STREQUAL "verify"
   AND NOT VALKEY_SEARCH_BUILD_PROFILE STREQUAL "fast")
  message(
    FATAL_ERROR
      "Unsupported VALKEY_SEARCH_BUILD_PROFILE='${VALKEY_SEARCH_BUILD_PROFILE}'. "
      "Expected 'verify' or 'fast'.")
endif()

if(SAN_BUILD STREQUAL "address")
  set(VS_CCACHE_FLAVOR "asan")
elseif(SAN_BUILD STREQUAL "thread")
  set(VS_CCACHE_FLAVOR "tsan")
elseif(ENABLE_COVERAGE)
  set(VS_CCACHE_FLAVOR "coverage")
else()
  set(VS_CCACHE_FLAVOR "default")
endif()

function(_vs_has_invalid_list_chars val out_var)
  string(FIND "${val}" ";" _c_semi)
  string(FIND "${val}" "[" _c_lbr)
  string(FIND "${val}" "]" _c_rbr)
  string(FIND "${val}" "\\" _c_bsl)
  if(NOT _c_semi EQUAL -1 OR NOT _c_lbr EQUAL -1 OR NOT _c_rbr EQUAL -1 OR NOT _c_bsl EQUAL -1)
    set(${out_var} TRUE PARENT_SCOPE)
  else()
    set(${out_var} FALSE PARENT_SCOPE)
  endif()
endfunction()

# Resolve an absolute path component by component so existing symlinks are
# dereferenced BEFORE collapsing '..' segments (matching POSIX realpath and
# build.sh's resolve_physical_abs_path). Escapes ';' so CMake list splitting
# preserves literal semicolons for subsequent validation.
function(_vs_resolve_physical_path in_path out_var)
  if(NOT IS_ABSOLUTE "${in_path}")
    set(${out_var} "${in_path}" PARENT_SCOPE)
    return()
  endif()
  string(REGEX REPLACE "^/+" "" _rel "${in_path}")
  string(REPLACE ";" "\\;" _rel "${_rel}")
  string(REPLACE "/" ";" _parts "${_rel}")
  set(_cur "/")
  foreach(_part IN LISTS _parts)
    if("${_part}" STREQUAL "" OR "${_part}" STREQUAL ".")
      continue()
    elseif("${_part}" STREQUAL "..")
      if(NOT "${_cur}" STREQUAL "/")
        get_filename_component(_cur "${_cur}" DIRECTORY)
        if("${_cur}" STREQUAL "")
          set(_cur "/")
        endif()
      endif()
    else()
      if("${_cur}" STREQUAL "/")
        set(_next "/${_part}")
      else()
        set(_next "${_cur}/${_part}")
      endif()
      if(EXISTS "${_next}")
        get_filename_component(_cur "${_next}" REALPATH)
      else()
        set(_cur "${_next}")
      endif()
    endif()
  endforeach()
  set(${out_var} "${_cur}" PARENT_SCOPE)
endfunction()

set(VS_CCACHE_DIR "")
if(ENABLE_CCACHE)
  find_program(CCACHE_FOUND ccache)
  if(CCACHE_FOUND)
    set(_vs_home "$ENV{HOME}")
    if(NOT "${_vs_home}" STREQUAL "" AND IS_ABSOLUTE "${_vs_home}")
      _vs_resolve_physical_path("${_vs_home}" _vs_home)
      string(REGEX REPLACE "/+$" "" _vs_home "${_vs_home}")
    else()
      set(_vs_home "")
    endif()

    set(VS_CCACHE_ROOT "")
    set(_vs_ccache_root_source "default")
    set(_vs_ccache_dir_from_ci FALSE)
    set(_vs_ccache_usable TRUE)

    # Precedence:
    #   (a) Explicit VALKEY_SEARCH_CCACHE_ROOT (CMake cache/env) or .ccache-root
    #       -> validate (fatal on invalid) -> <root>/<flavor>
    #   (b) CI=true|1 with non-empty ENV{CCACHE_DIR}
    #       -> validate (warn & fall back to default root on invalid)
    #       -> use ENV{CCACHE_DIR} directly (no /<flavor> suffix)
    #   (c) Default root ${HOME}/.ccache-valkey-search/<flavor>
    if(DEFINED VALKEY_SEARCH_CCACHE_ROOT AND NOT "${VALKEY_SEARCH_CCACHE_ROOT}" STREQUAL "")
      set(VS_CCACHE_ROOT "${VALKEY_SEARCH_CCACHE_ROOT}")
      set(_vs_ccache_root_source "CMake cache")
    elseif(DEFINED ENV{VALKEY_SEARCH_CCACHE_ROOT} AND NOT "$ENV{VALKEY_SEARCH_CCACHE_ROOT}" STREQUAL "")
      set(VS_CCACHE_ROOT "$ENV{VALKEY_SEARCH_CCACHE_ROOT}")
      set(_vs_ccache_root_source "VALKEY_SEARCH_CCACHE_ROOT")
    elseif(EXISTS "${CMAKE_SOURCE_DIR}/.ccache-root"
           AND NOT IS_DIRECTORY "${CMAKE_SOURCE_DIR}/.ccache-root")
      # Trust .ccache-root only when git confirms it is an untracked local file.
      set(_vs_ccache_root_untracked FALSE)
      find_program(_VS_GIT_EXE git)
      if(_VS_GIT_EXE)
        execute_process(
          COMMAND "${_VS_GIT_EXE}" -C "${CMAKE_SOURCE_DIR}" rev-parse --is-inside-work-tree
          RESULT_VARIABLE _vs_ccache_worktree_rc
          OUTPUT_QUIET
          ERROR_QUIET)
        if(_vs_ccache_worktree_rc EQUAL 0)
          execute_process(
            COMMAND "${_VS_GIT_EXE}" -C "${CMAKE_SOURCE_DIR}" ls-files --error-unmatch .ccache-root
            RESULT_VARIABLE _vs_ccache_tracked_rc
            OUTPUT_QUIET
            ERROR_QUIET)
          # Exit 1 means "not tracked"; any other failure is not a confirmation.
          if(_vs_ccache_tracked_rc EQUAL 1)
            set(_vs_ccache_root_untracked TRUE)
          endif()
        endif()
      endif()
      if(NOT _vs_ccache_root_untracked)
        message(
          WARNING
            "Ignoring '${CMAKE_SOURCE_DIR}/.ccache-root' because git can't confirm it is untracked; using default ccache root."
        )
      else()
        file(READ "${CMAKE_SOURCE_DIR}/.ccache-root" _vs_ccache_root_raw)
        string(REGEX REPLACE "\r?\n.*$" "" _vs_ccache_root_raw "${_vs_ccache_root_raw}")
        string(STRIP "${_vs_ccache_root_raw}" _vs_ccache_root_raw)
        if(NOT "${_vs_ccache_root_raw}" STREQUAL "")
          set(VS_CCACHE_ROOT "${_vs_ccache_root_raw}")
          set(_vs_ccache_root_source ".ccache-root")
        endif()
      endif()
    endif()

    if("${VS_CCACHE_ROOT}" STREQUAL "")
      set(_vs_ci_env "")
      if(DEFINED ENV{CI})
        string(TOLOWER "$ENV{CI}" _vs_ci_env)
        string(STRIP "${_vs_ci_env}" _vs_ci_env)
      endif()
      if((_vs_ci_env STREQUAL "true" OR _vs_ci_env STREQUAL "1")
         AND DEFINED ENV{CCACHE_DIR}
         AND NOT "$ENV{CCACHE_DIR}" STREQUAL "")
        set(_vs_ci_ccache_raw "$ENV{CCACHE_DIR}")
        set(_vs_ci_ccache_dir "")
        _vs_has_invalid_list_chars("${_vs_ci_ccache_raw}" _vs_ci_raw_bad)
        if(IS_ABSOLUTE "${_vs_ci_ccache_raw}" AND NOT _vs_ci_raw_bad)
          _vs_resolve_physical_path("${_vs_ci_ccache_raw}" _vs_ci_ccache_dir)
          string(REGEX REPLACE "/+$" "" _vs_ci_ccache_dir "${_vs_ci_ccache_dir}")
        endif()
        _vs_has_invalid_list_chars("${_vs_ci_ccache_dir}" _vs_ci_bad)
        if("${_vs_ci_ccache_dir}" STREQUAL ""
           OR _vs_ci_raw_bad
           OR _vs_ci_bad
           OR (NOT "${_vs_home}" STREQUAL "" AND "${_vs_ci_ccache_dir}" STREQUAL "${_vs_home}"))
          message(
            WARNING
              "Invalid CI CCACHE_DIR='${_vs_ci_ccache_raw}' (must be an absolute path other than '/' or HOME, and must not contain ';', '[', ']', or '\\'); falling back to default ccache root."
          )
        else()
          set(VS_CCACHE_DIR "${_vs_ci_ccache_dir}")
          set(_vs_ccache_dir_from_ci TRUE)
        endif()
      endif()
    endif()

    if(NOT _vs_ccache_dir_from_ci)
      if("${VS_CCACHE_ROOT}" STREQUAL "")
        if(NOT "${_vs_home}" STREQUAL "" AND IS_ABSOLUTE "${_vs_home}")
          set(VS_CCACHE_ROOT "${_vs_home}/.ccache-valkey-search")
        endif()
      endif()

      if("${VS_CCACHE_ROOT}" STREQUAL "")
        message(WARNING "HOME is unset and no VALKEY_SEARCH_CCACHE_ROOT is set; skipping ccache.")
        set(_vs_ccache_usable FALSE)
      else()
        set(_vs_ccache_root_display "${VS_CCACHE_ROOT}")
        if(NOT IS_ABSOLUTE "${VS_CCACHE_ROOT}")
          message(
            FATAL_ERROR
              "Invalid ccache root '${_vs_ccache_root_display}' (from ${_vs_ccache_root_source}): must be an absolute path."
          )
        endif()
        _vs_has_invalid_list_chars("${VS_CCACHE_ROOT}" _vs_root_raw_bad)
        if(_vs_root_raw_bad)
          message(
            FATAL_ERROR
              "Invalid ccache root '${_vs_ccache_root_display}' (from ${_vs_ccache_root_source}): must not contain ';', '[', ']', or '\\'."
          )
        endif()
        _vs_resolve_physical_path("${VS_CCACHE_ROOT}" VS_CCACHE_ROOT)
        string(REGEX REPLACE "/+$" "" VS_CCACHE_ROOT "${VS_CCACHE_ROOT}")
        if("${VS_CCACHE_ROOT}" STREQUAL ""
           OR (NOT "${_vs_home}" STREQUAL "" AND "${VS_CCACHE_ROOT}" STREQUAL "${_vs_home}"))
          message(
            FATAL_ERROR
              "Refusing unsafe ccache root '${_vs_ccache_root_display}' (from ${_vs_ccache_root_source}): must not be '/' or HOME."
          )
        endif()
        _vs_has_invalid_list_chars("${VS_CCACHE_ROOT}" _vs_root_bad)
        if(_vs_root_bad)
          message(
            FATAL_ERROR
              "Invalid ccache root '${_vs_ccache_root_display}' (from ${_vs_ccache_root_source}): must not contain ';', '[', ']', or '\\'."
          )
        endif()
        set(VS_CCACHE_DIR "${VS_CCACHE_ROOT}/${VS_CCACHE_FLAVOR}")
      endif()
    endif()

    if(_vs_ccache_usable)
      execute_process(
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${VS_CCACHE_DIR}"
        RESULT_VARIABLE _vs_mkrc
        ERROR_QUIET)
      if(NOT _vs_mkrc EQUAL 0)
        message(WARNING "Cannot create ccache directory '${VS_CCACHE_DIR}'; skipping ccache.")
        set(VS_CCACHE_DIR "")
        set(_vs_ccache_usable FALSE)
      endif()
    endif()

    # Unconditional writability probe: pre-existing read-only or wrong-UID ccache
    # directories that already contain ccache.conf must still be probed.
    if(_vs_ccache_usable)
      string(RANDOM LENGTH 8 _vs_probe_rand)
      set(_vs_write_probe "${VS_CCACHE_DIR}/.vs_write_probe.${_vs_probe_rand}")
      execute_process(
        COMMAND "${CMAKE_COMMAND}" -E touch "${_vs_write_probe}"
        RESULT_VARIABLE _vs_touch_rc
        ERROR_QUIET)
      if(_vs_touch_rc EQUAL 0)
        file(REMOVE "${_vs_write_probe}")
      else()
        message(WARNING "ccache directory '${VS_CCACHE_DIR}' is not writable; skipping ccache.")
        set(VS_CCACHE_DIR "")
        set(_vs_ccache_usable FALSE)
      endif()
    endif()

    if(_vs_ccache_usable AND NOT _vs_ccache_dir_from_ci)
      set(_vs_ccache_conf "${VS_CCACHE_DIR}/ccache.conf")
      if(NOT EXISTS "${_vs_ccache_conf}")
        if(VS_CCACHE_FLAVOR STREQUAL "default")
          set(_vs_ccache_max_size "8G")
        else()
          set(_vs_ccache_max_size "6G")
        endif()
        string(RANDOM LENGTH 8 _vs_conf_rand)
        set(_vs_ccache_conf_tmp "${_vs_ccache_conf}.tmp.${_vs_conf_rand}")
        file(
          WRITE "${_vs_ccache_conf_tmp}"
          "hash_dir = false\n"
          "compression = true\n"
          "compression_level = 6\n"
          "sloppiness = time_macros,pch_defines\n"
          "max_size = ${_vs_ccache_max_size}\n")
        file(RENAME "${_vs_ccache_conf_tmp}" "${_vs_ccache_conf}")
      endif()
    endif()

    if(_vs_ccache_usable)
      if(NOT _vs_ccache_dir_from_ci
         AND DEFINED ENV{CCACHE_DIR} AND NOT "$ENV{CCACHE_DIR}" STREQUAL ""
         AND NOT "$ENV{CCACHE_DIR}" STREQUAL "${VS_CCACHE_DIR}")
        message(
          STATUS
            "Ignoring ambient CCACHE_DIR='$ENV{CCACHE_DIR}'; using flavor-isolated '${VS_CCACHE_DIR}'"
        )
      endif()

      set(VS_CCACHE_BASEDIR "")
      if(NOT "${_vs_home}" STREQUAL "" AND NOT "${_vs_home}" STREQUAL "/")
        string(FIND "${CMAKE_SOURCE_DIR}/" "${_vs_home}/" _vs_src_in_home)
        if(_vs_src_in_home EQUAL 0)
          set(VS_CCACHE_BASEDIR "${_vs_home}")
        endif()
      endif()
      if(NOT VS_CCACHE_BASEDIR)
        get_filename_component(VS_CCACHE_BASEDIR "${CMAKE_SOURCE_DIR}" DIRECTORY)
      endif()
      if(VS_CCACHE_BASEDIR STREQUAL "/")
        set(VS_CCACHE_BASEDIR "${CMAKE_SOURCE_DIR}")
      endif()

      if(_vs_ccache_dir_from_ci)
        # In CI direct mode, do not write ccache.conf into a shared caller-owned
        # CCACHE_DIR and preserve CCACHE_CONFIGPATH; scope project settings via env.
        set(VS_CCACHE_LAUNCHER
            "${CMAKE_COMMAND}" -E env
            --unset=CCACHE_BASEDIR
            "CCACHE_DIR=${VS_CCACHE_DIR}"
            "CCACHE_NOHASHDIR=1"
            "CCACHE_SLOPPINESS=time_macros,pch_defines"
            "CCACHE_COMPRESS=1"
            "CCACHE_COMPRESSLEVEL=6")
      else()
        set(VS_CCACHE_LAUNCHER
            "${CMAKE_COMMAND}" -E env
            --unset=CCACHE_CONFIGPATH
            --unset=CCACHE_BASEDIR
            "CCACHE_DIR=${VS_CCACHE_DIR}")
      endif()
      if(VALKEY_SEARCH_BUILD_PROFILE STREQUAL "fast"
         AND VS_CCACHE_BASEDIR
         AND NOT VS_CCACHE_BASEDIR STREQUAL "/")
        _vs_has_invalid_list_chars("${VS_CCACHE_BASEDIR}" _vs_basedir_bad)
        if(NOT _vs_basedir_bad)
          list(APPEND VS_CCACHE_LAUNCHER "CCACHE_BASEDIR=${VS_CCACHE_BASEDIR}")
        else()
          message(WARNING "Skipping CCACHE_BASEDIR='${VS_CCACHE_BASEDIR}' because it contains ';', '[', ']', or '\\'.")
        endif()
      endif()
      list(APPEND VS_CCACHE_LAUNCHER "${CCACHE_FOUND}")

      set(CMAKE_C_COMPILER_LAUNCHER ${VS_CCACHE_LAUNCHER})
      set(CMAKE_CXX_COMPILER_LAUNCHER ${VS_CCACHE_LAUNCHER})
      if(_vs_ccache_dir_from_ci)
        message(
          STATUS
            "Using ccache: ${CCACHE_FOUND} (CCACHE_DIR=${VS_CCACHE_DIR}, source=CI, profile=${VALKEY_SEARCH_BUILD_PROFILE})"
        )
      else()
        message(
          STATUS
            "Using ccache: ${CCACHE_FOUND} (CCACHE_DIR=${VS_CCACHE_DIR}, flavor=${VS_CCACHE_FLAVOR}, profile=${VALKEY_SEARCH_BUILD_PROFILE})"
        )
      endif()
    else()
      set(CMAKE_C_COMPILER_LAUNCHER "")
      set(CMAKE_CXX_COMPILER_LAUNCHER "")
    endif()
  else()
    message(STATUS "ccache not found; compiling without ccache")
  endif()
else()
  set(CMAKE_C_COMPILER_LAUNCHER "")
  set(CMAKE_CXX_COMPILER_LAUNCHER "")
  message(STATUS "ccache disabled (ENABLE_CCACHE=OFF)")
endif()
