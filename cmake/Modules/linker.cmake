# Linker and LTO selection for valkey-search.
# Must be included BEFORE add_subdirectory(submodules) and add_subdirectory(vmsdk)
# so all in-tree executables and shared libraries use the configured linker.

set(ENABLE_LTO
    "AUTO"
    CACHE STRING "Enable LTO for Release builds (AUTO, ON, OFF)")
set_property(CACHE ENABLE_LTO PROPERTY STRINGS AUTO ON OFF)
string(TOUPPER "${ENABLE_LTO}" _vs_enable_lto_upper)
if(_vs_enable_lto_upper STREQUAL "AUTO")
  if(DEFINED VALKEY_SEARCH_BUILD_PROFILE AND VALKEY_SEARCH_BUILD_PROFILE STREQUAL "fast")
    set(ENABLE_LTO OFF)
  else()
    set(ENABLE_LTO ON)
  endif()
elseif(_vs_enable_lto_upper MATCHES "^(ON|TRUE|1|YES)$")
  set(ENABLE_LTO ON)
elseif(_vs_enable_lto_upper MATCHES "^(OFF|FALSE|0|NO)$")
  set(ENABLE_LTO OFF)
else()
  message(
    FATAL_ERROR
      "Unsupported ENABLE_LTO='${ENABLE_LTO}'. Expected one of: AUTO, ON, OFF.")
endif()

set(VALKEY_SEARCH_LINKER
    "default"
    CACHE STRING "Linker: default, ld, lld, mold")

if(DEFINED _VS_PREV_LINKER AND NOT _VS_PREV_LINKER STREQUAL VALKEY_SEARCH_LINKER)
  unset(LINKER_SUPPORTS_DEFERRED_INIT_LDS CACHE)
endif()
set(_VS_PREV_LINKER
    "${VALKEY_SEARCH_LINKER}"
    CACHE INTERNAL "Previously configured VALKEY_SEARCH_LINKER")

include(CheckLinkerFlag OPTIONAL RESULT_VARIABLE _vs_has_check_linker_flag)

if(VALKEY_SEARCH_LINKER STREQUAL "default")
  # Preserve stock system linker (no -fuse-ld flag).
elseif(APPLE)
  message(
    FATAL_ERROR
      "VALKEY_SEARCH_LINKER='${VALKEY_SEARCH_LINKER}' is not supported on macOS; use 'default'."
  )
elseif(VALKEY_SEARCH_LINKER STREQUAL "ld")
  string(APPEND CMAKE_EXE_LINKER_FLAGS " -fuse-ld=bfd")
  string(APPEND CMAKE_SHARED_LINKER_FLAGS " -fuse-ld=bfd")
  string(APPEND CMAKE_MODULE_LINKER_FLAGS " -fuse-ld=bfd")
  message(STATUS "Using linker: ld (-fuse-ld=bfd)")
elseif(VALKEY_SEARCH_LINKER STREQUAL "lld")
  find_program(_VS_LD_LLD NAMES ld.lld)
  if(NOT _VS_LD_LLD)
    message(FATAL_ERROR "VALKEY_SEARCH_LINKER=lld requested, but ld.lld was not found in PATH")
  endif()
  string(APPEND CMAKE_EXE_LINKER_FLAGS " -fuse-ld=lld")
  string(APPEND CMAKE_SHARED_LINKER_FLAGS " -fuse-ld=lld")
  string(APPEND CMAKE_MODULE_LINKER_FLAGS " -fuse-ld=lld")
  if(_vs_has_check_linker_flag)
    set(CMAKE_REQUIRED_LINK_OPTIONS "-fuse-ld=lld")
    check_linker_flag(CXX "LINKER:--undefined-version" _VS_LLD_SUPPORTS_UNDEFINED_VERSION)
    unset(CMAKE_REQUIRED_LINK_OPTIONS)
  else()
    set(_VS_LLD_SUPPORTS_UNDEFINED_VERSION TRUE)
  endif()
  if(_VS_LLD_SUPPORTS_UNDEFINED_VERSION)
    add_link_options("LINKER:--undefined-version")
  endif()
  if((CMAKE_CXX_COMPILER_ID STREQUAL "GNU" OR CMAKE_C_COMPILER_ID STREQUAL "GNU") AND ENABLE_LTO)
    message(WARNING "GCC LTO is incompatible with ld.lld; disabling ENABLE_LTO for this build.")
    set(ENABLE_LTO OFF)
  endif()
  message(STATUS "Using linker: lld (${_VS_LD_LLD})")
elseif(VALKEY_SEARCH_LINKER STREQUAL "mold")
  find_program(_VS_MOLD NAMES mold)
  if(NOT _VS_MOLD)
    message(FATAL_ERROR "VALKEY_SEARCH_LINKER=mold requested, but mold was not found in PATH")
  endif()
  string(APPEND CMAKE_EXE_LINKER_FLAGS " -fuse-ld=mold")
  string(APPEND CMAKE_SHARED_LINKER_FLAGS " -fuse-ld=mold")
  string(APPEND CMAKE_MODULE_LINKER_FLAGS " -fuse-ld=mold")
  message(STATUS "Using linker: mold (${_VS_MOLD})")
else()
  message(
    FATAL_ERROR
      "Unsupported VALKEY_SEARCH_LINKER='${VALKEY_SEARCH_LINKER}'. "
      "Expected one of: default, ld, lld, mold.")
endif()
