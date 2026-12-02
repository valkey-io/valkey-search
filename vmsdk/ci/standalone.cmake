# Standalone-only CMake configuration for building and testing vmsdk without
# the parent valkey-search CMake project. Ignored when vmsdk is consumed via
# add_subdirectory().

if(NOT CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  return()
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON CACHE BOOL "Export compile_commands.json" FORCE)

option(BUILD_UNIT_TESTS "Build vmsdk unit tests" ON)
if(BUILD_UNIT_TESTS)
  enable_testing()
endif()

# Enable resolving includes starting with "vmsdk/..." and "third_party/..."
include_directories(${PROJECT_SOURCE_DIR}/..)

set(VMSDK_FIND_PACKAGE_ARGS "")
set(SAN_BUILD "" CACHE STRING "Sanitizer to enable: 'address' or 'thread'")
if(SAN_BUILD STREQUAL "address" OR SAN_BUILD STREQUAL "thread")
  message(STATUS "${SAN_BUILD} sanitizer is enabled")
  add_compile_options("-fsanitize=${SAN_BUILD}" -fno-omit-frame-pointer)
  add_link_options("-fsanitize=${SAN_BUILD}")
  add_compile_definitions("SAN_BUILD=${SAN_BUILD}")
  # Avoid linking uninstrumented system libraries (e.g. /usr/lib GTest) while
  # still honoring user-supplied CMAKE_PREFIX_PATH / ENV{CMAKE_PREFIX_PATH}.
  set(VMSDK_FIND_PACKAGE_ARGS
      NO_CMAKE_SYSTEM_PATH
      NO_SYSTEM_ENVIRONMENT_PATH
      NO_CMAKE_PACKAGE_REGISTRY
      NO_CMAKE_SYSTEM_PACKAGE_REGISTRY)
elseif(SAN_BUILD)
  message(FATAL_ERROR "Supported sanitizers are 'address' or 'thread'")
endif()

option(ENABLE_COVERAGE "Enable code coverage instrumentation" OFF)
if(ENABLE_COVERAGE)
  message(STATUS "Code coverage instrumentation enabled")
  add_compile_options(--coverage -O0 -g)
  add_link_options(--coverage)
endif()

include(FetchContent)

# 1. Abseil dependency (with automatic FetchContent fallback)
find_package(absl CONFIG ${VMSDK_FIND_PACKAGE_ARGS})
if(NOT absl_FOUND)
  message(STATUS "absl not found on system, downloading via FetchContent...")
  FetchContent_Declare(
    abseil-cpp
    GIT_REPOSITORY https://github.com/abseil/abseil-cpp.git
    GIT_TAG        20240722.0
  )
  set(ABSL_PROPAGATE_CXX_STD ON CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(abseil-cpp)
endif()

# 2. GTest dependency (with automatic FetchContent fallback)
find_package(GTest CONFIG ${VMSDK_FIND_PACKAGE_ARGS})
if(NOT GTest_FOUND)
  message(STATUS "GTest not found on system, downloading via FetchContent...")
  FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        v1.15.2
  )
  set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)
endif()

# 3. HighwayHash dependency (with automatic FetchContent fallback)
find_package(highwayhash CONFIG ${VMSDK_FIND_PACKAGE_ARGS})
if(NOT highwayhash_FOUND)
  message(STATUS "highwayhash not found on system, downloading via FetchContent...")
  FetchContent_Declare(
    highwayhash
    GIT_REPOSITORY https://github.com/google/highwayhash.git
    GIT_TAG        f8381f3331d9c56a9792f9b4a35f61c41108c39e
  )
  FetchContent_MakeAvailable(highwayhash)
  if(TARGET highwayhash)
    target_include_directories(highwayhash INTERFACE ${highwayhash_SOURCE_DIR})
  endif()
endif()

# Standalone wrappers matching the macros/functions provided by valkey-search.
function(valkey_search_add_static_library name sources)
  message(STATUS "Adding static library ${name} (standalone)")
  add_library(${name} STATIC ${sources})
  target_compile_options(${name} PRIVATE -falign-functions=5)
  target_link_libraries(${name} PRIVATE GTest::gtest)
endfunction()

function(vmsdk_add_static_library name sources)
  valkey_search_add_static_library(${name} "${sources}")
endfunction()

macro(finalize_test_flags __TARGET)
  if(UNIX AND NOT APPLE)
    target_link_options(${__TARGET} PRIVATE "LINKER:--start-group" "LINKER:--allow-multiple-definition")
  endif()

  target_compile_options(${__TARGET} PRIVATE -O1)
  set_target_properties(${__TARGET} PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/tests")

  target_link_libraries(${__TARGET} PRIVATE GTest::gtest GTest::gtest_main GTest::gmock)

  if(UNIX AND NOT APPLE)
    target_link_options(${__TARGET} PRIVATE "LINKER:--end-group")
  endif()

  add_test(NAME ${__TARGET} COMMAND "${CMAKE_BINARY_DIR}/tests/${__TARGET}")
endmacro()

if(EXISTS "${PROJECT_SOURCE_DIR}/../third_party/hdrhistogram_c/CMakeLists.txt")
  add_subdirectory("${PROJECT_SOURCE_DIR}/../third_party/hdrhistogram_c"
                   "${CMAKE_BINARY_DIR}/third_party/hdrhistogram_c")
elseif(EXISTS "${PROJECT_SOURCE_DIR}/third_party/CMakeLists.txt")
  add_subdirectory(third_party)
else()
  message(FATAL_ERROR "hdrhistogram_c not found in ../third_party/hdrhistogram_c or third_party")
endif()

function(vmsdk_standalone_configure_targets)
  target_include_directories(vmsdklib PUBLIC ${PROJECT_SOURCE_DIR})
  target_link_libraries(vmsdklib PUBLIC
      hdrhistogram_c
      highwayhash
      absl::algorithm
      absl::any_invocable
      absl::base
      absl::check
      absl::core_headers
      absl::flat_hash_map
      absl::flat_hash_set
      absl::log
      absl::random_random
      absl::raw_hash_set
      absl::status
      absl::statusor
      absl::strings
      absl::synchronization
      absl::time)
  target_link_libraries(vmsdk_testing_infra PUBLIC absl::strings)
endfunction()
