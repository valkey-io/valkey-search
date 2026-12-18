add_subdirectory(valkey_module_api)
add_subdirectory(testing_infra)

set(VMSDKLIB_SRCS
    ${CMAKE_CURRENT_LIST_DIR}/log.cc
    ${CMAKE_CURRENT_LIST_DIR}/log.h
    ${CMAKE_CURRENT_LIST_DIR}/concurrency.cc
    ${CMAKE_CURRENT_LIST_DIR}/concurrency.h
    ${CMAKE_CURRENT_LIST_DIR}/debug.cc
    ${CMAKE_CURRENT_LIST_DIR}/debug.h
    ${CMAKE_CURRENT_LIST_DIR}/epoch_reclamation.cc
    ${CMAKE_CURRENT_LIST_DIR}/epoch_reclamation.h
    ${CMAKE_CURRENT_LIST_DIR}/info.h
    ${CMAKE_CURRENT_LIST_DIR}/info.cc
    ${CMAKE_CURRENT_LIST_DIR}/utils.cc
    ${CMAKE_CURRENT_LIST_DIR}/utils.h
    ${CMAKE_CURRENT_LIST_DIR}/cluster_map.cc
    ${CMAKE_CURRENT_LIST_DIR}/cluster_map.h
    ${CMAKE_CURRENT_LIST_DIR}/latency_sampler.h
    ${CMAKE_CURRENT_LIST_DIR}/module_type.cc
    ${CMAKE_CURRENT_LIST_DIR}/module_type.h
    ${CMAKE_CURRENT_LIST_DIR}/thread_pool.cc
    ${CMAKE_CURRENT_LIST_DIR}/thread_pool.h
    ${CMAKE_CURRENT_LIST_DIR}/scoped_thread_cpu_monitor.h
    ${CMAKE_CURRENT_LIST_DIR}/scoped_thread_cpu_monitor.cc
    ${CMAKE_CURRENT_LIST_DIR}/thread_monitoring.h
    ${CMAKE_CURRENT_LIST_DIR}/thread_monitoring.cc
    ${CMAKE_CURRENT_LIST_DIR}/thread_group_cpu_monitor.h
    ${CMAKE_CURRENT_LIST_DIR}/thread_group_cpu_monitor.cc
    ${CMAKE_CURRENT_LIST_DIR}/time_sliced_mrmw_mutex.cc
    ${CMAKE_CURRENT_LIST_DIR}/time_sliced_mrmw_mutex.h
    ${CMAKE_CURRENT_LIST_DIR}/command_parser.h
    ${CMAKE_CURRENT_LIST_DIR}/module.cc
    ${CMAKE_CURRENT_LIST_DIR}/module.h
    ${CMAKE_CURRENT_LIST_DIR}/module_config.cc
    ${CMAKE_CURRENT_LIST_DIR}/module_config.h
    # NOTE: memory_allocation_c_api.cc, which defines malloc/free/etc for the
    # module, is deliberately NOT part of vmsdklib -- it is linked directly into
    # the libsearch target. See src/CMakeLists.txt.
    ${CMAKE_CURRENT_LIST_DIR}/memory_allocation_overrides.h
    ${CMAKE_CURRENT_LIST_DIR}/memory_allocation.cc
    ${CMAKE_CURRENT_LIST_DIR}/memory_allocation.h
    ${CMAKE_CURRENT_LIST_DIR}/huge_page_allocation.cc
    ${CMAKE_CURRENT_LIST_DIR}/huge_page_allocation.h
    ${CMAKE_CURRENT_LIST_DIR}/deferred_init.cc
    ${CMAKE_CURRENT_LIST_DIR}/deferred_init.h
    ${CMAKE_CURRENT_LIST_DIR}/type_conversions.h
    ${CMAKE_CURRENT_LIST_DIR}/managed_pointers.h
    ${CMAKE_CURRENT_LIST_DIR}/blocked_client.cc
    ${CMAKE_CURRENT_LIST_DIR}/blocked_client.h
    ${CMAKE_CURRENT_LIST_DIR}/huge/allocator.h
    ${CMAKE_CURRENT_LIST_DIR}/huge/flat_hash_map.cc
    ${CMAKE_CURRENT_LIST_DIR}/huge/flat_hash_map.h
    ${CMAKE_CURRENT_LIST_DIR}/huge/huge_page_slab.cc
    ${CMAKE_CURRENT_LIST_DIR}/huge/huge_page_slab.h
    ${CMAKE_CURRENT_LIST_DIR}/memory_tracker.cc
    ${CMAKE_CURRENT_LIST_DIR}/memory_tracker.h
    ${CMAKE_CURRENT_LIST_DIR}/status/status_builder.cc
    ${CMAKE_CURRENT_LIST_DIR}/status/source_location.h
    ${CMAKE_CURRENT_LIST_DIR}/status/status_builder.h
    ${CMAKE_CURRENT_LIST_DIR}/status/status_macros.h)

vmsdk_add_static_library(vmsdklib "${VMSDKLIB_SRCS}")
target_include_directories(vmsdklib PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_include_directories(vmsdklib PUBLIC ${CMAKE_CURRENT_LIST_DIR}/status)
if(_vmsdk_in_valkey_search)
  target_link_libraries(vmsdklib INTERFACE hdrhistogram_c)

  if(APPLE)
    target_link_libraries(vmsdklib PUBLIC absl::core_headers absl::base
                                          absl::any_invocable)
  else()
    target_link_libraries(vmsdklib PUBLIC ${GRPC_LIB})
  endif()
endif()
