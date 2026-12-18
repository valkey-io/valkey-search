set(SRCS_PREDICATE ${CMAKE_CURRENT_LIST_DIR}/predicate.cc
                   ${CMAKE_CURRENT_LIST_DIR}/predicate.h
                   ${CMAKE_CURRENT_LIST_DIR}/resolved_leaf.h)

valkey_search_add_static_library(predicate "${SRCS_PREDICATE}")
target_include_directories(predicate PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(predicate PUBLIC numeric)
target_link_libraries(predicate PUBLIC tag)
target_link_libraries(predicate PUBLIC text)
target_link_libraries(predicate PUBLIC vmsdklib)

set(SRCS_PREDICATE_HEADER ${CMAKE_CURRENT_LIST_DIR}/predicate.h
                          ${CMAKE_CURRENT_LIST_DIR}/resolved_leaf.h)

add_library(predicate_header INTERFACE ${SRCS_PREDICATE_HEADER})
target_include_directories(predicate_header INTERFACE ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(predicate_header INTERFACE vmsdklib)

set(SRCS_QUERY_CONTEXT ${CMAKE_CURRENT_LIST_DIR}/query_context.cc
                         ${CMAKE_CURRENT_LIST_DIR}/query_context.h)

valkey_search_add_static_library(query_context "${SRCS_QUERY_CONTEXT}")
target_include_directories(query_context PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(query_context PUBLIC predicate)
target_link_libraries(query_context PUBLIC tag)
target_link_libraries(query_context PUBLIC text)
target_link_libraries(query_context PUBLIC scoring)
target_link_libraries(query_context PUBLIC vmsdklib)

set(SRCS_SEARCH ${CMAKE_CURRENT_LIST_DIR}/search.cc
                ${CMAKE_CURRENT_LIST_DIR}/search.h)

valkey_search_add_static_library(search "${SRCS_SEARCH}")
target_include_directories(search PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(search PUBLIC planner)
target_link_libraries(search PUBLIC predicate)
target_link_libraries(search PUBLIC query_context)
target_link_libraries(search PUBLIC attribute_data_type)
target_link_libraries(search PUBLIC index_schema)
target_link_libraries(search PUBLIC metrics)
target_link_libraries(search PUBLIC filter_parser)
target_link_libraries(search PUBLIC index_base)
target_link_libraries(search PUBLIC universal_set_fetcher)
target_link_libraries(search PUBLIC numeric)
target_link_libraries(search PUBLIC tag)
target_link_libraries(search PUBLIC vector_base)
target_link_libraries(search PUBLIC vector_flat)
target_link_libraries(search PUBLIC vector_hnsw)
target_link_libraries(search PUBLIC hnswlib_vmsdk)
target_link_libraries(search PUBLIC vmsdklib)
target_link_libraries(search PUBLIC valkey_module)
target_link_libraries(search PUBLIC content_resolution)
target_link_libraries(search PUBLIC scoring)

set(SRCS_SEARCH_HEADER ${CMAKE_CURRENT_LIST_DIR}/search.h)

add_library(search_header INTERFACE ${SRCS_SEARCH_HEADER})
target_include_directories(search_header INTERFACE ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(search_header INTERFACE predicate_header)
target_link_libraries(search_header INTERFACE index_schema)
target_link_libraries(search_header INTERFACE filter_parser)
target_link_libraries(search_header INTERFACE index_base)
target_link_libraries(search_header INTERFACE vector_base)
target_link_libraries(search_header INTERFACE hnswlib_vmsdk)
target_link_libraries(search_header INTERFACE vmsdklib)

set(SRCS_CONTENT_RESOLUTION ${CMAKE_CURRENT_LIST_DIR}/content_resolution.cc
                            ${CMAKE_CURRENT_LIST_DIR}/content_resolution.h)

valkey_search_add_static_library(content_resolution "${SRCS_CONTENT_RESOLUTION}")
target_link_libraries(content_resolution PUBLIC index_schema)
target_link_libraries(content_resolution PUBLIC search_header)
target_link_libraries(content_resolution PUBLIC response_generator)
target_link_libraries(content_resolution PUBLIC metrics)
target_link_libraries(content_resolution PUBLIC vmsdklib)

set(SRCS_RANK_FUSION ${CMAKE_CURRENT_LIST_DIR}/rank_fusion.cc
                ${CMAKE_CURRENT_LIST_DIR}/rank_fusion.h)

valkey_search_add_static_library(rank_fusion "${SRCS_RANK_FUSION}")
target_include_directories(rank_fusion PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(rank_fusion PUBLIC vector_base)
# For indexes::scoring::IsNaN, used by the fused-score comparator.
target_link_libraries(rank_fusion PUBLIC scoring)
target_link_libraries(rank_fusion PUBLIC string_interning)
target_link_libraries(rank_fusion PUBLIC attribute_data_type)
target_link_libraries(rank_fusion PUBLIC vmsdklib)
target_link_libraries(rank_fusion PUBLIC expr)

set(SRCS_MULTI_SEARCH ${CMAKE_CURRENT_LIST_DIR}/multi_search.cc
                      ${CMAKE_CURRENT_LIST_DIR}/multi_search.h)

valkey_search_add_static_library(multi_search "${SRCS_MULTI_SEARCH}")
target_include_directories(multi_search PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(multi_search PUBLIC search)
target_link_libraries(multi_search PUBLIC index_schema)
target_link_libraries(multi_search PUBLIC coordinator_cc_proto)
target_link_libraries(multi_search PUBLIC expr)
# Pull in ft_aggregate_parser (and thus AggregateParameters' complete type)
# via the commands library link path. The header is declared in
# src/commands/ft_aggregate_parser.h.
target_link_libraries(multi_search PUBLIC vmsdklib)

set(SRCS_FANOUT ${CMAKE_CURRENT_LIST_DIR}/fanout.cc
                ${CMAKE_CURRENT_LIST_DIR}/fanout.h
                ${CMAKE_CURRENT_LIST_DIR}/fanout_content_bounding.cc
                ${CMAKE_CURRENT_LIST_DIR}/fanout_content_bounding.h
                ${CMAKE_CURRENT_LIST_DIR}/fanout_shape_stats.h
                ${CMAKE_CURRENT_LIST_DIR}/primary_info_fanout_operation.cc
                ${CMAKE_CURRENT_LIST_DIR}/primary_info_fanout_operation.h
                ${CMAKE_CURRENT_LIST_DIR}/cluster_info_fanout_operation.cc
                ${CMAKE_CURRENT_LIST_DIR}/cluster_info_fanout_operation.h)

valkey_search_add_static_library(fanout "${SRCS_FANOUT}")
target_include_directories(fanout PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(fanout PUBLIC search)
target_link_libraries(fanout PUBLIC multi_search)
target_link_libraries(fanout PUBLIC attribute_data_type)
target_link_libraries(fanout PUBLIC index_schema)
target_link_libraries(fanout PUBLIC client_pool)
target_link_libraries(fanout PUBLIC coordinator_cc_proto)
target_link_libraries(fanout PUBLIC search_converter)
target_link_libraries(fanout PUBLIC util)
target_link_libraries(fanout PUBLIC vector_base)
target_link_libraries(fanout PUBLIC string_interning)
target_link_libraries(fanout PUBLIC vmsdklib)
target_link_libraries(fanout PUBLIC valkey_module)
target_link_libraries(fanout PUBLIC metrics)

set(SRCS_RESPONSE_GENERATOR ${CMAKE_CURRENT_LIST_DIR}/response_generator.cc
                            ${CMAKE_CURRENT_LIST_DIR}/response_generator.h)

valkey_search_add_static_library(response_generator
                                 "${SRCS_RESPONSE_GENERATOR}")
target_include_directories(response_generator PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(response_generator PUBLIC predicate_header)
target_link_libraries(response_generator PUBLIC search_header)
target_link_libraries(response_generator PUBLIC attribute_data_type)
target_link_libraries(response_generator PUBLIC coordinator_cc_proto)
target_link_libraries(response_generator PUBLIC tag)
target_link_libraries(response_generator PUBLIC vector_base)
target_link_libraries(response_generator PUBLIC vmsdklib)
target_link_libraries(response_generator PUBLIC valkey_module)

set(SRCS_PLANNER ${CMAKE_CURRENT_LIST_DIR}/planner.cc
                 ${CMAKE_CURRENT_LIST_DIR}/planner.h)

valkey_search_add_static_library(planner "${SRCS_PLANNER}")
target_include_directories(planner PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(planner PUBLIC index_base)
target_link_libraries(planner PUBLIC vector_base)

set(SRCS_SPARSE_SEARCH ${CMAKE_CURRENT_LIST_DIR}/sparse_search.cc
                       ${CMAKE_CURRENT_LIST_DIR}/sparse_search.h)
valkey_search_add_static_library(sparse_search "${SRCS_SPARSE_SEARCH}")
target_link_libraries(sparse_search PUBLIC absl::statusor absl::strings absl::span)
# Sparse search promises finite scores and ordered FP64 accumulation.
# Override the shared fast-math flags for validation and reproducible ranking.
set_source_files_properties(${CMAKE_CURRENT_LIST_DIR}/sparse_search.cc
    PROPERTIES COMPILE_OPTIONS "-fno-fast-math;-ffp-contract=off")
