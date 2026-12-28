# vector_hnsw: the HNSW index and its VectorAlgorithm entry. Included from
# src/indexes/CMakeLists.txt.

set(SRCS_VECTOR_HNSW
    ${CMAKE_CURRENT_LIST_DIR}/vector_hnsw.cc
    ${CMAKE_CURRENT_LIST_DIR}/vector_hnsw.h
    ${CMAKE_CURRENT_LIST_DIR}/vector_hnsw_algorithm.cc
    ${CMAKE_CURRENT_LIST_DIR}/vector_hnsw_algorithm.h)

valkey_search_add_static_library(vector_hnsw "${SRCS_VECTOR_HNSW}")
target_include_directories(vector_hnsw PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(vector_hnsw PUBLIC index_base)
target_link_libraries(vector_hnsw PUBLIC vector_base)
target_link_libraries(vector_hnsw PUBLIC vector_type)
target_link_libraries(vector_hnsw PUBLIC vector_algorithm)
target_link_libraries(vector_hnsw PUBLIC attribute_data_type)
target_link_libraries(vector_hnsw PUBLIC metrics)
target_link_libraries(vector_hnsw PUBLIC rdb_serialization)
target_link_libraries(vector_hnsw PUBLIC scoring)
target_link_libraries(vector_hnsw PUBLIC string_interning)
target_link_libraries(vector_hnsw PUBLIC hnswlib_vmsdk)
target_link_libraries(vector_hnsw PUBLIC vmsdklib)
target_link_libraries(vector_hnsw PUBLIC valkey_module)

list(APPEND VECTOR_ALGORITHM_LIBRARIES vector_hnsw)
