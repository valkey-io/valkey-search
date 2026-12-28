# vector_flat: the FLAT index and its VectorAlgorithm entry. Included from
# src/indexes/CMakeLists.txt.

set(SRCS_VECTOR_FLAT
    ${CMAKE_CURRENT_LIST_DIR}/vector_flat.cc
    ${CMAKE_CURRENT_LIST_DIR}/vector_flat.h
    ${CMAKE_CURRENT_LIST_DIR}/vector_flat_algorithm.cc
    ${CMAKE_CURRENT_LIST_DIR}/vector_flat_algorithm.h)

valkey_search_add_static_library(vector_flat "${SRCS_VECTOR_FLAT}")
target_include_directories(vector_flat PUBLIC ${CMAKE_CURRENT_LIST_DIR})
target_link_libraries(vector_flat PUBLIC index_base)
target_link_libraries(vector_flat PUBLIC vector_base)
target_link_libraries(vector_flat PUBLIC vector_type)
target_link_libraries(vector_flat PUBLIC vector_algorithm)
target_link_libraries(vector_flat PUBLIC attribute_data_type)
target_link_libraries(vector_flat PUBLIC metrics)
target_link_libraries(vector_flat PUBLIC rdb_serialization)
target_link_libraries(vector_flat PUBLIC string_interning)
target_link_libraries(vector_flat PUBLIC hnswlib_vmsdk)
target_link_libraries(vector_flat PUBLIC vmsdklib)
target_link_libraries(vector_flat PUBLIC valkey_module)

list(APPEND VECTOR_ALGORITHM_LIBRARIES vector_flat)
