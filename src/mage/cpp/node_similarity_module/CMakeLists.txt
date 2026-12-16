set(node_similarity_module_src
    node_similarity_module.cpp
    algorithms/all_pairs_similarity.hpp
    algorithms/node_similarity.hpp)

mage_add_query_module(node_similarity 1 "${node_similarity_module_src}")

# Link external libraries
target_link_libraries(node_similarity PRIVATE mg_utility)
target_include_directories(node_similarity PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})

# Module tests
if (MG_MAGE_BUILD_TESTS)
    include(GoogleTest)

    add_executable(node_similarity_test node_similarity_test.cpp)
    target_link_libraries(node_similarity_test PRIVATE mg_utility mage_gtest)
    target_include_directories(node_similarity_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    gtest_add_tests(TARGET node_similarity_test TEST_PREFIX mage__)
endif()
