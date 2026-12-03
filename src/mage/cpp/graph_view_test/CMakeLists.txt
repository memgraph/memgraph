# Tests for the graph view every classic MAGE algorithm is handed. There is no
# module here: the view lives in include/, and these assert its behaviour
# through the accessors the algorithms use.
if (MG_MAGE_BUILD_TESTS)
    include(GoogleTest)

    add_executable(graph_view_test graph_view_test.cpp)
    target_link_libraries(graph_view_test PRIVATE mg_utility mage_gtest)
    gtest_add_tests(TARGET graph_view_test TEST_PREFIX mage__)

    add_executable(traverse_test traverse_test.cpp)
    target_link_libraries(traverse_test PRIVATE mg_utility mage_gtest)
    gtest_add_tests(TARGET traverse_test TEST_PREFIX mage__)
endif()
