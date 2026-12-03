################# Leiden community detection module

# Community detection module

set(leiden_community_detection_module_src
    leiden_community_detection_module.cpp
    algorithm/leiden.cpp
    leiden_utils/leiden_utils.cpp)

mage_add_query_module(leiden_community_detection 1 "${leiden_community_detection_module_src}")
target_include_directories(leiden_community_detection PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(leiden_community_detection PRIVATE mg_utility Boost::headers)

# Module tests
if (MG_MAGE_BUILD_TESTS)
    include(GoogleTest)
    set(leiden_test_src
        leiden_test.cpp
        algorithm/leiden.cpp
        leiden_utils/leiden_utils.cpp)

    add_executable(leiden_test "${leiden_test_src}")
    target_link_libraries(leiden_test PRIVATE mg_utility mage_gtest Boost::headers)
    target_include_directories(leiden_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    gtest_add_tests(TARGET leiden_test TEST_PREFIX mage__)
endif()
