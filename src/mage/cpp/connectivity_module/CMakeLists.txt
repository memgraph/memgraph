set(connectivity_module_src
    connectivity_module.cpp
    algorithm/connectivity.cpp)

mage_add_query_module(weakly_connected_components 1 ${connectivity_module_src})

# Link external libraries
target_link_libraries(weakly_connected_components PRIVATE mg_utility)

# Module tests
if (MG_MAGE_BUILD_TESTS)
    include(GoogleTest)
    set(connectivity_test_src
        connectivity_test.cpp
        algorithm/connectivity.cpp)

    add_executable(connectivity_test "${connectivity_test_src}")
    target_link_libraries(connectivity_test PRIVATE mg_utility mage_gtest)
    target_include_directories(connectivity_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    gtest_add_tests(TARGET connectivity_test TEST_PREFIX mage__)
endif()
