# Tests for the helpers in include/ that turn an algorithm's answer back into
# rows. There is no module here: the helpers are headers, and the database side
# they call stands in for inside the test.
if (MG_MAGE_BUILD_TESTS)
    include(GoogleTest)

    add_executable(result_insertion_test result_insertion_test.cpp)
    target_link_libraries(result_insertion_test PRIVATE mg_utility mage_gtest)
    gtest_add_tests(TARGET result_insertion_test TEST_PREFIX mage__)
endif()
