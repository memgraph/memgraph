# Kernel microbenchmarks, built standalone so a kernel can be measured and
# changed without a Memgraph build in the loop.
#
#   cmake -B build -S . -DCMAKE_BUILD_TYPE=Release
#   cmake --build build
#   ./build/jaccard_bench 1800 200 10

cmake_minimum_required(VERSION 3.16)
project(mage_kernel_bench CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(jaccard_bench jaccard_bench.cpp)
# Matches how the shipped modules are built: optimised, with frame pointers so
# the profile is readable.
target_compile_options(jaccard_bench PRIVATE -O2 -fno-omit-frame-pointer -Wall)

# Builds one large view, as a target for perf and heaptrack. Point
# MAGE_OLD_INCLUDE at the headers from another revision to compile the same
# build both ways and compare.
add_executable(view_build_bench view_build_bench.cpp)
target_include_directories(view_build_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../../../../include)
target_compile_options(view_build_bench PRIVATE -O2 -g -fno-omit-frame-pointer -Wall)

if(MAGE_OLD_INCLUDE)
    add_executable(view_build_bench_old view_build_bench.cpp)
    target_include_directories(view_build_bench_old PRIVATE ${MAGE_OLD_INCLUDE})
    target_compile_options(view_build_bench_old PRIVATE -O2 -g -fno-omit-frame-pointer)
endif()
