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
