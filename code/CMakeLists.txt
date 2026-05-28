cmake_minimum_required(VERSION 3.16)
project(stratum CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra -O3)
if(NOT CMAKE_SYSTEM_PROCESSOR MATCHES "arm64|aarch64")
    add_compile_options(-march=native)
else()
    add_compile_options(-mcpu=apple-m1)
endif()

include_directories(include)

# Shared library exposing the C ABI — this is what Python ctypes loads.
add_library(stratum SHARED bindings/stratum_c_api.cpp)
target_link_libraries(stratum PRIVATE pthread)

# Native tests.
add_executable(test_basic tests/test_basic.cpp)
target_link_libraries(test_basic PRIVATE pthread)

add_executable(bench_micro tests/bench_micro.cpp)
target_link_libraries(bench_micro PRIVATE pthread)

add_executable(stratum_server server/stratum_server.cpp)
target_link_libraries(stratum_server PRIVATE pthread)

enable_testing()
add_test(NAME basic COMMAND test_basic)
