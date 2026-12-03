cmake_minimum_required(VERSION 3.20)
project(tamcon VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Set Library Name
set(TAMCON_LIB "tamcon")

option(TAMCON_BUILD_TESTS "Build tests" OFF)
option(TAMCON_BUILD_BENCHMARKS "Build benchmarks" OFF)

# 1. Consensus Library
file(GLOB_RECURSE TAMCON_SOURCES CONFIGURE_DEPENDS
    raft/include/*/*.h
    raft/include/*.h
    raft/src/*.cpp)

add_library(${TAMCON_LIB} ${TAMCON_SOURCES})

target_include_directories(${TAMCON_LIB} PUBLIC
            ${CMAKE_CURRENT_SOURCE_DIR}/raft/include
            ${CMAKE_CURRENT_SOURCE_DIR}/raft/src/)

# 2. Build Tests Layer
if(TAMCON_BUILD_TESTS)
    include(FetchContent)
    FetchContent_Declare(
        googletest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG v1.14.0
    )
    FetchContent_MakeAvailable(googletest)
    enable_testing()

    file(GLOB_RECURSE TAMCON_TEST_SOURCES CONFIGURE_DEPENDS
        raft/tests/*.cpp
    )

    add_executable(tamcon_tests ${TAMCON_TEST_SOURCES})
    target_include_directories(tamcon_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/raft/include)
    target_link_libraries(tamcon_tests PRIVATE ${TAMCON_LIB} GTest::gtest_main)
    include(GoogleTest)
    gtest_discover_tests(tamcon_tests)
endif()

# 3. Build Benchmarks Layer
if(TAMCON_BUILD_BENCHMARKS)
    include(FetchContent)
    FetchContent_Declare(
        benchmark
        GIT_REPOSITORY https://github.com/google/benchmark.git
        GIT_TAG v1.8.3
    )
    set(BENCHMARK_ENABLE_TESTING OFF)
    FetchContent_MakeAvailable(benchmark)

    file(GLOB_RECURSE TAMCON_BENCH_SOURCES CONFIGURE_DEPENDS
        benchmarks/*.cpp
    )

    add_executable(tamcon_bench ${TAMCON_BENCH_SOURCES})
    target_link_libraries(tamcon_bench PRIVATE ${TAMCON_LIB} benchmark::benchmark_main)
endif()
