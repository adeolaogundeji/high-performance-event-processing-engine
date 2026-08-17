cmake_minimum_required(VERSION 3.20)

project(high_performance_event_engine VERSION 1.0.0 LANGUAGES CXX)

include(CTest)
include(FetchContent)

option(HPEE_BUILD_BENCHMARKS "Build the throughput and latency benchmark" ON)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

FetchContent_Declare(
    nlohmann_json
    URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE
)
FetchContent_MakeAvailable(nlohmann_json)

add_library(event_engine
    src/admission_control.cpp
    src/event_engine.cpp
    src/event_parser.cpp
    src/sum_processor.cpp
)
add_library(EventEngine::event_engine ALIAS event_engine)

target_include_directories(event_engine
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_link_libraries(event_engine PUBLIC nlohmann_json::nlohmann_json Threads::Threads)

if(MSVC)
    target_compile_options(event_engine PRIVATE /W4 /permissive-)
else()
    target_compile_options(event_engine PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
endif()

add_executable(event-engine-cli apps/event_engine_cli.cpp)
target_link_libraries(event-engine-cli PRIVATE EventEngine::event_engine)

if(HPEE_BUILD_BENCHMARKS)
    add_executable(event-engine-benchmark benchmarks/throughput_benchmark.cpp)
    target_link_libraries(event-engine-benchmark PRIVATE EventEngine::event_engine)
endif()

if(BUILD_TESTING)
    FetchContent_Declare(
        googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
        DOWNLOAD_EXTRACT_TIMESTAMP TRUE
    )
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)

    add_executable(event_engine_tests
        tests/admission_control_test.cpp
        tests/event_engine_test.cpp
        tests/event_parser_test.cpp
    )
    target_link_libraries(event_engine_tests PRIVATE EventEngine::event_engine GTest::gtest_main)
    target_include_directories(event_engine_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

    include(GoogleTest)
    gtest_discover_tests(event_engine_tests)
endif()

install(TARGETS event_engine event-engine-cli
    EXPORT EventEngineTargets
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
    RUNTIME DESTINATION bin
)
install(DIRECTORY include/ DESTINATION include)
