cmake_minimum_required(VERSION 3.16)
project(lock_free_ring_buffer LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_library(lfq INTERFACE)
target_include_directories(lfq INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_features(lfq INTERFACE cxx_std_20)
target_link_libraries(lfq INTERFACE Threads::Threads)

if(UNIX AND NOT APPLE)
    target_link_libraries(lfq INTERFACE rt)
endif()

if(MSVC)
    target_compile_options(lfq INTERFACE /W4 /O2 /permissive-)
else()
    target_compile_options(lfq INTERFACE
        -Wall -Wextra -Wpedantic -Wshadow -Wconversion
        $<$<CONFIG:Release>:-O3 -march=native>
        $<$<CONFIG:Debug>:-O0 -g>
    )
endif()

add_executable(test_queues tests/test_queues.cpp)
target_link_libraries(test_queues PRIVATE lfq)

add_executable(bench_queues bench/bench_queues.cpp)
target_link_libraries(bench_queues PRIVATE lfq)

add_executable(telemetry_pipeline src/telemetry_pipeline.cpp)
target_link_libraries(telemetry_pipeline PRIVATE lfq)

add_executable(shm_pipeline src/shm_pipeline.cpp)
target_link_libraries(shm_pipeline PRIVATE lfq)

enable_testing()
add_test(NAME queue_tests COMMAND test_queues)
