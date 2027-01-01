cmake_minimum_required(VERSION 3.25)
project(distributed_event_streaming LANGUAGES CXX)

include(FetchContent)
FetchContent_Declare(asio
    URL https://codeload.github.com/chriskohlhoff/asio/tar.gz/refs/tags/asio-1-40-0
    URL_HASH SHA256=804a4650416f63be74d429ce1ce72d39df9409ed8af4ab23346193561ff5bb97
)
FetchContent_MakeAvailable(asio)
find_package(Threads REQUIRED)

FetchContent_Declare(crc32c
    URL https://codeload.github.com/google/crc32c/tar.gz/2bbb3be42e20a0e6c0f7b39dc07dc863d9ffbc07
    URL_HASH SHA256=56be8308f23626f82075a035daabd473c8e2b86344768c46182afe86edebf49d
)
block()
    set(CRC32C_BUILD_TESTS OFF)
    set(CRC32C_BUILD_BENCHMARKS OFF)
    set(CRC32C_USE_GLOG OFF)
    set(CRC32C_INSTALL OFF)
    FetchContent_MakeAvailable(crc32c)
endblock()

add_library(codec STATIC
    src/protocol/binary_reader.cpp
    src/protocol/binary_writer.cpp
    src/protocol/record_batch.cpp
)
target_link_libraries(codec PRIVATE crc32c)
target_compile_features(codec PUBLIC cxx_std_23)
target_compile_options(codec PRIVATE -Wall -Wextra -Wpedantic)

add_library(storage STATIC
    src/storage/log_segment.cpp
    src/storage/offset_store.cpp
    src/storage/partition_log.cpp
    src/storage/producer_id_allocator.cpp
    src/storage/producer_state.cpp
)
target_include_directories(storage PUBLIC src)
target_link_libraries(storage PRIVATE codec)
target_compile_features(storage PUBLIC cxx_std_23)
target_compile_options(storage PRIVATE -Wall -Wextra -Wpedantic)

add_library(protocol STATIC
    src/coordinator/consumer_group.cpp
    src/protocol/join_group.cpp
    src/protocol/create_topics.cpp
    src/protocol/fetch.cpp
    src/protocol/find_coordinator.cpp
    src/protocol/heartbeat.cpp
    src/protocol/init_producer_id.cpp
    src/protocol/leave_group.cpp
    src/protocol/list_offsets.cpp
    src/protocol/metadata.cpp
    src/protocol/offset_commit.cpp
    src/protocol/offset_fetch.cpp
    src/protocol/produce.cpp
    src/protocol/request_header.cpp
    src/protocol/request_handler.cpp
    src/protocol/sync_group.cpp
)
target_link_libraries(protocol PUBLIC storage codec)
target_compile_features(protocol PUBLIC cxx_std_23)
target_compile_options(protocol PRIVATE -Wall -Wextra -Wpedantic)

add_executable(broker
    src/main.cpp
    src/network/tcp_server.cpp
)
target_include_directories(broker SYSTEM PRIVATE ${asio_SOURCE_DIR}/include)
target_compile_definitions(broker PRIVATE ASIO_STANDALONE)
target_link_libraries(broker PRIVATE protocol Threads::Threads)
target_compile_options(broker PRIVATE -Wall -Wextra -Wpedantic)

include(CTest)
if(BUILD_TESTING)
    set(BUILD_GMOCK OFF)
    set(INSTALL_GTEST OFF)
    FetchContent_Declare(googletest
        URL https://codeload.github.com/google/googletest/tar.gz/refs/tags/v1.17.0
        URL_HASH SHA256=65fab701d9829d38cb77c14acdc431d2108bfdbf8979e40eb8ae567edf10b27c
    )
    FetchContent_MakeAvailable(googletest)

    add_executable(broker_tests
        tests/unit/coordinator/group_state_machine_test.cpp
        tests/unit/network/frame_test.cpp
        tests/unit/protocol/binary_reader_test.cpp
        tests/unit/protocol/binary_writer_test.cpp
        tests/unit/protocol/record_batch_test.cpp
        tests/unit/protocol/request_header_test.cpp
        tests/unit/protocol/request_handler_test.cpp
        tests/unit/storage/offset_index_test.cpp
        tests/unit/storage/offset_store_test.cpp
        tests/unit/storage/partition_log_test.cpp
        tests/unit/storage/producer_id_allocator_test.cpp
    )
    target_link_libraries(broker_tests PRIVATE protocol crc32c GTest::gtest_main)

    include(GoogleTest)
    gtest_discover_tests(broker_tests PROPERTIES LABELS unit)

    add_test(NAME broker_smoke COMMAND broker --port 0 --smoke-test)
    set_tests_properties(broker_smoke PROPERTIES LABELS integration TIMEOUT 5)

    find_package(Python3 3.10 REQUIRED COMPONENTS Interpreter)
    add_test(NAME broker_integration
        COMMAND Python3::Interpreter -m pytest -q ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration
    )
    set_tests_properties(broker_integration PROPERTIES
        LABELS integration
        ENVIRONMENT "BROKER_EXECUTABLE=$<TARGET_FILE:broker>"
        TIMEOUT 75
    )
endif()
