cmake_minimum_required(VERSION 3.25)
project(distributed_event_streaming LANGUAGES CXX)

include(FetchContent)
FetchContent_Declare(asio
    URL https://codeload.github.com/chriskohlhoff/asio/tar.gz/refs/tags/asio-1-40-0
    URL_HASH SHA256=804a4650416f63be74d429ce1ce72d39df9409ed8af4ab23346193561ff5bb97
)
FetchContent_MakeAvailable(asio)
find_package(Threads REQUIRED)

add_executable(broker
    src/main.cpp
    src/network/tcp_server.cpp
)
target_include_directories(broker SYSTEM PRIVATE ${asio_SOURCE_DIR}/include)
target_compile_definitions(broker PRIVATE ASIO_STANDALONE)
target_link_libraries(broker PRIVATE Threads::Threads)
target_compile_features(broker PRIVATE cxx_std_23)
target_compile_options(broker PRIVATE
    -Wall
    -Wextra
    -Wpedantic
)

include(CTest)
if(BUILD_TESTING)
    add_test(NAME broker_smoke COMMAND broker --port 0 --smoke-test)
    set_tests_properties(broker_smoke PROPERTIES TIMEOUT 5)

    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_test(NAME broker_network
        COMMAND Python3::Interpreter ${CMAKE_CURRENT_SOURCE_DIR}/tests/network.py $<TARGET_FILE:broker>
    )
    set_tests_properties(broker_network PROPERTIES TIMEOUT 20)
endif()
