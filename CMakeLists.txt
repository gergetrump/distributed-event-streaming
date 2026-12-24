cmake_minimum_required(VERSION 3.25)
project(distributed_event_streaming LANGUAGES CXX)

add_executable(broker src/main.cpp)
target_compile_features(broker PRIVATE cxx_std_23)
target_compile_options(broker PRIVATE
    -Wall
    -Wextra
    -Wpedantic
)

include(CTest)
if(BUILD_TESTING)
    add_test(NAME broker_smoke COMMAND broker)
    set_tests_properties(broker_smoke PROPERTIES TIMEOUT 5)
endif()
