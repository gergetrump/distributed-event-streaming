cmake_minimum_required(VERSION 3.25)
project(distributed_event_streaming LANGUAGES CXX)

add_executable(broker src/main.cpp)
target_compile_features(broker PRIVATE cxx_std_23)
