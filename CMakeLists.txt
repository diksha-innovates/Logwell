cmake_minimum_required(VERSION 3.10)
project(Logwell CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_FLAGS_RELEASE "-O2")

include_directories(${CMAKE_SOURCE_DIR}/include)

find_package(Threads REQUIRED)

add_executable(broker src/broker.cpp)
target_link_libraries(broker PRIVATE Threads::Threads)

add_executable(producer src/producer.cpp)
target_link_libraries(producer PRIVATE Threads::Threads)

add_executable(consumer src/consumer.cpp)
target_link_libraries(consumer PRIVATE Threads::Threads)
