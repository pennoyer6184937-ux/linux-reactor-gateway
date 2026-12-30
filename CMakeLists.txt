cmake_minimum_required(VERSION 3.16)
project(LinuxReactorGateway
        VERSION 1.0.0
        DESCRIPTION "High-Concurrency Multi-Reactor Embedded Device Telemetry Gateway (C++17 / Linux)"
        LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if (CMAKE_SYSTEM_NAME MATCHES "Linux")
    add_compile_definitions(OS_LINUX)
else()
    message(FATAL_ERROR "LinuxReactorGateway requires Linux (epoll/eventfd/timerfd/signalfd).")
endif()

option(ENABLE_LOGGING "Enable async file logging (disable for max benchmark throughput)" OFF)
if (NOT ENABLE_LOGGING)
    add_compile_definitions(NOLOG)
endif()
add_compile_definitions(TIMER_EXPIRATION=0)

find_package(Threads REQUIRED)

set(COMMON_WARN_FLAGS -Wall -Wextra -Werror)

# Core Multi-Reactor Engine (hardened from YukunJ/Turtle)
file(GLOB TURTLE_CORE_SOURCES "src/core/*.cpp")
add_library(turtle_core STATIC ${TURTLE_CORE_SOURCES} src/log/logger.cpp)
target_include_directories(turtle_core PUBLIC ${PROJECT_SOURCE_DIR}/src/include)
target_link_libraries(turtle_core PUBLIC Threads::Threads)
target_compile_options(turtle_core PRIVATE ${COMMON_WARN_FLAGS})

# Binary Telemetry Protocol & Gateway Library
add_library(gateway_lib STATIC
    src/gateway/telemetry_protocol.cpp
    src/gateway/telemetry_gateway.cpp
)
target_include_directories(gateway_lib PUBLIC ${PROJECT_SOURCE_DIR}/src/include)
target_link_libraries(gateway_lib PUBLIC turtle_core)
target_compile_options(gateway_lib PRIVATE ${COMMON_WARN_FLAGS})

# Executables
add_executable(telemetry_gateway src/gateway/gateway_main.cpp)
target_link_libraries(telemetry_gateway PRIVATE gateway_lib)
target_compile_options(telemetry_gateway PRIVATE ${COMMON_WARN_FLAGS})

add_executable(gateway_bench tools/gateway_bench.cpp)
target_link_libraries(gateway_bench PRIVATE gateway_lib)
target_compile_options(gateway_bench PRIVATE ${COMMON_WARN_FLAGS})

# Regression & Protocol Tests
add_executable(core_regression_test test/core_regression_test.cpp)
target_link_libraries(core_regression_test PRIVATE turtle_core)
target_compile_options(core_regression_test PRIVATE ${COMMON_WARN_FLAGS})

add_executable(protocol_test test/protocol_test.cpp)
target_link_libraries(protocol_test PRIVATE gateway_lib)
target_compile_options(protocol_test PRIVATE ${COMMON_WARN_FLAGS})
