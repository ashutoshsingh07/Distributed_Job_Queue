cmake_minimum_required(VERSION 3.20)
project(job_queue_worker CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Enable all warnings — good practice for interviews
add_compile_options(-Wall -Wextra -Wpedantic)

# Release build optimisations
set(CMAKE_CXX_FLAGS_RELEASE "-O2 -DNDEBUG")

# Find hiredis (Redis C client)
find_package(PkgConfig REQUIRED)
pkg_check_modules(HIREDIS REQUIRED hiredis)

# nlohmann/json is header-only — just needs to be on the include path
include(FetchContent)
FetchContent_Declare(
    nlohmann_json
    GIT_REPOSITORY https://github.com/nlohmann/json.git
    GIT_TAG v3.11.3
)
FetchContent_MakeAvailable(nlohmann_json)

add_executable(worker src/main.cpp)

target_include_directories(worker PRIVATE
    ${HIREDIS_INCLUDE_DIRS}
    ${nlohmann_json_SOURCE_DIR}/include
)
target_link_libraries(worker PRIVATE ${HIREDIS_LIBRARIES})

# Install target
install(TARGETS worker DESTINATION bin)
