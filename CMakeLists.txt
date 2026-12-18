cmake_minimum_required(VERSION 3.5...3.29)

project(glue)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# The extension is built on DuckDB's stable C++ API (tools/cpp): Glue is reached through its JSON protocol over
# DuckDB's HTTP layer, so it needs no AWS SDK
set(GLUE_INCLUDE_DIRS
    ${CMAKE_CURRENT_LIST_DIR}/src/v2/include ${DUCKDB_MODULE_BASE_DIR}/tools/cpp
    ${DUCKDB_MODULE_BASE_DIR}/third_party/yyjson/include)

set(GLUE_EXTENSION_FILES
    src/v2/glue_v2_catalog.cpp src/v2/glue_v2_client.cpp src/v2/glue_v2_extension.cpp
    src/v2/glue_v2_functions.cpp src/v2/glue_v2_scan.cpp src/v2/glue_v2_util.cpp)

build_static_extension_capi_unstable(glue "" ${GLUE_EXTENSION_FILES})
target_include_directories(glue_extension PRIVATE ${GLUE_INCLUDE_DIRS})
target_link_libraries(glue_extension duckdb_cpp_api duckdb_yyjson)

set(GLUE_LOADABLE_FILES ${GLUE_EXTENSION_FILES}
                        ${DUCKDB_MODULE_BASE_DIR}/third_party/yyjson/yyjson.cpp)
if(EMSCRIPTEN OR WASM_LOADABLE_EXTENSIONS)
  build_loadable_extension_capi_unstable(
    glue "" ${GLUE_LOADABLE_FILES} ${DUCKDB_MODULE_BASE_DIR}/tools/cpp/duckdb_cpp.cpp)
else()
  build_loadable_extension_capi_unstable(glue "" ${GLUE_LOADABLE_FILES})
  target_link_libraries(glue_loadable_extension duckdb_cpp_api_loadable)
endif()
target_compile_definitions(glue_loadable_extension PRIVATE DUCKDB_CPP_API_LOADABLE)
target_include_directories(glue_loadable_extension PRIVATE ${GLUE_INCLUDE_DIRS})

install(
  TARGETS glue_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
