# This file is included by DuckDB's build system. It specifies which extension to load

# Extension from this repo
duckdb_extension_load(glue
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)

# Hive tables are read with read_parquet / read_csv / read_json, and Avro backed Hive tables (AvroSerDe) with
# read_avro of the avro extension, which the glue extension loads when it reads such a table
duckdb_extension_load(parquet)
duckdb_extension_load(json)
if (NOT EMSCRIPTEN AND NOT MINGW)
    duckdb_extension_load(avro
        GIT_URL https://github.com/duckdb/duckdb-avro
        # the first avro on the V2 C++ API
        GIT_TAG 4d95356ce9433a14165156dbc6f59dcc91bd4889
        SUBMODULES "third_party/avro-c"
        APPLY_PATCHES
    )
endif()

if (NOT EMSCRIPTEN)
    # the S3 secret type and the S3 file system
    include("${EXTENSION_CONFIG_BASE_DIR}/httpfs.cmake")
    # dbgen / dsdgen for the TPC-H and TPC-DS benchmarks under benchmark/tpch and benchmark/tpcds
    duckdb_extension_load(tpch)
    duckdb_extension_load(tpcds)
endif()
