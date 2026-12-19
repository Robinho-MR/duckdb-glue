#include "glue_v2.hpp"

namespace glue_v2 {

namespace {

void RegisterOption(Extension &extension, Factory &factory, const std::string &name, const std::string &type,
                    const Value &default_value, const std::string &description) {
	auto option = CustomOption::Create(factory);
	option.SetName(name).SetType(factory.ParseType(type)).SetDefaultValue(default_value).SetDescription(description);
	extension.Register(option);
}

void RegisterOptions(Extension &extension, Factory &factory) {
	RegisterOption(extension, factory, "glue_network_calls_via_duckdb", "BOOLEAN", Value::Create(factory, true),
	               "Send the Glue API calls through DuckDB's HTTP layer "
	               "(httpfs), so they use DuckDB's proxy / "
	               "certificate settings and show up in the HTTP log. Always "
	               "true: this build has no other HTTP "
	               "client.");
	RegisterOption(extension, factory, "glue_get_partitions_segments", "UBIGINT",
	               Value::Create(factory, static_cast<uint64_t>(0)),
	               "How many segments GetPartitions requests split the "
	               "partitions of a table into (Glue's Segment "
	               "API). 0, the default, uses 8 against AWS and 1 against a "
	               "Glue compatible server given with "
	               "ENDPOINT. At most 10.");
	RegisterOption(extension, factory, "hive_partition_listing_threshold", "UBIGINT",
	               Value::Create(factory, static_cast<uint64_t>(10)),
	               "When a scan reads at least this many partitions below the table "
	               "location, the location is listed "
	               "once (recursively) instead of one listing per partition. Default 10.");
}

} // namespace

} // namespace glue_v2

using namespace duckdb::cxx;

DUCKDB_CPP_EXTENSION_ENTRYPOINT(Extension &extension, Context &context) {
	// Hive tables are read with read_parquet, read_csv, read_json and read_avro.
	// Statically linked extensions may load after this one, so ATTACH and
	// hive_scan load them again and fail there; without avro, Avro tables cannot
	// be read
	for (auto name : {"parquet", "json", "avro"}) {
		try {
			context.AutoloadExtension(name);
		} catch (std::exception &) {
		}
	}
	auto &factory = context.GetFactory();
	glue_v2::RegisterOptions(extension, factory);
	glue_v2::RegisterCatalog(extension, factory);
	glue_v2::RegisterFunctions(extension, factory);
	glue_v2::RegisterHiveScan(extension, factory);
	glue_v2::RegisterGrammar(extension, factory);
}
