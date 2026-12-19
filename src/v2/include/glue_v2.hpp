//===----------------------------------------------------------------------===//
//                         DuckDB
//
// glue_v2.hpp
//
// The AWS Glue Data Catalog on DuckDB's stable C++ API
// (tools/cpp/duckdb_cpp.hpp). Glue is reached through its JSON 1.1 protocol,
// signed with SigV4, over the HTTP layer of DuckDB. Hive tables are read in
// reader mode: a table function lists the files of the partitions, with the partition values as column values.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb_cpp_extension.hpp"

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace glue_v2 {

using namespace duckdb::cxx;

constexpr const char *HIVE_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__";

//! A Catalog Error
inline Exception CatalogException(const std::string &message) {
	return Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG, message);
}

//===--------------------------------------------------------------------===//
// Utilities
//===--------------------------------------------------------------------===//
std::string SQLString(const std::string &text);
std::string SQLIdentifier(const std::string &text);
std::string Lower(std::string text);
std::string Upper(std::string text);
bool CIEquals(const std::string &a, const std::string &b);
bool StartsWith(const std::string &text, const std::string &prefix);
bool EndsWith(const std::string &text, const std::string &suffix);
bool Contains(const std::string &text, const std::string &needle);
std::vector<std::string> Split(const std::string &text, char delimiter);
std::string Join(const std::vector<std::string> &parts, const std::string &separator);
//! The text without trailing slashes
std::string RTrimSlash(std::string text);
//! Loads parquet and json, which read the Hive tables
void LoadRequiredExtensions(Context &context);
//! The parts of a qualified name, unquoting quoted parts
std::vector<std::string> ParseQualifiedName(const std::string &name);
//! A Hive partition directory component, `<key>=<value>`, escaped the way Hive escapes it
std::string HivePartitionComponent(const std::string &key, const std::string &value);
//! The `key=value` components of the directories of a path, unescaped
std::map<std::string, std::string> ParseHivePartitions(const std::string &path);
//! The (key, value) pairs of a directory below a table location, e.g.
//! `dt=2016-05-14/country=IN`, decoded; false when a component is not of the
//! form key=value
bool ParseHivePartitionDirectory(const std::string &directory,
                                 std::vector<std::pair<std::string, std::string>> &partition);

std::vector<std::vector<Value>> FetchAll(QueryResult result);
std::vector<std::vector<Value>> QueryInTransaction(Context &context, const std::string &sql);
std::string GetText(const Value &value);
//! The child of a struct value by name (case-insensitive), or nullopt
std::optional<Value> StructGet(const Value &value, const std::string &name);

//===--------------------------------------------------------------------===//
// SigV4
//===--------------------------------------------------------------------===//
struct AwsCredentials {
	std::string key_id;
	std::string secret;
	std::string session_token;
};

std::string Sha256Hex(const std::string &data);
std::string HmacSha256(const std::string &key, const std::string &data);
//! The current time as `YYYYMMDDTHHMMSSZ`
std::string AmzDate();
//! Adds the `Authorization`, `X-Amz-Date` (and `X-Amz-Security-Token`) headers
//! of a SigV4 signature to the request. The `host` and every `x-amz-*` header of the request are signed.
void SignRequest(HttpRequest &request, const AwsCredentials &credentials, const std::string &region,
                 const std::string &service, const std::string &amz_date);

//===--------------------------------------------------------------------===//
// Types
//===--------------------------------------------------------------------===//
//! The DuckDB type (as SQL text) of a Glue (Hive) type, e.g. `array<string>` -> `VARCHAR[]`
std::string GlueTypeToDuckDB(const std::string &glue_type);
//! The Glue type of a DuckDB type
std::string DuckDBTypeToGlue(const LogicalType &type);

//===--------------------------------------------------------------------===//
// The Glue model
//===--------------------------------------------------------------------===//
enum class GlueTableFormat : uint8_t { ICEBERG, DELTA, HUDI, HIVE, UNKNOWN };
std::string GlueTableFormatToString(GlueTableFormat format);

enum class HiveFileFormat : uint8_t { PARQUET, CSV, JSON, AVRO };
std::string HiveFileFormatToString(HiveFileFormat format);
HiveFileFormat HiveFileFormatFromString(const std::string &format);

struct GlueColumn {
	std::string name;
	//! The Glue type, e.g. `int`, `decimal(10,2)`, `array<string>`
	std::string type;
	std::string comment;
};

struct GlueDatabaseInfo {
	std::string name;
	std::string description;
	std::string location_uri;
};

struct GlueTableInfo {
	std::string name;
	std::string database_name;
	std::string glue_table_type;
	std::string location;
	std::string input_format;
	std::string output_format;
	std::string serde_library;
	std::map<std::string, std::string> serde_parameters;
	std::vector<GlueColumn> columns;
	std::vector<GlueColumn> partition_keys;
	std::map<std::string, std::string> parameters;
	//! The Table object of the Glue response, as JSON
	std::string raw_json;

	//! For CreateHiveTable: the file format and csv dialect of the new table
	HiveFileFormat file_format = HiveFileFormat::PARQUET;
	std::string csv_delimiter = ",";
	std::string csv_quote;
	std::string csv_escape;

	GlueTableFormat GetFormat() const;
	std::string GetFormatName() const;
	std::string GetParameter(const std::string &key) const;
	std::string GetSerdeParameter(const std::string &key) const;
	HiveFileFormat GetFileFormat() const;
	std::string GetFieldDelimiter() const;
	bool HasHeader() const;
	std::string GetQuoteCharacter() const;
	std::string GetEscapeCharacter() const;
	std::string QualifiedName() const {
		return database_name + "." + name;
	}
};

struct GluePartitionInfo {
	//! In partition key order, as strings
	std::vector<std::string> values;
	std::string location;
	//! The Partition object of the Glue response, as JSON (for updates)
	std::string raw_json;
};

//===--------------------------------------------------------------------===//
// The Glue client: one per attached catalog
//===--------------------------------------------------------------------===//
struct GlueOptions {
	std::string name;
	std::string path;
	std::string catalog_id;
	std::string region;
	std::string secret_name;
	std::string endpoint;
	std::string default_location;
};

struct GlueError {
	std::string type;
	std::string message;
};

class GlueClient {
public:
	explicit GlueClient(GlueOptions options);

	//! Sends a Glue operation; returns the response body, or nullopt with the error of a failed operation
	std::optional<std::string> TryCall(Context &context, const std::string &operation, const std::string &body,
	                                   GlueError &error);
	//! Sends a Glue operation; a failed operation throws
	std::string Call(Context &context, const std::string &operation, const std::string &body,
	                 const std::string &description = std::string());

	void VerifyConnection(Context &context);
	std::vector<GlueDatabaseInfo> GetDatabases(Context &context);
	std::optional<GlueDatabaseInfo> GetDatabase(Context &context, const std::string &name);
	void CreateDatabase(Context &context, const GlueDatabaseInfo &database);
	void DeleteDatabase(Context &context, const std::string &name);
	std::vector<GlueTableInfo> GetTables(Context &context, const std::string &database);
	std::optional<GlueTableInfo> GetTable(Context &context, const std::string &database, const std::string &table);
	void CreateHiveTable(Context &context, const GlueTableInfo &table);
	void UpdateTableColumns(Context &context, const std::string &database, const std::string &table,
	                        const std::vector<GlueColumn> &columns);
	void SetTableLocation(Context &context, const std::string &database, const std::string &table,
	                      const std::string &location);
	void DeleteTable(Context &context, const std::string &database, const std::string &table);
	std::vector<GluePartitionInfo> GetPartitions(Context &context, const std::string &database,
	                                             const std::string &table);
	std::optional<GluePartitionInfo> GetPartition(Context &context, const std::string &database,
	                                              const std::string &table, const std::vector<std::string> &values);
	//! Returns false when the partition exists and `if_not_exists` is set
	bool CreatePartition(Context &context, const std::string &database, const std::string &table,
	                     const GluePartitionInfo &partition, bool if_not_exists);
	void BatchCreatePartitions(Context &context, const std::string &database, const std::string &table,
	                           const std::vector<GluePartitionInfo> &partitions);
	//! Returns false when the partition does not exist
	bool DeletePartition(Context &context, const std::string &database, const std::string &table,
	                     const std::vector<std::string> &values);
	void RenamePartition(Context &context, const std::string &database, const std::string &table,
	                     const std::vector<std::string> &values, const std::vector<std::string> &new_values);
	void SetPartitionLocation(Context &context, const std::string &database, const std::string &table,
	                          const std::vector<std::string> &values, const std::string &location);

	const GlueOptions &GetOptions() const {
		return options;
	}

private:
	void UpdateTable(Context &context, const std::string &database, const std::string &table,
	                 const std::string &replace_key, const std::string &replace_json);
	std::string Url() const;

	GlueOptions options;
};

//! Credentials and region of the secret a Glue catalog uses
struct GlueSecret {
	std::string name;
	AwsCredentials credentials;
	std::string region;
};
GlueSecret GetGlueSecret(Context &context, const std::string &secret_name);

//===--------------------------------------------------------------------===//
// Hive scans
//===--------------------------------------------------------------------===//
struct HiveScanInfo {
	std::string description;
	std::string root_location;
	HiveFileFormat file_format = HiveFileFormat::PARQUET;
	std::string delimiter = ",";
	std::string quote = "\"";
	std::string escape = "\"";
	bool header = false;
	//! All columns: the data columns, then the partition keys
	std::vector<std::string> names;
	std::vector<std::string> types;
	std::vector<std::string> partition_keys;
	std::vector<GluePartitionInfo> partitions;
};

std::string HiveDefaultPartitionLocation(const std::string &root, const std::vector<std::string> &keys,
                                         const std::vector<std::string> &values);
//! The files matching a glob pattern, through the file system of the context
std::vector<std::string> GlobFiles(Context &context, const std::string &pattern);
//! Whether a file or directory name is one Hive skips (_SUCCESS, .crc, ...)
bool IsHiddenHiveName(const std::string &name);
//! The reader-mode table function reading the files of a Hive table in a format
TableFunction MakeHiveScanFunction(Factory &factory, const std::string &name, HiveFileFormat format);
void BindHiveScan(TableFunction::BindInput &input, const HiveScanInfo &info);
void BindHiveScan(VirtualTableEntry::ScanBindInput &input, const HiveScanInfo &info);
void RegisterHiveScan(Extension &extension, Factory &factory);

//===--------------------------------------------------------------------===//
// Catalog
//===--------------------------------------------------------------------===//
//! The Glue catalog and table a table function argument names
struct GlueTableTarget {
	GlueClient *client = nullptr;
	std::string catalog_name;
	GlueTableInfo table;
};
//! Resolves a (possibly partially qualified) name of a table of an attached Glue catalog
GlueTableTarget ResolveGlueTable(Context &context, const std::string &function_name, const std::string &name);
void RegisterCatalog(Extension &extension, Factory &factory);
void RegisterFunctions(Extension &extension, Factory &factory);
void RegisterGrammar(Extension &extension, Factory &factory);

} // namespace glue_v2
