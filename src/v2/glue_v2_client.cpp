//===----------------------------------------------------------------------===//
// The Glue client: the JSON 1.1 protocol of the Glue API (POST / with
// `X-Amz-Target: AWSGlue.<Operation>`), signed with SigV4, sent through DuckDB's HTTP layer.
//===----------------------------------------------------------------------===//
#include "glue_v2.hpp"

#include "yyjson.hpp"

#include <set>

namespace glue_v2 {

using namespace duckdb_yyjson; // NOLINT

namespace {

constexpr idx_t PARTITIONS_PAGE_SIZE = 1000;
constexpr idx_t BATCH_CREATE_PARTITION_SIZE = 100;
constexpr idx_t MAX_PARTITION_SEGMENTS = 10;

struct JsonDocument {
	JsonDocument(const std::string &text, const std::string &what) {
		yyjson_read_err error;
		doc = yyjson_read_opts(const_cast<char *>(text.data()), text.size(), YYJSON_READ_NOFLAG, nullptr, &error);
		if (!doc) {
			throw IOException("Could not parse the " + what + " as JSON: " + error.msg);
		}
	}
	~JsonDocument() {
		yyjson_doc_free(doc);
	}
	JsonDocument(const JsonDocument &) = delete;
	JsonDocument &operator=(const JsonDocument &) = delete;

	yyjson_val *Root() const {
		return yyjson_doc_get_root(doc);
	}

	yyjson_doc *doc;
};

std::string JsonString(yyjson_val *object, const char *key) {
	auto value = yyjson_obj_get(object, key);
	return yyjson_is_str(value) ? std::string(yyjson_get_str(value), yyjson_get_len(value)) : std::string();
}

std::string JsonWrite(yyjson_val *value) {
	size_t length = 0;
	auto text = yyjson_val_write(value, YYJSON_WRITE_NOFLAG, &length);
	if (!text) {
		throw IOException("Could not write JSON");
	}
	std::string result(text, length);
	free(text);
	return result;
}

std::string MutWrite(yyjson_mut_val *value) {
	size_t length = 0;
	auto text = yyjson_mut_val_write(value, YYJSON_WRITE_NOFLAG, &length);
	if (!text) {
		throw IOException("Could not write JSON");
	}
	std::string result(text, length);
	free(text);
	return result;
}

std::string Quote(const std::string &text) {
	static constexpr const char *HEX = "0123456789abcdef";
	std::string result = "\"";
	for (auto c : text) {
		auto byte = static_cast<unsigned char>(c);
		if (c == '"' || c == '\\') {
			result += '\\';
			result += c;
		} else if (byte < 0x20) {
			result += "\\u00";
			result += HEX[byte >> 4];
			result += HEX[byte & 15];
		} else {
			result += c;
		}
	}
	return result + "\"";
}

std::string QuoteList(const std::vector<std::string> &values) {
	std::string result;
	for (auto &value : values) {
		result += (result.empty() ? "" : ",") + Quote(value);
	}
	return "[" + result + "]";
}

std::string QuoteMap(const std::map<std::string, std::string> &values) {
	std::string result;
	for (auto &value : values) {
		result += (result.empty() ? "" : ",") + Quote(value.first) + ":" + Quote(value.second);
	}
	return "{" + result + "}";
}

std::map<std::string, std::string> JsonMap(yyjson_val *object) {
	std::map<std::string, std::string> result;
	size_t index, max;
	yyjson_val *key, *value;
	yyjson_obj_foreach(object, index, max, key, value) {
		if (yyjson_is_str(value)) {
			result[std::string(yyjson_get_str(key), yyjson_get_len(key))] =
			    std::string(yyjson_get_str(value), yyjson_get_len(value));
		}
	}
	return result;
}

std::vector<GlueColumn> JsonColumns(yyjson_val *array) {
	std::vector<GlueColumn> result;
	size_t index, max;
	yyjson_val *entry;
	yyjson_arr_foreach(array, index, max, entry) {
		GlueColumn column;
		column.name = JsonString(entry, "Name");
		column.type = JsonString(entry, "Type");
		column.comment = JsonString(entry, "Comment");
		result.push_back(std::move(column));
	}
	return result;
}

std::string ColumnsJson(const std::vector<GlueColumn> &columns) {
	std::string result;
	for (auto &column : columns) {
		result += std::string(result.empty() ? "" : ",") + "{\"Name\":" + Quote(column.name) +
		          ",\"Type\":" + Quote(column.type) +
		          (column.comment.empty() ? "" : ",\"Comment\":" + Quote(column.comment)) + "}";
	}
	return "[" + result + "]";
}

GlueDatabaseInfo ParseDatabase(yyjson_val *object) {
	GlueDatabaseInfo result;
	result.name = JsonString(object, "Name");
	result.description = JsonString(object, "Description");
	result.location_uri = JsonString(object, "LocationUri");
	return result;
}

GlueTableInfo ParseTable(yyjson_val *object, const std::string &database) {
	GlueTableInfo result;
	result.name = JsonString(object, "Name");
	result.database_name = JsonString(object, "DatabaseName");
	if (result.database_name.empty()) {
		result.database_name = database;
	}
	result.glue_table_type = JsonString(object, "TableType");
	auto descriptor = yyjson_obj_get(object, "StorageDescriptor");
	result.location = JsonString(descriptor, "Location");
	result.input_format = JsonString(descriptor, "InputFormat");
	result.output_format = JsonString(descriptor, "OutputFormat");
	auto serde = yyjson_obj_get(descriptor, "SerdeInfo");
	result.serde_library = JsonString(serde, "SerializationLibrary");
	result.serde_parameters = JsonMap(yyjson_obj_get(serde, "Parameters"));
	result.columns = JsonColumns(yyjson_obj_get(descriptor, "Columns"));
	result.partition_keys = JsonColumns(yyjson_obj_get(object, "PartitionKeys"));
	result.parameters = JsonMap(yyjson_obj_get(object, "Parameters"));
	result.raw_json = JsonWrite(object);
	return result;
}

GluePartitionInfo ParsePartition(yyjson_val *object) {
	GluePartitionInfo result;
	size_t index, max;
	yyjson_val *value;
	yyjson_arr_foreach(yyjson_obj_get(object, "Values"), index, max, value) {
		result.values.emplace_back(yyjson_is_str(value) ? std::string(yyjson_get_str(value), yyjson_get_len(value))
		                                                : std::string());
	}
	result.location = RTrimSlash(JsonString(yyjson_obj_get(object, "StorageDescriptor"), "Location"));
	result.raw_json = JsonWrite(object);
	return result;
}

std::string DescribeValues(const std::vector<std::string> &values) {
	return Join(values, ", ");
}

} // namespace

//===--------------------------------------------------------------------===//
// Secrets
//===--------------------------------------------------------------------===//
namespace {

std::optional<std::string> SecretText(const Secret &secret, const char *key) {
	auto value = secret.GetValue(key);
	if (!value || value->IsNull()) {
		return std::nullopt;
	}
	auto text = value->ToText();
	if (text.empty()) {
		return std::nullopt;
	}
	return text;
}

} // namespace

GlueSecret GetGlueSecret(Context &context, const std::string &secret_name) {
	std::optional<Secret> secret;
	if (!secret_name.empty()) {
		secret = context.GetSecretByName(secret_name);
		if (!secret) {
			throw InvalidConfigurationException("No secret by the name of '" + secret_name +
			                                    "' could be found, consider changing the 'secret'");
		}
		auto type = Lower(secret->GetType());
		if (type != "s3" && type != "aws") {
			throw InvalidConfigurationException("Found a secret by the name of '" + secret_name +
			                                    "', but it is not of an accepted type for a 'secret', accepted types "
			                                    "are: 's3' or 'aws', found '" +
			                                    secret->GetType() + "'");
		}
	} else {
		secret = context.GetSecretByName("__default_s3");
		if (!secret) {
			secret = context.GetSecretByName("__default_aws");
		}
		if (!secret) {
			secret = context.LookupSecret("s3://", "s3");
		}
		if (!secret) {
			secret = context.LookupSecret("s3://", "aws");
		}
		if (!secret) {
			throw InvalidConfigurationException("Could not find a valid storage secret (s3 or aws) to connect to "
			                                    "Glue with");
		}
	}
	GlueSecret result;
	result.name = secret->GetName();
	result.credentials.key_id = SecretText(*secret, "key_id").value_or("");
	result.credentials.secret = SecretText(*secret, "secret").value_or("");
	result.credentials.session_token = SecretText(*secret, "session_token").value_or("");
	result.region = SecretText(*secret, "region").value_or("");
	return result;
}

//===--------------------------------------------------------------------===//
// Requests
//===--------------------------------------------------------------------===//
GlueClient::GlueClient(GlueOptions options_p) : options(std::move(options_p)) {
}

std::string GlueClient::Url() const {
	if (!options.endpoint.empty()) {
		auto endpoint = options.endpoint;
		if (!Contains(endpoint, "://")) {
			endpoint = "https://" + endpoint;
		}
		return RTrimSlash(endpoint) + "/";
	}
	return "https://glue." + options.region + ".amazonaws.com/";
}

std::optional<std::string> GlueClient::TryCall(Context &context, const std::string &operation,
                                               const std::string &body_p, GlueError &error) {
	auto setting = context.GetConfig().TryGetOption("glue_network_calls_via_duckdb");
	if (setting && !setting->value.IsNull() && !setting->value.Get<bool>()) {
		throw NotImplementedException("glue_network_calls_via_duckdb = false is "
		                              "not supported: this build of the "
		                              "glue extension sends its Glue requests "
		                              "through DuckDB's HTTP layer only");
	}
	auto secret = GetGlueSecret(context, options.secret_name);
	if (secret.credentials.key_id.empty() || secret.credentials.secret.empty()) {
		throw InvalidConfigurationException("Secret '" + secret.name +
		                                    "' does not contain AWS credentials "
		                                    "(key_id / secret), can not connect to "
		                                    "Glue catalog '" +
		                                    options.name + "'");
	}
	// CatalogId goes with every request that is not about a specific catalog
	auto body = body_p;
	if (!options.catalog_id.empty()) {
		body = body.size() > 2 ? "{\"CatalogId\":" + Quote(options.catalog_id) + "," + body.substr(1)
		                       : "{\"CatalogId\":" + Quote(options.catalog_id) + "}";
	}
	HttpRequest request;
	request.method = HttpMethod::HTTP_POST;
	request.url = Url();
	request.body = body;
	request.content_type = "application/x-amz-json-1.1";
	request.headers.emplace_back("X-Amz-Target", "AWSGlue." + operation);
	SignRequest(request, secret.credentials, options.region, "glue", AmzDate());
	auto response = context.SendHttpRequest(request);
	if (response.status == 0) {
		throw HTTPException("Glue " + operation + " request to '" + request.url + "' failed: " + response.error);
	}
	if (response.status >= 200 && response.status < 300) {
		return std::move(response.body);
	}
	error.type.clear();
	error.message = response.body;
	try {
		JsonDocument doc(response.body, "Glue error response");
		error.type = JsonString(doc.Root(), "__type");
		auto message = JsonString(doc.Root(), "message");
		if (message.empty()) {
			message = JsonString(doc.Root(), "Message");
		}
		error.message = message;
	} catch (std::exception &) {
	}
	for (auto &header : response.headers) {
		if (error.type.empty() && CIEquals(header.first, "x-amzn-ErrorType")) {
			error.type = header.second;
		}
	}
	// `com.amazonaws.glue#EntityNotFoundException` or
	// `EntityNotFoundException:...`
	auto hash = error.type.find('#');
	if (hash != std::string::npos) {
		error.type = error.type.substr(hash + 1);
	}
	auto colon = error.type.find(':');
	if (colon != std::string::npos) {
		error.type = error.type.substr(0, colon);
	}
	if (error.type.empty()) {
		throw HTTPException::FromResponse("Glue " + operation + " failed with HTTP status " +
		                                      std::to_string(response.status) + ": " + response.body,
		                                  response.status, std::string(), response.body, response.headers);
	}
	return std::nullopt;
}

std::string GlueClient::Call(Context &context, const std::string &operation, const std::string &body,
                             const std::string &description) {
	GlueError error;
	auto result = TryCall(context, operation, body, error);
	if (!result) {
		throw IOException("Glue " + (description.empty() ? operation : description) + " failed: " + error.message +
		                  " (" + error.type + ")");
	}
	return *result;
}

void GlueClient::VerifyConnection(Context &context) {
	Call(context, "GetDatabases", "{\"MaxResults\":1}", "GetDatabases");
}

std::vector<GlueDatabaseInfo> GlueClient::GetDatabases(Context &context) {
	std::vector<GlueDatabaseInfo> result;
	std::string next_token;
	do {
		auto body = next_token.empty() ? std::string("{}") : "{\"NextToken\":" + Quote(next_token) + "}";
		JsonDocument doc(Call(context, "GetDatabases", body), "GetDatabases response");
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "DatabaseList"), index, max, entry) {
			result.push_back(ParseDatabase(entry));
		}
		next_token = JsonString(doc.Root(), "NextToken");
	} while (!next_token.empty());
	return result;
}

std::optional<GlueDatabaseInfo> GlueClient::GetDatabase(Context &context, const std::string &name) {
	GlueError error;
	auto response = TryCall(context, "GetDatabase", "{\"Name\":" + Quote(name) + "}", error);
	if (!response) {
		if (error.type == "EntityNotFoundException") {
			return std::nullopt;
		}
		throw IOException("Glue GetDatabase '" + name + "' failed: " + error.message + " (" + error.type + ")");
	}
	JsonDocument doc(*response, "GetDatabase response");
	return ParseDatabase(yyjson_obj_get(doc.Root(), "Database"));
}

void GlueClient::CreateDatabase(Context &context, const GlueDatabaseInfo &database) {
	std::string input = "{\"Name\":" + Quote(database.name);
	if (!database.description.empty()) {
		input += ",\"Description\":" + Quote(database.description);
	}
	if (!database.location_uri.empty()) {
		input += ",\"LocationUri\":" + Quote(database.location_uri);
	}
	input += "}";
	GlueError error;
	if (!TryCall(context, "CreateDatabase", "{\"DatabaseInput\":" + input + "}", error)) {
		if (error.type == "AlreadyExistsException") {
			throw CatalogException("Glue database with name \"" + database.name + "\" already exists");
		}
		throw IOException("Glue CreateDatabase '" + database.name + "' failed: " + error.message + " (" + error.type +
		                  ")");
	}
}

void GlueClient::DeleteDatabase(Context &context, const std::string &name) {
	GlueError error;
	if (!TryCall(context, "DeleteDatabase", "{\"Name\":" + Quote(name) + "}", error)) {
		if (error.type == "EntityNotFoundException") {
			throw CatalogException("Glue database with name \"" + name + "\" does not exist");
		}
		throw IOException("Glue DeleteDatabase '" + name + "' failed: " + error.message + " (" + error.type + ")");
	}
}

std::vector<GlueTableInfo> GlueClient::GetTables(Context &context, const std::string &database) {
	std::vector<GlueTableInfo> result;
	std::string next_token;
	do {
		auto body = "{\"DatabaseName\":" + Quote(database) +
		            (next_token.empty() ? std::string() : ",\"NextToken\":" + Quote(next_token)) + "}";
		JsonDocument doc(Call(context, "GetTables", body, "GetTables '" + database + "'"), "GetTables response");
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "TableList"), index, max, entry) {
			result.push_back(ParseTable(entry, database));
		}
		next_token = JsonString(doc.Root(), "NextToken");
	} while (!next_token.empty());
	return result;
}

std::optional<GlueTableInfo> GlueClient::GetTable(Context &context, const std::string &database,
                                                  const std::string &table) {
	GlueError error;
	auto response =
	    TryCall(context, "GetTable", "{\"DatabaseName\":" + Quote(database) + ",\"Name\":" + Quote(table) + "}", error);
	if (!response) {
		if (error.type == "EntityNotFoundException") {
			return std::nullopt;
		}
		throw IOException("Glue GetTable '" + database + "." + table + "' failed: " + error.message + " (" +
		                  error.type + ")");
	}
	JsonDocument doc(*response, "GetTable response");
	return ParseTable(yyjson_obj_get(doc.Root(), "Table"), database);
}

void GlueClient::CreateHiveTable(Context &context, const GlueTableInfo &table) {
	if (table.location.empty()) {
		throw InvalidInputException("Can not create Hive table '" + table.QualifiedName() + "' without a location");
	}
	std::map<std::string, std::string> serde_parameters;
	std::map<std::string, std::string> parameters = table.parameters;
	std::string serde_library, input_format, output_format;
	switch (table.file_format) {
	case HiveFileFormat::PARQUET:
		serde_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe";
		serde_parameters["serialization.format"] = "1";
		input_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat";
		output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat";
		parameters.emplace("classification", "parquet");
		break;
	case HiveFileFormat::CSV:
		if (table.csv_quote.empty() && table.csv_escape.empty()) {
			serde_library = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe";
			serde_parameters["field.delim"] = table.csv_delimiter;
			serde_parameters["serialization.format"] = table.csv_delimiter;
		} else {
			auto quote = table.csv_quote.empty() ? std::string("\"") : table.csv_quote;
			auto escape = table.csv_escape.empty() ? quote : table.csv_escape;
			serde_library = "org.apache.hadoop.hive.serde2.OpenCSVSerde";
			serde_parameters["separatorChar"] = table.csv_delimiter;
			serde_parameters["quoteChar"] = quote;
			serde_parameters["escapeChar"] = escape;
		}
		input_format = "org.apache.hadoop.mapred.TextInputFormat";
		output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat";
		parameters.emplace("classification", "csv");
		parameters.emplace("delimiter", table.csv_delimiter);
		break;
	case HiveFileFormat::JSON:
		serde_library = "org.apache.hive.hcatalog.data.JsonSerDe";
		input_format = "org.apache.hadoop.mapred.TextInputFormat";
		output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat";
		parameters.emplace("classification", "json");
		break;
	case HiveFileFormat::AVRO:
		serde_library = "org.apache.hadoop.hive.serde2.avro.AvroSerDe";
		input_format = "org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat";
		output_format = "org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat";
		parameters.emplace("classification", "avro");
		break;
	}
	parameters.emplace("EXTERNAL", "TRUE");
	auto descriptor = "{\"Location\":" + Quote(table.location) + ",\"Columns\":" + ColumnsJson(table.columns) +
	                  ",\"InputFormat\":" + Quote(input_format) + ",\"OutputFormat\":" + Quote(output_format) +
	                  ",\"SerdeInfo\":{\"SerializationLibrary\":" + Quote(serde_library) +
	                  ",\"Parameters\":" + QuoteMap(serde_parameters) +
	                  "},\"Compressed\":false,\"NumberOfBuckets\":-1}";
	auto input = "{\"Name\":" + Quote(table.name) +
	             ",\"TableType\":\"EXTERNAL_TABLE\",\"StorageDescriptor\":" + descriptor +
	             (table.partition_keys.empty() ? "" : ",\"PartitionKeys\":" + ColumnsJson(table.partition_keys)) +
	             ",\"Parameters\":" + QuoteMap(parameters) + "}";
	GlueError error;
	if (!TryCall(context, "CreateTable",
	             "{\"DatabaseName\":" + Quote(table.database_name) + ",\"TableInput\":" + input + "}", error)) {
		if (error.type == "AlreadyExistsException") {
			throw CatalogException("Table with name \"" + table.name + "\" already exists in Glue database \"" +
			                       table.database_name + "\"");
		}
		throw IOException("Glue CreateTable '" + table.QualifiedName() + "' (location '" + table.location +
		                  "') failed: " + error.message + " (" + error.type + ")");
	}
}

void GlueClient::UpdateTable(Context &context, const std::string &database, const std::string &table,
                             const std::string &replace_key, const std::string &replace_json) {
	auto current = GetTable(context, database, table);
	if (!current) {
		throw CatalogException("Table with name \"" + table + "\" does not exist in Glue database \"" + database +
		                       "\"");
	}
	// a TableInput holds the fields of the Table that can be written back
	JsonDocument source(current->raw_json, "Glue table");
	std::unique_ptr<yyjson_mut_doc, void (*)(yyjson_mut_doc *)> holder(yyjson_mut_doc_new(nullptr),
	                                                                   yyjson_mut_doc_free);
	auto doc = holder.get();
	auto input = yyjson_mut_obj(doc);
	for (auto key :
	     {"Name", "Description", "Owner", "LastAccessTime", "LastAnalyzedTime", "Retention", "StorageDescriptor",
	      "PartitionKeys", "ViewOriginalText", "ViewExpandedText", "TableType", "Parameters", "TargetTable"}) {
		auto value = yyjson_obj_get(source.Root(), key);
		if (value) {
			yyjson_mut_obj_add_val(doc, input, key, yyjson_val_mut_copy(doc, value));
		}
	}
	auto descriptor = yyjson_mut_obj_get(input, "StorageDescriptor");
	if (!descriptor) {
		descriptor = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_val(doc, input, "StorageDescriptor", descriptor);
	}
	JsonDocument replacement(replace_json, "Glue table update");
	yyjson_mut_obj_put(descriptor, yyjson_mut_strcpy(doc, replace_key.c_str()),
	                   yyjson_val_mut_copy(doc, replacement.Root()));
	auto body = "{\"DatabaseName\":" + Quote(database) + ",\"TableInput\":" + MutWrite(input) + "}";
	Call(context, "UpdateTable", body, "UpdateTable '" + database + "." + table + "'");
}

void GlueClient::UpdateTableColumns(Context &context, const std::string &database, const std::string &table,
                                    const std::vector<GlueColumn> &columns) {
	UpdateTable(context, database, table, "Columns", ColumnsJson(columns));
}

void GlueClient::SetTableLocation(Context &context, const std::string &database, const std::string &table,
                                  const std::string &location) {
	UpdateTable(context, database, table, "Location", Quote(location));
}

void GlueClient::DeleteTable(Context &context, const std::string &database, const std::string &table) {
	GlueError error;
	if (!TryCall(context, "DeleteTable", "{\"DatabaseName\":" + Quote(database) + ",\"Name\":" + Quote(table) + "}",
	             error)) {
		if (error.type == "EntityNotFoundException") {
			throw CatalogException("Table with name \"" + table + "\" does not exist in Glue database \"" + database +
			                       "\"");
		}
		throw IOException("Glue DeleteTable '" + database + "." + table + "' failed: " + error.message + " (" +
		                  error.type + ")");
	}
}

std::vector<GluePartitionInfo> GlueClient::GetPartitions(Context &context, const std::string &database,
                                                         const std::string &table) {
	// Glue splits the partitions over non-overlapping segments; they are listed one after the other
	idx_t segments = 0;
	auto setting = context.GetConfig().TryGetOption("glue_get_partitions_segments");
	if (setting && !setting->value.IsNull()) {
		segments = setting->value.Get<uint64_t>();
	}
	if (segments == 0) {
		segments = options.endpoint.empty() ? 8 : 1;
	}
	segments = std::min<idx_t>(segments, MAX_PARTITION_SEGMENTS);
	std::vector<GluePartitionInfo> result;
	std::set<std::vector<std::string>> seen;
	for (idx_t segment = 0; segment < segments; segment++) {
		std::string next_token;
		do {
			auto body = "{\"DatabaseName\":" + Quote(database) + ",\"TableName\":" + Quote(table) +
			            ",\"ExcludeColumnSchema\":true,\"MaxResults\":" + std::to_string(PARTITIONS_PAGE_SIZE);
			if (segments > 1) {
				body += ",\"Segment\":{\"SegmentNumber\":" + std::to_string(segment) +
				        ",\"TotalSegments\":" + std::to_string(segments) + "}";
			}
			if (!next_token.empty()) {
				body += ",\"NextToken\":" + Quote(next_token);
			}
			body += "}";
			JsonDocument doc(Call(context, "GetPartitions", body, "GetPartitions '" + database + "." + table + "'"),
			                 "GetPartitions response");
			size_t index, max;
			yyjson_val *entry;
			yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "Partitions"), index, max, entry) {
				auto partition = ParsePartition(entry);
				if (seen.insert(partition.values).second) {
					result.push_back(std::move(partition));
				}
			}
			next_token = JsonString(doc.Root(), "NextToken");
		} while (!next_token.empty());
	}
	return result;
}

std::optional<GluePartitionInfo> GlueClient::GetPartition(Context &context, const std::string &database,
                                                          const std::string &table,
                                                          const std::vector<std::string> &values) {
	GlueError error;
	auto response = TryCall(context, "GetPartition",
	                        "{\"DatabaseName\":" + Quote(database) + ",\"TableName\":" + Quote(table) +
	                            ",\"PartitionValues\":" + QuoteList(values) + "}",
	                        error);
	if (!response) {
		if (error.type == "EntityNotFoundException") {
			return std::nullopt;
		}
		throw IOException("Glue GetPartition [" + DescribeValues(values) + "] of '" + database + "." + table +
		                  "' failed: " + error.message + " (" + error.type + ")");
	}
	JsonDocument doc(*response, "GetPartition response");
	return ParsePartition(yyjson_obj_get(doc.Root(), "Partition"));
}

namespace {

//! A PartitionInput with the storage descriptor of the table, pointed at the partition's location
std::string PartitionInput(const GlueTableInfo &table, const GluePartitionInfo &partition) {
	JsonDocument source(table.raw_json, "Glue table");
	std::unique_ptr<yyjson_mut_doc, void (*)(yyjson_mut_doc *)> holder(yyjson_mut_doc_new(nullptr),
	                                                                   yyjson_mut_doc_free);
	auto doc = holder.get();
	auto input = yyjson_mut_obj(doc);
	auto values = yyjson_mut_arr(doc);
	for (auto &value : partition.values) {
		yyjson_mut_arr_add_strcpy(doc, values, value.c_str());
	}
	yyjson_mut_obj_add_val(doc, input, "Values", values);
	auto table_descriptor = yyjson_obj_get(source.Root(), "StorageDescriptor");
	auto descriptor = table_descriptor ? yyjson_val_mut_copy(doc, table_descriptor) : yyjson_mut_obj(doc);
	yyjson_mut_obj_remove_key(descriptor, "Columns");
	yyjson_mut_obj_put(descriptor, yyjson_mut_strcpy(doc, "Location"),
	                   yyjson_mut_strcpy(doc, partition.location.c_str()));
	yyjson_mut_obj_add_val(doc, input, "StorageDescriptor", descriptor);
	return MutWrite(input);
}

} // namespace

bool GlueClient::CreatePartition(Context &context, const std::string &database, const std::string &table,
                                 const GluePartitionInfo &partition, bool if_not_exists) {
	auto table_info = GetTable(context, database, table);
	if (!table_info) {
		throw CatalogException("Table with name \"" + table + "\" does not exist in Glue database \"" + database +
		                       "\"");
	}
	GlueError error;
	if (!TryCall(context, "CreatePartition",
	             "{\"DatabaseName\":" + Quote(database) + ",\"TableName\":" + Quote(table) +
	                 ",\"PartitionInput\":" + PartitionInput(*table_info, partition) + "}",
	             error)) {
		if (error.type == "AlreadyExistsException") {
			if (if_not_exists) {
				return false;
			}
			throw CatalogException("Partition [" + DescribeValues(partition.values) +
			                       "] already exists in Glue table '" + database + "." + table + "'");
		}
		throw IOException("Glue CreatePartition [" + DescribeValues(partition.values) + "] of '" + database + "." +
		                  table + "' failed: " + error.message + " (" + error.type + ")");
	}
	return true;
}

void GlueClient::BatchCreatePartitions(Context &context, const std::string &database, const std::string &table,
                                       const std::vector<GluePartitionInfo> &partitions) {
	if (partitions.empty()) {
		return;
	}
	auto table_info = GetTable(context, database, table);
	if (!table_info) {
		throw CatalogException("Table with name \"" + table + "\" does not exist in Glue database \"" + database +
		                       "\"");
	}
	for (idx_t start = 0; start < partitions.size(); start += BATCH_CREATE_PARTITION_SIZE) {
		std::string inputs;
		auto end = std::min<idx_t>(partitions.size(), start + BATCH_CREATE_PARTITION_SIZE);
		for (idx_t i = start; i < end; i++) {
			inputs += (inputs.empty() ? "" : ",") + PartitionInput(*table_info, partitions[i]);
		}
		auto body = "{\"DatabaseName\":" + Quote(database) + ",\"TableName\":" + Quote(table) +
		            ",\"PartitionInputList\":[" + inputs + "]}";
		JsonDocument doc(
		    Call(context, "BatchCreatePartition", body, "BatchCreatePartition '" + database + "." + table + "'"),
		    "BatchCreatePartition response");
		// partitions that already exist are fine: the files went into their directories
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "Errors"), index, max, entry) {
			auto detail = yyjson_obj_get(entry, "ErrorDetail");
			auto code = JsonString(detail, "ErrorCode");
			if (code == "AlreadyExistsException") {
				continue;
			}
			std::vector<std::string> values;
			size_t value_index, value_max;
			yyjson_val *value;
			yyjson_arr_foreach(yyjson_obj_get(entry, "PartitionValues"), value_index, value_max, value) {
				values.emplace_back(yyjson_is_str(value) ? yyjson_get_str(value) : "");
			}
			throw IOException("Glue BatchCreatePartition [" + DescribeValues(values) + "] of '" + database + "." +
			                  table + "' failed: " + JsonString(detail, "ErrorMessage") + " (" + code + ")");
		}
	}
}

bool GlueClient::DeletePartition(Context &context, const std::string &database, const std::string &table,
                                 const std::vector<std::string> &values) {
	GlueError error;
	if (!TryCall(context, "DeletePartition",
	             "{\"DatabaseName\":" + Quote(database) + ",\"TableName\":" + Quote(table) +
	                 ",\"PartitionValues\":" + QuoteList(values) + "}",
	             error)) {
		if (error.type == "EntityNotFoundException") {
			return false;
		}
		throw IOException("Glue DeletePartition [" + DescribeValues(values) + "] of '" + database + "." + table +
		                  "' failed: " + error.message + " (" + error.type + ")");
	}
	return true;
}

namespace {

//! The PartitionInput of an existing partition with other values or another location
std::string UpdatedPartitionInput(const GluePartitionInfo &partition, const std::vector<std::string> *new_values,
                                  const std::string *location) {
	JsonDocument source(partition.raw_json, "Glue partition");
	std::unique_ptr<yyjson_mut_doc, void (*)(yyjson_mut_doc *)> holder(yyjson_mut_doc_new(nullptr),
	                                                                   yyjson_mut_doc_free);
	auto doc = holder.get();
	auto input = yyjson_mut_obj(doc);
	for (auto key : {"Values", "LastAccessTime", "StorageDescriptor", "Parameters", "LastAnalyzedTime"}) {
		auto value = yyjson_obj_get(source.Root(), key);
		if (value) {
			yyjson_mut_obj_add_val(doc, input, key, yyjson_val_mut_copy(doc, value));
		}
	}
	if (new_values) {
		auto values = yyjson_mut_arr(doc);
		for (auto &value : *new_values) {
			yyjson_mut_arr_add_strcpy(doc, values, value.c_str());
		}
		yyjson_mut_obj_put(input, yyjson_mut_strcpy(doc, "Values"), values);
	}
	if (location) {
		auto descriptor = yyjson_mut_obj_get(input, "StorageDescriptor");
		if (!descriptor) {
			descriptor = yyjson_mut_obj(doc);
			yyjson_mut_obj_add_val(doc, input, "StorageDescriptor", descriptor);
		}
		yyjson_mut_obj_put(descriptor, yyjson_mut_strcpy(doc, "Location"), yyjson_mut_strcpy(doc, location->c_str()));
	}
	return MutWrite(input);
}

} // namespace

void GlueClient::RenamePartition(Context &context, const std::string &database, const std::string &table,
                                 const std::vector<std::string> &values, const std::vector<std::string> &new_values) {
	auto partition = GetPartition(context, database, table, values);
	if (!partition) {
		throw CatalogException("Partition [" + DescribeValues(values) + "] does not exist in Glue table '" + database +
		                       "." + table + "'");
	}
	if (GetPartition(context, database, table, new_values)) {
		throw CatalogException("Partition [" + DescribeValues(new_values) + "] already exists in Glue table '" +
		                       database + "." + table + "'");
	}
	Call(context, "UpdatePartition",
	     "{\"DatabaseName\":" + Quote(database) + ",\"TableName\":" + Quote(table) + ",\"PartitionValueList\":" +
	         QuoteList(values) + ",\"PartitionInput\":" + UpdatedPartitionInput(*partition, &new_values, nullptr) + "}",
	     "UpdatePartition '" + database + "." + table + "'");
}

void GlueClient::SetPartitionLocation(Context &context, const std::string &database, const std::string &table,
                                      const std::vector<std::string> &values, const std::string &location) {
	auto partition = GetPartition(context, database, table, values);
	if (!partition) {
		throw CatalogException("Partition [" + DescribeValues(values) + "] does not exist in Glue table '" + database +
		                       "." + table + "'");
	}
	Call(context, "UpdatePartition",
	     "{\"DatabaseName\":" + Quote(database) + ",\"TableName\":" + Quote(table) + ",\"PartitionValueList\":" +
	         QuoteList(values) + ",\"PartitionInput\":" + UpdatedPartitionInput(*partition, nullptr, &location) + "}",
	     "UpdatePartition '" + database + "." + table + "'");
}

//===--------------------------------------------------------------------===//
// The model
//===--------------------------------------------------------------------===//
std::string GlueTableFormatToString(GlueTableFormat format) {
	switch (format) {
	case GlueTableFormat::ICEBERG:
		return "ICEBERG";
	case GlueTableFormat::DELTA:
		return "DELTA";
	case GlueTableFormat::HUDI:
		return "HUDI";
	case GlueTableFormat::HIVE:
		return "HIVE";
	default:
		return "UNKNOWN";
	}
}

std::string HiveFileFormatToString(HiveFileFormat format) {
	switch (format) {
	case HiveFileFormat::PARQUET:
		return "parquet";
	case HiveFileFormat::CSV:
		return "csv";
	case HiveFileFormat::JSON:
		return "json";
	case HiveFileFormat::AVRO:
		return "avro";
	}
	throw InternalException("Unknown HiveFileFormat");
}

HiveFileFormat HiveFileFormatFromString(const std::string &format) {
	auto lower = Lower(format);
	if (lower == "parquet") {
		return HiveFileFormat::PARQUET;
	}
	if (lower == "csv") {
		return HiveFileFormat::CSV;
	}
	if (lower == "json") {
		return HiveFileFormat::JSON;
	}
	if (lower == "avro") {
		return HiveFileFormat::AVRO;
	}
	throw BinderException("Unknown Hive file format '" + format + "', expected 'parquet', 'csv', 'json' or 'avro'");
}

namespace {

std::string FindCI(const std::map<std::string, std::string> &map, const std::string &key) {
	for (auto &entry : map) {
		if (CIEquals(entry.first, key)) {
			return entry.second;
		}
	}
	return std::string();
}

} // namespace

std::string GlueTableInfo::GetParameter(const std::string &key) const {
	return FindCI(parameters, key);
}

std::string GlueTableInfo::GetSerdeParameter(const std::string &key) const {
	return FindCI(serde_parameters, key);
}

GlueTableFormat GlueTableInfo::GetFormat() const {
	auto table_type = Upper(GetParameter("table_type"));
	if (table_type == "ICEBERG") {
		return GlueTableFormat::ICEBERG;
	}
	if (table_type == "DELTA") {
		return GlueTableFormat::DELTA;
	}
	if (table_type == "HUDI") {
		return GlueTableFormat::HUDI;
	}
	auto provider = Lower(GetParameter("spark.sql.sources.provider"));
	if (provider == "delta") {
		return GlueTableFormat::DELTA;
	}
	if (provider == "iceberg") {
		return GlueTableFormat::ICEBERG;
	}
	if (provider == "hudi") {
		return GlueTableFormat::HUDI;
	}
	if (!GetParameter("metadata_location").empty()) {
		return GlueTableFormat::ICEBERG;
	}
	if (!input_format.empty() || !location.empty()) {
		return GlueTableFormat::HIVE;
	}
	return GlueTableFormat::UNKNOWN;
}

std::string GlueTableInfo::GetFormatName() const {
	auto format = GetFormat();
	if (format == GlueTableFormat::HIVE) {
		return "HIVE (input format '" + input_format + "')";
	}
	if (format == GlueTableFormat::UNKNOWN && !glue_table_type.empty()) {
		return "UNKNOWN (glue table type '" + glue_table_type + "')";
	}
	return GlueTableFormatToString(format);
}

HiveFileFormat GlueTableInfo::GetFileFormat() const {
	auto serde = Lower(serde_library);
	if (Contains(serde, "parquet")) {
		return HiveFileFormat::PARQUET;
	}
	if (Contains(serde, "lazysimpleserde") || Contains(serde, "opencsvserde")) {
		return HiveFileFormat::CSV;
	}
	if (Contains(serde, "json")) {
		return HiveFileFormat::JSON;
	}
	if (Contains(serde, "avro")) {
		return HiveFileFormat::AVRO;
	}
	throw NotImplementedException("Hive table '" + QualifiedName() + "' uses SerDe '" + serde_library +
	                              "', only parquet (ParquetHiveSerDe), csv (LazySimpleSerDe, "
	                              "OpenCSVSerde), json "
	                              "(JsonSerDe) and avro (AvroSerDe) tables are supported");
}

std::string GlueTableInfo::GetFieldDelimiter() const {
	auto delimiter = GetSerdeParameter("field.delim");
	if (delimiter.empty()) {
		delimiter = GetSerdeParameter("separatorChar");
	}
	return delimiter.empty() ? std::string(",") : delimiter;
}

bool GlueTableInfo::HasHeader() const {
	return GetParameter("skip.header.line.count") == "1";
}

std::string GlueTableInfo::GetQuoteCharacter() const {
	auto quote = GetSerdeParameter("quoteChar");
	return quote.empty() ? std::string("\"") : quote;
}

std::string GlueTableInfo::GetEscapeCharacter() const {
	auto escape = GetSerdeParameter("escapeChar");
	return escape.empty() ? GetQuoteCharacter() : escape;
}

} // namespace glue_v2
