//===----------------------------------------------------------------------===//
// ATTACH '<catalog id>' AS c (TYPE glue, ...): the Glue Data Catalog as a
// virtual catalog. Glue databases are schemas, Glue tables are tables. Hive
// tables are read with the Hive scans, take INSERT and CREATE TABLE ... AS
// (written by a write stage, the new partitions registered in Glue), ALTER
// TABLE of their columns and DROP TABLE. Glue has no transactions: every change is sent to Glue right away.
//===----------------------------------------------------------------------===//
#include "glue_v2.hpp"

#include <regex>
#include <set>

namespace glue_v2 {

namespace {

class GlueDatabase;
class GlueSchema;

class GlueTransaction : public VirtualCatalogTransaction {
public:
	void Commit(Context &) override {
	}
	void Rollback(Context &) override {
	}
};

//! What the entries of a Glue table are built from: the columns, then the partition keys
VirtualTableInfo MakeTableInfo(Factory &factory, const GlueTableInfo &table, const VirtualScanFunction *scan) {
	VirtualTableInfo info(table.name);
	idx_t index = 0;
	for (auto *columns : {&table.columns, &table.partition_keys}) {
		for (auto &column : *columns) {
			info.AddColumn(column.name, factory.ParseType(GlueTypeToDuckDB(column.type)));
			if (!column.comment.empty()) {
				info.SetColumnComment(index, column.comment);
			}
			index++;
		}
	}
	if (scan) {
		info.SetScanFunction(*scan);
	}
	return info;
}

class GlueTable : public VirtualTableEntry {
public:
	GlueTable(VirtualSchemaEntry &schema, const VirtualTableInfo &info, GlueTableInfo table_p)
	    : VirtualTableEntry(schema, info), table(std::move(table_p)) {
	}

	void BindScan(ScanBindInput &input) override;
	void PlanModification(ModifyPlanInput &input) override;
	std::unique_ptr<VirtualTableModification> BeginModification(ModifyBeginInput &input) override;

	GlueDatabase &GetGlueDatabase();
	//! The current Glue definition of the table
	GlueTableInfo Refresh(Context &context);

	GlueTableInfo table;
};

class GlueSchema : public VirtualSchemaEntry {
public:
	GlueSchema(GlueDatabase &database, GlueDatabaseInfo info);

	VirtualCatalogEntry *FindTable(TableFindInput &input) override;
	void ListTables(TableListInput &input) override;
	VirtualTableEntry &CreateTable(TableCreateInput &input) override;
	void PlanCreateTableAs(ModifyPlanInput &input) override;
	void DropTable(VirtualTableEntry &table, TableDropInput &input) override;
	void AlterTable(VirtualTableEntry &table, TableAlterInput &input) override;

	GlueDatabase &GetGlueDatabase();
	//! The entry of a table definition: the same object for the same definition
	GlueTable &GetEntry(Context &context, const GlueTableInfo &table);

	GlueDatabaseInfo info;

private:
	std::mutex lock;
	//! Entries by table name and definition; an entry outlives the transactions it is used in
	std::map<std::string, std::vector<std::unique_ptr<GlueTable>>> entries;
};

class GlueDatabase : public VirtualDatabase {
public:
	explicit GlueDatabase(VirtualCatalog::AttachInput &input);

	std::unique_ptr<VirtualCatalogTransaction> BeginTransaction(BeginTransactionInput &) override {
		return std::make_unique<GlueTransaction>();
	}
	VirtualSchemaEntry *FindSchema(SchemaFindInput &input) override;
	void ListSchemas(SchemaListInput &input) override;
	VirtualSchemaEntry &CreateSchema(SchemaCreateInput &input) override;
	void DropSchema(VirtualSchemaEntry &schema, SchemaDropInput &input) override;

	GlueSchema &GetSchemaEntry(const GlueDatabaseInfo &info);
	//! The scan of the tables of a format, or null when the reader is not available
	const VirtualScanFunction *GetScanFunction(Context &context, HiveFileFormat format);
	std::string GetDatabaseLocation(const std::string &database_name) const;
	std::string GetTableLocation(const GlueDatabaseInfo &database, const std::string &table_name) const;

	GlueClient client;

private:
	std::mutex lock;
	std::map<std::string, std::unique_ptr<GlueSchema>> schemas;
	std::map<HiveFileFormat, std::unique_ptr<VirtualScanFunction>> scans;
};

//===--------------------------------------------------------------------===//
// The database
//===--------------------------------------------------------------------===//
void VerifyCatalogPath(const std::string &path) {
	static const char *PATTERNS[] = {
	    "^:$",                  // the default catalog of the current account
	    "^\\d{12}$",            // the default catalog of an account
	    "^\\d{12}:[^:/]+$",     // a catalog of an account
	    "^[^:]+/[^:]+$",        // a nested catalog of the current account
	    "^\\d{12}:[^/]+/[^:]+$" // a nested catalog of an account
	};
	for (auto pattern : PATTERNS) {
		if (std::regex_match(path, std::regex(pattern))) {
			return;
		}
	}
	throw InvalidConfigurationException("Invalid Glue Catalog Format: '" + path +
	                                    "'. Expected format: ':', '12-digit account ID', 'catalog1/catalog2', or "
	                                    "'12-digit accountId:catalog1/catalog2'.");
}

std::optional<std::string> AttachText(VirtualCatalog::AttachInput &input, const char *name) {
	auto value = input.GetOption(name);
	if (!value || value->IsNull()) {
		return std::nullopt;
	}
	return value->ToText();
}

GlueOptions ParseAttachOptions(VirtualCatalog::AttachInput &input) {
	GlueOptions options;
	options.name = std::string(input.GetName());
	options.path = std::string(input.GetPath());
	VerifyCatalogPath(options.path);
	if (options.path != ":") {
		options.catalog_id = options.path;
	}
	options.secret_name = Lower(AttachText(input, "secret").value_or(""));
	options.region = AttachText(input, "region").value_or("");
	options.endpoint = RTrimSlash(AttachText(input, "endpoint").value_or(""));
	options.default_location = RTrimSlash(AttachText(input, "default_location").value_or(""));
	auto &context = input.GetContext();
	auto secret = GetGlueSecret(context, options.secret_name);
	if (options.region.empty()) {
		if (secret.region.empty()) {
			throw InvalidConfigurationException("Secret '" + secret.name + "' used for Glue catalog '" + options.name +
			                                    "' does not have a region, provide one with the REGION option");
		}
		options.region = secret.region;
	}
	return options;
}

GlueDatabase::GlueDatabase(VirtualCatalog::AttachInput &input)
    : VirtualDatabase(input), client(ParseAttachOptions(input)) {
	auto &context = input.GetContext();
	LoadRequiredExtensions(context);
	// fail early when the catalog can not be reached with these credentials
	client.VerifyConnection(context);
	if (auto default_schema = AttachText(input, "default_schema")) {
		if (!client.GetDatabase(context, *default_schema)) {
			throw InvalidConfigurationException("default_schema '" + *default_schema +
			                                    "' does not exist in Glue catalog '" + client.GetOptions().path + "'");
		}
		input.SetDefaultSchema(*default_schema);
	}
}

GlueSchema &GlueDatabase::GetSchemaEntry(const GlueDatabaseInfo &info) {
	std::lock_guard<std::mutex> guard(lock);
	auto &entry = schemas[info.name];
	if (!entry) {
		entry = std::make_unique<GlueSchema>(*this, info);
	}
	return *entry;
}

const VirtualScanFunction *GlueDatabase::GetScanFunction(Context &context, HiveFileFormat format) {
	if (format == HiveFileFormat::AVRO) {
		try {
			context.AutoloadExtension("avro");
		} catch (std::exception &) {
			return nullptr;
		}
	}
	std::lock_guard<std::mutex> guard(lock);
	auto &entry = scans[format];
	if (!entry) {
		auto &factory = context.GetFactory();
		entry = std::make_unique<VirtualScanFunction>(
		    *this, MakeHiveScanFunction(factory, "glue_scan_" + HiveFileFormatToString(format), format));
	}
	return entry.get();
}

std::string GlueDatabase::GetDatabaseLocation(const std::string &database_name) const {
	auto &default_location = client.GetOptions().default_location;
	return default_location.empty() ? std::string() : default_location + "/" + database_name;
}

std::string GlueDatabase::GetTableLocation(const GlueDatabaseInfo &database, const std::string &table_name) const {
	// DEFAULT_LOCATION wins over the LocationUri of the database, so that a session creates everything below it
	if (!client.GetOptions().default_location.empty()) {
		return GetDatabaseLocation(database.name) + "/" + table_name;
	}
	if (!database.location_uri.empty()) {
		return RTrimSlash(database.location_uri) + "/" + table_name;
	}
	throw InvalidConfigurationException("No location for table \"" + table_name + "\": Glue database \"" +
	                                    database.name +
	                                    "\" has no LocationUri and the catalog was attached without "
	                                    "DEFAULT_LOCATION. Provide one with CREATE TABLE "
	                                    "... WITH (location = 's3://...') or attach with DEFAULT_LOCATION");
}

VirtualSchemaEntry *GlueDatabase::FindSchema(SchemaFindInput &input) {
	auto database = client.GetDatabase(input.GetContext(), std::string(input.GetName()));
	if (!database) {
		return nullptr;
	}
	return &GetSchemaEntry(*database);
}

void GlueDatabase::ListSchemas(SchemaListInput &input) {
	for (auto &database : client.GetDatabases(input.GetContext())) {
		input.Add(GetSchemaEntry(database));
	}
}

VirtualSchemaEntry &GlueDatabase::CreateSchema(SchemaCreateInput &input) {
	auto &context = input.GetContext();
	GlueDatabaseInfo database;
	database.name = std::string(input.GetName());
	database.location_uri = GetDatabaseLocation(database.name);
	client.CreateDatabase(context, database);
	auto created = client.GetDatabase(context, database.name);
	if (!created) {
		throw CatalogException("Glue database \"" + database.name +
		                       "\" was created but could not be fetched afterwards");
	}
	return GetSchemaEntry(*created);
}

void GlueDatabase::DropSchema(VirtualSchemaEntry &schema, SchemaDropInput &input) {
	// Glue deletes the tables of the database along with it, regardless of CASCADE
	client.DeleteDatabase(input.GetContext(), std::string(schema.GetName()));
}

//===--------------------------------------------------------------------===//
// Schemas
//===--------------------------------------------------------------------===//
GlueSchema::GlueSchema(GlueDatabase &database, GlueDatabaseInfo info_p)
    : VirtualSchemaEntry(database, info_p.name), info(std::move(info_p)) {
}

GlueDatabase &GlueSchema::GetGlueDatabase() {
	return GetDatabase().Cast<GlueDatabase>();
}

GlueTable &GlueSchema::GetEntry(Context &context, const GlueTableInfo &table) {
	auto &factory = context.GetFactory();
	const VirtualScanFunction *scan = nullptr;
	if (table.GetFormat() == GlueTableFormat::HIVE) {
		try {
			scan = GetGlueDatabase().GetScanFunction(context, table.GetFileFormat());
		} catch (std::exception &) {
			// an unsupported SerDe fails the scan, not the lookup
		}
	}
	auto table_info = MakeTableInfo(factory, table, scan);
	std::lock_guard<std::mutex> guard(lock);
	auto &versions = entries[table.name];
	for (auto &entry : versions) {
		if (entry->table.raw_json == table.raw_json) {
			return *entry;
		}
	}
	versions.push_back(std::make_unique<GlueTable>(*this, table_info, table));
	return *versions.back();
}

VirtualCatalogEntry *GlueSchema::FindTable(TableFindInput &input) {
	auto &context = input.GetContext();
	auto table = GetGlueDatabase().client.GetTable(context, info.name, std::string(input.GetName()));
	if (!table) {
		return nullptr;
	}
	return &GetEntry(context, *table);
}

void GlueSchema::ListTables(TableListInput &input) {
	if (input.GetKind() != TableListInput::Kind::TABLE) {
		return;
	}
	auto &context = input.GetContext();
	for (auto &table : GetGlueDatabase().client.GetTables(context, info.name)) {
		try {
			input.Add(GetEntry(context, table));
		} catch (std::exception &ex) {
			// a table whose definition is no DuckDB table (e.g. an unsupported column
			// type) must not break the listing; looking it up by name reports the
			// error
			context.Log(LogLevel::LOG_WARNING,
			            "Glue table '" + table.QualifiedName() + "' is not listed: " + std::string(ex.what()));
		}
	}
}

//===--------------------------------------------------------------------===//
// CREATE TABLE
//===--------------------------------------------------------------------===//
struct CreateOptions {
	HiveFileFormat format = HiveFileFormat::PARQUET;
	std::string location;
	std::string csv_delimiter = ",";
	std::string csv_quote;
	std::string csv_escape;
	std::map<std::string, std::string> parameters;
};

CreateOptions ParseCreateOptions(const std::vector<std::pair<std::string, Value>> &options) {
	CreateOptions result;
	for (auto &option : options) {
		auto &key = option.first;
		auto &value = option.second;
		if (value.IsNull()) {
			throw BinderException("NULL is not a valid value for CREATE TABLE option '" + key + "'");
		}
		auto text = value.ToText();
		auto lower = Lower(key);
		if (lower == "type") {
			if (Upper(text) != "HIVE") {
				throw BinderException("Unknown Glue table type '" + text +
				                      "' for option 'type', only 'HIVE' is supported");
			}
		} else if (lower == "format") {
			result.format = HiveFileFormatFromString(text);
		} else if (lower == "location") {
			result.location = RTrimSlash(text);
		} else if (lower == "delimiter" || lower == "quote" || lower == "escape") {
			if (text.size() != 1) {
				throw BinderException("CREATE TABLE option '" + key + "' must be a single character, got '" + text +
				                      "'");
			}
			(lower == "delimiter" ? result.csv_delimiter
			 : lower == "quote"   ? result.csv_quote
			                      : result.csv_escape) = text;
		} else if (lower == "header") {
			auto upper = Upper(text);
			if (upper == "TRUE" || upper == "1" || upper == "T") {
				result.parameters["skip.header.line.count"] = "1";
			} else if (upper != "FALSE" && upper != "0" && upper != "F") {
				throw BinderException("CREATE TABLE option 'header' must be a boolean, got '" + text + "'");
			}
		} else {
			// a table property, stored in Glue's table parameters (as Hive and Trino
			// do)
			result.parameters[key] = text;
		}
	}
	return result;
}

//! The name a PARTITIONED BY key names: a plain (possibly quoted) column name
std::string PartitionColumnName(const std::string &key) {
	if (key.size() >= 2 && key.front() == '"' && key.back() == '"') {
		auto parts = ParseQualifiedName(key);
		if (parts.size() == 1) {
			return parts[0];
		}
	}
	bool plain = !key.empty();
	bool qualified = false;
	for (auto c : key) {
		if (c == '.') {
			qualified = true;
		} else if (!isalnum(static_cast<unsigned char>(c)) && c != '_') {
			plain = false;
		}
	}
	if (plain && qualified) {
		throw BinderException("PARTITIONED BY for Hive tables only supports plain "
		                      "column names, got '" +
		                      key + "'");
	}
	if (!plain) {
		throw BinderException("PARTITIONED BY for Hive tables only supports column names, got '" + key + "'");
	}
	return key;
}

//! The Glue definition of a new table: the columns, without the partition keys, and the partition keys
GlueTableInfo BuildCreateTable(GlueSchema &schema, const std::string &table_name,
                               const std::vector<std::pair<std::string, LogicalType>> &columns,
                               const std::vector<std::string> &keys,
                               const std::vector<std::pair<std::string, Value>> &option_values) {
	auto options = ParseCreateOptions(option_values);
	std::vector<std::string> partition_columns;
	for (auto &key : keys) {
		auto name = PartitionColumnName(key);
		bool found = false;
		for (auto &column : columns) {
			found = found || CIEquals(column.first, name);
		}
		if (!found) {
			throw BinderException("PARTITIONED BY column '" + name + "' is not a column of table '" + table_name + "'");
		}
		for (auto &existing : partition_columns) {
			if (CIEquals(existing, name)) {
				throw BinderException("PARTITIONED BY column '" + name + "' is listed twice");
			}
		}
		partition_columns.push_back(name);
	}
	GlueTableInfo table;
	table.name = table_name;
	table.database_name = schema.info.name;
	table.location = options.location.empty() ? schema.GetGlueDatabase().GetTableLocation(schema.info, table_name)
	                                          : options.location;
	table.parameters = options.parameters;
	table.file_format = options.format;
	table.csv_delimiter = options.csv_delimiter;
	table.csv_quote = options.csv_quote;
	table.csv_escape = options.csv_escape;
	for (auto &column : columns) {
		bool is_key = false;
		for (auto &key : partition_columns) {
			is_key = is_key || CIEquals(key, column.first);
		}
		if (!is_key) {
			table.columns.push_back(GlueColumn {column.first, DuckDBTypeToGlue(column.second), ""});
		}
	}
	for (auto &key : partition_columns) {
		for (auto &column : columns) {
			if (CIEquals(key, column.first)) {
				table.partition_keys.push_back(GlueColumn {column.first, DuckDBTypeToGlue(column.second), ""});
			}
		}
	}
	if (table.columns.empty()) {
		throw BinderException("Table '" + table_name + "' needs at least one column that is not a partition column");
	}
	return table;
}

VirtualTableEntry &GlueSchema::CreateTable(TableCreateInput &input) {
	auto &context = input.GetContext();
	auto name = std::string(input.GetName());
	if (input.GetConstraintCount() > 0) {
		throw NotImplementedException("Constraints are not supported when creating tables in a Glue catalog");
	}
	std::vector<std::pair<std::string, LogicalType>> columns;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		if (input.IsColumnNotNull(i)) {
			throw NotImplementedException("Constraints are not supported when "
			                              "creating tables in a Glue catalog");
		}
		if (input.GetColumnGenerated(i)) {
			throw NotImplementedException("Generated columns are not supported when "
			                              "creating tables in a Glue catalog");
		}
		columns.emplace_back(std::string(input.GetColumnName(i)), input.GetColumnType(i));
	}
	auto table = BuildCreateTable(*this, name, columns, input.GetKeys(TableClause::PARTITIONED_BY), input.GetOptions());
	auto &client = GetGlueDatabase().client;
	client.CreateHiveTable(context, table);
	auto created = client.GetTable(context, info.name, name);
	if (!created) {
		throw CatalogException("Glue table \"" + info.name + "." + name +
		                       "\" was created but could not be fetched "
		                       "afterwards");
	}
	return GetEntry(context, *created);
}

//===--------------------------------------------------------------------===//
// Writes: the rows are written to files in the table's format below its
// location, partitioned by the partition keys; the new partitions are registered in Glue once the statement wrote them.
//===--------------------------------------------------------------------===//
void PlanHiveWrite(ModifyPlanInput &input, const GlueTableInfo &table, HiveFileFormat format,
                   const std::vector<std::string> &partition_keys) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	std::string copy_format = HiveFileFormatToString(format);
	if (format == HiveFileFormat::AVRO) {
		context.AutoloadExtension("avro");
	}
	if (format == HiveFileFormat::JSON) {
		// one JSON object per line, written by the csv copy function as COPY ...
		// (FORMAT json) does: json's COPY is a rewrite of the statement, which a
		// write stage cannot run
		copy_format = "csv";
	}
	input.WriteFiles(copy_format, RTrimSlash(table.location));
	if (format == HiveFileFormat::AVRO) {
		// the avro copy function names no file extension of its own
		input.SetWriteOption("FILE_EXTENSION", Value::Create(factory, varchar_t("avro")));
	}
	if (format == HiveFileFormat::JSON) {
		std::string fields;
		for (auto &column : table.columns) {
			fields += (fields.empty() ? "" : ", ") + SQLIdentifier(column.name) + " := " + SQLIdentifier(column.name);
		}
		input.AddWriteColumn("json", "to_json(struct_pack(" + fields + "))");
		for (auto &key : partition_keys) {
			input.AddWriteColumn(key, SQLIdentifier(key));
		}
		input.SetWriteOption("QUOTE", Value::Create(factory, varchar_t("")));
		input.SetWriteOption("ESCAPE", Value::Create(factory, varchar_t("")));
		input.SetWriteOption("DELIMITER", Value::Create(factory, varchar_t("\n")));
		input.SetWriteOption("HEADER", Value::Create(factory, false));
		input.SetWriteOption("FILE_EXTENSION", Value::Create(factory, varchar_t("json")));
	}
	if (partition_keys.empty()) {
		input.SetWriteOption("PER_THREAD_OUTPUT", Value::Create(factory, true));
	}
	for (auto &key : partition_keys) {
		input.SetWriteOption("PARTITION_BY", Value::Create(factory, varchar_t(key)));
	}
	input.SetWriteOption("FILENAME_PATTERN", Value::Create(factory, varchar_t("duckdb_{uuidv7}")));
	input.SetWriteOption("OVERWRITE_OR_IGNORE", Value::Create(factory, true));
	if (format == HiveFileFormat::CSV) {
		input.SetWriteOption("HEADER", Value::Create(factory, table.HasHeader()));
		input.SetWriteOption("DELIMITER", Value::Create(factory, varchar_t(table.GetFieldDelimiter())));
		input.SetWriteOption("QUOTE", Value::Create(factory, varchar_t(table.GetQuoteCharacter())));
		input.SetWriteOption("ESCAPE", Value::Create(factory, varchar_t(table.GetEscapeCharacter())));
	}
}

std::string WriteNotSupported(const std::string &what, const GlueTableInfo &table) {
	return what + " on Glue table '" + table.QualifiedName() + "' with type " + table.GetFormatName() +
	       " is not supported, only Hive tables can be written";
}

class GlueInsert : public VirtualTableModification {
public:
	explicit GlueInsert(GlueTable &table) : table(table) {
	}

	void Sink(SinkInput &input) override {
		std::lock_guard<std::mutex> guard(lock);
		for (auto &file : input.GetWrittenFiles()) {
			files.push_back(file.path);
		}
	}

	void Finalize(FinalizeInput &input) override {
		auto &info = table.table;
		if (info.partition_keys.empty() || files.empty()) {
			return;
		}
		// the partition directories the files went to: <key>=<value>/... below the
		// table location
		std::map<std::string, GluePartitionInfo> partitions;
		for (auto &file : files) {
			auto directory = file.substr(0, file.find_last_of('/'));
			if (partitions.count(directory)) {
				continue;
			}
			auto parsed = ParseHivePartitions(file);
			GluePartitionInfo partition;
			partition.location = directory;
			for (auto &key : info.partition_keys) {
				std::optional<std::string> value;
				for (auto &entry : parsed) {
					if (CIEquals(entry.first, key.name)) {
						value = entry.second;
					}
				}
				if (!value) {
					throw InternalException("Written file '" + file + "' has no value for partition key '" + key.name +
					                        "'");
				}
				partition.values.push_back(*value);
			}
			partitions.emplace(directory, std::move(partition));
		}
		std::vector<GluePartitionInfo> to_register;
		for (auto &entry : partitions) {
			to_register.push_back(entry.second);
		}
		table.GetGlueDatabase().client.BatchCreatePartitions(input.GetContext(), info.database_name, info.name,
		                                                     to_register);
	}

private:
	GlueTable &table;
	std::mutex lock;
	std::vector<std::string> files;
};

GlueDatabase &GlueTable::GetGlueDatabase() {
	return GetSchema().GetDatabase().Cast<GlueDatabase>();
}

GlueTableInfo GlueTable::Refresh(Context &context) {
	auto current = GetGlueDatabase().client.GetTable(context, table.database_name, table.name);
	if (!current) {
		throw CatalogException("Glue table '" + table.QualifiedName() + "' no longer exists");
	}
	return std::move(*current);
}

void GlueTable::BindScan(ScanBindInput &input) {
	auto &context = input.GetContext();
	// ask Glue what the table is right before scanning: only Hive tables can be read
	auto current = Refresh(context);
	if (current.GetFormat() != GlueTableFormat::HIVE) {
		throw NotImplementedException("Scan from table with type " + current.GetFormatName());
	}
	HiveScanInfo info;
	info.description = current.QualifiedName();
	info.root_location = current.location;
	info.file_format = current.GetFileFormat();
	if (info.file_format == HiveFileFormat::AVRO && !GetGlueDatabase().GetScanFunction(context, info.file_format)) {
		throw MissingExtensionException("Reading the Avro table '" + current.QualifiedName() +
		                                "' requires the avro extension");
	}
	info.delimiter = current.GetFieldDelimiter();
	info.quote = current.GetQuoteCharacter();
	info.escape = current.GetEscapeCharacter();
	info.header = current.HasHeader();
	// the columns this entry was planned with
	for (auto *columns : {&table.columns, &table.partition_keys}) {
		for (auto &column : *columns) {
			info.names.push_back(column.name);
			info.types.push_back(GlueTypeToDuckDB(column.type));
		}
	}
	for (auto &key : table.partition_keys) {
		info.partition_keys.push_back(key.name);
	}
	if (!info.partition_keys.empty()) {
		info.partitions = GetGlueDatabase().client.GetPartitions(context, current.database_name, current.name);
	}
	BindHiveScan(input, info);
}

void GlueTable::PlanModification(ModifyPlanInput &input) {
	// the location (and the format) may have changed since the entry was made, e.g. through SET LOCATION
	auto current = Refresh(input.GetContext());
	if (current.GetFormat() != GlueTableFormat::HIVE) {
		throw NotImplementedException(WriteNotSupported("INSERT", current));
	}
	std::vector<std::string> keys;
	for (auto &key : current.partition_keys) {
		keys.push_back(key.name);
	}
	PlanHiveWrite(input, current, current.GetFileFormat(), keys);
}

std::unique_ptr<VirtualTableModification> GlueTable::BeginModification(ModifyBeginInput &input) {
	switch (input.GetKind()) {
	case Modification::INSERT_ROWS:
		break;
	case Modification::DELETE_ROWS:
		throw NotImplementedException("DELETE from Glue table '" + table.QualifiedName() + "' is not supported");
	case Modification::UPDATE_ROWS:
		throw NotImplementedException("UPDATE of Glue table '" + table.QualifiedName() + "' is not supported");
	}
	if (!input.WritesFiles()) {
		throw InternalException("An insert into the Glue table '" + table.QualifiedName() +
		                        "' was planned without a write stage");
	}
	if (input.IsReturning()) {
		throw BinderException("RETURNING clause not yet supported for insertion into a Hive table");
	}
	// a CREATE TABLE ... AS learns the location once the table exists
	input.SetWritePath(RTrimSlash(Refresh(input.GetContext()).location));
	return std::make_unique<GlueInsert>(*this);
}

void GlueSchema::PlanCreateTableAs(ModifyPlanInput &input) {
	std::vector<std::pair<std::string, LogicalType>> columns;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		columns.emplace_back(std::string(input.GetColumnName(i)), input.GetColumnType(i));
	}
	// the table does not exist yet: the definition it will get, the path is set once it does
	auto table = BuildCreateTable(*this, "create-table-as", columns, input.GetKeys(TableClause::PARTITIONED_BY),
	                              input.GetOptions());
	if (table.file_format == HiveFileFormat::CSV) {
		// the dialect the table will describe
		table.serde_parameters["field.delim"] = table.csv_delimiter;
		if (!table.csv_quote.empty() || !table.csv_escape.empty()) {
			table.serde_parameters["quoteChar"] = table.csv_quote.empty() ? "\"" : table.csv_quote;
			table.serde_parameters["escapeChar"] =
			    table.csv_escape.empty() ? table.serde_parameters["quoteChar"] : table.csv_escape;
		}
	}
	std::vector<std::string> keys;
	for (auto &key : table.partition_keys) {
		keys.push_back(key.name);
	}
	PlanHiveWrite(input, table, table.file_format, keys);
}

void GlueSchema::DropTable(VirtualTableEntry &table, TableDropInput &input) {
	auto &glue_table = table.Cast<GlueTable>();
	GetGlueDatabase().client.DeleteTable(input.GetContext(), info.name, glue_table.table.name);
}

//===--------------------------------------------------------------------===//
// ALTER TABLE: the columns of Hive tables
//===--------------------------------------------------------------------===//
//! Type changes Hive can read back from the existing files: widening only
bool IsAllowedHiveTypeChange(const LogicalType &from, const LogicalType &to) {
	auto from_id = from.GetTypeId();
	auto to_id = to.GetTypeId();
	if (from.ToText() == to.ToText()) {
		return true;
	}
	auto rank = [](LogicalTypeId id) -> int {
		switch (id) {
		case LogicalTypeId::TINYINT:
			return 1;
		case LogicalTypeId::SMALLINT:
			return 2;
		case LogicalTypeId::INTEGER:
			return 3;
		case LogicalTypeId::BIGINT:
			return 4;
		default:
			return 0;
		}
	};
	if (rank(from_id) > 0 && rank(to_id) > 0) {
		return rank(to_id) > rank(from_id);
	}
	if (from_id == LogicalTypeId::FLOAT && to_id == LogicalTypeId::DOUBLE) {
		return true;
	}
	return to_id == LogicalTypeId::VARCHAR;
}

void GlueSchema::AlterTable(VirtualTableEntry &table_entry, TableAlterInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto &glue_table = table_entry.Cast<GlueTable>();
	auto table_name = glue_table.table.name;
	auto current = glue_table.Refresh(context);
	if (current.GetFormat() != GlueTableFormat::HIVE) {
		throw NotImplementedException("ALTER TABLE is only supported for Hive tables in a Glue catalog, '" +
		                              table_name + "' is a " + current.GetFormatName() + " table");
	}
	auto find_column = [](std::vector<GlueColumn> &columns, const std::string &name) -> GlueColumn * {
		for (auto &column : columns) {
			if (CIEquals(column.name, name)) {
				return &column;
			}
		}
		return nullptr;
	};
	auto is_partition_key = [&](const std::string &name) {
		return find_column(current.partition_keys, name) != nullptr;
	};
	auto columns = current.columns;
	switch (input.GetKind()) {
	case Alteration::ADD_COLUMN: {
		auto name = std::string(input.GetNewName());
		if (find_column(columns, name) || is_partition_key(name)) {
			throw CatalogException("Column with name \"" + name + "\" already exists in table \"" + table_name + "\"");
		}
		if (input.GetColumnDefault()) {
			throw NotImplementedException("Glue tables do not support column default values");
		}
		columns.push_back(GlueColumn {name, DuckDBTypeToGlue(input.GetColumnType()), ""});
		break;
	}
	case Alteration::DROP_COLUMN: {
		auto name = std::string(input.GetColumnName());
		if (is_partition_key(name)) {
			throw CatalogException("Column \"" + name + "\" is a partition key of table \"" + table_name +
			                       "\" and can not be dropped");
		}
		if (!find_column(columns, name)) {
			throw CatalogException("Table \"" + table_name + "\" does not have a column with name \"" + name + "\"");
		}
		if (columns.size() == 1) {
			throw CatalogException("Can not drop column \"" + name + "\": table \"" + table_name +
			                       "\" needs at least one column");
		}
		columns.erase(std::remove_if(columns.begin(), columns.end(),
		                             [&](const GlueColumn &column) { return CIEquals(column.name, name); }),
		              columns.end());
		break;
	}
	case Alteration::SET_COLUMN_TYPE: {
		auto name = std::string(input.GetColumnName());
		if (input.GetColumnPath().size() > 1) {
			throw NotImplementedException("Changing the type of a struct field of a "
			                              "Glue table is not supported");
		}
		if (is_partition_key(name)) {
			throw CatalogException("Column \"" + name + "\" is a partition key of table \"" + table_name +
			                       "\" and its type can not be changed");
		}
		auto column = find_column(columns, name);
		if (!column) {
			throw CatalogException("Table \"" + table_name + "\" does not have a column with name \"" + name + "\"");
		}
		auto from = factory.ParseType(GlueTypeToDuckDB(column->type));
		auto to = input.GetColumnType();
		if (input.GetUsingExpression() || !IsAllowedHiveTypeChange(from, to)) {
			throw CatalogException("Can not change column \"" + name + "\" of table \"" + table_name + "\" from " +
			                       from.ToText() + " to " + to.ToText() +
			                       ": existing parquet files keep their types, only "
			                       "widening changes (e.g. INTEGER "
			                       "to BIGINT, FLOAT to DOUBLE, anything to VARCHAR) "
			                       "are supported for Hive tables");
		}
		column->type = DuckDBTypeToGlue(to);
		break;
	}
	default:
		throw NotImplementedException("This ALTER TABLE is not supported for Glue "
		                              "tables, only ADD COLUMN, DROP "
		                              "COLUMN and ALTER COLUMN ... TYPE are");
	}
	GetGlueDatabase().client.UpdateTableColumns(context, info.name, table_name, columns);
}

} // namespace

//===--------------------------------------------------------------------===//
// Resolving the table a function names
//===--------------------------------------------------------------------===//
namespace {

std::vector<std::string> QualifyName(Context &context, std::vector<std::string> parts) {
	if (parts.size() >= 3 || parts.empty()) {
		return parts;
	}
	auto rows = QueryInTransaction(context, "SELECT current_database(), current_schema()");
	if (rows.empty() || rows[0].size() < 2 || rows[0][0].IsNull() || rows[0][1].IsNull()) {
		return parts;
	}
	if (parts.size() == 1) {
		parts.insert(parts.begin(), rows[0][1].ToText());
	}
	parts.insert(parts.begin(), rows[0][0].ToText());
	return parts;
}

} // namespace

GlueTableTarget ResolveGlueTable(Context &context, const std::string &function_name, const std::string &name) {
	auto parts = QualifyName(context, ParseQualifiedName(name));
	if (parts.size() != 3) {
		throw BinderException(function_name + " expects a table name: '<catalog>.<schema>.<table>', got '" + name +
		                      "'");
	}
	auto database = VirtualCatalog::FindDatabase(context, "glue", parts[0]);
	if (!database) {
		auto rows = QueryInTransaction(context, "SELECT type FROM duckdb_databases() WHERE database_name = " +
		                                            SQLString(parts[0]));
		if (rows.empty()) {
			throw BinderException("Catalog '" + parts[0] + "' does not exist");
		}
		throw BinderException(function_name + " only works on tables of a Glue catalog, '" + parts[0] + "' is a " +
		                      GetText(rows[0][0]) + " catalog");
	}
	auto &glue = database->Cast<GlueDatabase>();
	auto table = glue.client.GetTable(context, parts[1], parts[2]);
	if (!table) {
		throw CatalogException("Table '" + parts[1] + "." + parts[2] + "' does not exist in Glue catalog '" + parts[0] +
		                       "'");
	}
	GlueTableTarget result;
	result.client = &glue.client;
	result.catalog_name = parts[0];
	result.table = std::move(*table);
	return result;
}

void RegisterCatalog(Extension &extension, Factory &factory) {
	auto catalog = VirtualCatalog::Create<GlueDatabase>(factory, "glue");
	catalog.SetTableClauseSupported(TableClause::PARTITIONED_BY).SetTableClauseSupported(TableClause::WITH_OPTIONS);
	extension.Register(catalog);
}

} // namespace glue_v2
