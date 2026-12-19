//===----------------------------------------------------------------------===//
// Hive scans in reader mode: a table function lists the data files of the
// partitions, each with the values of its partition as column values, and the
// reader of the format (read_parquet, read_csv, read_json, read_avro) reads
// them. The scan reads the partition values instead of columns of the files,
// and skips the files whose values prove a filter false.
//===----------------------------------------------------------------------===//
#include "glue_v2.hpp"

#include <set>
#include <unordered_map>

namespace glue_v2 {

namespace {

constexpr const char *SCAN_FILE_TYPE = "STRUCT(filename VARCHAR, column_values MAP(VARCHAR, VARCHAR))";

struct ScanFile {
	std::string path;
	//! The partition values by partition key; nullopt is NULL
	std::vector<std::pair<std::string, std::optional<std::string>>> column_values;
};

//! The partitions to scan; the filters pushed into the scan narrow them down
//! before their files are listed
struct ScanData {
	HiveScanInfo info;
};

struct ScanState {
	std::vector<ScanFile> files;
	idx_t next = 0;
};

std::vector<ScanFile> ListFiles(Context &context, const HiveScanInfo &info);

void ScanInitGlobal(TableFunction::InitGlobalInput &input) {
	ScanState state;
	state.files = ListFiles(input.GetContext(), input.GetBindData<ScanData>().info);
	input.SetGlobalState<ScanState>(std::move(state));
}

void ScanExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<ScanState>();
	auto &factory = input.GetContext().GetFactory();
	auto chunk = input.GetOutputChunk();
	auto files = chunk.GetVector(0);
	auto count = std::min<idx_t>(state.files.size() - state.next, chunk.GetCapacity());
	files.SetSize(count);
	auto varchar = factory.ParseType("VARCHAR");
	for (idx_t row = 0; row < count; row++) {
		auto &file = state.files[state.next++];
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("filename", Value::Create(factory, varchar_t(file.path)));
		if (file.column_values.empty()) {
			fields.emplace_back("column_values",
			                    Value::CreateNull(factory, factory.ParseType("MAP(VARCHAR, VARCHAR)")));
		} else {
			std::vector<std::pair<Value, Value>> values;
			for (auto &entry : file.column_values) {
				values.emplace_back(Value::Create(factory, varchar_t(entry.first)),
				                    entry.second ? Value::Create(factory, varchar_t(*entry.second))
				                                 : Value::CreateNull(factory, varchar));
			}
			fields.emplace_back("column_values", Value::CreateMap(factory, values));
		}
		files.SetValue(row, Value::CreateStruct(factory, fields));
	}
}

//===--------------------------------------------------------------------===//
// Partition pruning: a filter on the partition keys drops the partitions whose
// values prove it false, so that their directories are never listed.
//===--------------------------------------------------------------------===//
enum class Truth : uint8_t { IS_FALSE, IS_TRUE, UNKNOWN };

//! Compares a partition value with a constant in the type of the constant: <0,
//! 0 or >0, nullopt when unknown
std::optional<int> ComparePartitionValue(Factory &factory, const std::string &text, const Value &constant,
                                         bool ordered) {
	auto type = constant.GetLogicalType();
	try {
		auto value = Value::Create(factory, varchar_t(text)).Cast(factory, type);
		switch (type.GetTypeId()) {
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::USMALLINT:
		case LogicalTypeId::UINTEGER: {
			auto bigint = factory.ParseType("BIGINT");
			auto left = value.Cast(factory, bigint).Get<int64_t>();
			auto right = constant.Cast(factory, bigint).Get<int64_t>();
			return left < right ? -1 : (left > right ? 1 : 0);
		}
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
		case LogicalTypeId::DECIMAL: {
			auto dbl = factory.ParseType("DOUBLE");
			auto left = value.Cast(factory, dbl).Get<double>();
			auto right = constant.Cast(factory, dbl).Get<double>();
			return left < right ? -1 : (left > right ? 1 : 0);
		}
		case LogicalTypeId::VARCHAR:
		case LogicalTypeId::DATE:
		case LogicalTypeId::TIMESTAMP:
			// the text of these orders as they do
			return value.ToText().compare(constant.ToText());
		default:
			if (ordered) {
				return std::nullopt;
			}
			return value.ToText() == constant.ToText() ? 0 : 1;
		}
	} catch (std::exception &) {
		// a value that does not cast decides nothing: the reader reports it
		return std::nullopt;
	}
}

Truth Not(Truth truth) {
	return truth == Truth::UNKNOWN ? truth : (truth == Truth::IS_TRUE ? Truth::IS_FALSE : Truth::IS_TRUE);
}

//! The partition key a filter operand reads, or -1
int64_t PartitionKeyOf(TableFunction::FilterPushdownInput &input, const ScanData &data, const Expression &operand) {
	if (operand.GetType() != ExpressionType::BOUND_COLUMN_REF) {
		return -1;
	}
	auto column = input.GetColumnIndex(operand.GetColumnIndex());
	if (column >= data.info.names.size()) {
		return -1;
	}
	for (idx_t k = 0; k < data.info.partition_keys.size(); k++) {
		if (CIEquals(data.info.partition_keys[k], data.info.names[column])) {
			return static_cast<int64_t>(k);
		}
	}
	return -1;
}

Truth EvaluateComparison(ExpressionType type, int compared) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return compared == 0 ? Truth::IS_TRUE : Truth::IS_FALSE;
	case ExpressionType::COMPARE_NOTEQUAL:
		return compared != 0 ? Truth::IS_TRUE : Truth::IS_FALSE;
	case ExpressionType::COMPARE_LESSTHAN:
		return compared < 0 ? Truth::IS_TRUE : Truth::IS_FALSE;
	case ExpressionType::COMPARE_GREATERTHAN:
		return compared > 0 ? Truth::IS_TRUE : Truth::IS_FALSE;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return compared <= 0 ? Truth::IS_TRUE : Truth::IS_FALSE;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return compared >= 0 ? Truth::IS_TRUE : Truth::IS_FALSE;
	default:
		return Truth::UNKNOWN;
	}
}

ExpressionType Flip(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_LESSTHAN:
		return ExpressionType::COMPARE_GREATERTHAN;
	case ExpressionType::COMPARE_GREATERTHAN:
		return ExpressionType::COMPARE_LESSTHAN;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ExpressionType::COMPARE_LESSTHANOREQUALTO;
	default:
		return type;
	}
}

//! Whether a filter holds for a partition. A NULL result counts as false: the
//! filter drops the row either way
Truth EvaluateFilter(TableFunction::FilterPushdownInput &input, const ScanData &data,
                     const GluePartitionInfo &partition, const Expression &filter) {
	auto &factory = input.GetContext().GetFactory();
	auto type = filter.GetType();
	switch (type) {
	case ExpressionType::CONJUNCTION_AND:
	case ExpressionType::CONJUNCTION_OR: {
		bool is_and = type == ExpressionType::CONJUNCTION_AND;
		auto result = is_and ? Truth::IS_TRUE : Truth::IS_FALSE;
		for (idx_t i = 0; i < filter.GetChildCount(); i++) {
			auto child = EvaluateFilter(input, data, partition, filter.GetChild(i));
			if (child == (is_and ? Truth::IS_FALSE : Truth::IS_TRUE)) {
				return child;
			}
			if (child == Truth::UNKNOWN) {
				result = Truth::UNKNOWN;
			}
		}
		return result;
	}
	case ExpressionType::OPERATOR_IS_NULL:
	case ExpressionType::OPERATOR_IS_NOT_NULL: {
		auto key = PartitionKeyOf(input, data, filter.GetChild(0));
		if (key < 0) {
			return Truth::UNKNOWN;
		}
		bool is_null = partition.values[key] == HIVE_DEFAULT_PARTITION;
		return is_null == (type == ExpressionType::OPERATOR_IS_NULL) ? Truth::IS_TRUE : Truth::IS_FALSE;
	}
	case ExpressionType::COMPARE_IN:
	case ExpressionType::COMPARE_NOT_IN: {
		auto key = PartitionKeyOf(input, data, filter.GetChild(0));
		if (key < 0) {
			return Truth::UNKNOWN;
		}
		if (partition.values[key] == HIVE_DEFAULT_PARTITION) {
			return Truth::IS_FALSE;
		}
		auto result = Truth::IS_FALSE;
		for (idx_t i = 1; i < filter.GetChildCount(); i++) {
			auto candidate = filter.GetChild(i);
			if (candidate.GetType() != ExpressionType::VALUE_CONSTANT) {
				return Truth::UNKNOWN;
			}
			auto constant = candidate.GetConstantValue();
			if (constant.IsNull()) {
				result = Truth::UNKNOWN;
				continue;
			}
			auto compared = ComparePartitionValue(factory, partition.values[key], constant, false);
			if (!compared) {
				result = Truth::UNKNOWN;
			} else if (*compared == 0) {
				result = Truth::IS_TRUE;
				break;
			}
		}
		return type == ExpressionType::COMPARE_IN ? result : Not(result);
	}
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
		auto left = filter.GetChild(0);
		auto right = filter.GetChild(1);
		if (left.GetType() == ExpressionType::VALUE_CONSTANT) {
			std::swap(left, right);
			type = Flip(type);
		}
		auto key = PartitionKeyOf(input, data, left);
		if (key < 0 || right.GetType() != ExpressionType::VALUE_CONSTANT) {
			return Truth::UNKNOWN;
		}
		auto constant = right.GetConstantValue();
		if (partition.values[key] == HIVE_DEFAULT_PARTITION || constant.IsNull()) {
			return Truth::IS_FALSE;
		}
		bool ordered = type != ExpressionType::COMPARE_EQUAL && type != ExpressionType::COMPARE_NOTEQUAL;
		auto compared = ComparePartitionValue(factory, partition.values[key], constant, ordered);
		return compared ? EvaluateComparison(type, *compared) : Truth::UNKNOWN;
	}
	default:
		return Truth::UNKNOWN;
	}
}

void ScanFilterPushdown(TableFunction::FilterPushdownInput &input) {
	auto &data = input.GetBindData<ScanData>();
	if (data.info.partition_keys.empty()) {
		return;
	}
	std::vector<GluePartitionInfo> kept;
	for (auto &partition : data.info.partitions) {
		bool keep = partition.values.size() == data.info.partition_keys.size();
		if (!keep) {
			kept.push_back(std::move(partition));
			continue;
		}
		for (idx_t i = 0; i < input.GetFilterCount() && keep; i++) {
			keep = EvaluateFilter(input, data, partition, input.GetFilter(i)) != Truth::IS_FALSE;
		}
		if (keep) {
			kept.push_back(std::move(partition));
		}
	}
	// the reader still applies every filter to the rows of the partitions that
	// are kept
	data.info.partitions = std::move(kept);
}

std::string FileName(const std::string &path) {
	auto slash = path.find_last_of('/');
	return slash == std::string::npos ? path : path.substr(slash + 1);
}

std::vector<std::string> ListDataFiles(Context &context, const std::string &location) {
	std::vector<std::string> result;
	auto directory = RTrimSlash(location);
	if (directory.empty()) {
		return result;
	}
	for (auto &file : GlobFiles(context, directory + "/*")) {
		if (!IsHiddenHiveName(FileName(file))) {
			result.push_back(file);
		}
	}
	return result;
}

idx_t ListingThreshold(Context &context) {
	auto setting = context.GetConfig().TryGetOption("hive_partition_listing_threshold");
	if (setting && !setting->value.IsNull()) {
		return setting->value.Get<uint64_t>();
	}
	return 10;
}

std::vector<ScanFile> ListFiles(Context &context, const HiveScanInfo &info) {
	std::vector<ScanFile> result;
	auto root = RTrimSlash(info.root_location);
	if (info.partition_keys.empty()) {
		if (root.empty()) {
			throw InvalidInputException("Hive table '" + info.description + "' has no location");
		}
		for (auto &file : ListDataFiles(context, root)) {
			result.push_back(ScanFile {file, {}});
		}
		return result;
	}
	auto make_file = [&](const std::string &path, const GluePartitionInfo &partition) {
		ScanFile file;
		file.path = path;
		for (idx_t k = 0; k < info.partition_keys.size(); k++) {
			auto &value = partition.values[k];
			file.column_values.emplace_back(info.partition_keys[k], value == HIVE_DEFAULT_PARTITION
			                                                            ? std::optional<std::string>()
			                                                            : std::optional<std::string>(value));
		}
		return file;
	};
	std::vector<idx_t> below_root;
	std::vector<idx_t> elsewhere;
	for (idx_t i = 0; i < info.partitions.size(); i++) {
		auto &partition = info.partitions[i];
		if (partition.values.size() != info.partition_keys.size()) {
			throw InvalidInputException("Partition [" + Join(partition.values, ", ") + "] of Hive table '" +
			                            info.description + "' has " + std::to_string(partition.values.size()) +
			                            " values but the table has " + std::to_string(info.partition_keys.size()) +
			                            " partition keys");
		}
		auto location = RTrimSlash(partition.location);
		if (!root.empty() && location.size() > root.size() + 1 && StartsWith(location, root + "/")) {
			below_root.push_back(i);
		} else {
			elsewhere.push_back(i);
		}
	}
	std::set<std::string> listed;
	if (!below_root.empty() && below_root.size() >= ListingThreshold(context)) {
		// one recursive listing of the root, the files matched to the deepest partition directory they lie in
		std::unordered_map<std::string, idx_t> by_location;
		for (auto index : below_root) {
			by_location.emplace(RTrimSlash(info.partitions[index].location), index);
		}
		auto prefix = root + "/";
		for (auto &file : GlobFiles(context, root + "/**")) {
			if (!StartsWith(file, prefix)) {
				continue;
			}
			bool hidden = false;
			for (auto &component : Split(file.substr(prefix.size()), '/')) {
				hidden = hidden || IsHiddenHiveName(component);
			}
			if (hidden) {
				continue;
			}
			auto directory = file.substr(0, file.find_last_of('/'));
			while (directory.size() > root.size()) {
				auto entry = by_location.find(directory);
				if (entry != by_location.end()) {
					if (listed.insert(file).second) {
						result.push_back(make_file(file, info.partitions[entry->second]));
					}
					break;
				}
				directory = directory.substr(0, directory.find_last_of('/'));
			}
		}
	} else {
		elsewhere.insert(elsewhere.begin(), below_root.begin(), below_root.end());
	}
	for (auto index : elsewhere) {
		auto &partition = info.partitions[index];
		for (auto &file : ListDataFiles(context, partition.location)) {
			if (listed.insert(file).second) {
				result.push_back(make_file(file, partition));
			}
		}
	}
	return result;
}

template <class INPUT>
void BindHiveScanInternal(INPUT &input, const HiveScanInfo &info) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto varchar = factory.ParseType("VARCHAR");
	ScanData data;
	data.info = info;
	// the files are listed when the scan starts, after the filters narrowed down
	// the partitions
	input.SetCardinality(std::max<idx_t>(info.partitions.size(), 1) * 1000, false);
	// The columns are read through the `schema` option, keyed by the name of the
	// column in the file. Parquet, Avro and JSON files name their columns; Hive
	// CSV files carry no header, so the `names` option names their columns by
	// position. The partition keys are not in the files: they are column values.
	auto is_csv = info.file_format == HiveFileFormat::CSV;
	std::vector<Value> csv_names;
	std::vector<std::pair<Value, Value>> schema;
	for (idx_t i = 0; i < info.names.size(); i++) {
		bool is_partition_key = false;
		for (auto &key : info.partition_keys) {
			is_partition_key = is_partition_key || CIEquals(key, info.names[i]);
		}
		if (is_csv && !is_partition_key) {
			csv_names.push_back(Value::Create(factory, varchar_t(info.names[i])));
		}
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("name", Value::Create(factory, varchar_t(info.names[i])));
		fields.emplace_back("type", Value::Create(factory, varchar_t(info.types[i])));
		fields.emplace_back("default_value", Value::CreateNull(factory, varchar));
		schema.emplace_back(Value::Create(factory, varchar_t(info.names[i])), Value::CreateStruct(factory, fields));
	}
	input.SetReaderOption("schema", Value::CreateMap(factory, schema));
	if (is_csv) {
		if (!csv_names.empty()) {
			input.SetReaderOption("names", Value::CreateList(factory, csv_names));
		}
		input.SetReaderOption("header", Value::Create(factory, info.header));
		input.SetReaderOption("delim", Value::Create(factory, varchar_t(info.delimiter)));
		input.SetReaderOption("quote", Value::Create(factory, varchar_t(info.quote)));
		input.SetReaderOption("escape", Value::Create(factory, varchar_t(info.escape)));
		// the file columns are read as text and cast to the table types
		input.SetReaderOption("all_varchar", Value::Create(factory, true));
		// a quoted empty field is an empty string, not NULL, as Hive reads it
		input.SetReaderOption("allow_quoted_nulls", Value::Create(factory, false));
		input.SetReaderOption("null_padding", Value::Create(factory, true));
		// a row with fewer fields is padded, and a quoted field can span lines: the
		// parallel scanner of one file supports only one of the two
		input.SetReaderOption("parallel", Value::Create(factory, false));
	} else if (info.file_format == HiveFileFormat::JSON) {
		input.SetReaderOption("format", Value::Create(factory, varchar_t("newline_delimited")));
	}
	// the partition values come from the partitions, not from the paths
	input.SetReaderOption("hive_partitioning", Value::Create(factory, false));
	// without files the columns still come from the schema: allow_empty is not needed, and would list the files
	// to find out whether there are any before the filters narrow them down
	input.template SetBindData<ScanData>(std::move(data));
}

} // namespace

bool IsHiddenHiveName(const std::string &name) {
	return name.empty() || name[0] == '_' || name[0] == '.';
}

std::vector<std::string> GlobFiles(Context &context, const std::string &pattern) {
	return context.GetFileSystem().Glob(pattern);
}

TableFunction MakeHiveScanFunction(Factory &factory, const std::string &name, HiveFileFormat format) {
	static constexpr const char *READERS[] = {"read_parquet", "read_csv", "read_json", "read_avro"};
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.SetFileReader(READERS[static_cast<uint8_t>(format)], factory.ParseType(SCAN_FILE_TYPE));
	function.SetInitGlobalCallback(ScanInitGlobal);
	function.SetExecCallback(ScanExec);
	function.SetFilterPushdownCallback(ScanFilterPushdown);
	return function;
}

void BindHiveScan(TableFunction::BindInput &input, const HiveScanInfo &info) {
	BindHiveScanInternal(input, info);
}

void BindHiveScan(VirtualTableEntry::ScanBindInput &input, const HiveScanInfo &info) {
	BindHiveScanInternal(input, info);
}

//===--------------------------------------------------------------------===//
// hive_scan('s3://root', schema := {...}, partitions := [...], ...): a Hive
// table without a catalog. It is replaced by the internal scan of its format.
//===--------------------------------------------------------------------===//
namespace {

constexpr const char *HIVE_SCAN_OPTIONS[] = {"schema", "partition_keys", "partitions", "format",
                                             "delim",  "quote",          "escape",     "header"};

void AddHiveScanSignature(FunctionSignature &signature, Factory &factory) {
	signature.AddParameter(factory.ParseType("VARCHAR"));
	auto any = factory.CreateType(LogicalTypeId::ANY);
	signature.AddTypedKwarg("options", "schema", any);
	signature.AddTypedKwarg("options", "partition_keys", factory.ParseType("VARCHAR[]"));
	signature.AddTypedKwarg("options", "partitions", any);
	signature.AddTypedKwarg("options", "format", factory.ParseType("VARCHAR"));
	signature.AddTypedKwarg("options", "delim", factory.ParseType("VARCHAR"));
	signature.AddTypedKwarg("options", "quote", factory.ParseType("VARCHAR"));
	signature.AddTypedKwarg("options", "escape", factory.ParseType("VARCHAR"));
	signature.AddTypedKwarg("options", "header", factory.ParseType("BOOLEAN"));
}

std::optional<Value> NamedArgument(FunctionBindInput &input, const std::string &name) {
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		if (CIEquals(input.GetArgName(i), name)) {
			return input.GetConstantArgument(i);
		}
	}
	return std::nullopt;
}

void HiveScanBindReplace(TableFunction::BindReplaceInput &input) {
	LoadRequiredExtensions(input.GetContext());
	auto format = NamedArgument(input, "format");
	auto file_format =
	    format && !format->IsNull() ? HiveFileFormatFromString(format->ToText()) : HiveFileFormat::PARQUET;
	auto root = input.GetConstantArgument(0);
	std::string arguments = root.ToSQLString();
	for (auto option : HIVE_SCAN_OPTIONS) {
		if (std::string(option) == "format") {
			continue;
		}
		auto value = NamedArgument(input, option);
		if (value) {
			arguments += std::string(", ") + option + " := " + value->ToSQLString();
		}
	}
	input.ReplaceWithQuery("SELECT * FROM __hive_scan_" + HiveFileFormatToString(file_format) + "(" + arguments + ")");
}

void HiveScanUnreachableBind(TableFunction::BindInput &) {
	throw InternalException("hive_scan is replaced by a query before it is bound");
}

void HiveScanUnreachableExec(TableFunction::ExecInput &) {
}

void ParseSchema(HiveScanInfo &info, const Value &schema) {
	if (schema.IsNull() || schema.GetLogicalType().GetTypeId() != LogicalTypeId::STRUCT) {
		throw BinderException("hive_scan: 'schema' must be a struct of column name to type, e.g. "
		                      "{id: 'INTEGER', dt: 'VARCHAR'}");
	}
	auto type = schema.GetLogicalType();
	for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
		auto child = schema.GetChild(i);
		if (child.IsNull()) {
			throw BinderException("hive_scan: no type given for column '" + type.GetStructChildName(i) + "'");
		}
		info.names.push_back(type.GetStructChildName(i));
		info.types.push_back(child.ToText());
	}
	if (info.names.empty()) {
		throw BinderException("hive_scan: 'schema' must name at least one column");
	}
}

void ParsePartitions(HiveScanInfo &info, const Value &partitions) {
	if (partitions.IsNull() || partitions.GetLogicalType().GetTypeId() != LogicalTypeId::LIST) {
		throw BinderException("hive_scan: 'partitions' must be a list of structs, one per partition: "
		                      "the partition "
		                      "columns with their values and optionally 'location'");
	}
	for (idx_t p = 0; p < partitions.GetChildCount(); p++) {
		auto partition_value = partitions.GetChild(p);
		if (partition_value.IsNull() || partition_value.GetLogicalType().GetTypeId() != LogicalTypeId::STRUCT) {
			throw BinderException("hive_scan: every entry of 'partitions' must be a struct");
		}
		auto type = partition_value.GetLogicalType();
		if (info.partition_keys.empty()) {
			for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
				if (!CIEquals(type.GetStructChildName(i), "location")) {
					info.partition_keys.push_back(type.GetStructChildName(i));
				}
			}
		}
		GluePartitionInfo partition;
		partition.values.resize(info.partition_keys.size());
		std::vector<bool> seen(info.partition_keys.size(), false);
		for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
			auto field_name = type.GetStructChildName(i);
			auto value = partition_value.GetChild(i);
			if (CIEquals(field_name, "location")) {
				if (!value.IsNull()) {
					partition.location = RTrimSlash(value.ToText());
				}
				continue;
			}
			idx_t key_index = info.partition_keys.size();
			for (idx_t k = 0; k < info.partition_keys.size(); k++) {
				if (CIEquals(info.partition_keys[k], field_name)) {
					key_index = k;
				}
			}
			if (key_index == info.partition_keys.size()) {
				throw BinderException(
				    "hive_scan: '" + field_name +
				    "' is not a partition key, the partition keys are: " + Join(info.partition_keys, ", "));
			}
			seen[key_index] = true;
			partition.values[key_index] = value.IsNull() ? std::string(HIVE_DEFAULT_PARTITION) : value.ToText();
		}
		for (idx_t k = 0; k < info.partition_keys.size(); k++) {
			if (!seen[k]) {
				throw BinderException("hive_scan: partition " + std::to_string(info.partitions.size() + 1) +
				                      " has no value for partition key '" + info.partition_keys[k] + "'");
			}
		}
		if (partition.location.empty()) {
			partition.location =
			    HiveDefaultPartitionLocation(info.root_location, info.partition_keys, partition.values);
		}
		info.partitions.push_back(std::move(partition));
	}
}

void InternalHiveScanBind(TableFunction::BindInput &input, HiveFileFormat file_format) {
	HiveScanInfo info;
	info.file_format = file_format;
	auto root = input.GetConstantArgument(0);
	info.root_location = root.IsNull() ? std::string() : RTrimSlash(root.ToText());
	info.description = info.root_location;
	if (info.root_location.empty()) {
		throw BinderException("hive_scan: the root location must not be empty");
	}
	std::optional<Value> schema, partition_keys, partitions;
	for (idx_t i = 1; i < input.GetArgCount(); i++) {
		auto name = Lower(input.GetArgName(i));
		auto value = input.GetConstantArgument(i);
		if (name == "schema") {
			schema = std::move(value);
		} else if (name == "partition_keys") {
			partition_keys = std::move(value);
		} else if (name == "partitions") {
			partitions = std::move(value);
		} else if (name == "delim" && !value.IsNull()) {
			info.delimiter = value.ToText();
		} else if (name == "quote" && !value.IsNull()) {
			info.quote = value.ToText();
		} else if (name == "escape" && !value.IsNull()) {
			info.escape = value.ToText();
		} else if (name == "header" && !value.IsNull()) {
			info.header = value.Get<bool>();
		}
	}
	if (!schema) {
		throw BinderException("hive_scan requires the table schema: "
		                      "hive_scan('s3://...', schema := {id: 'INTEGER', "
		                      "dt: 'VARCHAR'})");
	}
	ParseSchema(info, *schema);
	if (partition_keys) {
		if (partition_keys->IsNull()) {
			throw BinderException("hive_scan: 'partition_keys' must be a list of column names");
		}
		for (idx_t i = 0; i < partition_keys->GetChildCount(); i++) {
			info.partition_keys.push_back(partition_keys->GetChild(i).ToText());
		}
	}
	if (partitions) {
		ParsePartitions(info, *partitions);
	}
	for (auto &key : info.partition_keys) {
		bool found = false;
		for (auto &column : info.names) {
			found = found || CIEquals(column, key);
		}
		if (!found) {
			throw BinderException("hive_scan: partition key '" + key + "' is not a column of the schema");
		}
	}
	BindHiveScan(input, info);
}

template <HiveFileFormat FORMAT>
void InternalHiveScanBind(TableFunction::BindInput &input) {
	InternalHiveScanBind(input, FORMAT);
}

TableFunction::BindCallback InternalHiveScanBindCallback(HiveFileFormat format) {
	switch (format) {
	case HiveFileFormat::CSV:
		return InternalHiveScanBind<HiveFileFormat::CSV>;
	case HiveFileFormat::JSON:
		return InternalHiveScanBind<HiveFileFormat::JSON>;
	case HiveFileFormat::AVRO:
		return InternalHiveScanBind<HiveFileFormat::AVRO>;
	default:
		return InternalHiveScanBind<HiveFileFormat::PARQUET>;
	}
}

} // namespace

void RegisterHiveScan(Extension &extension, Factory &factory) {
	auto hive_scan = TableFunction::Create(factory);
	hive_scan.SetName("hive_scan");
	hive_scan.WithSignature([&](FunctionSignature &signature) { AddHiveScanSignature(signature, factory); });
	hive_scan.SetBindReplaceCallback(HiveScanBindReplace);
	hive_scan.SetBindCallback(HiveScanUnreachableBind);
	hive_scan.SetExecCallback(HiveScanUnreachableExec);
	extension.Register(hive_scan);

	for (auto format : {HiveFileFormat::PARQUET, HiveFileFormat::CSV, HiveFileFormat::JSON, HiveFileFormat::AVRO}) {
		try {
			auto scan = MakeHiveScanFunction(factory, "__hive_scan_" + HiveFileFormatToString(format), format);
			scan.WithSignature([&](FunctionSignature &signature) { AddHiveScanSignature(signature, factory); });
			scan.SetBindCallback(InternalHiveScanBindCallback(format));
			extension.Register(scan);
		} catch (std::exception &) {
			// read_avro is missing without the avro extension: hive_scan then cannot
			// read Avro files
			if (format != HiveFileFormat::AVRO) {
				throw;
			}
		}
	}
}

} // namespace glue_v2
