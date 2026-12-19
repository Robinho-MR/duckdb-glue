//===----------------------------------------------------------------------===//
// Table functions on the tables of an attached Glue catalog: the Glue
// definition (glue_get_table_response), the partitions (glue_partitions), and
// the partition DDL (glue_add_partition, ..., glue_alter_table, which the
// glue_hive_ddl grammar extension turns ALTER TABLE ... PARTITION into).
//===----------------------------------------------------------------------===//
#include "glue_v2.hpp"

namespace glue_v2 {

namespace {

std::string ArgumentText(FunctionBindInput &input, idx_t index, const std::string &function_name) {
	auto value = input.GetConstantArgument(index);
	if (value.IsNull()) {
		throw BinderException(function_name + ": the table name must not be NULL");
	}
	return value.ToText();
}

std::optional<Value> NamedArgument(FunctionBindInput &input, const std::string &name) {
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		if (CIEquals(input.GetArgName(i), name)) {
			return input.GetConstantArgument(i);
		}
	}
	return std::nullopt;
}

GlueTableTarget ResolveHiveTable(Context &context, const std::string &function_name, const std::string &name,
                                 bool require_partitions = true) {
	auto target = ResolveGlueTable(context, function_name, name);
	if (target.table.GetFormat() != GlueTableFormat::HIVE) {
		throw NotImplementedException(function_name + " only works on Hive tables, '" + target.table.QualifiedName() +
		                              "' is a " + target.table.GetFormatName() + " table");
	}
	if (require_partitions && target.table.partition_keys.empty()) {
		throw InvalidInputException("Table '" + target.table.QualifiedName() + "' is not partitioned");
	}
	return target;
}

std::string DescribeKeys(const GlueTableTarget &target) {
	std::vector<std::string> names;
	for (auto &key : target.table.partition_keys) {
		names.push_back(key.name);
	}
	return Join(names, ", ");
}

//! The partition values, in partition key order, of (key, value) pairs; nullopt values are the default partition
std::vector<std::string> PartitionValues(Context &context, const std::string &function_name,
                                         const GlueTableTarget &target,
                                         const std::vector<std::pair<std::string, std::optional<Value>>> &pairs) {
	auto &factory = context.GetFactory();
	auto &keys = target.table.partition_keys;
	std::vector<std::string> result(keys.size());
	std::vector<bool> seen(keys.size(), false);
	for (auto &pair : pairs) {
		idx_t key_index = keys.size();
		for (idx_t k = 0; k < keys.size(); k++) {
			if (CIEquals(keys[k].name, pair.first)) {
				key_index = k;
			}
		}
		if (key_index == keys.size()) {
			throw BinderException("'" + pair.first + "' is not a partition key of table '" +
			                      target.table.QualifiedName() + "', the partition keys are: " + DescribeKeys(target));
		}
		if (seen[key_index]) {
			throw BinderException("Partition key '" + keys[key_index].name + "' is given twice");
		}
		seen[key_index] = true;
		if (!pair.second || pair.second->IsNull()) {
			result[key_index] = HIVE_DEFAULT_PARTITION;
			continue;
		}
		// stored the way the partition key type renders the value
		auto key_type = factory.ParseType(GlueTypeToDuckDB(keys[key_index].type));
		result[key_index] = pair.second->Cast(factory, key_type).ToText();
	}
	for (idx_t k = 0; k < keys.size(); k++) {
		if (!seen[k]) {
			throw BinderException(function_name + ": the partition must name every partition key of table '" +
			                      target.table.QualifiedName() + "' (" + DescribeKeys(target) + "), '" + keys[k].name +
			                      "' is missing");
		}
	}
	return result;
}

//! A partition given as a struct {key: value, ...}
std::vector<std::string> ParsePartitionSpec(Context &context, const std::string &function_name,
                                            const GlueTableTarget &target, const Value &spec) {
	if (spec.IsNull() || spec.GetLogicalType().GetTypeId() != LogicalTypeId::STRUCT) {
		throw BinderException(function_name + " expects the partition as a struct of the partition keys of table '" +
		                      target.table.QualifiedName() + "': {" + DescribeKeys(target) + "}");
	}
	auto type = spec.GetLogicalType();
	std::vector<std::pair<std::string, std::optional<Value>>> pairs;
	for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
		pairs.emplace_back(type.GetStructChildName(i), spec.GetChild(i));
	}
	return PartitionValues(context, function_name, target, pairs);
}

//! A partition given as a list of {key, value} structs
std::vector<std::string> ParsePartitionPairs(Context &context, const std::string &function_name,
                                             const GlueTableTarget &target, const std::optional<Value> &pairs_value) {
	if (!pairs_value || pairs_value->IsNull() || pairs_value->GetLogicalType().GetTypeId() != LogicalTypeId::LIST) {
		throw BinderException(function_name + ": a partition must be given as a list of {key, value} structs");
	}
	std::vector<std::pair<std::string, std::optional<Value>>> pairs;
	for (idx_t i = 0; i < pairs_value->GetChildCount(); i++) {
		auto entry = pairs_value->GetChild(i);
		auto key = StructGet(entry, "key");
		if (!key) {
			throw BinderException(function_name + ": a partition must be given as a list of {key, value} structs");
		}
		if (key->IsNull()) {
			throw BinderException(function_name + ": a partition entry needs a key");
		}
		pairs.emplace_back(key->ToText(), StructGet(entry, "value"));
	}
	return PartitionValues(context, function_name, target, pairs);
}

std::string DefaultPartitionLocation(const GlueTableTarget &target, const std::vector<std::string> &values) {
	if (RTrimSlash(target.table.location).empty()) {
		throw InvalidInputException("Table '" + target.table.QualifiedName() +
		                            "' has no location in Glue, provide the partition location explicitly");
	}
	std::vector<std::string> keys;
	for (auto &key : target.table.partition_keys) {
		keys.push_back(key.name);
	}
	return HiveDefaultPartitionLocation(target.table.location, keys, values);
}

std::string ParseLocation(const std::string &function_name, const GlueTableTarget &target,
                          const std::optional<Value> &location) {
	if (!location || location->IsNull()) {
		throw BinderException(function_name + ": the location must not be NULL");
	}
	auto result = RTrimSlash(location->ToText());
	if (result.empty()) {
		throw BinderException(function_name + ": the location must not be empty");
	}
	auto lower = Lower(result);
	if (!StartsWith(lower, "s3://") && !StartsWith(lower, "s3a://")) {
		throw BinderException(function_name + ": the location must be an S3 location (s3://...), got '" + result + "'");
	}
	return result;
}

//===--------------------------------------------------------------------===//
// glue_get_table_response / glue_partitions: replaced by a query of the values
//===--------------------------------------------------------------------===//
std::string ColumnsLiteral(const std::vector<GlueColumn> &columns) {
	std::string entries;
	for (auto &column : columns) {
		entries += (entries.empty() ? "" : ", ") + std::string("{'name': ") + SQLString(column.name) +
		           ", 'type': " + SQLString(column.type) +
		           ", 'comment': " + (column.comment.empty() ? "NULL" : SQLString(column.comment)) + "}";
	}
	return "[" + entries + "]::STRUCT(name VARCHAR, type VARCHAR, comment VARCHAR)[]";
}

std::string MapLiteral(const std::map<std::string, std::string> &map) {
	std::string entries;
	for (auto &entry : map) {
		entries += (entries.empty() ? "" : ", ") + SQLString(entry.first) + ": " + SQLString(entry.second);
	}
	return "MAP {" + entries + "}::MAP(VARCHAR, VARCHAR)";
}

void GetTableResponseBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto name = ArgumentText(input, 0, "glue_get_table_response");
	if (ParseQualifiedName(name).size() != 3) {
		throw BinderException("glue_get_table_response expects a fully qualified table name: "
		                      "'<catalog>.<schema>.<table>', got '" +
		                      name + "'");
	}
	auto target = ResolveGlueTable(context, "glue_get_table_response", name);
	auto &table = target.table;
	input.ReplaceWithQuery("SELECT " + SQLString(table.database_name) + " AS database_name, " + SQLString(table.name) +
	                       " AS table_name, " + SQLString(GlueTableFormatToString(table.GetFormat())) +
	                       " AS table_type, " + SQLString(table.glue_table_type) + " AS glue_table_type, " +
	                       SQLString(table.location) + " AS location, " + SQLString(table.serde_library) +
	                       " AS serde_library, " + ColumnsLiteral(table.columns) + " AS columns, " +
	                       ColumnsLiteral(table.partition_keys) + " AS partition_keys, " +
	                       MapLiteral(table.parameters) + " AS parameters, " + MapLiteral(table.serde_parameters) +
	                       " AS serde_parameters, " + SQLString(table.raw_json) + "::JSON::VARIANT AS response");
}

void PartitionsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto target = ResolveHiveTable(context, "glue_partitions", ArgumentText(input, 0, "glue_partitions"));
	auto &keys = target.table.partition_keys;
	auto partitions = target.client->GetPartitions(context, target.table.database_name, target.table.name);
	std::string select;
	for (idx_t k = 0; k < keys.size(); k++) {
		select += "TRY_CAST(c" + std::to_string(k) + " AS " + GlueTypeToDuckDB(keys[k].type) + ") AS " +
		          SQLIdentifier(keys[k].name) + ", ";
	}
	select += "c" + std::to_string(keys.size()) + "::VARCHAR AS location";
	if (partitions.empty()) {
		std::string empty;
		for (idx_t k = 0; k <= keys.size(); k++) {
			empty += (k ? ", " : "") + std::string("NULL::VARCHAR AS c") + std::to_string(k);
		}
		input.ReplaceWithQuery("SELECT " + select + " FROM (SELECT " + empty + ") WHERE false");
		return;
	}
	std::string rows;
	for (auto &partition : partitions) {
		std::string row;
		for (idx_t k = 0; k < keys.size(); k++) {
			auto value = k < partition.values.size() ? partition.values[k] : std::string(HIVE_DEFAULT_PARTITION);
			row += (value == HIVE_DEFAULT_PARTITION ? std::string("NULL") : SQLString(value)) + ", ";
		}
		row += SQLString(partition.location);
		rows += (rows.empty() ? "(" : ", (") + row + ")";
	}
	std::string aliases;
	for (idx_t k = 0; k <= keys.size(); k++) {
		aliases += (k ? ", c" : "c") + std::to_string(k);
	}
	input.ReplaceWithQuery("SELECT " + select + " FROM (VALUES " + rows + ") t(" + aliases + ")");
}

//===--------------------------------------------------------------------===//
// The partition DDL: checked when bound, sent to Glue when executed
//===--------------------------------------------------------------------===//
enum class AlterAction : uint8_t { ADD, DROP, RENAME, SET_PARTITION_LOCATION, SET_TABLE_LOCATION };

struct AlterStep {
	AlterAction action;
	bool if_not_exists = false;
	bool if_exists = false;
	std::vector<std::string> values;
	std::vector<std::string> new_values;
	std::string location;
};

struct AlterData {
	GlueTableTarget target;
	std::vector<AlterStep> steps;
	//! The single-action functions return one row of their own
	std::string function;
};

struct AlterState {
	bool done = false;
};

void AlterInit(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<AlterState>();
}

std::string DescribeAction(AlterAction action) {
	switch (action) {
	case AlterAction::ADD:
		return "add partition";
	case AlterAction::DROP:
		return "drop partition";
	case AlterAction::RENAME:
		return "rename partition";
	case AlterAction::SET_PARTITION_LOCATION:
		return "set partition location";
	case AlterAction::SET_TABLE_LOCATION:
		return "set table location";
	}
	return "unknown";
}

void AlterExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<AlterState>();
	auto &data = input.GetBindData<AlterData>();
	auto chunk = input.GetOutputChunk();
	if (state.done) {
		for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
			chunk.GetVector(c).SetSize(0);
		}
		return;
	}
	state.done = true;
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto &client = *data.target.client;
	auto &database = data.target.table.database_name;
	auto &table = data.target.table.name;
	auto table_name = data.target.table.QualifiedName();
	auto missing = [&](const std::vector<std::string> &values) {
		return CatalogException("Partition [" + Join(values, ", ") + "] does not exist in Glue table '" + table_name +
		                        "'");
	};
	auto exists = [&](const std::vector<std::string> &values) {
		return CatalogException("Partition [" + Join(values, ", ") + "] already exists in Glue table '" + table_name +
		                        "'");
	};
	// Glue has no transactions: check what can fail first, so that a statement failing half way changes nothing
	for (auto &step : data.steps) {
		switch (step.action) {
		case AlterAction::ADD:
			if (!step.if_not_exists && client.GetPartition(context, database, table, step.values)) {
				throw exists(step.values);
			}
			break;
		case AlterAction::DROP:
		case AlterAction::SET_PARTITION_LOCATION:
			if (!step.if_exists && !client.GetPartition(context, database, table, step.values)) {
				throw missing(step.values);
			}
			break;
		case AlterAction::RENAME:
			if (!client.GetPartition(context, database, table, step.values)) {
				throw missing(step.values);
			}
			if (client.GetPartition(context, database, table, step.new_values)) {
				throw exists(step.new_values);
			}
			break;
		case AlterAction::SET_TABLE_LOCATION:
			break;
		}
	}
	std::vector<std::vector<Value>> rows;
	auto varchar = factory.ParseType("VARCHAR");
	auto text = [&](const std::string &value) {
		return value.empty() ? Value::CreateNull(factory, varchar) : Value::Create(factory, varchar_t(value));
	};
	std::vector<GluePartitionInfo> pending_adds;
	auto flush_adds = [&]() {
		client.BatchCreatePartitions(context, database, table, pending_adds);
		pending_adds.clear();
	};
	for (auto &step : data.steps) {
		if (step.action != AlterAction::ADD) {
			flush_adds();
		}
		std::optional<Value> single;
		switch (step.action) {
		case AlterAction::ADD:
			if (data.function == "glue_add_partition") {
				GluePartitionInfo partition {step.values, step.location, ""};
				client.CreatePartition(context, database, table, partition, step.if_not_exists);
			} else {
				pending_adds.push_back(GluePartitionInfo {step.values, step.location, ""});
			}
			single = text(step.location);
			break;
		case AlterAction::DROP: {
			auto dropped = client.DeletePartition(context, database, table, step.values);
			if (!dropped && !step.if_exists && data.function == "glue_drop_partition") {
				throw missing(step.values);
			}
			single = Value::Create(factory, dropped);
			break;
		}
		case AlterAction::RENAME: {
			client.RenamePartition(context, database, table, step.values, step.new_values);
			auto renamed = client.GetPartition(context, database, table, step.new_values);
			single = text(renamed ? renamed->location : std::string());
			break;
		}
		case AlterAction::SET_PARTITION_LOCATION:
			if (client.GetPartition(context, database, table, step.values)) {
				client.SetPartitionLocation(context, database, table, step.values, step.location);
			}
			single = text(step.location);
			break;
		case AlterAction::SET_TABLE_LOCATION:
			client.SetTableLocation(context, database, table, step.location);
			single = text(step.location);
			break;
		}
		std::vector<Value> row;
		if (data.function == "glue_alter_table") {
			row.push_back(text(DescribeAction(step.action)));
			row.push_back(text(Join(step.values, ", ")));
			row.push_back(text(step.location));
		} else {
			row.push_back(std::move(*single));
		}
		rows.push_back(std::move(row));
	}
	flush_adds();
	for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
		auto vector = chunk.GetVector(c);
		vector.SetSize(rows.size());
		for (idx_t r = 0; r < rows.size(); r++) {
			vector.SetValue(r, rows[r][c]);
		}
	}
}

void FinishAlterBind(TableFunction::BindInput &input, AlterData data) {
	auto &factory = input.GetContext().GetFactory();
	input.RegisterDatabaseAccess(data.target.catalog_name, DatabaseAccess::ALTER_CATALOG);
	if (data.function == "glue_alter_table") {
		input.AddResultColumn("action", factory.ParseType("VARCHAR"));
		input.AddResultColumn("partition", factory.ParseType("VARCHAR"));
		input.AddResultColumn("location", factory.ParseType("VARCHAR"));
	} else if (data.function == "glue_drop_partition") {
		input.AddResultColumn("dropped", factory.ParseType("BOOLEAN"));
	} else {
		input.AddResultColumn("location", factory.ParseType("VARCHAR"));
	}
	input.SetBindData<AlterData>(std::move(data));
}

void AddPartitionBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	AlterData data;
	data.function = "glue_add_partition";
	data.target = ResolveHiveTable(context, data.function, ArgumentText(input, 0, data.function));
	AlterStep step;
	step.action = AlterAction::ADD;
	step.values = ParsePartitionSpec(context, data.function, data.target, input.GetConstantArgument(1));
	if (auto location = NamedArgument(input, "location")) {
		step.location = location->IsNull() ? std::string() : RTrimSlash(location->ToText());
		if (step.location.empty()) {
			throw BinderException("glue_add_partition: 'location' must not be empty");
		}
	} else {
		step.location = DefaultPartitionLocation(data.target, step.values);
	}
	if (auto if_not_exists = NamedArgument(input, "if_not_exists")) {
		step.if_not_exists = !if_not_exists->IsNull() && if_not_exists->Get<bool>();
	}
	data.steps.push_back(step);
	FinishAlterBind(input, std::move(data));
}

void DropPartitionBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	AlterData data;
	data.function = "glue_drop_partition";
	data.target = ResolveHiveTable(context, data.function, ArgumentText(input, 0, data.function));
	AlterStep step;
	step.action = AlterAction::DROP;
	step.values = ParsePartitionSpec(context, data.function, data.target, input.GetConstantArgument(1));
	if (auto if_exists = NamedArgument(input, "if_exists")) {
		step.if_exists = !if_exists->IsNull() && if_exists->Get<bool>();
	}
	data.steps.push_back(step);
	FinishAlterBind(input, std::move(data));
}

void RenamePartitionBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	AlterData data;
	data.function = "glue_rename_partition";
	data.target = ResolveHiveTable(context, data.function, ArgumentText(input, 0, data.function));
	AlterStep step;
	step.action = AlterAction::RENAME;
	step.values = ParsePartitionSpec(context, data.function, data.target, input.GetConstantArgument(1));
	step.new_values = ParsePartitionSpec(context, data.function, data.target, input.GetConstantArgument(2));
	data.steps.push_back(step);
	FinishAlterBind(input, std::move(data));
}

void SetPartitionLocationBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	AlterData data;
	data.function = "glue_set_partition_location";
	data.target = ResolveHiveTable(context, data.function, ArgumentText(input, 0, data.function));
	AlterStep step;
	step.action = AlterAction::SET_PARTITION_LOCATION;
	step.values = ParsePartitionSpec(context, data.function, data.target, input.GetConstantArgument(1));
	step.location = ParseLocation(data.function, data.target, input.GetConstantArgument(2));
	data.steps.push_back(step);
	FinishAlterBind(input, std::move(data));
}

void SetTableLocationBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	AlterData data;
	data.function = "glue_set_table_location";
	data.target = ResolveHiveTable(context, data.function, ArgumentText(input, 0, data.function), false);
	AlterStep step;
	step.action = AlterAction::SET_TABLE_LOCATION;
	step.location = ParseLocation(data.function, data.target, input.GetConstantArgument(1));
	data.steps.push_back(step);
	FinishAlterBind(input, std::move(data));
}

void AlterTableBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	AlterData data;
	data.function = "glue_alter_table";
	auto actions = input.GetConstantArgument(1);
	if (actions.IsNull() || actions.GetLogicalType().GetTypeId() != LogicalTypeId::LIST) {
		throw BinderException("glue_alter_table expects a list of actions");
	}
	// table-level actions do not need a partitioned table
	bool needs_partitions = false;
	for (idx_t i = 0; i < actions.GetChildCount(); i++) {
		auto action = StructGet(actions.GetChild(i), "action");
		if (!action || Lower(GetText(*action)) != "set_table_location") {
			needs_partitions = true;
		}
	}
	data.target = ResolveHiveTable(context, data.function, ArgumentText(input, 0, data.function), needs_partitions);
	for (idx_t i = 0; i < actions.GetChildCount(); i++) {
		auto action = actions.GetChild(i);
		if (action.IsNull() || action.GetLogicalType().GetTypeId() != LogicalTypeId::STRUCT) {
			throw BinderException("glue_alter_table: every action must be a struct");
		}
		AlterStep step;
		auto action_name = StructGet(action, "action");
		auto name = action_name ? Lower(GetText(*action_name)) : std::string();
		auto flag = [&](const char *field) {
			auto value = StructGet(action, field);
			return value && !value->IsNull() && value->Get<bool>();
		};
		step.if_not_exists = flag("if_not_exists");
		step.if_exists = flag("if_exists");
		auto partition = StructGet(action, "partition");
		auto location = StructGet(action, "location");
		if (name == "add") {
			step.action = AlterAction::ADD;
			step.values = ParsePartitionPairs(context, "ALTER TABLE ADD PARTITION", data.target, partition);
			step.location = !location || location->IsNull()
			                    ? DefaultPartitionLocation(data.target, step.values)
			                    : ParseLocation("ALTER TABLE ADD PARTITION", data.target, location);
		} else if (name == "drop") {
			step.action = AlterAction::DROP;
			step.values = ParsePartitionPairs(context, "ALTER TABLE DROP PARTITION", data.target, partition);
		} else if (name == "rename") {
			step.action = AlterAction::RENAME;
			step.values = ParsePartitionPairs(context, "ALTER TABLE RENAME PARTITION", data.target, partition);
			step.new_values = ParsePartitionPairs(context, "ALTER TABLE RENAME PARTITION", data.target,
			                                      StructGet(action, "new_partition"));
		} else if (name == "set_partition_location") {
			step.action = AlterAction::SET_PARTITION_LOCATION;
			step.values = ParsePartitionPairs(context, "ALTER TABLE PARTITION SET LOCATION", data.target, partition);
			step.location = ParseLocation("ALTER TABLE PARTITION SET LOCATION", data.target, location);
		} else if (name == "set_table_location") {
			step.action = AlterAction::SET_TABLE_LOCATION;
			step.location = ParseLocation("ALTER TABLE SET LOCATION", data.target, location);
		} else {
			throw BinderException("glue_alter_table: unknown action '" + name + "'");
		}
		data.steps.push_back(std::move(step));
	}
	FinishAlterBind(input, std::move(data));
}

//===--------------------------------------------------------------------===//
// glue_repair_table: registers the partitions found below the table location
// (<key>=<value>/... directories with files) that Glue does not have yet, as
// MSCK REPAIR TABLE does. It never removes partitions.
//===--------------------------------------------------------------------===//
struct RepairData {
	GlueTableTarget target;
	std::vector<LogicalType> types;
};

//! The partitions of the files below `root`, by their values in partition key
//! order
std::map<std::vector<std::string>, std::string> FindPartitionDirectories(Context &context, const std::string &root,
                                                                         const std::vector<GlueColumn> &keys) {
	std::map<std::vector<std::string>, std::string> result;
	auto prefix = root + "/";
	for (auto &file : GlobFiles(context, root + "/**")) {
		if (!StartsWith(file, prefix)) {
			continue;
		}
		auto relative = file.substr(prefix.size());
		auto slash = relative.find_last_of('/');
		if (slash == std::string::npos) {
			continue;
		}
		auto directory = relative.substr(0, slash);
		bool hidden = false;
		for (auto &component : Split(relative, '/')) {
			hidden = hidden || IsHiddenHiveName(component);
		}
		std::vector<std::pair<std::string, std::string>> partition;
		if (hidden || !ParseHivePartitionDirectory(directory, partition) || partition.size() != keys.size()) {
			continue;
		}
		std::vector<std::string> values;
		for (idx_t k = 0; k < keys.size(); k++) {
			if (!CIEquals(partition[k].first, keys[k].name)) {
				break;
			}
			values.push_back(partition[k].second);
		}
		if (values.size() == keys.size()) {
			result.emplace(std::move(values), prefix + directory);
		}
	}
	return result;
}

void RepairBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	RepairData data;
	data.target = ResolveHiveTable(context, "glue_repair_table", ArgumentText(input, 0, "glue_repair_table"));
	if (RTrimSlash(data.target.table.location).empty()) {
		throw InvalidInputException("Table '" + data.target.table.QualifiedName() + "' has no location in Glue");
	}
	input.RegisterDatabaseAccess(data.target.catalog_name, DatabaseAccess::ALTER_CATALOG);
	for (auto &key : data.target.table.partition_keys) {
		data.types.push_back(factory.ParseType(GlueTypeToDuckDB(key.type)));
		input.AddResultColumn(key.name, data.types.back());
	}
	input.SetBindData<RepairData>(std::move(data));
}

void RepairExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<AlterState>();
	auto &data = input.GetBindData<RepairData>();
	auto chunk = input.GetOutputChunk();
	std::vector<GluePartitionInfo> added;
	if (!state.done) {
		state.done = true;
		auto &context = input.GetContext();
		auto &table = data.target.table;
		auto &client = *data.target.client;
		auto found = FindPartitionDirectories(context, RTrimSlash(table.location), table.partition_keys);
		for (auto &partition : client.GetPartitions(context, table.database_name, table.name)) {
			found.erase(partition.values);
		}
		for (auto &entry : found) {
			added.push_back(GluePartitionInfo {entry.first, entry.second, ""});
		}
		client.BatchCreatePartitions(context, table.database_name, table.name, added);
	}
	auto &factory = input.GetContext().GetFactory();
	for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
		auto vector = chunk.GetVector(c);
		vector.SetSize(added.size());
		for (idx_t r = 0; r < added.size(); r++) {
			auto &value = added[r].values[c];
			vector.SetValue(r, value == HIVE_DEFAULT_PARTITION
			                       ? Value::CreateNull(factory, data.types[c])
			                       : Value::Create(factory, varchar_t(value)).Cast(factory, data.types[c]));
		}
	}
}

void UnreachableBind(TableFunction::BindInput &) {
	throw InternalException("The function is replaced by a query before it is bound");
}

void UnreachableExec(TableFunction::ExecInput &) {
}

void RegisterBindReplace(Extension &extension, Factory &factory, const std::string &name,
                         TableFunction::BindReplaceCallback callback) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.WithSignature([&](FunctionSignature &signature) { signature.AddParameter(factory.ParseType("VARCHAR")); });
	function.SetBindReplaceCallback(callback);
	function.SetBindCallback(UnreachableBind);
	function.SetExecCallback(UnreachableExec);
	extension.Register(function);
}

void RegisterAlter(Extension &extension, Factory &factory, const std::string &name, TableFunction::BindCallback bind,
                   const std::vector<std::string> &parameters,
                   const std::vector<std::pair<std::string, std::string>> &named = {}) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.WithSignature([&](FunctionSignature &signature) {
		for (auto &parameter : parameters) {
			signature.AddParameter(parameter == "ANY" ? factory.CreateType(LogicalTypeId::ANY)
			                                          : factory.ParseType(parameter));
		}
		for (auto &option : named) {
			signature.AddTypedKwarg("options", option.first, factory.ParseType(option.second));
		}
	});
	function.SetBindCallback(bind);
	function.SetInitGlobalCallback(AlterInit);
	function.SetExecCallback(AlterExec);
	extension.Register(function);
}

void RegisterRepair(Extension &extension, Factory &factory) {
	auto function = TableFunction::Create(factory);
	function.SetName("glue_repair_table");
	function.WithSignature([&](FunctionSignature &signature) { signature.AddParameter(factory.ParseType("VARCHAR")); });
	function.SetBindCallback(RepairBind);
	function.SetInitGlobalCallback(AlterInit);
	function.SetExecCallback(RepairExec);
	extension.Register(function);
}

} // namespace

void RegisterFunctions(Extension &extension, Factory &factory) {
	RegisterBindReplace(extension, factory, "glue_get_table_response", GetTableResponseBindReplace);
	RegisterBindReplace(extension, factory, "glue_partitions", PartitionsBindReplace);
	RegisterAlter(extension, factory, "glue_add_partition", AddPartitionBind, {"VARCHAR", "ANY"},
	              {{"location", "VARCHAR"}, {"if_not_exists", "BOOLEAN"}});
	RegisterAlter(extension, factory, "glue_drop_partition", DropPartitionBind, {"VARCHAR", "ANY"},
	              {{"if_exists", "BOOLEAN"}});
	RegisterAlter(extension, factory, "glue_rename_partition", RenamePartitionBind, {"VARCHAR", "ANY", "ANY"});
	RegisterAlter(extension, factory, "glue_set_partition_location", SetPartitionLocationBind,
	              {"VARCHAR", "ANY", "VARCHAR"});
	RegisterAlter(extension, factory, "glue_set_table_location", SetTableLocationBind, {"VARCHAR", "VARCHAR"});
	RegisterAlter(extension, factory, "glue_alter_table", AlterTableBind, {"VARCHAR", "ANY"});
	RegisterRepair(extension, factory);
}

//===--------------------------------------------------------------------===//
// The glue_hive_ddl grammar extension: ALTER TABLE ... ADD / DROP PARTITION,
// RENAME PARTITION, SET LOCATION, rewritten to CALL glue_alter_table(...)
//===--------------------------------------------------------------------===//
namespace {

std::string Text(const GrammarExtension::Match &match) {
	return std::string(match.GetText());
}

bool Present(const std::optional<GrammarExtension::Match> &match) {
	return match && !match->GetText().empty();
}

//! The key of a partition value as SQL text: quoted identifiers keep their case
std::string PartitionKeyName(const std::string &text) {
	if (text.size() >= 2 && text.front() == '"') {
		auto parts = ParseQualifiedName(text);
		return parts.empty() ? text : parts[0];
	}
	return text;
}

//! GluePartitionSpec <- 'PARTITION' Parens(List(GluePartitionValue)) as a list of {key, value} structs
std::string PartitionSpecSql(const GrammarExtension::Match &spec) {
	std::string entries;
	for (auto &value : spec.FindAll("GluePartitionValue")) {
		// GluePartitionValue <- ColumnName '=' Expression
		auto key = PartitionKeyName(Text(value.GetChild(0)));
		auto expression = Text(value.GetChild(value.GetChildCount() - 1));
		entries += (entries.empty() ? "" : ", ") + std::string("{'key': ") + SQLString(key) + ", 'value': CAST((" +
		           expression + ") AS VARCHAR)}";
	}
	return "[" + entries + "]";
}

std::string LocationSql(const std::optional<GrammarExtension::Match> &location) {
	if (!Present(location)) {
		return "NULL::VARCHAR";
	}
	// GlueLocation <- 'LOCATION' StringLiteral
	return "CAST(" + Text(location->GetChild(location->GetChildCount() - 1)) + " AS VARCHAR)";
}

std::string ActionSql(const std::string &action, bool if_not_exists, bool if_exists, const std::string &partition,
                      const std::string &new_partition, const std::string &location) {
	constexpr const char *PAIRS = "STRUCT(key VARCHAR, value VARCHAR)[]";
	return "{'action': " + SQLString(action) + ", 'if_not_exists': " + (if_not_exists ? "true" : "false") +
	       ", 'if_exists': " + (if_exists ? "true" : "false") + ", 'partition': CAST(" +
	       (partition.empty() ? "NULL" : partition) + " AS " + PAIRS + "), 'new_partition': CAST(" +
	       (new_partition.empty() ? "NULL" : new_partition) + " AS " + PAIRS + "), 'location': " + location + "}";
}

void AlterTableStatement(GrammarExtension::StatementInput &input) {
	// GlueAlterTableStatement <- 'ALTER' 'TABLE' GlueTableName
	// GluePartitionAction+
	auto root = input.GetMatch();
	auto table = root.Find("GlueTableName");
	if (!table) {
		throw InternalException("glue_hive_ddl: the statement has no table name");
	}
	std::vector<std::string> actions;
	for (auto &action : root.FindAll("GluePartitionAction")) {
		if (auto add = action.Find("GlueAddPartitions")) {
			// 'ADD' GlueIfNotExists? GluePartitionWithLocation+
			bool if_not_exists = Present(add->Find("GlueIfNotExists"));
			for (auto &entry : add->FindAll("GluePartitionWithLocation")) {
				auto spec = entry.Find("GluePartitionSpec");
				actions.push_back(ActionSql("add", if_not_exists, false, PartitionSpecSql(*spec), "",
				                            LocationSql(entry.Find("GlueLocation"))));
			}
		} else if (auto drop = action.Find("GlueDropPartitions")) {
			// 'DROP' GlueIfExists? List(GluePartitionSpec)
			bool if_exists = Present(drop->Find("GlueIfExists"));
			for (auto &spec : drop->FindAll("GluePartitionSpec")) {
				actions.push_back(ActionSql("drop", false, if_exists, PartitionSpecSql(spec), "", "NULL::VARCHAR"));
			}
		} else if (auto rename = action.Find("GlueRenamePartition")) {
			// GluePartitionSpec 'RENAME' 'TO' GluePartitionSpec
			auto specs = rename->FindAll("GluePartitionSpec");
			actions.push_back(ActionSql("rename", false, false, PartitionSpecSql(specs.at(0)),
			                            PartitionSpecSql(specs.at(1)), "NULL::VARCHAR"));
		} else if (auto set_partition = action.Find("GluePartitionSetLocation")) {
			// GluePartitionSpec 'SET' GlueLocation
			actions.push_back(ActionSql("set_partition_location", false, false,
			                            PartitionSpecSql(*set_partition->Find("GluePartitionSpec")), "",
			                            LocationSql(set_partition->Find("GlueLocation"))));
		} else if (auto set_table = action.Find("GlueTableSetLocation")) {
			// 'SET' GlueLocation
			actions.push_back(
			    ActionSql("set_table_location", false, false, "", "", LocationSql(set_table->Find("GlueLocation"))));
		} else {
			throw InternalException("glue_hive_ddl: unknown partition action '" + Text(action) + "'");
		}
	}
	input.SetSql("CALL glue_alter_table(" + SQLString(Text(*table)) + ", [" + Join(actions, ", ") + "])");
}

} // namespace

void RegisterGrammar(Extension &extension, Factory &factory) {
	auto grammar = GrammarExtension::Create(factory);
	grammar.SetName("glue_hive_ddl")
	    .SetDescription("Hive partition DDL for Hive tables in Glue: ALTER TABLE "
	                    "... ADD / DROP PARTITION, RENAME "
	                    "PARTITION, SET LOCATION");
	grammar.AddRule("GluePartitionAction <- GlueAddPartitions / "
	                "GlueDropPartitions / GlueRenamePartition / "
	                "GluePartitionSetLocation / GlueTableSetLocation");
	// DuckDB's own rules may collapse into their child in the match: wrap the ones looked up by name
	grammar.AddRule("GlueTableName <- BaseTableName");
	grammar.AddRule("GlueIfNotExists <- IfNotExists");
	grammar.AddRule("GlueIfExists <- IfExists");
	grammar.AddRule("GlueAddPartitions <- 'ADD' GlueIfNotExists? GluePartitionWithLocation+");
	grammar.AddRule("GluePartitionWithLocation <- GluePartitionSpec GlueLocation?");
	grammar.AddRule("GlueDropPartitions <- 'DROP' GlueIfExists? List(GluePartitionSpec)");
	grammar.AddRule("GlueRenamePartition <- GluePartitionSpec 'RENAME' 'TO' "
	                "GluePartitionSpec");
	grammar.AddRule("GluePartitionSetLocation <- GluePartitionSpec 'SET' GlueLocation");
	grammar.AddRule("GlueTableSetLocation <- 'SET' GlueLocation");
	grammar.AddRule("GluePartitionSpec <- 'PARTITION' Parens(List(GluePartitionValue))");
	grammar.AddRule("GluePartitionValue <- ColumnName '=' Expression");
	grammar.AddRule("GlueLocation <- 'LOCATION' StringLiteral");
	// tried before DuckDB's own ALTER: it fails on anything that is no partition
	// action, so the built-in ALTER TABLE forms are unaffected
	grammar.AddStatement("GlueAlterTableStatement <- 'ALTER' 'TABLE' "
	                     "GlueTableName GluePartitionAction+",
	                     AlterTableStatement);
	extension.Register(grammar);
}

} // namespace glue_v2
