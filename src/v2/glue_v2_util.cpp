#include "glue_v2.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstring>
#include <ctime>

namespace glue_v2 {

std::string SQLString(const std::string &text) {
	std::string result = "'";
	for (auto c : text) {
		if (c == '\'') {
			result += "''";
		} else {
			result += c;
		}
	}
	return result + "'";
}

std::string SQLIdentifier(const std::string &text) {
	std::string result = "\"";
	for (auto c : text) {
		if (c == '"') {
			result += "\"\"";
		} else {
			result += c;
		}
	}
	return result + "\"";
}

std::string Lower(std::string text) {
	std::transform(text.begin(), text.end(), text.begin(),
	               [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
	return text;
}

std::string Upper(std::string text) {
	std::transform(text.begin(), text.end(), text.begin(),
	               [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
	return text;
}

bool CIEquals(const std::string &a, const std::string &b) {
	return a.size() == b.size() && Lower(a) == Lower(b);
}

bool StartsWith(const std::string &text, const std::string &prefix) {
	return text.size() >= prefix.size() && text.compare(0, prefix.size(), prefix) == 0;
}

bool EndsWith(const std::string &text, const std::string &suffix) {
	return text.size() >= suffix.size() && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

bool Contains(const std::string &text, const std::string &needle) {
	return text.find(needle) != std::string::npos;
}

std::vector<std::string> Split(const std::string &text, char delimiter) {
	std::vector<std::string> result;
	size_t start = 0;
	while (true) {
		auto pos = text.find(delimiter, start);
		if (pos == std::string::npos) {
			result.push_back(text.substr(start));
			return result;
		}
		result.push_back(text.substr(start, pos - start));
		start = pos + 1;
	}
}

std::string Join(const std::vector<std::string> &parts, const std::string &separator) {
	std::string result;
	for (idx_t i = 0; i < parts.size(); i++) {
		result += (i ? separator : "") + parts[i];
	}
	return result;
}

void LoadRequiredExtensions(Context &context) {
	for (auto name : {"parquet", "json"}) {
		try {
			context.AutoloadExtension(name);
		} catch (std::exception &ex) {
			throw MissingExtensionException(std::string("The glue extension requires the ") + name +
			                                " extension, but it could not be loaded. Try running \"INSTALL " + name +
			                                "; LOAD " + name + ";\" first.\nCause: " + ex.what());
		}
	}
}

std::string RTrimSlash(std::string text) {
	while (!text.empty() && text.back() == '/') {
		text.pop_back();
	}
	return text;
}

std::vector<std::string> ParseQualifiedName(const std::string &name) {
	std::vector<std::string> result;
	std::string current;
	bool quoted = false;
	for (idx_t i = 0; i < name.size(); i++) {
		auto c = name[i];
		if (c == '"') {
			if (quoted && i + 1 < name.size() && name[i + 1] == '"') {
				current += '"';
				i++;
			} else {
				quoted = !quoted;
			}
		} else if (c == '.' && !quoted) {
			result.push_back(std::move(current));
			current.clear();
		} else {
			current += c;
		}
	}
	result.push_back(std::move(current));
	return result;
}

namespace {

std::string UrlEncode(const std::string &text) {
	static constexpr const char *HEX = "0123456789ABCDEF";
	std::string result;
	for (auto c : text) {
		auto byte = static_cast<unsigned char>(c);
		if (isalnum(byte) || c == '-' || c == '_' || c == '.' || c == '~') {
			result += c;
		} else {
			result += '%';
			result += HEX[byte >> 4];
			result += HEX[byte & 15];
		}
	}
	return result;
}

std::string UrlDecode(const std::string &text) {
	std::string result;
	for (idx_t i = 0; i < text.size(); i++) {
		if (text[i] == '%' && i + 2 < text.size() && isxdigit(static_cast<unsigned char>(text[i + 1])) &&
		    isxdigit(static_cast<unsigned char>(text[i + 2]))) {
			result += static_cast<char>(std::stoi(text.substr(i + 1, 2), nullptr, 16));
			i += 2;
		} else {
			result += text[i];
		}
	}
	return result;
}

} // namespace

std::string HivePartitionComponent(const std::string &key, const std::string &value) {
	if (value == HIVE_DEFAULT_PARTITION) {
		return UrlEncode(key) + "=" + value;
	}
	auto escaped = UrlEncode(value);
	if (CIEquals(escaped, HIVE_DEFAULT_PARTITION)) {
		// a value spelled like the NULL directory gets its own directory
		static constexpr const char *HEX = "0123456789ABCDEF";
		auto first = static_cast<unsigned char>(escaped[0]);
		escaped = std::string("%") + HEX[first >> 4] + HEX[first & 15] + escaped.substr(1);
	}
	return UrlEncode(key) + "=" + escaped;
}

std::map<std::string, std::string> ParseHivePartitions(const std::string &path) {
	std::map<std::string, std::string> result;
	auto components = Split(path, '/');
	for (idx_t i = 0; i + 1 < components.size(); i++) {
		auto &component = components[i];
		auto equals = component.find('=');
		if (equals == std::string::npos || equals == 0) {
			continue;
		}
		result[UrlDecode(component.substr(0, equals))] = UrlDecode(component.substr(equals + 1));
	}
	return result;
}

bool ParseHivePartitionDirectory(const std::string &directory,
                                 std::vector<std::pair<std::string, std::string>> &partition) {
	partition.clear();
	for (auto &component : Split(directory, '/')) {
		auto equals = component.find('=');
		if (equals == std::string::npos || equals == 0) {
			return false;
		}
		partition.emplace_back(UrlDecode(component.substr(0, equals)), UrlDecode(component.substr(equals + 1)));
	}
	return !partition.empty();
}

std::string HiveDefaultPartitionLocation(const std::string &root, const std::vector<std::string> &keys,
                                         const std::vector<std::string> &values) {
	auto location = RTrimSlash(root);
	for (idx_t i = 0; i < keys.size() && i < values.size(); i++) {
		location += "/" + HivePartitionComponent(keys[i], values[i]);
	}
	return location;
}

std::vector<std::vector<Value>> FetchAll(QueryResult result) {
	std::vector<std::vector<Value>> rows;
	while (true) {
		auto chunk = result.FetchChunk();
		if (!chunk || chunk.GetRowCount() == 0) {
			break;
		}
		std::vector<Vector> vectors;
		for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
			vectors.push_back(chunk.GetVector(c));
		}
		for (idx_t r = 0; r < chunk.GetRowCount(); r++) {
			std::vector<Value> row;
			for (auto &vector : vectors) {
				row.push_back(vector.GetValue(r));
			}
			rows.push_back(std::move(row));
		}
	}
	return rows;
}

std::vector<std::vector<Value>> QueryInTransaction(Context &context, const std::string &sql) {
	auto connection = context.ConnectInTransaction();
	return FetchAll(connection.Execute(sql));
}

std::string GetText(const Value &value) {
	return value.IsNull() ? std::string() : value.ToText();
}

std::optional<Value> StructGet(const Value &value, const std::string &name) {
	if (value.IsNull()) {
		return std::nullopt;
	}
	auto type = value.GetLogicalType();
	if (type.GetTypeId() != LogicalTypeId::STRUCT) {
		return std::nullopt;
	}
	for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
		if (CIEquals(type.GetStructChildName(i), name)) {
			return value.GetChild(i);
		}
	}
	return std::nullopt;
}

//===--------------------------------------------------------------------===//
// SHA-256, HMAC and SigV4
//===--------------------------------------------------------------------===//
namespace {

class Sha256 {
public:
	Sha256() {
		static constexpr uint32_t INITIAL[8] = {0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
		                                        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
		std::memcpy(state, INITIAL, sizeof(state));
	}

	void Update(const std::string &data) {
		for (auto c : data) {
			buffer[buffer_size++] = static_cast<uint8_t>(c);
			if (buffer_size == 64) {
				Transform();
				buffer_size = 0;
			}
		}
		length += data.size();
	}

	std::string Finish() {
		uint64_t bits = length * 8;
		buffer[buffer_size++] = 0x80;
		if (buffer_size > 56) {
			while (buffer_size < 64) {
				buffer[buffer_size++] = 0;
			}
			Transform();
			buffer_size = 0;
		}
		while (buffer_size < 56) {
			buffer[buffer_size++] = 0;
		}
		for (int i = 7; i >= 0; i--) {
			buffer[buffer_size++] = static_cast<uint8_t>(bits >> (i * 8));
		}
		Transform();
		std::string digest(32, '\0');
		for (idx_t i = 0; i < 8; i++) {
			for (idx_t b = 0; b < 4; b++) {
				digest[i * 4 + b] = static_cast<char>(state[i] >> (24 - b * 8));
			}
		}
		return digest;
	}

private:
	static uint32_t Rotate(uint32_t x, uint32_t n) {
		return (x >> n) | (x << (32 - n));
	}

	void Transform() {
		static constexpr uint32_t K[64] = {
		    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
		    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
		    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
		    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
		    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
		    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
		    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
		    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};
		uint32_t w[64];
		for (idx_t i = 0; i < 16; i++) {
			w[i] = (uint32_t(buffer[i * 4]) << 24) | (uint32_t(buffer[i * 4 + 1]) << 16) |
			       (uint32_t(buffer[i * 4 + 2]) << 8) | uint32_t(buffer[i * 4 + 3]);
		}
		for (idx_t i = 16; i < 64; i++) {
			auto s0 = Rotate(w[i - 15], 7) ^ Rotate(w[i - 15], 18) ^ (w[i - 15] >> 3);
			auto s1 = Rotate(w[i - 2], 17) ^ Rotate(w[i - 2], 19) ^ (w[i - 2] >> 10);
			w[i] = w[i - 16] + s0 + w[i - 7] + s1;
		}
		uint32_t a = state[0], b = state[1], c = state[2], d = state[3];
		uint32_t e = state[4], f = state[5], g = state[6], h = state[7];
		for (idx_t i = 0; i < 64; i++) {
			auto s1 = Rotate(e, 6) ^ Rotate(e, 11) ^ Rotate(e, 25);
			auto choice = (e & f) ^ (~e & g);
			auto temp1 = h + s1 + choice + K[i] + w[i];
			auto s0 = Rotate(a, 2) ^ Rotate(a, 13) ^ Rotate(a, 22);
			auto majority = (a & b) ^ (a & c) ^ (b & c);
			auto temp2 = s0 + majority;
			h = g;
			g = f;
			f = e;
			e = d + temp1;
			d = c;
			c = b;
			b = a;
			a = temp1 + temp2;
		}
		state[0] += a;
		state[1] += b;
		state[2] += c;
		state[3] += d;
		state[4] += e;
		state[5] += f;
		state[6] += g;
		state[7] += h;
	}

	uint32_t state[8];
	uint8_t buffer[64];
	idx_t buffer_size = 0;
	uint64_t length = 0;
};

std::string Sha256Raw(const std::string &data) {
	Sha256 hash;
	hash.Update(data);
	return hash.Finish();
}

std::string Hex(const std::string &bytes) {
	static constexpr const char *HEX = "0123456789abcdef";
	std::string result;
	for (auto c : bytes) {
		auto byte = static_cast<unsigned char>(c);
		result += HEX[byte >> 4];
		result += HEX[byte & 15];
	}
	return result;
}

//! URI-encodes as SigV4 asks: everything but the unreserved characters, and '/' when `keep_slash`
std::string SigV4Encode(const std::string &text, bool keep_slash) {
	static constexpr const char *HEX = "0123456789ABCDEF";
	std::string result;
	for (auto c : text) {
		auto byte = static_cast<unsigned char>(c);
		if (isalnum(byte) || c == '-' || c == '_' || c == '.' || c == '~' || (keep_slash && c == '/')) {
			result += c;
		} else {
			result += '%';
			result += HEX[byte >> 4];
			result += HEX[byte & 15];
		}
	}
	return result;
}

} // namespace

std::string Sha256Hex(const std::string &data) {
	return Hex(Sha256Raw(data));
}

std::string HmacSha256(const std::string &key_p, const std::string &data) {
	auto key = key_p.size() > 64 ? Sha256Raw(key_p) : key_p;
	key.resize(64, '\0');
	std::string inner(64, '\0');
	std::string outer(64, '\0');
	for (idx_t i = 0; i < 64; i++) {
		inner[i] = static_cast<char>(key[i] ^ 0x36);
		outer[i] = static_cast<char>(key[i] ^ 0x5c);
	}
	return Sha256Raw(outer + Sha256Raw(inner + data));
}

std::string AmzDate() {
	auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
	std::tm parts {};
#ifdef _WIN32
	gmtime_s(&parts, &now);
#else
	gmtime_r(&now, &parts);
#endif
	char buffer[32];
	std::strftime(buffer, sizeof(buffer), "%Y%m%dT%H%M%SZ", &parts);
	return buffer;
}

void SignRequest(HttpRequest &request, const AwsCredentials &credentials, const std::string &region,
                 const std::string &service, const std::string &amz_date) {
	// scheme://host[:port][/path][?query]
	auto &url = request.url;
	auto scheme_end = url.find("://");
	auto host_start = scheme_end == std::string::npos ? 0 : scheme_end + 3;
	auto path_start = url.find_first_of("/?", host_start);
	auto host = url.substr(host_start, path_start == std::string::npos ? std::string::npos : path_start - host_start);
	std::string path = "/";
	std::string query;
	if (path_start != std::string::npos) {
		auto query_start = url.find('?', path_start);
		if (url[path_start] == '/') {
			path =
			    url.substr(path_start, query_start == std::string::npos ? std::string::npos : query_start - path_start);
		}
		if (query_start != std::string::npos) {
			query = url.substr(query_start + 1);
		}
	}
	// services other than S3 sign the path encoded once more
	auto canonical_uri = SigV4Encode(path, true);
	std::vector<std::pair<std::string, std::string>> parameters;
	if (!query.empty()) {
		for (auto &parameter : Split(query, '&')) {
			if (parameter.empty()) {
				continue;
			}
			auto equals = parameter.find('=');
			auto name = parameter.substr(0, equals);
			auto value = equals == std::string::npos ? std::string() : parameter.substr(equals + 1);
			parameters.emplace_back(SigV4Encode(UrlDecode(name), false), SigV4Encode(UrlDecode(value), false));
		}
	}
	std::sort(parameters.begin(), parameters.end());
	std::string canonical_query;
	for (auto &parameter : parameters) {
		canonical_query += (canonical_query.empty() ? "" : "&") + parameter.first + "=" + parameter.second;
	}

	request.headers.emplace_back("X-Amz-Date", amz_date);
	if (!credentials.session_token.empty()) {
		request.headers.emplace_back("X-Amz-Security-Token", credentials.session_token);
	}
	std::map<std::string, std::string> signed_headers;
	signed_headers["host"] = host;
	for (auto &header : request.headers) {
		auto name = Lower(header.first);
		if (StartsWith(name, "x-amz-")) {
			signed_headers[name] = header.second;
		}
	}
	std::string canonical_headers;
	std::string signed_names;
	for (auto &header : signed_headers) {
		canonical_headers += header.first + ":" + header.second + "\n";
		signed_names += (signed_names.empty() ? "" : ";") + header.first;
	}
	std::string method;
	switch (request.method) {
	case HttpMethod::HTTP_GET:
		method = "GET";
		break;
	case HttpMethod::HTTP_POST:
		method = "POST";
		break;
	case HttpMethod::HTTP_PUT:
		method = "PUT";
		break;
	case HttpMethod::HTTP_DELETE:
		method = "DELETE";
		break;
	case HttpMethod::HTTP_HEAD:
		method = "HEAD";
		break;
	default:
		throw InvalidInputException("Can not sign a request of this HTTP method");
	}
	auto body = request.method == HttpMethod::HTTP_POST || request.method == HttpMethod::HTTP_PUT ? request.body
	                                                                                              : std::string();
	auto canonical_request = method + "\n" + canonical_uri + "\n" + canonical_query + "\n" + canonical_headers + "\n" +
	                         signed_names + "\n" + Sha256Hex(body);
	auto date = amz_date.substr(0, 8);
	auto scope = date + "/" + region + "/" + service + "/aws4_request";
	auto string_to_sign = "AWS4-HMAC-SHA256\n" + amz_date + "\n" + scope + "\n" + Sha256Hex(canonical_request);
	auto signing_key = HmacSha256(
	    HmacSha256(HmacSha256(HmacSha256("AWS4" + credentials.secret, date), region), service), "aws4_request");
	auto signature = Hex(HmacSha256(signing_key, string_to_sign));
	request.headers.emplace_back("Authorization", "AWS4-HMAC-SHA256 Credential=" + credentials.key_id + "/" + scope +
	                                                  ", SignedHeaders=" + signed_names + ", Signature=" + signature);
}

//===--------------------------------------------------------------------===//
// Types
//===--------------------------------------------------------------------===//
namespace {

class GlueTypeParser {
public:
	explicit GlueTypeParser(const std::string &input) : input(input) {
	}

	std::string Parse() {
		auto result = ParseType();
		SkipWhitespace();
		if (pos != input.size()) {
			throw InvalidInputException("Unexpected trailing characters in Glue type '" + input + "' at position " +
			                            std::to_string(pos));
		}
		return result;
	}

private:
	void SkipWhitespace() {
		while (pos < input.size() && isspace(static_cast<unsigned char>(input[pos]))) {
			pos++;
		}
	}

	bool Peek(char c) {
		SkipWhitespace();
		return pos < input.size() && input[pos] == c;
	}

	void Expect(char c) {
		if (!Peek(c)) {
			throw InvalidInputException(std::string("Expected '") + c + "' in Glue type '" + input + "' at position " +
			                            std::to_string(pos));
		}
		pos++;
	}

	std::string ReadIdentifier() {
		SkipWhitespace();
		if (pos < input.size() && input[pos] == '`') {
			pos++;
			auto start = pos;
			while (pos < input.size() && input[pos] != '`') {
				pos++;
			}
			if (pos >= input.size()) {
				throw InvalidInputException("Unterminated quoted identifier in Glue type '" + input + "'");
			}
			auto result = input.substr(start, pos - start);
			pos++;
			return result;
		}
		auto start = pos;
		while (pos < input.size() && input[pos] != '<' && input[pos] != '>' && input[pos] != ',' && input[pos] != ':' &&
		       input[pos] != '(' && input[pos] != ')' && !isspace(static_cast<unsigned char>(input[pos]))) {
			pos++;
		}
		if (start == pos) {
			throw InvalidInputException("Expected a type name in Glue type '" + input + "' at position " +
			                            std::to_string(pos));
		}
		return input.substr(start, pos - start);
	}

	int64_t ReadInteger() {
		SkipWhitespace();
		auto start = pos;
		while (pos < input.size() && isdigit(static_cast<unsigned char>(input[pos]))) {
			pos++;
		}
		if (start == pos) {
			throw InvalidInputException("Expected a number in Glue type '" + input + "' at position " +
			                            std::to_string(pos));
		}
		return std::stoll(input.substr(start, pos - start));
	}

	std::string ParseType() {
		auto name = Lower(ReadIdentifier());
		if (name == "array") {
			Expect('<');
			auto child = ParseType();
			Expect('>');
			return child + "[]";
		}
		if (name == "map") {
			Expect('<');
			auto key = ParseType();
			Expect(',');
			auto value = ParseType();
			Expect('>');
			return "MAP(" + key + ", " + value + ")";
		}
		if (name == "struct") {
			Expect('<');
			std::string fields;
			while (true) {
				auto field_name = ReadIdentifier();
				Expect(':');
				auto field_type = ParseType();
				fields += (fields.empty() ? "" : ", ") + SQLIdentifier(field_name) + " " + field_type;
				if (Peek(',')) {
					pos++;
					continue;
				}
				break;
			}
			Expect('>');
			return "STRUCT(" + fields + ")";
		}
		if (name == "decimal" || name == "numeric") {
			int64_t width = 10;
			int64_t scale = 0;
			if (Peek('(')) {
				pos++;
				width = ReadInteger();
				if (Peek(',')) {
					pos++;
					scale = ReadInteger();
				}
				Expect(')');
			}
			if (width < 1 || width > 38 || scale < 0 || scale > width) {
				throw InvalidInputException("Unsupported decimal type '" + input + "' in Glue type");
			}
			return "DECIMAL(" + std::to_string(width) + ", " + std::to_string(scale) + ")";
		}
		if (name == "varchar" || name == "char") {
			if (Peek('(')) {
				pos++;
				ReadInteger();
				Expect(')');
			}
			return "VARCHAR";
		}
		static constexpr const char *SIMPLE[][2] = {{"boolean", "BOOLEAN"},
		                                            {"bool", "BOOLEAN"},
		                                            {"tinyint", "TINYINT"},
		                                            {"smallint", "SMALLINT"},
		                                            {"int", "INTEGER"},
		                                            {"integer", "INTEGER"},
		                                            {"bigint", "BIGINT"},
		                                            {"long", "BIGINT"},
		                                            {"float", "FLOAT"},
		                                            {"real", "FLOAT"},
		                                            {"double", "DOUBLE"},
		                                            {"string", "VARCHAR"},
		                                            {"binary", "BLOB"},
		                                            {"date", "DATE"},
		                                            {"time", "TIME"},
		                                            {"timestamp", "TIMESTAMP"},
		                                            {"timestamptz", "TIMESTAMP WITH TIME ZONE"},
		                                            {"timestamp_with_local_time_zone", "TIMESTAMP WITH TIME ZONE"},
		                                            {"uuid", "UUID"},
		                                            {"variant", "VARIANT"}};
		for (auto &entry : SIMPLE) {
			if (name == entry[0]) {
				return entry[1];
			}
		}
		throw NotImplementedException("Glue type '" + name + "' (in '" + input + "') is not supported");
	}

	const std::string &input;
	idx_t pos = 0;
};

} // namespace

std::string GlueTypeToDuckDB(const std::string &glue_type) {
	GlueTypeParser parser(glue_type);
	return parser.Parse();
}

std::string DuckDBTypeToGlue(const LogicalType &type) {
	switch (type.GetTypeId()) {
	case LogicalTypeId::BOOLEAN:
		return "boolean";
	case LogicalTypeId::TINYINT:
		return "tinyint";
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::UTINYINT:
		return "smallint";
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::USMALLINT:
		return "int";
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UINTEGER:
		return "bigint";
	case LogicalTypeId::FLOAT:
		return "float";
	case LogicalTypeId::DOUBLE:
		return "double";
	case LogicalTypeId::DECIMAL:
		return "decimal(" + std::to_string(type.GetDecimalWidth()) + "," + std::to_string(type.GetDecimalScale()) + ")";
	case LogicalTypeId::VARCHAR:
		return "string";
	case LogicalTypeId::BLOB:
		return "binary";
	case LogicalTypeId::DATE:
		return "date";
	case LogicalTypeId::TIME:
		return "time";
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_SEC:
		return "timestamp";
	case LogicalTypeId::TIMESTAMP_TZ:
		return "timestamptz";
	case LogicalTypeId::UUID:
		return "uuid";
	case LogicalTypeId::VARIANT:
		return "variant";
	case LogicalTypeId::LIST:
		return "array<" + DuckDBTypeToGlue(type.GetListChildType()) + ">";
	case LogicalTypeId::MAP:
		return "map<" + DuckDBTypeToGlue(type.GetMapKeyType()) + "," + DuckDBTypeToGlue(type.GetMapValueType()) + ">";
	case LogicalTypeId::STRUCT: {
		std::string fields;
		for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
			fields += (i ? "," : "") + type.GetStructChildName(i) + ":" + DuckDBTypeToGlue(type.GetStructChildType(i));
		}
		return "struct<" + fields + ">";
	}
	default:
		throw NotImplementedException("DuckDB type '" + type.ToText() + "' can not be converted to a Glue type");
	}
}

} // namespace glue_v2
