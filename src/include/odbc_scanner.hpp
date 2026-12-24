//===----------------------------------------------------------------------===//
//                         DuckDB
//
// odbc_scanner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"

#include "odbc_connection.hpp"
#include "odbc_types.hpp"
#include "odbc_utils.hpp"

namespace duckdb {
class ODBCTableEntry;
class ODBCTransaction;

struct ODBCBindData : public FunctionData {
	explicit ODBCBindData(ODBCTableEntry &table) : table(table) {
	}

	ODBCTableEntry &table;
	vector<ODBCType> odbc_types;
	vector<string> names;
	vector<string> remote_names;
	vector<string> remote_type_names;
	vector<LogicalType> types;
	string limit;
	optional_idx limit_count;
	ODBCResultStreaming streaming = ODBCResultStreaming::UNINITIALIZED;

public:
	unique_ptr<FunctionData> Copy() const override {
		throw NotImplementedException("ODBCBindData copy not supported");
	}
	bool Equals(const FunctionData &other_p) const override {
		return false;
	}
};

struct ODBCQueryBindData : public FunctionData {
	ODBCQueryBindData(Catalog &catalog, unique_ptr<ODBCResult> result_p, string query_p, vector<Value> params_p = {})
	    : catalog(catalog), result(std::move(result_p)), query(std::move(query_p)), params(std::move(params_p)) {
	}

	Catalog &catalog;
	unique_ptr<ODBCResult> result;
	string query;
	vector<Value> params;
	ODBCResultStreaming streaming = ODBCResultStreaming::UNINITIALIZED;

public:
	unique_ptr<FunctionData> Copy() const override {
		throw NotImplementedException("ODBCQueryBindData copy not supported");
	}
	bool Equals(const FunctionData &other_p) const override {
		return false;
	}
};

class ODBCScanFunction : public TableFunction {
public:
	ODBCScanFunction();
};

class ODBCQueryFunction : public TableFunction {
public:
	ODBCQueryFunction();
};

class ODBCMetadataFunction : public TableFunction {
public:
	ODBCMetadataFunction();
};

class ODBCRelationalMetadataFunction : public TableFunction {
public:
	explicit ODBCRelationalMetadataFunction(bool vendor = false, bool scoped = false);
};

class ODBCClearCacheFunction : public TableFunction {
public:
	ODBCClearCacheFunction();

	static void ClearCacheOnSetting(ClientContext &context, SetScope scope, Value &parameter);
};

class ODBCClearCacheScopedFunction : public TableFunction {
public:
	ODBCClearCacheScopedFunction();
};

} // namespace duckdb
