#include "duckdb.hpp"
#include "odbc_scanner.hpp"
#include "fqe_fetch_metrics.hpp"
#include "odbc_utils.hpp"
#include "odbc_filter_pushdown.hpp"
#include "odbc_temporal_utils.hpp"
#include "storage/odbc_catalog.hpp"
#include "storage/odbc_transaction.hpp"
#include "storage/odbc_connection_pool.hpp"
#include "storage/odbc_table_set.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include <thread>

namespace duckdb {

struct ODBCGlobalState;

struct ODBCLocalState : public LocalTableFunctionState {
	ODBCPoolConnection pool_connection;
	shared_ptr<ODBCConnection> connection;
	unique_ptr<ODBCResult> result;
};

struct ODBCGlobalState : public GlobalTableFunctionState {
	explicit ODBCGlobalState(unique_ptr<ODBCResult> result_p, unique_ptr<Expression> local_filter_expr_p = nullptr,
	                         unique_ptr<ExpressionExecutor> local_filter_executor_p = nullptr)
	    : result(std::move(result_p)), local_filter_expr(std::move(local_filter_expr_p)),
	      local_filter_executor(std::move(local_filter_executor_p)) {
	}

	unique_ptr<ODBCResult> result;
	unique_ptr<Expression> local_filter_expr;
	unique_ptr<ExpressionExecutor> local_filter_executor;

	idx_t MaxThreads() const override {
		return 1;
	}
};

static bool TryCastODBCTimestampTZVector(Vector &res_vec, Vector &output_vec, idx_t count, string &error) {
	if (res_vec.GetType().id() != LogicalTypeId::VARCHAR || output_vec.GetType().id() != LogicalTypeId::TIMESTAMP_TZ) {
		return false;
	}
	auto src = FlatVector::GetData<string_t>(res_vec);
	auto dst = FlatVector::GetDataMutable<timestamp_tz_t>(output_vec);
	for (idx_t r = 0; r < count; r++) {
		if (FlatVector::IsNull(res_vec, r)) {
			FlatVector::SetNull(output_vec, r, true);
			continue;
		}
		string raw(src[r].GetData(), src[r].GetSize());
		timestamp_tz_t parsed_tz;
		if (!ParseODBCTimestampTZText(raw, false, parsed_tz)) {
			error = StringUtil::Format("invalid timestamp with time zone format: \"%s\"", raw);
			return false;
		}
		dst[r] = parsed_tz;
	}
	error.clear();
	return true;
}

static unique_ptr<FunctionData> ODBCBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	throw InternalException("ODBCBind");
}

static unique_ptr<GlobalTableFunctionState> ODBCInitGlobalState(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<ODBCBindData>();
	// generate the SELECT statement
	string select;
	select += "SELECT ";
	vector<LogicalType> expected_types;
	expected_types.reserve(input.column_ids.size());

	for (idx_t c = 0; c < input.column_ids.size(); c++) {
		if (c > 0) {
			select += ", ";
		}
		if (input.column_ids[c] == COLUMN_IDENTIFIER_ROW_ID) {
			// DuckDB requests the row-id pseudo column for projections such as
			// count(*). A bare NULL has driver-specific metadata (Db2 reports it
			// as a large character value), so use a portable typed value instead.
			select += "CAST(0 AS BIGINT)";
			expected_types.push_back(LogicalType::BIGINT);
		} else {
			auto column_id = input.column_ids[c];
			string col_name;
			if (column_id < bind_data.remote_names.size()) {
				col_name = bind_data.remote_names[column_id];
			} else {
				auto &col = bind_data.table.GetColumn(LogicalIndex(column_id));
				col_name = col.GetName().GetIdentifierName();
			}
			expected_types.push_back(column_id < bind_data.types.size()
			                             ? bind_data.types[column_id]
			                             : bind_data.table.GetColumn(LogicalIndex(column_id)).GetType());
			select += ODBCUtils::WriteIdentifier(col_name);
		}
	}
	select += " FROM ";
	select += ODBCUtils::WriteIdentifier(bind_data.table.schema.name.GetIdentifierName());
	select += ".";
	select += ODBCUtils::WriteIdentifier(bind_data.table.name.GetIdentifierName());
	auto &filter_names = bind_data.remote_names.empty() ? bind_data.names : bind_data.remote_names;
	auto dialect = bind_data.table.catalog.Cast<ODBCCatalog>().GetDialect();
	auto pushdown = ODBCFilterPushdown::TransformFiltersWithFallback(input.column_ids, input.filters, filter_names,
	                                                                 bind_data.remote_type_names, dialect);
	if (!pushdown.where_clause.empty()) {
		select += " WHERE " + pushdown.where_clause;
	}
	if (bind_data.limit_count.IsValid() && pushdown.unpushed_filter_columns.empty()) {
		auto limit_str = to_string(bind_data.limit_count.GetIndex());
		switch (dialect) {
		case ODBCDialect::HANA:
			select += " LIMIT " + limit_str;
			break;
		case ODBCDialect::DB2:
			select += " FETCH FIRST " + limit_str + " ROWS ONLY";
			break;
		case ODBCDialect::DAMENG:
			select = "SELECT * FROM (" + select + ") WHERE ROWNUM <= " + limit_str;
			break;
		default:
			break;
		}
	}

	// run the query
	auto &transaction = ODBCTransaction::Get(context, bind_data.table.catalog);
	auto &con = transaction.GetConnection();

	auto query_result = con.Query(select, bind_data.streaming, std::move(expected_types), &context);

	// 检查查询结果是否为空
	if (!query_result) {
		throw InternalException("ODBCInitGlobalState: Query returned null result for table %s.%s",
		                        bind_data.table.schema.name.GetIdentifierName().c_str(),
		                        bind_data.table.name.GetIdentifierName().c_str());
	}

	unique_ptr<Expression> local_filter_expr;
	unique_ptr<ExpressionExecutor> local_filter_executor;
	if (!pushdown.unpushed_filter_columns.empty() && input.filters) {
		vector<unique_ptr<Expression>> local_exprs;
		for (auto filter_col_idx : pushdown.unpushed_filter_columns) {
			if (filter_col_idx >= input.column_ids.size()) {
				continue;
			}
			auto filter = input.filters->TryGetFilterByColumnIndex(ProjectionIndex(filter_col_idx));
			if (!filter) {
				continue;
			}
			auto col_id = input.column_ids[filter_col_idx];
			if (col_id == COLUMN_IDENTIFIER_ROW_ID) {
				continue;
			}
			auto col_type = col_id < bind_data.types.size() ? bind_data.types[col_id]
			                                                : bind_data.table.GetColumn(LogicalIndex(col_id)).GetType();
			auto col_ref = make_uniq<BoundReferenceExpression>(col_type, filter_col_idx);
			auto expr = filter->ToExpression(*col_ref);
			if (expr) {
				local_exprs.push_back(std::move(expr));
			}
		}
		if (!local_exprs.empty()) {
			local_filter_expr =
			    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(local_exprs));
		}
		if (local_filter_expr) {
			local_filter_executor = make_uniq<ExpressionExecutor>(context, *local_filter_expr);
		}
	}

	return make_uniq<ODBCGlobalState>(std::move(query_result), std::move(local_filter_expr),
	                                  std::move(local_filter_executor));
}

static unique_ptr<LocalTableFunctionState> ODBCInitLocalState(ExecutionContext &context, TableFunctionInitInput &input,
                                                              GlobalTableFunctionState *global_state) {
	return make_uniq<ODBCLocalState>();
}

static void ODBCScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<ODBCGlobalState>();

	if (!gstate.result) {
		throw InternalException("ODBCScan: result pointer is null");
	}

	while (true) {
		DataChunk &res_chunk = gstate.result->NextChunk(&context);

		// 空结果集，设置输出为空
		if (res_chunk.size() == 0) {
			output.SetChildCardinality(0);
			return;
		}
		FQERecordFetchMetrics(context, "fqe_odbc_fetch_metrics", res_chunk);

		// 没有列的结果集，设置输出为空
		if (res_chunk.ColumnCount() == 0) {
			output.SetChildCardinality(0);
			return;
		}

		// 检查列数匹配
		if (output.ColumnCount() != res_chunk.ColumnCount()) {
			throw InternalException("ODBCScan: column count mismatch. Output has %lu columns, result has %lu columns",
			                        output.ColumnCount(), res_chunk.ColumnCount());
		}

		string error;
		for (idx_t c = 0; c < output.ColumnCount(); c++) {
			Vector &output_vec = output.data[c];
			Vector &res_vec = res_chunk.data[c];
			error.clear();

			// 检查向量有效性
			if (output_vec.GetType().id() == LogicalTypeId::INVALID) {
				throw InternalException("ODBCScan: output vector %lu has invalid type", c);
			}
			if (res_vec.GetType().id() == LogicalTypeId::INVALID) {
				throw InternalException("ODBCScan: result vector %lu has invalid type", c);
			}

			if (res_vec.GetType() == output_vec.GetType()) {
				// A same-type TryCast is DuckDB's NopCast and only references the
				// source vector. Materialized ODBC chunks are owned by the function
				// state, so the output must receive an independent copy.
				VectorOperations::Copy(res_vec, output_vec, res_chunk.size(), 0, 0);
			} else if (res_vec.GetType().id() == LogicalTypeId::VARCHAR &&
			           output_vec.GetType().id() == LogicalTypeId::TIMESTAMP_TZ) {
				TryCastODBCTimestampTZVector(res_vec, output_vec, res_chunk.size(), error);
			} else if ((res_vec.GetType().id() == LogicalTypeId::TIMESTAMP &&
			            output_vec.GetType().id() == LogicalTypeId::TIMESTAMP_TZ) ||
			           (res_vec.GetType().id() == LogicalTypeId::TIMESTAMP_TZ &&
			            output_vec.GetType().id() == LogicalTypeId::TIMESTAMP)) {
				throw ConversionException(
				    "Refusing implicit session-timezone cast between TIMESTAMP and TIMESTAMP WITH TIME ZONE in ODBC "
				    "catalog scan");
			} else {
				VectorOperations::TryCast(context, res_vec, output_vec, res_chunk.size(), &error);
			}

			// throw an error in case of TryCast fails
			if (!error.empty()) {
				throw BinderException(error);
			}
		}
		output.SetChildCardinality(res_chunk.size());

		if (!gstate.local_filter_executor) {
			return;
		}
		SelectionVector sel(output.size());
		idx_t match_count = gstate.local_filter_executor->SelectExpression(output, sel);
		if (match_count == 0) {
			output.Reset();
			output.SetChildCardinality(0);
			continue;
		}
		if (match_count < output.size()) {
			output.Slice(sel, match_count);
		}
		return;
	}
}

static InsertionOrderPreservingMap<string> ODBCScanToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;
	auto &bind_data = input.bind_data->Cast<ODBCBindData>();
	result["Table"] = bind_data.table.name.GetIdentifierName();
	return result;
}

static void ODBCScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data_p,
                              const BoundTableFunction &function) {
	throw NotImplementedException("ODBCScanSerialize");
}

static unique_ptr<FunctionData> ODBCScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	throw NotImplementedException("ODBCScanDeserialize");
}

static optional_ptr<TableCatalogEntry> ODBCGetTableEntry(optional_ptr<const FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<ODBCBindData>();
	return &bind_data.table;
}

static BindInfo ODBCGetBindInfo(TableFunctionGetBindInfoInput &input) {
	return BindInfo(ScanType::EXTERNAL);
}

ODBCScanFunction::ODBCScanFunction()
    : TableFunction("odbc_catalog_scan", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, ODBCScan,
                    ODBCBind, ODBCInitGlobalState, ODBCInitLocalState) {
	to_string = ODBCScanToString;
	serialize = ODBCScanSerialize;
	deserialize = ODBCScanDeserialize;
	get_bind_info = ODBCGetBindInfo;
	get_table_entry = ODBCGetTableEntry;
	projection_pushdown = true;
	filter_pushdown = true;
}

//===--------------------------------------------------------------------===//
// ODBC Query (Dameng / DB2 / SAP HANA)
//===--------------------------------------------------------------------===//
static void ValidateODBCReadOnlyQuery(const string &sql) {
	vector<string> tokens;
	string token;
	bool single_quote = false;
	bool double_quote = false;
	bool line_comment = false;
	bool block_comment = false;
	size_t statement_terminators = 0;

	auto flush_token = [&]() {
		if (!token.empty()) {
			tokens.push_back(StringUtil::Lower(token));
			token.clear();
		}
	};

	for (size_t i = 0; i < sql.size(); i++) {
		char ch = sql[i];
		char next = i + 1 < sql.size() ? sql[i + 1] : '\0';
		if (line_comment) {
			if (ch == '\n' || ch == '\r') {
				line_comment = false;
			}
			continue;
		}
		if (block_comment) {
			if (ch == '*' && next == '/') {
				block_comment = false;
				i++;
			}
			continue;
		}
		if (single_quote) {
			if (ch == '\'') {
				if (next == '\'') {
					i++;
				} else {
					single_quote = false;
				}
			}
			continue;
		}
		if (double_quote) {
			if (ch == '"') {
				if (next == '"') {
					i++;
				} else {
					double_quote = false;
				}
			}
			continue;
		}
		if (ch == '-' && next == '-') {
			flush_token();
			line_comment = true;
			i++;
			continue;
		}
		if (ch == '/' && next == '*') {
			flush_token();
			block_comment = true;
			i++;
			continue;
		}
		if (ch == '\'') {
			flush_token();
			single_quote = true;
			continue;
		}
		if (ch == '"') {
			flush_token();
			double_quote = true;
			continue;
		}
		if (ch == ';') {
			flush_token();
			statement_terminators++;
		} else if (StringUtil::CharacterIsAlphaNumeric(ch) || ch == '_') {
			token += ch;
		} else {
			flush_token();
		}
	}
	flush_token();

	if (single_quote || double_quote || block_comment) {
		throw PermissionException("odbc_query contains an unterminated literal, identifier, or comment");
	}
	if (tokens.empty() || (tokens[0] != "select" && tokens[0] != "with")) {
		throw PermissionException("odbc_query only accepts SELECT or WITH queries");
	}
	auto trimmed_sql = sql;
	StringUtil::Trim(trimmed_sql);
	if (statement_terminators > 1 || (statement_terminators == 1 && !StringUtil::EndsWith(trimmed_sql, ";"))) {
		throw PermissionException("odbc_query accepts exactly one read-only statement");
	}
	unordered_set<string> forbidden = {"insert", "update", "delete",   "merge", "exec",   "execute", "create",
	                                   "alter",  "drop",   "truncate", "grant", "revoke", "deny",    "use"};
	for (auto &entry : tokens) {
		if (forbidden.find(entry) != forbidden.end()) {
			throw PermissionException("odbc_query only accepts read-only queries");
		}
	}
}

static unique_ptr<FunctionData> ODBCQueryBind(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs[0].IsNull() || input.inputs[1].IsNull()) {
		throw BinderException("Parameters to odbc_query cannot be NULL");
	}
	auto sql = input.inputs[1].GetValue<string>();
	ValidateODBCReadOnlyQuery(sql);
	auto db_name = input.inputs[0].GetValue<string>();
	auto &db_manager = DatabaseManager::Get(context);
	auto db = db_manager.GetDatabase(context, Identifier(db_name));
	if (!db) {
		throw BinderException("Failed to find attached database \"%s\" referenced in odbc_query", db_name);
	}
	auto &catalog = db->GetCatalog();
	if (catalog.GetCatalogType() != "odbc_catalog") {
		throw BinderException("Attached database \"%s\" does not refer to an ODBC catalog database", db_name);
	}
	auto &transaction = ODBCTransaction::Get(context, catalog);

	vector<Value> params;
	auto params_it = input.named_parameters.find("params");
	if (params_it != input.named_parameters.end()) {
		Value &struct_val = params_it->second;
		if (struct_val.IsNull()) {
			throw BinderException("Parameters to odbc_query cannot be NULL");
		}
		if (struct_val.type().id() != LogicalTypeId::STRUCT) {
			throw BinderException("Query parameters must be specified in a STRUCT");
		}
		params = StructValue::GetChildren(struct_val);
	}

	if (params.empty()) {
		vector<string> desc_names;
		transaction.GetConnection().DescribeQuery(sql, desc_names, return_types, &context);
		for (auto &col_name : desc_names) {
			names.emplace_back(col_name);
		}
		if (return_types.empty()) {
			throw InvalidInputException("Failed to fetch return types for query '%s'", sql);
		}
		return make_uniq<ODBCQueryBindData>(catalog, nullptr, std::move(sql));
	}

	auto result = transaction.GetConnection().Query(sql, std::move(params), ODBCResultStreaming::FORCE_MATERIALIZATION,
	                                                {}, &context);
	for (auto &field : result->Fields()) {
		names.emplace_back(field.name);
		return_types.push_back(field.duckdb_type);
	}
	if (return_types.empty()) {
		throw InvalidInputException("Failed to fetch return types for query '%s'", sql);
	}
	return make_uniq<ODBCQueryBindData>(catalog, std::move(result), std::move(sql));
}

static unique_ptr<GlobalTableFunctionState> ODBCQueryInitGlobalState(ClientContext &context,
                                                                     TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->CastNoConst<ODBCQueryBindData>();
	unique_ptr<ODBCResult> odbc_result;
	if (bind_data.result) {
		odbc_result = std::move(bind_data.result);
	} else {
		auto &transaction = ODBCTransaction::Get(context, bind_data.catalog);
		auto streaming = bind_data.streaming == ODBCResultStreaming::ALLOW_STREAMING
		                     ? ODBCResultStreaming::ALLOW_STREAMING
		                     : ODBCResultStreaming::FORCE_MATERIALIZATION;
		odbc_result = transaction.GetConnection().Query(bind_data.query, streaming, {}, &context);
	}
	return make_uniq<ODBCGlobalState>(std::move(odbc_result));
}

ODBCQueryFunction::ODBCQueryFunction()
    : TableFunction("odbc_query", {LogicalType::VARCHAR, LogicalType::VARCHAR}, ODBCScan, ODBCQueryBind,
                    ODBCQueryInitGlobalState, ODBCInitLocalState) {
	serialize = ODBCScanSerialize;
	deserialize = ODBCScanDeserialize;
	GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) { options.Add("params", LogicalType::ANY); });
}

} // namespace duckdb
