#include "storage/odbc_optimizer.hpp"
#include "storage/odbc_catalog.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "odbc_scanner.hpp"

namespace duckdb {

static bool IsSafeIntermediateProjection(const LogicalProjection &proj) {
	for (auto &expr : proj.expressions) {
		if (!expr || expr->IsVolatile() || expr->CanThrow()) {
			return false;
		}
	}
	return true;
}

static void OptimizeODBCLimitPushdown(unique_ptr<LogicalOperator> &op) {
	if (!op) {
		return;
	}
	for (auto &child : op->children) {
		OptimizeODBCLimitPushdown(child);
	}
	if (op->type != LogicalOperatorType::LOGICAL_LIMIT || op->children.empty()) {
		return;
	}
	auto &limit = op->Cast<LogicalLimit>();
	if (limit.offset_val.Type() != LimitNodeType::UNSET ||
	    limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
		return;
	}
	LogicalOperator *cursor = op->children[0].get();
	while (cursor && cursor->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		if (!IsSafeIntermediateProjection(cursor->Cast<LogicalProjection>()) || cursor->children.empty()) {
			return;
		}
		cursor = cursor->children[0].get();
	}
	if (!cursor || cursor->type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &get = cursor->Cast<LogicalGet>();
	if (!ODBCCatalog::IsODBCScan(get.function.GetName().GetIdentifierName()) || get.table_filters.HasFilters() ||
	    get.table_filters.HasMultiColumnFilters() || !get.bind_data) {
		return;
	}
	auto &bind_data = get.bind_data->Cast<ODBCBindData>();
	if (!bind_data.limit_count.IsValid()) {
		bind_data.limit_count = limit.limit_val.GetConstantValue();
	}
}

struct ODBCOperators {
	reference_map_t<ODBCCatalog, vector<reference<LogicalGet>>> scans;
};

void GatherODBCScans(LogicalOperator &op, ODBCOperators &result) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto &table_scan = get.function;
		if (ODBCCatalog::IsODBCScan(table_scan.GetName().GetIdentifierName())) {
			// odbc table scan - add to the catalog
			auto &bind_data = get.bind_data->Cast<ODBCBindData>();
			auto &catalog = bind_data.table.ParentCatalog().Cast<ODBCCatalog>();
			result.scans[catalog].push_back(get);
		}
		if (ODBCCatalog::IsODBCQuery(table_scan.GetName().GetIdentifierName())) {
			auto &bind_data = get.bind_data->Cast<ODBCQueryBindData>();
			auto &catalog = bind_data.catalog.Cast<ODBCCatalog>();
			result.scans[catalog].push_back(get);
		}
	}
	// recurse into children
	for (auto &child : op.children) {
		GatherODBCScans(*child, result);
	}
}

void ODBCOptimizer::Optimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	OptimizeODBCLimitPushdown(plan);
	ODBCOperators operators;
	GatherODBCScans(*plan, operators);
	for (auto &entry : operators.scans) {
		ODBCResultStreaming result_streaming = ODBCResultStreaming::FORCE_MATERIALIZATION;
		if (entry.second.size() == 1) {
			// if we have exactly one scan for a given catalog we can stream it
			result_streaming = ODBCResultStreaming::ALLOW_STREAMING;
		}
		for (auto &logical_get : entry.second) {
			auto &get = logical_get.get();
			if (ODBCCatalog::IsODBCScan(get.function.GetName().GetIdentifierName())) {
				// odbc table scan - add to the catalog
				auto &bind_data = get.bind_data->Cast<ODBCBindData>();
				if (bind_data.streaming == ODBCResultStreaming::UNINITIALIZED ||
				    result_streaming == ODBCResultStreaming::FORCE_MATERIALIZATION) {
					bind_data.streaming = result_streaming;
				}
			}
			if (ODBCCatalog::IsODBCQuery(get.function.GetName().GetIdentifierName())) {
				auto &bind_data = get.bind_data->Cast<ODBCQueryBindData>();
				if (bind_data.streaming == ODBCResultStreaming::UNINITIALIZED ||
				    result_streaming == ODBCResultStreaming::FORCE_MATERIALIZATION) {
					bind_data.streaming = result_streaming;
				}
			}
		}
	}
}

} // namespace duckdb
