//===----------------------------------------------------------------------===//
//                         DuckDB
//
// hana_default_utils.hpp
//
// Bounded SAP HANA DEFAULT_VALUE normalization helpers shared across CRUD/DDL.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types.hpp"

namespace duckdb {

//! Strip balanced outer parentheses up to max_depth levels after trimming whitespace.
inline string StripHanaBalancedOuterParens(string raw, idx_t max_depth = 4) {
	StringUtil::Trim(raw);
	idx_t stripped = 0;
	while (stripped < max_depth && raw.size() >= 2 && raw.front() == '(' && raw.back() == ')') {
		int depth = 0;
		bool matches_outer = true;
		for (idx_t i = 0; i < raw.size(); i++) {
			if (raw[i] == '(') {
				depth++;
			} else if (raw[i] == ')') {
				depth--;
				if (depth == 0 && i + 1 < raw.size()) {
					matches_outer = false;
					break;
				}
				if (depth < 0) {
					return raw;
				}
			}
		}
		if (!matches_outer || depth != 0) {
			break;
		}
		raw = raw.substr(1, raw.size() - 2);
		StringUtil::Trim(raw);
		stripped++;
	}
	return raw;
}

//! Normalize SAP HANA BOOLEAN default literals ('TRUE'/'1' -> "TRUE", 'FALSE'/'0' -> "FALSE").
inline bool NormalizeHanaBooleanDefault(const string &raw, string &canonical) {
	string s = StripHanaBalancedOuterParens(raw);
	if (s.empty()) {
		return false;
	}
	auto upper = StringUtil::Upper(s);
	if (upper == "TRUE" || upper == "1") {
		canonical = "TRUE";
		return true;
	}
	if (upper == "FALSE" || upper == "0") {
		canonical = "FALSE";
		return true;
	}
	return false;
}

} // namespace duckdb
