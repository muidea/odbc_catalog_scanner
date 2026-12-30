//===----------------------------------------------------------------------===//
//                         DuckDB
//
// hana_trigger_utils.hpp
//
// Source-attribute-backed validation for SAP HANA internal FK triggers.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types.hpp"
#include <unordered_map>
#include <unordered_set>

namespace duckdb {

enum class HanaFKTriggerRole { CHILD, PARENT };

struct HanaFKTriggerIdentity {
	HanaFKTriggerRole role;
	string expected_event;
	string fk_id;
};

struct HanaValidatedFKRef {
	string child_schema;
	string child_table;
	string constraint_name;
	string parent_schema;
	string parent_table;
};

struct HanaTriggerRow {
	string schema;
	string name;
	string oid;
	string action_time;
	string event;
	string action_level;
	string is_valid;
	string is_enabled;
};

//! Parse SAP HANA engine-reserved FK trigger names:
//!   _SYS_TRIGGER_REF_INS_<digits>_#<digits>_#  (child AFTER INSERT)
//!   _SYS_TRIGGER_REF_UPD_<digits>_#<digits>_#  (child AFTER UPDATE)
//!   _SYS_TRIGGER_RUL_UPD_<digits>_#<digits>_#  (parent AFTER UPDATE)
//!   _SYS_TRIGGER_RUL_DEL_<digits>_#<digits>_#  (parent AFTER DELETE)
//! SAP HANA reserves the _SYS_ prefix so user triggers cannot spoof these names.
inline bool ParseHanaInternalFKTriggerName(const string &name, HanaFKTriggerIdentity &out) {
	struct PrefixSpec {
		const char *prefix;
		HanaFKTriggerRole role;
		const char *event;
	};
	static const PrefixSpec kSpecs[] = {
	    {"_SYS_TRIGGER_REF_INS_", HanaFKTriggerRole::CHILD, "INSERT"},
	    {"_SYS_TRIGGER_REF_UPD_", HanaFKTriggerRole::CHILD, "UPDATE"},
	    {"_SYS_TRIGGER_RUL_UPD_", HanaFKTriggerRole::PARENT, "UPDATE"},
	    {"_SYS_TRIGGER_RUL_DEL_", HanaFKTriggerRole::PARENT, "DELETE"},
	};
	const PrefixSpec *matched = nullptr;
	idx_t pos = 0;
	for (const auto &spec : kSpecs) {
		string p(spec.prefix);
		if (StringUtil::StartsWith(name, p)) {
			matched = &spec;
			pos = p.size();
			break;
		}
	}
	if (!matched) {
		return false;
	}
	const idx_t id_start = pos;
	while (pos < name.size() && name[pos] >= '0' && name[pos] <= '9') {
		pos++;
	}
	if (pos == id_start) {
		return false;
	}
	const string fk_id = name.substr(id_start, pos - id_start);
	if (pos + 2 >= name.size() || name[pos] != '_' || name[pos + 1] != '#') {
		return false;
	}
	pos += 2;
	const idx_t part_start = pos;
	while (pos < name.size() && name[pos] >= '0' && name[pos] <= '9') {
		pos++;
	}
	if (pos == part_start || pos + 2 != name.size() || name[pos] != '_' || name[pos + 1] != '#') {
		return false;
	}
	out = {matched->role, matched->event, fk_id};
	return true;
}

//! Verify that every trigger attached to target_schema.target_table is an
//! active, valid, AFTER/ROW internal SAP HANA FK trigger whose direct TABLE
//! dependency set in SYS.OBJECT_DEPENDENCIES (DEPENDENCY_TYPE = 1) matches
//! an already-validated non-cascading FK constraint in refs, and whose distinct
//! FK ID count per role does not exceed the distinct FK count for that role.
inline bool ValidateHanaTableTriggers(
    const string &target_schema, const string &target_table, const vector<HanaValidatedFKRef> &refs,
    const vector<HanaTriggerRow> &triggers,
    const std::unordered_map<string, std::unordered_set<string>> &trigger_table_deps) {
	if (triggers.empty()) {
		return true;
	}
	if (refs.empty()) {
		return false;
	}
	auto key = [](const string &s, const string &t) { return s + "\x1f" + t; };
	auto norm = [](string v) {
		StringUtil::Trim(v);
		return StringUtil::Upper(v);
	};

	std::unordered_set<string> distinct_child_fks;
	std::unordered_set<string> distinct_parent_fks;
	for (const auto &r : refs) {
		const string fk_key = r.child_schema + "\x1f" + r.child_table + "\x1f" + r.constraint_name;
		if (r.child_schema == target_schema && r.child_table == target_table) {
			distinct_child_fks.insert(fk_key);
		}
		if (r.parent_schema == target_schema && r.parent_table == target_table) {
			distinct_parent_fks.insert(fk_key);
		}
	}

	std::unordered_set<string> seen_child_fk_ids;
	std::unordered_set<string> seen_parent_fk_ids;
	for (const auto &tr : triggers) {
		HanaFKTriggerIdentity id;
		if (!ParseHanaInternalFKTriggerName(tr.name, id)) {
			return false;
		}
		if (norm(tr.action_time) != "AFTER" || norm(tr.action_level) != "ROW" || norm(tr.is_valid) != "TRUE" ||
		    norm(tr.is_enabled) != "TRUE" || norm(tr.event) != id.expected_event) {
			return false;
		}
		auto dep_it = trigger_table_deps.find(key(tr.schema, tr.name));
		if (dep_it == trigger_table_deps.end() || dep_it->second.empty()) {
			return false;
		}
		bool matched_ref = false;
		for (const auto &r : refs) {
			if (id.role == HanaFKTriggerRole::CHILD) {
				if (r.child_schema != target_schema || r.child_table != target_table) {
					continue;
				}
			} else {
				if (r.parent_schema != target_schema || r.parent_table != target_table) {
					continue;
				}
			}
			if (tr.schema != target_schema && tr.schema != r.child_schema && tr.schema != r.parent_schema) {
				continue;
			}
			std::unordered_set<string> expected_tables;
			expected_tables.insert(key(r.child_schema, r.child_table));
			expected_tables.insert(key(r.parent_schema, r.parent_table));
			if (dep_it->second == expected_tables) {
				matched_ref = true;
				break;
			}
		}
		if (!matched_ref) {
			return false;
		}
		if (id.role == HanaFKTriggerRole::CHILD) {
			seen_child_fk_ids.insert(id.fk_id);
		} else {
			seen_parent_fk_ids.insert(id.fk_id);
		}
	}
	return seen_child_fk_ids.size() <= distinct_child_fks.size() &&
	       seen_parent_fk_ids.size() <= distinct_parent_fks.size();
}

} // namespace duckdb
