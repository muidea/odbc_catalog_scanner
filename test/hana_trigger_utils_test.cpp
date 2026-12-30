#include "hana_trigger_utils.hpp"
#include <cassert>
#include <cstdio>

using namespace duckdb;

static string TKey(const string &s, const string &t) {
	return s + "\x1f" + t;
}

int main() {
	// 1. Live-observed SAP HANA 2.0 FK triggers on parent and child tables pass.
	vector<HanaValidatedFKRef> refs = {{"SYSTEM", "t_diag_hana_k", "fk_diag_hana", "SYSTEM", "t_diag_hana_p"}};
	std::unordered_map<string, std::unordered_set<string>> deps = {
	    {TKey("SYSTEM", "_SYS_TRIGGER_RUL_UPD_169080_#0_#"),
	     {TKey("SYSTEM", "t_diag_hana_p"), TKey("SYSTEM", "t_diag_hana_k")}},
	    {TKey("SYSTEM", "_SYS_TRIGGER_RUL_DEL_169080_#0_#"),
	     {TKey("SYSTEM", "t_diag_hana_p"), TKey("SYSTEM", "t_diag_hana_k")}},
	    {TKey("SYSTEM", "_SYS_TRIGGER_REF_INS_169080_#0_#"),
	     {TKey("SYSTEM", "t_diag_hana_p"), TKey("SYSTEM", "t_diag_hana_k")}},
	    {TKey("SYSTEM", "_SYS_TRIGGER_REF_UPD_169080_#0_#"),
	     {TKey("SYSTEM", "t_diag_hana_p"), TKey("SYSTEM", "t_diag_hana_k")}},
	};
	vector<HanaTriggerRow> parent_trigs = {
	    {"SYSTEM", "_SYS_TRIGGER_RUL_UPD_169080_#0_#", "169083", "AFTER", "UPDATE", "ROW", "TRUE", "TRUE"},
	    {"SYSTEM", "_SYS_TRIGGER_RUL_DEL_169080_#0_#", "169084", "AFTER", "DELETE", "ROW", "TRUE", "TRUE"},
	};
	vector<HanaTriggerRow> child_trigs = {
	    {"SYSTEM", "_SYS_TRIGGER_REF_INS_169080_#0_#", "169081", "AFTER", "INSERT", "ROW", "TRUE", "TRUE"},
	    {"SYSTEM", "_SYS_TRIGGER_REF_UPD_169080_#0_#", "169082", "AFTER", "UPDATE", "ROW", "TRUE", "TRUE"},
	};
	assert(ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_p", refs, parent_trigs, deps));
	assert(ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, child_trigs, deps));

	// 2. Empty triggers always pass.
	assert(ValidateHanaTableTriggers("SYSTEM", "no_trig", {}, {}, {}));

	// 3. Self-referencing FK passes with single-table dependency set.
	vector<HanaValidatedFKRef> self_refs = {{"SYSTEM", "emp", "fk_mgr", "SYSTEM", "emp"}};
	std::unordered_map<string, std::unordered_set<string>> self_deps = {
	    {TKey("SYSTEM", "_SYS_TRIGGER_REF_INS_200_#0_#"), {TKey("SYSTEM", "emp")}},
	    {TKey("SYSTEM", "_SYS_TRIGGER_RUL_DEL_200_#0_#"), {TKey("SYSTEM", "emp")}},
	};
	vector<HanaTriggerRow> self_trigs = {
	    {"SYSTEM", "_SYS_TRIGGER_REF_INS_200_#0_#", "201", "AFTER", "INSERT", "ROW", "TRUE", "TRUE"},
	    {"SYSTEM", "_SYS_TRIGGER_RUL_DEL_200_#0_#", "202", "AFTER", "DELETE", "ROW", "TRUE", "TRUE"},
	};
	assert(ValidateHanaTableTriggers("SYSTEM", "emp", self_refs, self_trigs, self_deps));

	// 4. Composite FK (multiple rows sharing one constraint_name) passes.
	vector<HanaValidatedFKRef> comp_refs = {
	    {"SYSTEM", "t_diag_hana_k", "fk_comp", "SYSTEM", "t_diag_hana_p"},
	    {"SYSTEM", "t_diag_hana_k", "fk_comp", "SYSTEM", "t_diag_hana_p"},
	};
	assert(ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", comp_refs, child_trigs, deps));

	// 5. Negative: user trigger on table with valid FK must be rejected.
	auto with_user = child_trigs;
	with_user.push_back({"SYSTEM", "my_audit_trigger", "999", "AFTER", "INSERT", "ROW", "TRUE", "TRUE"});
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, with_user, deps));

	// 6. Negative: internal trigger name when refs is empty must be rejected.
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", {}, child_trigs, deps));

	// 7. Negative: wrong event, BEFORE, STATEMENT, IS_VALID=FALSE, IS_ENABLED=FALSE.
	auto bad = child_trigs;
	bad[0].event = "DELETE";
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, bad, deps));
	bad = child_trigs;
	bad[0].action_time = "BEFORE";
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, bad, deps));
	bad = child_trigs;
	bad[0].action_level = "STATEMENT";
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, bad, deps));
	bad = child_trigs;
	bad[0].is_valid = "FALSE";
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, bad, deps));
	bad = child_trigs;
	bad[0].is_enabled = "FALSE";
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, bad, deps));

	// 8. Negative: role mismatch (REF_INS on parent-only, RUL_DEL on child-only).
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_p", refs, child_trigs, deps));
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, parent_trigs, deps));

	// 9. Negative: missing table dep or extra 3rd-table dep.
	std::unordered_map<string, std::unordered_set<string>> missing_deps = {
	    {TKey("SYSTEM", "_SYS_TRIGGER_REF_INS_169080_#0_#"), {TKey("SYSTEM", "t_diag_hana_k")}},
	    {TKey("SYSTEM", "_SYS_TRIGGER_REF_UPD_169080_#0_#"),
	     {TKey("SYSTEM", "t_diag_hana_p"), TKey("SYSTEM", "t_diag_hana_k")}},
	};
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, child_trigs, missing_deps));

	auto extra_deps = deps;
	extra_deps[TKey("SYSTEM", "_SYS_TRIGGER_REF_INS_169080_#0_#")].insert(TKey("SYSTEM", "other_tbl"));
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, child_trigs, extra_deps));

	// 10. Negative: distinct fk_id count exceeding distinct FK count in refs.
	auto extra_fk_id_deps = deps;
	extra_fk_id_deps[TKey("SYSTEM", "_SYS_TRIGGER_REF_UPD_999999_#0_#")] = {
	    TKey("SYSTEM", "t_diag_hana_p"), TKey("SYSTEM", "t_diag_hana_k")};
	vector<HanaTriggerRow> extra_fk_id_trigs = {
	    {"SYSTEM", "_SYS_TRIGGER_REF_INS_169080_#0_#", "169081", "AFTER", "INSERT", "ROW", "TRUE", "TRUE"},
	    {"SYSTEM", "_SYS_TRIGGER_REF_UPD_999999_#0_#", "169099", "AFTER", "UPDATE", "ROW", "TRUE", "TRUE"},
	};
	assert(!ValidateHanaTableTriggers("SYSTEM", "t_diag_hana_k", refs, extra_fk_id_trigs, extra_fk_id_deps));

	// 11. Negative: malformed suffixes.
	HanaFKTriggerIdentity parsed;
	assert(!ParseHanaInternalFKTriggerName("_SYS_TRIGGER_REF_INS_abc_#0_#", parsed));
	assert(!ParseHanaInternalFKTriggerName("_SYS_TRIGGER_REF_INS_169080_#0_#extra", parsed));
	assert(!ParseHanaInternalFKTriggerName("_SYS_TRIGGER_REF_INS__#0_#", parsed));
	assert(!ParseHanaInternalFKTriggerName("_SYS_TRIGGER_REF_DEL_169080_#0_#", parsed));
	assert(!ParseHanaInternalFKTriggerName("_SYS_TRIGGER_RUL_INS_169080_#0_#", parsed));
	assert(!ParseHanaInternalFKTriggerName("SYS_TRIGGER_REF_INS_169080_#0_#", parsed));

	std::puts("PASS: HANA internal FK trigger validation");
	return 0;
}
