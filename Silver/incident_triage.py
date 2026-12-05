# Q32: Incident triage — automated workflow turning each incident report into a maintenance
# ticket. The model drafts the ticket fields (ai_extract, v2.1), the workflow then VALIDATES
# every ticket in plain Python against the five business rules. An invalid ticket gets up to
# two AI correction attempts (re-draft with the exact violations fed back). A ticket still
# invalid after both attempts is recorded as invalid with its remaining violations.
#
# Rules enforced by validate_ticket():
#   R1  priority must be P1 whenever safety_risk is true, or whenever the station is at a
#       Highway site and completely out of service.
#   R2  response_due_hours must be positive and no more than 4 (P1), 24 (P2), 72 (P3), 168 (P4).
#   R3  every part must exist in the parts catalog and be compatible with the station charger type.
#   R4  no parts at all when fault_category is firmware_fault or no_fault_found.
#   R5  the summary must be at most 40 words.
#
# Outputs:
#   vg_practice.silver.incident_tickets       — one row per incident (final ticket + attempt info)
#   vg_practice.silver.incident_triage_trace  — every draft attempt with its violations
import json
from pyspark.sql import Row
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, StringType, StructField, StructType,
)

FAULT_LABELS = ["cable_wear", "connector_damage", "cooling_failure", "display_failure",
                "firmware_fault", "ground_fault", "network_outage", "no_fault_found",
                "payment_terminal"]
DUE_CAPS = {"P1": 4, "P2": 24, "P3": 72, "P4": 168}
MAX_CORRECTION_ATTEMPTS = 2

# ---- reference data: parts catalog + station dimension (registry union historical rows) ----
catalog_rows = spark.table("vg_practice.bronze.parts_catalog").orderBy("part_code").collect()
PART_CODES = [r["part_code"] for r in catalog_rows]
COMPAT = {r["part_code"]: set(r["compatible_charger_types"].split("|")) for r in catalog_rows}

DIM = {}
for r in spark.sql(
    "SELECT station_id, site_type, charger_type FROM vg_practice.silver.station_registry "
    "UNION ALL "
    "SELECT c.station_id, c.site_type, c.charger_type FROM vg_practice.silver.stations_clean c "
    "WHERE c.station_id NOT IN (SELECT station_id FROM vg_practice.silver.station_registry)"
).collect():
    DIM[r["station_id"]] = (r["site_type"], r["charger_type"])

schema = ("{"
    "\"fault_category\": {\"type\": \"enum\", \"labels\": " + json.dumps(FAULT_LABELS) + "}, "
    "\"safety_risk\": {\"type\": \"boolean\"}, "
    "\"completely_out_of_service\": {\"type\": \"boolean\"}, "
    "\"priority\": {\"type\": \"enum\", \"labels\": [\"P1\", \"P2\", \"P3\", \"P4\"]}, "
    "\"response_due_hours\": {\"type\": \"number\", "
    "\"description\": \"Positive deadline in hours for the maintenance response\"}, "
    "\"parts\": {\"type\": \"array\", \"items\": {\"type\": \"object\", \"properties\": "
    "{\"part_code\": {\"type\": \"enum\", \"labels\": " + json.dumps(PART_CODES) + "}}}}, "
    "\"summary\": {\"type\": \"string\", "
    "\"description\": \"Maintenance summary of at most 40 words\"}}")


CATALOG_COMPAT = ", ".join(
    f"{r['part_code']} compatible with {r['compatible_charger_types']}"
    for r in catalog_rows
)

# ai_extract requires a LITERAL options map, so the per-station context and any correction
# feedback travel inside the input TEXT column instead; the instruction below is one literal.
INSTR = (
    "You triage an EV-charging incident report into a maintenance ticket. The input text ends "
    "with a [STATION CONTEXT: ...] section giving the site type and charger type of the station. "
    "fault_category = the main fault found. "
    "safety_risk = true only for electrical hazards: electric shock or a tingling sensation, "
    "earth leakage or an E205 earth trip, or torn cable insulation with copper visible. "
    "completely_out_of_service = true only when no charging at all is possible (stuck on boot "
    "logo with no sessions, or offline so that drivers cannot start sessions); false when app "
    "payments still work, charging still works, power is only reduced, or only one connector "
    "is affected. "
    "priority: P1 whenever safety_risk is true, or when the station is at a Highway site and "
    "completely out of service; otherwise P2 for a complete outage or a serious fault (cable "
    "wear, connector damage, cooling failure, payment terminal down), P3 for minor faults "
    "(cracked display, single connector not latching), P4 when no fault found. "
    "response_due_hours = a positive deadline in hours, at most 4 for P1, 24 for P2, 72 for "
    "P3 and 168 for P4. "
    "parts = catalog part codes that must be replaced. Catalog: " + CATALOG_COMPAT + ". List "
    "ONLY codes whose compatible charger types include the charger type from the station "
    "context; empty when fault_category is firmware_fault or no_fault_found. "
    "summary = a maintenance summary of AT MOST 40 words. "
    "If the input contains a [PREVIOUS DRAFT (JSON): ...] and [VIOLATIONS TO FIX: ...] section, "
    "return the corrected ticket fixing EVERY listed violation while keeping the incident "
    "facts unchanged."
)


# ---------------- validation (the five business rules, deterministic) ----------------
def validate_ticket(station_id, draft):
    """Return the list of violations; an empty list means the ticket is valid."""
    site_type, charger_type = DIM[station_id]
    v = []
    fault = draft["fault_category"]
    prio = draft["priority"]
    due = draft["response_due_hours"]
    parts = draft["parts"]

    if fault not in FAULT_LABELS:
        v.append("fault_category missing or invalid: " + repr(fault))
    if not isinstance(draft["safety_risk"], bool):
        v.append("safety_risk missing or invalid: " + repr(draft["safety_risk"]))
    if not isinstance(draft["completely_out_of_service"], bool):
        v.append("completely_out_of_service missing or invalid")

    if prio not in DUE_CAPS:
        v.append("priority missing or invalid: " + repr(prio))
    else:
        if draft["safety_risk"] is True and prio != "P1":
            v.append("priority must be P1 because safety_risk is true")
        if (draft["completely_out_of_service"] is True and site_type == "Highway"
                and prio != "P1"):
            v.append("priority must be P1 because the station is at a Highway site and "
                     "completely out of service")
        if not isinstance(due, (int, float)):
            v.append("response_due_hours missing or invalid: " + repr(due))
        else:
            due = float(due)
            if due <= 0:
                v.append(f"response_due_hours must be positive, got {due}")
            elif due > DUE_CAPS[prio]:
                v.append(f"response_due_hours {due} exceeds the maximum {DUE_CAPS[prio]} for {prio}")

    for p in parts:
        if p not in PART_CODES:
            v.append(f"part {p} is not in the parts catalog")
        elif charger_type not in COMPAT[p]:
            v.append(f"part {p} is not compatible with charger type {charger_type}")
    if fault in ("firmware_fault", "no_fault_found") and parts:
        v.append(f"no parts may be listed when fault_category is {fault}")

    word_count = len((draft["summary"] or "").split())
    if word_count > 40:
        v.append(f"summary has {word_count} words, the maximum is 40")
    return v


# ---------------- AI round runner ----------------
def parse_draft(variant):
    """ai_extract variant -> (ticket draft dict, error message or None)."""
    if variant is None:
        return None, "ai_extract returned no result"
    d = json.loads(variant.toJson())
    if d.get("error_message"):
        return None, "ai_extract error: " + str(d["error_message"])
    resp = d.get("response") or {}

    def get(field):
        return (resp.get(field) or {}).get("value")

    codes = []
    for p in resp.get("parts") or []:
        code = ((p or {}).get("part_code") or {}).get("value")
        if code:
            codes.append(code)
    draft = {
        "fault_category": get("fault_category"),
        "safety_risk": get("safety_risk"),
        "completely_out_of_service": get("completely_out_of_service"),
        "priority": get("priority"),
        "response_due_hours": get("response_due_hours"),
        "parts": codes,
        "summary": get("summary") or "",
    }
    return draft, None


def run_ai_round(round_incidents, prev_drafts=None, prev_violations=None):
    """One model pass over the given incidents; returns {incident_id: (draft, error)}.

    Station context (and, on correction rounds, the previous draft and its violations) are
    appended to the input TEXT because ai_extract options must be SQL literals.
    """
    rows = []
    for inc in round_incidents:
        site_type, charger_type = DIM[inc["station_id"]]
        text = (inc["description"]
                + f" [STATION CONTEXT: {site_type} site, {charger_type} chargers.]")
        if prev_drafts is not None:  # correction attempt: feed back the draft + violations
            inc_id = inc["incident_id"]
            text += (" [PREVIOUS DRAFT (JSON): " + json.dumps(prev_drafts[inc_id])
                     + ". VIOLATIONS TO FIX: " + "; ".join(prev_violations[inc_id]) + "]")
        rows.append((inc["incident_id"], text))
    spark.createDataFrame(rows, ["incident_id", "text"]) \
        .createOrReplaceTempView("triage_round")
    spark.sql(
        "CREATE OR REPLACE TABLE vg_practice.silver.incident_triage_ai AS "
        "SELECT incident_id, "
        "ai_extract(text, '" + schema + "', "
        "MAP('version','2.1','instructions','" + INSTR.replace("'", "''") + "')) AS ai_result "
        "FROM triage_round"
    )
    out = {}
    for r in spark.table("vg_practice.silver.incident_triage_ai").collect():
        out[r["incident_id"]] = parse_draft(r["ai_result"])
    return out


# ---------------- main workflow ----------------
incidents = spark.table("vg_practice.bronze.incident_reports").orderBy("incident_id").collect()
inc_map = {i["incident_id"]: i for i in incidents}
print(f"incident reports loaded: {len(incidents)}")

# Attempt 0 = the first ticket drafted for every incident.
drafts, violations, trace = {}, {}, []
ATTEMPT_LABELS = {0: "initial draft", 1: "correction attempt 1", 2: "correction attempt 2"}


def record_attempt(inc_id, attempt_no, draft, viols):
    trace.append(Row(
        incident_id=inc_id,
        attempt_no=attempt_no,
        attempt_label=ATTEMPT_LABELS[attempt_no],
        draft_ticket=json.dumps(draft) if draft is not None else None,
        violations="; ".join(viols),
        is_valid=not viols,
    ))


results = run_ai_round(incidents)
for inc_id, (draft, err) in results.items():
    viols = ["ticket could not be generated: " + err] if err else \
            validate_ticket(inc_map[inc_id]["station_id"], draft)
    drafts[inc_id], violations[inc_id] = draft, viols
    record_attempt(inc_id, 0, draft, viols)

first_attempt_valid = {i: not violations[i] for i in drafts}

# Correction attempts: at most MAX_CORRECTION_ATTEMPTS re-drafts for every invalid ticket.
for attempt_no in range(1, MAX_CORRECTION_ATTEMPTS + 1):
    todo = sorted(i for i in drafts if violations[i])
    if not todo:
        break
    print(f"correction attempt {attempt_no}: {len(todo)} invalid ticket(s) to fix")
    results = run_ai_round([inc_map[i] for i in todo], drafts, violations)
    for inc_id in todo:
        draft, err = results[inc_id]
        viols = ["ticket could not be generated: " + err] if err else \
                validate_ticket(inc_map[inc_id]["station_id"], draft)
        drafts[inc_id], violations[inc_id] = draft, viols
        record_attempt(inc_id, attempt_no, draft, viols)

# ---------------- final ticket table ----------------
out_rows = []
for inc_id in sorted(inc_map):
    inc = inc_map[inc_id]
    site_type, charger_type = DIM[inc["station_id"]]
    d = drafts.get(inc_id) or {}
    first_valid = first_attempt_valid.get(inc_id, False)
    final_valid = not violations.get(inc_id, ["never processed"])
    if first_valid:
        status, attempts_used = "valid_first_attempt", 0
    elif final_valid:
        status = "valid_after_correction"
        attempts_used = sum(1 for t in trace if t["incident_id"] == inc_id) - 1
    else:
        status, attempts_used = "invalid_after_max_attempts", MAX_CORRECTION_ATTEMPTS
    parts = [p for p in (d.get("parts") or []) if p in PART_CODES]
    due = d.get("response_due_hours")
    out_rows.append(Row(
        incident_id=inc_id,
        station_id=inc["station_id"],
        fault_category=d.get("fault_category"),
        priority=d.get("priority"),
        safety_risk=d.get("safety_risk"),
        response_due_hours=float(due) if isinstance(due, (int, float)) else None,
        parts="|".join(parts) if parts else "none",
        summary=d.get("summary"),
        station_site_type=site_type,
        station_charger_type=charger_type,
        completely_out_of_service=d.get("completely_out_of_service"),
        attempts_used=attempts_used,
        first_attempt_valid=first_valid,
        final_status=status,
        last_violations="; ".join(violations[inc_id]) if violations.get(inc_id) else None,
    ))

tickets_schema = StructType([
    StructField("incident_id", StringType()),
    StructField("station_id", StringType()),
    StructField("fault_category", StringType()),
    StructField("priority", StringType()),
    StructField("safety_risk", BooleanType()),
    StructField("response_due_hours", DoubleType()),
    StructField("parts", StringType()),
    StructField("summary", StringType()),
    StructField("station_site_type", StringType()),
    StructField("station_charger_type", StringType()),
    StructField("completely_out_of_service", BooleanType()),
    StructField("attempts_used", IntegerType()),
    StructField("first_attempt_valid", BooleanType()),
    StructField("final_status", StringType()),
    StructField("last_violations", StringType()),
])
spark.createDataFrame(out_rows, tickets_schema).write.mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable("vg_practice.silver.incident_tickets")

trace_schema = StructType([
    StructField("incident_id", StringType()),
    StructField("attempt_no", IntegerType()),
    StructField("attempt_label", StringType()),
    StructField("draft_ticket", StringType()),
    StructField("violations", StringType()),
    StructField("is_valid", BooleanType()),
])
spark.createDataFrame(trace, trace_schema).write.mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable("vg_practice.silver.incident_triage_trace")

# ---------------- submission numbers ----------------
n = len(incidents)
valid_first = sum(first_attempt_valid.values())
valid_final = sum(1 for r in out_rows if r["final_status"] != "invalid_after_max_attempts")
print(f"\ntickets written: {len(out_rows)} -> vg_practice.silver.incident_tickets "
      f"(+ {len(trace)} trace rows in vg_practice.silver.incident_triage_trace)")
print(f"valid on the first attempt: {valid_first}/{n} = {100.0 * valid_first / n:.1f}%")
print(f"valid after correction:     {valid_final}/{n} = {100.0 * valid_final / n:.1f}%")

from pyspark.sql import functions as F
print("\ntickets per priority (final tickets):")
spark.table("vg_practice.silver.incident_tickets") \
    .groupBy("priority").count().orderBy("priority").show()

invalid_rows = [r for r in out_rows if r["final_status"] == "invalid_after_max_attempts"]
print(f"incidents that remained invalid after both correction attempts: {len(invalid_rows)}")
for r in invalid_rows:
    print(f"  {r['incident_id']} ({r['station_id']}): {r['last_violations']}")

print("\nsample tickets:")
spark.table("vg_practice.silver.incident_tickets").orderBy("incident_id").show(5, truncate=40)
