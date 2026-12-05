# Q28(a)(b): Technician notes -> structured extraction with a language model called from SQL (ai_extract).
# One row per note is written to vg_practice.silver.technician_notes_extracted.
# A note whose processing fails stays in the table with processing_status='failed' and the reason.
import json
from pyspark.sql import Row
from pyspark.sql.types import (
    BooleanType, DateType, DoubleType, StringType, StructField, StructType,
)

FAULT_LABELS = ["cable_wear", "connector_damage", "cooling_failure", "display_failure",
                "firmware_fault", "ground_fault", "network_outage", "no_fault_found",
                "payment_terminal"]
COMPONENT_LABELS = ["cable", "connector", "cooling", "display", "electrical",
                    "electronics", "network", "payment", "none"]
SEVERITY_LABELS = ["critical", "high", "medium", "low"]

catalog_rows = spark.table("vg_practice.bronze.parts_catalog").orderBy("part_code").collect()
PART_CODES = [r["part_code"] for r in catalog_rows]
CATALOG = ", ".join(r["part_code"] + "=" + r["part_name"] for r in catalog_rows)

schema = ("{"
    "\"fault_category\": {\"type\": \"enum\", \"labels\": " + json.dumps(FAULT_LABELS) + "}, "
    "\"component\": {\"type\": \"enum\", \"labels\": " + json.dumps(COMPONENT_LABELS) + "}, "
    "\"parts_replaced\": {\"type\": \"array\", \"items\": {\"type\": \"object\", \"properties\": "
    "{\"part_code\": {\"type\": \"enum\", \"labels\": " + json.dumps(PART_CODES) + "}}}}, "
    "\"severity\": {\"type\": \"enum\", \"labels\": " + json.dumps(SEVERITY_LABELS) + "}, "
    "\"follow_up_required\": {\"type\": \"boolean\"}, "
    "\"downtime_hours\": {\"type\": \"number\", \"description\": \"Hours the unit was out of service as stated; null if not stated\"}}")

instr = ("Inputs are field notes by EV-charging technicians after maintenance visits. Extract: "
         "fault_category and component = the main fault found. component follows the main fault type: ground or earth faults and RCD or earth-leakage trips are electrical even when a connector number is mentioned; a stuck boot screen that was reflashed points to firmware on electronics, not display. parts_replaced = every catalog part actually "
         "replaced/swapped/installed this visit from: " + CATALOG + ". Empty array if none. "
         "severity, ALWAYS pick one: critical = any earth or ground fault, RCD or earth-leakage trip, or safety isolation, regardless of downtime; "
         "high = cable wear, connector damage, network outage, or cooling faults with about 4 or more hours downtime; "
         "medium = firmware and payment-terminal faults at any downtime, and cooling faults with less than about 4 hours downtime; "
         "low = display faults, quick fixes, or no fault found. "
         "follow_up_required, ALWAYS true or false: true if a follow-up visit, revisit, re-check, monitoring, "
         "pending part order or unfinished work is mentioned; false otherwise. "
         "downtime_hours = stated out-of-service hours (0.5 for half an hour, 0 if the note says no downtime); "
         "null only if downtime is not mentioned at all.")

# 1) Run the model once per note and STORE the raw results (never recompute a sampled AI output)
spark.sql(
    "CREATE OR REPLACE TABLE vg_practice.silver.technician_notes_ai AS "
    "SELECT note_id, "
    "ai_extract(note_text, '" + schema + "', MAP('version','2.1','instructions','" + instr + "')) AS ai_result "
    "FROM vg_practice.bronze.technician_notes"
)

# 2) Parse + validate the stored results; every failed note keeps its row with the failure recorded
notes = {r["note_id"]: r for r in spark.table("vg_practice.bronze.technician_notes").collect()}

out_rows = []
for r in spark.table("vg_practice.silver.technician_notes_ai").collect():
    nid = r["note_id"]
    src = notes[nid]
    rec = {
        "note_id": nid, "station_id": src["station_id"], "visit_date": src["visit_date"],
        "technician_id": src["technician_id"],
        "fault_category": None, "component": None, "parts_replaced": None,
        "severity": None, "follow_up_required": None, "downtime_hours": None,
        "processing_status": "success", "failure_reason": None,
    }
    errors = []
    v = r["ai_result"]
    if v is None:
        errors.append("ai_extract returned no result (note_text null)")
    else:
        d = json.loads(v.toJson())
        if d.get("error_message"):
            errors.append("ai_extract error: " + str(d["error_message"]))
        else:
            resp = d.get("response") or {}

            def get(field):
                node = resp.get(field) or {}
                return node.get("value")

            fc = get("fault_category")
            comp = get("component")
            sev = get("severity")
            fu = get("follow_up_required")
            dt = get("downtime_hours")
            codes = []
            for p in resp.get("parts_replaced") or []:
                code = ((p or {}).get("part_code") or {}).get("value")
                if code:
                    codes.append(code)

            if fc not in FAULT_LABELS:
                errors.append("invalid fault_category: " + repr(fc))
                fc = None
            if comp not in COMPONENT_LABELS:
                errors.append("invalid component: " + repr(comp))
                comp = None
            if sev not in SEVERITY_LABELS:
                errors.append("invalid severity: " + repr(sev))
                sev = None
            if not isinstance(fu, bool):
                errors.append("invalid follow_up_required: " + repr(fu))
                fu = None
            bad = sorted(set(codes) - set(PART_CODES))
            if bad:
                errors.append("invalid part codes: " + ",".join(bad))
                codes = [c for c in codes if c in PART_CODES]
            if dt is not None:
                if not isinstance(dt, (int, float)) or dt < 0:
                    errors.append("invalid downtime_hours: " + repr(dt))
                    dt = None
                else:
                    dt = float(dt)
            rec.update(
                fault_category=fc, component=comp, severity=sev,
                follow_up_required=fu, downtime_hours=dt,
                parts_replaced="|".join(sorted(set(codes))) if codes else "none",
            )
    if errors:
        rec["processing_status"] = "failed"
        rec["failure_reason"] = "; ".join(errors)
    out_rows.append(Row(**rec))

out_schema = StructType([
    StructField("note_id", StringType()),
    StructField("station_id", StringType()),
    StructField("visit_date", DateType()),
    StructField("technician_id", StringType()),
    StructField("fault_category", StringType()),
    StructField("component", StringType()),
    StructField("parts_replaced", StringType()),
    StructField("severity", StringType()),
    StructField("follow_up_required", BooleanType()),
    StructField("downtime_hours", DoubleType()),
    StructField("processing_status", StringType()),
    StructField("failure_reason", StringType()),
])

out = spark.createDataFrame(out_rows, out_schema)
out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "vg_practice.silver.technician_notes_extracted"
)

total = out.count()
ok = out.where("processing_status = 'success'").count()
failed = total - ok
print(f"technician_notes_extracted: {total} rows | success: {ok} | failed: {failed}")
out.groupBy("fault_category").count().orderBy("count", ascending=False).show()
out.groupBy("severity").count().show()
if failed:
    out.where("processing_status = 'failed'").select("note_id", "failure_reason").show(truncate=False)