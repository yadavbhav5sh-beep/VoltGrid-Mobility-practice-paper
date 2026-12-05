# Q28(c): Measure the quality of the technician-note extraction against the reference labels,
# field by field, and store the results in vg_practice.gold.q28_extraction_quality.
#
# Method: exact match per field on the labelled sample notes.
# - parts_replaced: multiple codes compared order-insensitively; empty/null/'none' all mean none.
# - downtime_hours: compared numerically with a 0.01 tolerance (null == null counts as a match).
from pyspark.sql import Row
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

FIELDS = ["fault_category", "component", "parts_replaced", "severity",
          "follow_up_required", "downtime_hours"]


def norm_parts(s):
    if s is None or s == "" or s == "none":
        return "none"
    return "|".join(sorted(str(s).split("|")))


ext = {r["note_id"]: r for r in spark.table("vg_practice.silver.technician_notes_extracted").collect()}
labels = spark.table("vg_practice.bronze.technician_notes_labels").collect()

stats = {f: {"n": 0, "match": 0} for f in FIELDS}
mismatches = []
rows_perfect = 0

for lr in labels:
    nid = lr["note_id"]
    er = ext.get(nid)
    row_ok = True
    for f in FIELDS:
        stats[f]["n"] += 1
        ev = er[f] if er is not None else None
        lv = lr[f]
        matched = False
        if f == "parts_replaced":
            matched = norm_parts(ev) == norm_parts(lv)
        elif f == "downtime_hours":
            if ev is None and lv is None:
                matched = True
            elif ev is not None and lv is not None:
                matched = abs(float(ev) - float(lv)) < 0.01
        else:
            matched = ev == lv
        if matched:
            stats[f]["match"] += 1
        else:
            row_ok = False
            mismatches.append((nid, f, ev, lv))
    if row_ok:
        rows_perfect += 1

METHOD = ("Exact match per field on the labelled sample; parts codes compared order-insensitively "
          "(empty = none); downtime compared numerically (tolerance 0.01).")

result_rows = []
for f in FIELDS:
    n, m = stats[f]["n"], stats[f]["match"]
    result_rows.append(Row(
        field=f, method=METHOD, n_labelled=n, n_match=m,
        accuracy_pct=round(100.0 * m / n, 1) if n else None,
    ))
result_rows.append(Row(
    field="all_six_fields_perfect", method=METHOD,
    n_labelled=len(labels), n_match=rows_perfect,
    accuracy_pct=round(100.0 * rows_perfect / len(labels), 1) if labels else None,
))

result_schema = StructType([
    StructField("field", StringType()),
    StructField("method", StringType()),
    StructField("n_labelled", IntegerType()),
    StructField("n_match", IntegerType()),
    StructField("accuracy_pct", DoubleType()),
])

result = spark.createDataFrame(result_rows, result_schema)
result.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "vg_practice.gold.q28_extraction_quality"
)

print("Q28(c) extraction quality vs reference labels:")
result.show(truncate=False)
print(f"\nrow-level: {rows_perfect}/{len(labels)} notes have all six fields correct")
if mismatches:
    print("\nmismatch details (note_id, field, extracted, label):")
    for m in mismatches:
        print(" ", m)