# Q29: Station registry - current state of every station with full CDC change-log history.
#
# Business rules:
#   - For any station, the change with the highest cdc_seq determines its state
#     (a change whose cdc_seq is not higher than the station's applied watermark has no effect).
#   - A change record already applied must have no further effect (same station + cdc_seq is skipped).
#   - A delete removes the station from the current view; the deletion stays traceable in the history.
#   - A station that has been deleted may be inserted again.
#   - An update for a station that has never existed is not applied; it is retained with the reason.
#
# Outputs:
#   vg_practice.silver.station_registry        - current view (one row per live station)
#   vg_practice.silver.station_registry_events  - full history: master baseline + every change record
#                                                 with processing_status and reason (applied / rejected /
#                                                 no-effect), so (b), (c) and (d) are answerable from the
#                                                 table's own history.
import datetime

import pandas as pd
from pyspark.sql import Row
from pyspark.sql.types import (
    DateType, IntegerType, StringType, StructField, StructType, TimestampType,
)

ATTRS = ["station_name", "operator_region", "city", "site_type", "charger_type",
         "connectors", "commissioned_date", "status"]
CDC_PATH = "/Volumes/vg_practice/raw/landing/cdc"

registry = {}          # station_id -> attribute dict (current, non-deleted stations only)
watermark = {}         # station_id -> cdc_seq of the last applied change (master baseline = 0)
ever_existed = set()    # every station_id that has existed at any point (master + inserts)
processed = set()       # (station_id, cdc_seq) already seen in any batch
history = []            # log rows


def norm_date(x):
    if x is None or (isinstance(x, float) and pd.isna(x)) or str(x) in ("", "None", "nan"):
        return None
    if isinstance(x, (datetime.date, datetime.datetime)):
        return x.date() if isinstance(x, datetime.datetime) else x
    return datetime.date.fromisoformat(str(x)[:10])


def norm_ts(x):
    if x is None or (isinstance(x, float) and pd.isna(x)) or str(x) in ("", "None", "nan"):
        return None
    return pd.Timestamp(x).to_pydatetime()


def clean_attr(a, v):
    if a == "connectors":
        return None if v is None or (isinstance(v, float) and pd.isna(v)) else int(v)
    if a == "commissioned_date":
        return norm_date(v)
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    return v.item() if hasattr(v, "item") else v

def log(batch, cdc_seq, op, row, processing_status, reason, station_id=None, payload=None):
    vals = {a: clean_attr(a, payload[a] if payload else row.get(a)) for a in ATTRS}
    history.append({
        "applied_order": len(history) + 1,
        "batch": batch,
        "cdc_seq": int(cdc_seq),
        "op": op,
        "station_id": station_id or row["station_id"],
        "source_ts": norm_ts(row.get("source_ts")),
        **vals,
        "processing_status": processing_status,
        "reason": reason,
    })


def registry_checksum():
    return hash(tuple(sorted(
        (sid, tuple(sorted((a, str(v)) for a, v in attrs.items())))
        for sid, attrs in registry.items()
    )))


# ---- 1) Baseline: station master records ----------------------------------
master_rows = spark.table("vg_practice.silver.stations_clean").orderBy("station_id").collect()
for r in master_rows:
    sid = r["station_id"]
    payload = {a: r[a] for a in ATTRS}
    registry[sid] = payload
    watermark[sid] = 0
    ever_existed.add(sid)
    history.append({
        "applied_order": len(history) + 1, "batch": "master", "cdc_seq": 0, "op": "BASELINE",
        "station_id": sid, "source_ts": None, **payload,
        "processing_status": "applied", "reason": "station master record",
    })
print(f"master baseline: {len(registry)} stations")


# ---- 2) CDC application with the business rules --------------------------
def apply_batch(batch_name, csv_file):
    df = pd.read_csv(f"{CDC_PATH}/{csv_file}").sort_values("cdc_seq")
    applied_changes = []
    for _, row in df.iterrows():
        sid = row["station_id"]
        seq = int(row["cdc_seq"])
        op = row["op"]

        # Rule: a change record already applied (same station + cdc_seq) has no further effect
        if (sid, seq) in processed:
            log(batch_name, seq, op, row, "no_effect",
                "change record already applied - no further effect")
            continue
        processed.add((sid, seq))

        # Rule: highest cdc_seq determines the state - a lower/equal seq cannot override
        wm = watermark.get(sid)
        if wm is not None and seq <= wm:
            log(batch_name, seq, op, row, "no_effect",
                f"stale - cdc_seq {seq} not higher than applied cdc_seq {wm} "
                f"(highest cdc_seq determines the state)")
            continue

        if op == "INSERT":
            if sid in registry:
                log(batch_name, seq, op, row, "no_effect", "insert for a station already in the current view")
                continue
            payload = {a: clean_attr(a, row[a]) for a in ATTRS}
            registry[sid] = payload            # fresh insert, or re-insert after a delete
            watermark[sid] = seq
            ever_existed.add(sid)
            log(batch_name, seq, op, row, "applied", None, payload=payload)
            applied_changes.append((sid, seq, "INSERT"))

        elif op == "UPDATE":
            if sid not in ever_existed:
                # Rule: an update for a station that has never existed must not be applied
                log(batch_name, seq, op, row, "rejected",
                    "update for a station that has never existed - not applied, retained")
                continue
            if sid not in registry:
                log(batch_name, seq, op, row, "no_effect",
                    "update for a station currently deleted (not in the current view)")
                continue
            payload = {a: clean_attr(a, row[a]) for a in ATTRS}
            registry[sid] = payload
            watermark[sid] = seq
            log(batch_name, seq, op, row, "applied", None, payload=payload)
            applied_changes.append((sid, seq, "UPDATE"))

        elif op == "DELETE":
            if sid not in registry:
                log(batch_name, seq, op, row, "no_effect", "delete for a station not in the current view")
                continue
            registry.pop(sid)                   # removed from current view; history keeps the tombstone
            watermark[sid] = seq
            log(batch_name, seq, op, row, "applied", "station deleted - tombstone retained in history")
            applied_changes.append((sid, seq, "DELETE"))

    return applied_changes


def counts():
    deleted_now = ever_existed - set(registry)
    return len(registry), len(deleted_now)


# ---- (b) Apply part 1, then part 2, then part 2 again ---------------------
print("\n--- applying part 1 ---")
apply_batch("part1", "station_changes_part1.csv")
cur, dele = counts()
print(f"current stations: {cur} | deleted stations: {dele}")
cs_before_p2 = registry_checksum()

print("\n--- applying part 2 (first time) ---")
p2_changes = apply_batch("part2", "station_changes_part2.csv")
cur, dele = counts()
print(f"current stations: {cur} | deleted stations: {dele}")
cs_after_p2 = registry_checksum()
applied_events_before_rerun = sum(1 for h in history if h["processing_status"] == "applied")

print("\n--- applying part 2 (second time: idempotency) ---")
p2_changes_again = apply_batch("part2_rerun", "station_changes_part2.csv")
cur2, dele2 = counts()
applied_events_after_rerun = sum(1 for h in history if h["processing_status"] == "applied")
print(f"current stations: {cur2} | deleted stations: {dele2}")
print(f"changes applied during the second run: {len(p2_changes_again)}")
print(f"registry unchanged after re-applying part 2: "
      f"{cs_after_p2 == registry_checksum() and (cur, dele) == (cur2, dele2)}")

# ---- (c) Which stations changed when part 2 was applied (from the history) --
print("\n(c) stations changed when part 2 was applied (from station_registry_events):")
for sid, seq, typ in p2_changes:
    print(f"    {sid}: {typ} (cdc_seq {seq})")

# ---- (d) ST025 and ST033: state before part 2 vs now (from the history) ----
print("\n(d) state before part 2 vs now:")
for sid in ("ST025", "ST033"):
    rows = [h for h in history if h["station_id"] == sid and h["processing_status"] == "applied"]
    before = [h for h in rows if h["batch"] in ("master", "part1")][-1]
    now = rows[-1]
    print(f"  {sid} before part 2 (batch={before['batch']}, seq {before['cdc_seq']}): "
          f"{before['station_name']} | {before['operator_region']} | {before['city']} | "
          f"{before['site_type']} | {before['charger_type']} | connectors={before['connectors']} | "
          f"{before['commissioned_date']} | {before['status']}")
    print(f"  {sid} now          (batch={now['batch']}, seq {now['cdc_seq']}): "
          f"{now['station_name']} | {now['operator_region']} | {now['city']} | "
          f"{now['site_type']} | {now['charger_type']} | connectors={now['connectors']} | "
          f"{now['commissioned_date']} | {now['status']}")

# ---- Rejected / no-effect records ----------------------------------------
print("\nrejected records:")
for h in history:
    if h["processing_status"] == "rejected":
        print(f"    {h['station_id']} cdc_seq {h['cdc_seq']} ({h['op']}, batch {h['batch']}): {h['reason']}")
print("no-effect (retained) records:")
for h in history:
    if h["processing_status"] == "no_effect":
        print(f"    {h['station_id']} cdc_seq {h['cdc_seq']} ({h['op']}, batch {h['batch']}): {h['reason']}")


# ---- 3) Persist tables ---------------------------------------------------
event_schema = StructType([
    StructField("applied_order", IntegerType()),
    StructField("batch", StringType()),
    StructField("cdc_seq", IntegerType()),
    StructField("op", StringType()),
    StructField("station_id", StringType()),
    StructField("source_ts", TimestampType()),
    StructField("station_name", StringType()),
    StructField("operator_region", StringType()),
    StructField("city", StringType()),
    StructField("site_type", StringType()),
    StructField("charger_type", StringType()),
    StructField("connectors", IntegerType()),
    StructField("commissioned_date", DateType()),
    StructField("status", StringType()),
    StructField("processing_status", StringType()),
    StructField("reason", StringType()),
])
events_df = spark.createDataFrame([Row(**h) for h in history], event_schema)
events_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "vg_practice.silver.station_registry_events"
)

reg_rows = []
for sid, attrs in registry.items():
    last = [h for h in history if h["station_id"] == sid and h["processing_status"] == "applied"][-1]
    reg_rows.append(Row(station_id=sid, **attrs,
                        last_cdc_seq=last["cdc_seq"], last_op=last["op"], last_batch=last["batch"]))
reg_schema = StructType([
    StructField("station_id", StringType()),
    StructField("station_name", StringType()),
    StructField("operator_region", StringType()),
    StructField("city", StringType()),
    StructField("site_type", StringType()),
    StructField("charger_type", StringType()),
    StructField("connectors", IntegerType()),
    StructField("commissioned_date", DateType()),
    StructField("status", StringType()),
    StructField("last_cdc_seq", IntegerType()),
    StructField("last_op", StringType()),
    StructField("last_batch", StringType()),
])
reg_df = spark.createDataFrame(reg_rows, reg_schema)
reg_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "vg_practice.silver.station_registry"
)

print(f"\nwrote vg_practice.silver.station_registry ({reg_df.count()} rows) "
      f"and vg_practice.silver.station_registry_events ({events_df.count()} rows)")
print(f"final: current stations {reg_df.count()} | deleted stations {len(ever_existed - set(registry))} "
      f"(tombstones traceable in station_registry_events)")