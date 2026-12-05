# Q30: Charging performance measures.
#
# (a) Creates the Unity Catalog metric view vg_practice.gold.charging_performance over
#     vg_practice.silver.charging_sessions_clean joined to the station dimension
#     (current registry + historical master rows, so orphaned sessions keep their region).
#     Measures: session_count, energy_delivered_kwh, revenue_inr, success_rate,
#     failure_rate, avg_realized_price_per_kwh, avg_idle_minutes.
#     Dimensions: station_id, station_name, operator_region, city, site_type,
#     charger_type, session_date, day_type, plug_in_ts (timestamp for rolling windows).
# (b) Answers the four questions using ONLY the metric view.
# (c) Alert backtest: stations with >= 5 sessions in the 24 hours before 2026-12-01 00:00
#     and a failure rate above 15% over those sessions (the scheduled alert query itself
#     is registered separately with a rolling current_timestamp() - 24 h window).

MV = "vg_practice.gold.charging_performance"

DDL = f"""
CREATE OR REPLACE VIEW {MV}
WITH METRICS
LANGUAGE YAML
AS $$
  version: 1.1
  comment: >-
    Charging performance measures over clean charging sessions joined to the station
    dimension (current station registry unioned with historical master rows so that
    sessions of deleted stations still resolve their region, city, site and charger type).
  source: >
    SELECT
      s.session_id,
      s.station_id,
      s.plug_in_ts,
      s.session_date,
      s.energy_kwh,
      s.amount_inr,
      s.idle_minutes,
      s.outcome,
      d.station_name,
      d.operator_region,
      d.city,
      d.site_type,
      d.charger_type
    FROM vg_practice.silver.charging_sessions_clean s
    LEFT JOIN (
      SELECT station_id, station_name, operator_region, city, site_type, charger_type
      FROM vg_practice.silver.station_registry
      UNION ALL
      SELECT c.station_id, c.station_name, c.operator_region, c.city, c.site_type, c.charger_type
      FROM vg_practice.silver.stations_clean c
      WHERE c.station_id NOT IN (SELECT station_id FROM vg_practice.silver.station_registry)
    ) d ON s.station_id = d.station_id
  dimensions:
    - name: station_id
      expr: station_id
    - name: station_name
      expr: station_name
    - name: operator_region
      expr: operator_region
    - name: city
      expr: city
    - name: site_type
      expr: site_type
    - name: charger_type
      expr: charger_type
    - name: session_date
      expr: session_date
    - name: day_type
      expr: CASE WHEN DAYOFWEEK(session_date) IN (1, 7) THEN 'Weekend' ELSE 'Weekday' END
    - name: plug_in_ts
      expr: plug_in_ts
  measures:
    - name: session_count
      expr: COUNT(1)
    - name: energy_delivered_kwh
      expr: SUM(energy_kwh)
    - name: revenue_inr
      expr: SUM(amount_inr)
    - name: success_rate
      expr: SUM(CASE WHEN outcome = 'Completed' THEN 1 ELSE 0 END) / COUNT(1)
    - name: failure_rate
      expr: SUM(CASE WHEN outcome <> 'Completed' THEN 1 ELSE 0 END) / COUNT(1)
    - name: avg_realized_price_per_kwh
      expr: SUM(amount_inr) / SUM(energy_kwh)
    - name: avg_idle_minutes
      expr: AVG(idle_minutes)
$$
"""

print("(a) creating metric view...")
spark.sql(DDL)
print(f"created {MV}")

# ---------------- (b) answers, using ONLY the metric view ----------------
print("\n(b)(1) South region: total energy delivered and success rate")
spark.sql(f"""
    SELECT MEASURE(`energy_delivered_kwh`) AS total_energy_kwh,
           MEASURE(`success_rate`) AS success_rate
    FROM {MV}
    WHERE `operator_region` = 'South'
    GROUP BY ALL
""").show()

print("(b)(2) three stations with the highest failure rate")
spark.sql(f"""
    WITH ranked AS (
      SELECT `station_id`, `station_name`, MEASURE(`failure_rate`) AS failure_rate,
             ROW_NUMBER() OVER (ORDER BY MEASURE(`failure_rate`) DESC) AS rk
      FROM {MV}
      GROUP BY ALL
    )
    SELECT `station_id`, `station_name`, failure_rate
    FROM ranked
    WHERE rk <= 3
""").show()

print("(b)(3) average realised price per kWh by charger type, before vs on/after 15 Nov 2026")
spark.sql(f"""
    SELECT `charger_type`,
           CASE WHEN `session_date` < DATE'2026-11-15'
                THEN 'before 15 Nov 2026' ELSE 'on or after 15 Nov 2026' END AS period,
           MEASURE(`avg_realized_price_per_kwh`) AS avg_price_per_kwh
    FROM {MV}
    GROUP BY ALL
    ORDER BY `charger_type`, period
""").show()

print("(b)(4) average idle minutes by site type, weekday vs weekend")
spark.sql(f"""
    SELECT `site_type`, `day_type`, MEASURE(`avg_idle_minutes`) AS avg_idle_minutes
    FROM {MV}
    GROUP BY ALL
    ORDER BY `site_type`, `day_type`
""").show()

# ---------------- (c) alert backtest as of 2026-12-01 00:00 ----------------
print("\n(c) stations the alert would return as of 2026-12-01 00:00")
print("    (>= 5 sessions in the previous 24 h and failure rate above 15% over them)")
spark.sql(f"""
    SELECT `station_id`, `station_name`,
           MEASURE(`session_count`) AS sessions_24h,
           MEASURE(`failure_rate`) AS failure_rate
    FROM {MV}
    WHERE `plug_in_ts` >= '2026-11-30 00:00:00' AND `plug_in_ts` < '2026-12-01 00:00:00'
    GROUP BY ALL
    HAVING sessions_24h >= 5 AND failure_rate > 0.15
    ORDER BY failure_rate DESC
""").show(truncate=False)
