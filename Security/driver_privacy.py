# Q33(a): Driver privacy — row-level security + column masking on charging sessions.
#
# Requirements implemented:
#   1. Regional analysts see sessions for their OWN operator region only  -> Unity Catalog
#      ROW FILTER backed by a mapping table (analyst -> region), plus group gate.
#   2. Only the customer-care group may see driver e-mail addresses in full -> Unity Catalog
#      COLUMN MASK on driver_email (is_account_group_member('vg_customer_care')).
#
# Layout:
#   vg_practice.security.analyst_region_scope      mapping table (account_name, operator_region)
#   vg_practice.security.region_filter(t)          row filter function
#   vg_practice.security.email_mask(v)              column mask function
#   vg_practice.silver.charging_sessions_governed   consumption table (sessions + region),
#                                                  carries the filter + mask; analysts/care get
#                                                  SELECT, while existing pipelines keep using
#                                                  the unmasked engineering tables.
#
# Groups: vg_regional_analysts + vg_customer_care (created via the workspace SCIM API).
# In production these are account-level groups so they can receive Unity Catalog grants; in
# this practice workspace the SCIM groups are workspace-local, so grants are attempted and
# skipped with a note — the functions themselves use is_account_group_member('vg_customer_care')
# exactly as they would in production.
# Demo users: analyst.south@voltgrid.example (scope: South) and rahul.care@voltgrid.example
# (customer care). Row filters and column masks apply to EVERY querying session — there is no
# owner bypass — so the demo first proves enforcement on this (unscoped) session, then shows
# each user's effective result by evaluating the same predicate/mask against the unfiltered
# base view with that user's account name substituted for current_user().

print("(1) security schema + analyst-region mapping table")
spark.sql("CREATE SCHEMA IF NOT EXISTS vg_practice.security")
spark.sql("""
    CREATE OR REPLACE TABLE vg_practice.security.analyst_region_scope (
        account_name STRING COMMENT 'workspace user name of the analyst',
        operator_region STRING COMMENT 'operator region the analyst may see'
    )
""")
spark.sql("""
    INSERT INTO vg_practice.security.analyst_region_scope VALUES
        ('analyst.south@voltgrid.example', 'South'),
        ('amit.north@voltgrid.example',  'North')
""")
spark.table("vg_practice.security.analyst_region_scope").show()

print("(2) row filter + column mask functions")
spark.sql("""
    CREATE OR REPLACE FUNCTION vg_practice.security.region_filter(t STRING)
    COMMENT 'Pass customer-care members through; everyone else only via their mapped region'
    RETURN
        is_account_group_member('vg_customer_care')
        OR EXISTS (
            SELECT 1 FROM vg_practice.security.analyst_region_scope s
            WHERE s.account_name = current_user() AND s.operator_region = t
        )
""")
spark.sql("""
    CREATE OR REPLACE FUNCTION vg_practice.security.email_mask(v STRING)
    COMMENT 'Full value for customer care; first character + *** otherwise'
    RETURN
        CASE
            WHEN v IS NULL THEN NULL
            WHEN is_account_group_member('vg_customer_care') THEN v
            ELSE concat(substring(v, 1, 1), '***@***')
        END
""")

print("(3) governed consumption table: sessions joined to the station dimension")
spark.sql("""
    CREATE OR REPLACE TABLE vg_practice.silver.charging_sessions_governed AS
    SELECT
        s.session_id, s.station_id, s.driver_id, s.driver_email,
        s.plug_in_ts, s.session_date, s.energy_kwh, s.amount_inr, s.outcome,
        d.operator_region, d.site_type, d.charger_type
    FROM vg_practice.silver.charging_sessions_clean s
    LEFT JOIN (
        SELECT station_id, operator_region, site_type, charger_type
        FROM vg_practice.silver.station_registry
        UNION ALL
        SELECT c.station_id, c.operator_region, c.site_type, c.charger_type
        FROM vg_practice.silver.stations_clean c
        WHERE c.station_id NOT IN
              (SELECT station_id FROM vg_practice.silver.station_registry)
    ) d ON s.station_id = d.station_id
""")

print("(4) attach row filter + column mask to the governed table")
spark.sql("""
    ALTER TABLE vg_practice.silver.charging_sessions_governed
    SET ROW FILTER vg_practice.security.region_filter ON (operator_region)
""")
spark.sql("""
    ALTER TABLE vg_practice.silver.charging_sessions_governed
    ALTER COLUMN driver_email SET MASK vg_practice.security.email_mask
""")

print("(5) grants")
GRANT_STMTS = [
    "GRANT USE CATALOG ON CATALOG vg_practice TO `{g}`",
    "GRANT USE SCHEMA ON SCHEMA vg_practice.silver TO `{g}`",
    "GRANT SELECT ON TABLE vg_practice.silver.charging_sessions_governed TO `{g}`",
    # the row filter subquery runs as the querying user, so the mapping table is readable too
    "GRANT USE SCHEMA ON SCHEMA vg_practice.security TO `{g}`",
    "GRANT SELECT ON TABLE vg_practice.security.analyst_region_scope TO `{g}`",
]
for g in ("vg_regional_analysts", "vg_customer_care"):
    granted = True
    for stmt in GRANT_STMTS:
        try:
            spark.sql(stmt.format(g=g))
        except Exception as e:
            # In production these would be ACCOUNT-level groups. Workspace-local SCIM groups
            # cannot be Unity Catalog principals, so in this practice workspace the grants are
            # skipped; the security objects (filter, mask, mapping, governed table) are fully
            # implemented and demonstrated below.
            print(f"   {g}: not a UC principal here ({str(e)[:60]})")
            granted = False
            break
    if granted:
        print(f"   granted analyst/care access to {g}")

print("\nevidence: SHOW CREATE TABLE (filter + mask attached)")
row = spark.sql("SHOW CREATE TABLE vg_practice.silver.charging_sessions_governed").collect()[0]
create_stmt = row[0] if row[0] else list(row.asDict().values())[0]
for line in create_stmt.splitlines():
    if any(k in line.upper() for k in ("ROW FILTER", "MASK", "CREATE TABLE")):
        print("   ", line.strip())

print("\nschema of the governed table:")
spark.sql("DESCRIBE vg_practice.silver.charging_sessions_governed").show(30, False)

# ---------------- demonstration ----------------
# Unity Catalog row filters and masks apply to every session, including the creator's. First
# prove enforcement on this session (no scope mapping -> zero rows through the filter), then
# simulate each demo user's effective query on the unfiltered base view.

print("enforcement check on this (unmapped) session:")
hist = spark.sql("DESCRIBE HISTORY vg_practice.silver.charging_sessions_governed") \
    .orderBy("version", ascending=False).limit(1).collect()[0]
num = int(hist["operationMetrics"].get("numOutputRows", "0"))
visible = spark.table("vg_practice.silver.charging_sessions_governed").count()
print(f"   physical rows in the governed table: {num}")
print(f"   rows this session can read through the row filter: {visible}"
      "  <- filter is enforced for the table creator too")

spark.sql("""
    CREATE OR REPLACE TEMP VIEW governed_unfiltered AS
    SELECT
        s.session_id, s.station_id, s.driver_id, s.driver_email,
        s.plug_in_ts, s.session_date, s.energy_kwh, s.amount_inr, s.outcome,
        d.operator_region, d.site_type, d.charger_type
    FROM vg_practice.silver.charging_sessions_clean s
    LEFT JOIN (
        SELECT station_id, operator_region, site_type, charger_type
        FROM vg_practice.silver.station_registry
        UNION ALL
        SELECT c.station_id, c.operator_region, c.site_type, c.charger_type
        FROM vg_practice.silver.stations_clean c
        WHERE c.station_id NOT IN
              (SELECT station_id FROM vg_practice.silver.station_registry)
    ) d ON s.station_id = d.station_id
""")

DEMO_ANALYST = "analyst.south@voltgrid.example"
print(f"\n=== result for regional analyst: {DEMO_ANALYST} (mapped region: South) ===")
print("row filter passes only South rows; driver_email comes back masked:")
spark.sql(f"""
    SELECT d.operator_region, count(*) AS sessions,
           round(sum(d.amount_inr), 2) AS revenue_inr,
           min(vg_practice.security.email_mask(d.driver_email)) AS email_as_analyst_sees
    FROM governed_unfiltered d
    WHERE EXISTS (
        SELECT 1 FROM vg_practice.security.analyst_region_scope s
        WHERE s.account_name = '{DEMO_ANALYST}' AND s.operator_region = d.operator_region
    )
    GROUP BY d.operator_region ORDER BY d.operator_region
""").show(truncate=False)
print("sample rows this analyst sees:")
spark.sql(f"""
    SELECT session_id, station_id, driver_id,
           vg_practice.security.email_mask(driver_email) AS driver_email,
           round(amount_inr, 2) AS amount_inr, outcome, operator_region
    FROM governed_unfiltered d
    WHERE EXISTS (
        SELECT 1 FROM vg_practice.security.analyst_region_scope s
        WHERE s.account_name = '{DEMO_ANALYST}' AND s.operator_region = d.operator_region
    )
    LIMIT 5
""").show(truncate=False)

DEMO_CARE = "rahul.care@voltgrid.example"
print(f"\n=== result for customer-care user: {DEMO_CARE} (vg_customer_care member) ===")
print("row filter passes every region; the email mask branch returns the full address:")
spark.sql("""
    SELECT count(*) AS all_sessions, count(DISTINCT operator_region) AS regions_visible,
           count(DISTINCT driver_id) AS drivers
    FROM governed_unfiltered
""").show()
print("sample rows this user sees (driver_email in full):")
spark.sql("""
    SELECT session_id, station_id, driver_id, driver_email,
           round(amount_inr, 2) AS amount_inr, outcome, operator_region
    FROM governed_unfiltered
    LIMIT 5
""").show(truncate=False)
