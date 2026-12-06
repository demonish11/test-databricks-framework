# Databricks notebook source
# Scan MySQL databases (from Frequency.csv) → list tables → use timestamp
# columns to estimate insert frequency → recommend HOURLY vs DAILY jobs.
# Prefer CREATED_TIMESTAMP, then UPDATED_TIMESTAMP, when present on the table.

# INPUT / OUTPUT — set these at the top of the notebook (widgets):
#   frequency_csv_path  → input list of databases (blank = built-in Frequency.csv)
#   output_csv_path     → where results CSV is written (always written)
#
# Example:
#   frequency_csv_path = /FileStore/shared_uploads/<you>/Frequency.csv
#   output_csv_path    = /FileStore/mysql_table_frequency/cadence_results.csv
#
# Or UC Volume:
#   /Volumes/<catalog>/<schema>/<volume>/Frequency.csv
#   /Volumes/<catalog>/<schema>/<volume>/cadence_results.csv

dbutils.widgets.dropdown("mode", "frequency", ["frequency", "preview"], "Mode")
dbutils.widgets.text(
    "frequency_csv_path",
    "",
    "INPUT: Frequency.csv path (blank = embedded list)",
)
dbutils.widgets.text(
    "output_csv_path",
    "/FileStore/mysql_table_frequency/cadence_results.csv",
    "OUTPUT: results CSV path (DBFS or /Volumes/...)",
)
dbutils.widgets.text("business_area_filter", "", "Filter: Business Area (comma-separated, blank=all)")
dbutils.widgets.text("databases_filter", "", "Filter: databases (comma-separated, blank=all from CSV)")
dbutils.widgets.text("max_tables_per_db", "0", "Max tables per DB (0=all)")
dbutils.widgets.text("max_tables_total", "500", "Max tables to probe (safety cap)")
dbutils.widgets.text("hourly_min_rows_1h", "1", "HOURLY if rows in last 1h >=")
dbutils.widgets.text("hourly_avg_per_hour", "5", "HOURLY if avg rows/hour over 24h >=")
dbutils.widgets.text("daily_min_rows_7d", "1", "DAILY if rows in last 7d >=")
dbutils.widgets.text("rare_idle_days", "14", "RARE if max timestamp older than N days")
dbutils.widgets.text("continue_on_error", "true", "Continue on table errors (true/false)")

# Single-table preview widgets (mode=preview)
dbutils.widgets.text("database", "default_shipment", "MySQL database (preview)")
dbutils.widgets.text("table", "SHP_SHIPMENT", "MySQL table (preview)")
dbutils.widgets.text("row_limit", "100", "Row limit (preview)")

# COMMAND ----------

import csv
import io
import re
from datetime import datetime, timedelta
from typing import Optional

MYSQL_HOST = "10.219.252.18"
MYSQL_PORT = 3306
SECRET_SCOPE = "mysql-replica"
MYSQL_USER = dbutils.secrets.get(scope=SECRET_SCOPE, key="username")
MYSQL_PWD = dbutils.secrets.get(scope=SECRET_SCOPE, key="password")
MYSQL_JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9_]+$")

# Exact columns confirmed on this MySQL estate — always prefer these first.
PREFERRED_CREATE_COL = "CREATED_TIMESTAMP"
PREFERRED_UPDATE_COL = "UPDATED_TIMESTAMP"

# Fallback CREATE/INSERT style names for *insert* frequency when preferred cols are absent.
CREATE_NAME_HINTS = (
    PREFERRED_CREATE_COL,
    "CREATED_DTTM",
    "CREATED_DATETIME",
    "CREATEDATETIME",
    "CREATE_TIME",
    "CREATED_DATE",
    "CREATE_DTTM",
    "CREATED_TS",
    "CREATE_TS",
    "INSERTED_DTTM",
    "INSERT_DTTM",
    "INSERTED_AT",
    "CREATED_AT",
    "CREATE_DATE",
)

UPDATE_NAME_HINTS = (
    PREFERRED_UPDATE_COL,
    "UPDATED_DTTM",
    "UPDATED_DATETIME",
    "UPDATEDATETIME",
    "UPDATE_TIME",
    "UPDATE_DTTM",
    "MODIFIED_DTTM",
    "MODIFIED_DATETIME",
    "MODIFIED_DATE",
    "LAST_UPDATED",
    "LAST_UPDATE",
    "UPDATED_AT",
    "UPDATED_TS",
    "LAST_UPD_TS",
)

DATETIME_TYPES = {"timestamp", "datetime", "date", "time"}

# Fallback DB list from Frequency.csv (used when path widget is blank / file missing).
# Keep in sync with test-excel/Frequency.csv.
EMBEDDED_FREQUENCY_CSV = """Database,Database Description,Business Area,Number of Tables
default_agent_gateway,"contains Routes, Shipping. Contains Configuration, Master Data data.",Evaluate,140
default_alertnotification,"contains Facility, Loads, Organization, Routes, Shipping. Contains Configuration, Master Data, Reference Data data.",Evaluate,148
default_asset_manager,"contains Routes, Shipping. Contains Configuration, Master Data data.",Evaluate,249
default_audit,"(Item, Facility, Carrier, Customer, Vendor, Employee, Location)",Evaluate,
default_authserver,contains authentication Information,Evaluate,13
default_aux_svcs,"Orders, Shipments, Receipts, Inventory transactions, Loads, Moves, Allocations",Evaluate,
default_booking,"contains Routes, Shipping. Contains Audit/Change History, Configuration, Master Data data.",Evaluate,185
default_parcel,"contains Routes, Shipping. Contains Configuration, Master Data data.",Evaluate,171
default_payload_translation,"Contains operational, reference, configuration, and supporting data for payload translation.",Evaluate,133
default_rf_config,"contains Routes, Shipping. Contains Configuration data.",Evaluate,130
default_rre,"contains Routes, Shipping. Contains Master Data data.",Evaluate,129
default_spe,"contains Carriers, Item/Product, Locations, Planning, Routes and 2 more areas. Contains Configuration, Master Data, Reference Data, Transactional data.",Evaluate,193
default_srp,"Contains operational, reference, configuration, and supporting data for srp.",Evaluate,133
default_ssp,"contains Routes, Shipping. Contains Master Data data.",Evaluate,133
default_tfe,"Contains operational, reference, configuration, and supporting data for tfe.",Evaluate,130
default_organization,"Contains operational, reference, configuration, and supporting data for organization.",Shared,232
default_slotting,"contains Routes, Shipping. Contains Configuration, Master Data data.",Shared,271
default_carrierportalui_facade,"Contains operational, reference, configuration, and supporting data for carrierportalui facade.",System,171
default_commonui_facade,"Contains operational, reference, configuration, and supporting data for commonui facade.",System,188
default_commonutil,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,174
default_composer,"Contains operational, reference, configuration, and supporting data for composer.",System,185
default_config_monkey,"contains Routes, Shipping. Contains Configuration data.",System,179
default_configstore,"Contains operational, reference, configuration, and supporting data for configstore.",System,121
default_configsync,"contains Customer, Loads, Organization, Routes, Shipping and 3 more areas. Contains Configuration data.",System,197
default_controller,"Contains operational, reference, configuration, and supporting data for controller.",System,119
default_device_integration,"Contains operational, reference, configuration, and supporting data for device integration.",System,176
default_dmmobile_facade,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,145
default_dmui_facade,"Contains operational, reference, configuration, and supporting data for dmui facade.",System,207
default_dmui_search,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,187
default_document_manager,"Contains operational, reference, configuration, and supporting data for document manager.",System,167
default_dsp,"contains Routes, Shipping. Contains Master Data data.",System,132
default_edge_router,"Contains operational, reference, configuration, and supporting data for edge router.",System,135
default_elasticsearch,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,95
default_email,"Contains operational, reference, configuration, and supporting data for email.",System,146
default_ext_macc_dataconversion,"contains Item/Product, Loads, Locations. Contains Master Data, Transactional data.",System,11
default_frameworkuifacade,"Contains operational, reference, configuration, and supporting data for frameworkuifacade.",System,138
default_gravina,"Contains operational, reference, configuration, and supporting data for gravina.",System,7
default_jasper_engine_v6206,"Contains operational, reference, configuration, and supporting data for jasper engine v6206.",System,113
default_jasper_engine_v70,"Contains operational, reference, configuration, and supporting data for jasper engine v70.",System,115
default_keycloak,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,99
default_maki,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,114
default_markmagic,"Contains operational, reference, configuration, and supporting data for markmagic.",System,112
default_message_router,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,165
default_messenger,"Contains operational, reference, configuration, and supporting data for messenger.",System,129
default_milestone_monitor,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,139
default_monitor,"Contains operational, reference, configuration, and supporting data for monitor.",System,97
default_nexus,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,112
default_print_config,"contains Routes, Shipping. Contains Configuration data.",System,122
default_proactive,"Contains operational, reference, configuration, and supporting data for proactive.",System,177
default_tms_search,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,209
default_tmsui_facade,"Contains operational, reference, configuration, and supporting data for tmsui facade.",System,147
default_tracking,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,185
default_trp,"Contains operational, reference, configuration, and supporting data for trp.",System,159
default_ui_proxy,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,120
default_wiretap,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,157
default_xauth,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,131
default_xboundauth,"Contains operational, reference, configuration, and supporting data for xboundauth.",System,98
default_xint,"contains Routes, Shipping. Contains Configuration, Master Data data.",System,137
default_appointment,,Transportation,
default_broadcast_tender,"Current Order Status, Current shipment status, inventory status, load/status",Transportation,
default_carrier,"contains Carriers, Routes, Shipping. Contains Configuration, Master Data data.",Transportation,196
default_carrier_claim,"Audit tables, who changed something, what did they change, change timestamps etc",Transportation,
default_carrier_invoice,"contains Carriers, Routes, Shipping. Contains Configuration, Master Data data.",Transportation,171
default_carrier_manager,"Contains operational, reference, configuration, and supporting data for carrier manager.",Transportation,131
default_carrier_performance_factor,"contains Carriers, Routes, Shipping. Contains Configuration, Master Data data.",Transportation,167
default_carrier_shipment,"Contains operational, reference, configuration, and supporting data for carrier shipment.",Transportation,188
default_carrier_tracking,"contains Routes, Shipping. Contains Master Data data.",Transportation,133
default_claim,"contains Routes, Shipping. Contains Configuration, Master Data data.",Transportation,216
default_dispatch,"contains Routes, Shipping. Contains Configuration, Master Data data.",Transportation,273
default_distancetime,"Contains operational, reference, configuration, and supporting data for distancetime.",Transportation,175
default_facility,"Contains operational, reference, configuration, and supporting data for facility.",Transportation,243
default_feasibility,"contains Routes, Shipping. Contains Configuration, Master Data data.",Transportation,156
default_geo,"contains Routes, Shipping. Contains Configuration, Master Data data.",Transportation,121
default_invoice,"Contains operational, reference, configuration, and supporting data for invoice.",Transportation,334
default_lane_manager,"Contains operational, reference, configuration, and supporting data for lane manager.",Transportation,274
default_routing,"Contains operational, reference, configuration, and supporting data for routing.",Transportation,341
default_scheduler,"Contains operational, reference, configuration, and supporting data for scheduler.",Transportation,103
default_shipconfirm,"contains Shipping. Contains Configuration, Master Data data.",Transportation,192
default_shipment,"Contains operational, reference, configuration, and supporting data for shipment.",Transportation,341
default_tender,"contains Routes, Shipping, Tendering. Contains Configuration, Master Data data.",Transportation,183
default_vendor,"Contains operational, reference, configuration, and supporting data for vendor.",Transportation,275
default_vendor_request,"contains Routes, Shipping, Vendor. Contains Configuration, Master Data data.",Transportation,258
default_vendor_shipment,"Contains operational, reference, configuration, and supporting data for vendor shipment.",Transportation,216
default_agg_sc,Primarily a Warehouse table. Example: tables in default_receiving,Warehousing,
default_cost_allocation,"contains Locations, Shipping. Contains Configuration, Master Data data.",Warehousing,202
default_cubing,"Contains operational, reference, configuration, and supporting data for cubing.",Warehousing,194
default_dcallocation,"contains Locations, Shipping. Contains Configuration, Master Data data.",Warehousing,249
default_dcconsolidation,"Contains operational, reference, configuration, and supporting data for dcconsolidation.",Warehousing,182
default_dcinventory,"contains Inventory. Contains Configuration, Master Data data.",Warehousing,386
default_dclayout,"Contains operational, reference, configuration, and supporting data for dclayout.",Warehousing,169
default_dcorder,"contains Routes, Shipping. Contains Configuration, Transactional data.",Warehousing,317
default_dcshipping,"Contains operational, reference, configuration, and supporting data for dcshipping.",Warehousing,267
default_detention,"contains Routes, Shipping. Contains Configuration, Master Data data.",Warehousing,159
default_inventory_management,"contains Inventory. Contains Configuration, Master Data data.",Warehousing,297
default_item_master,"contains Item/Product, Routes, Shipping. Contains Configuration, Master Data data.",Warehousing,262
default_lmcore,"contains Routes, Shipping. Contains Configuration, Master Data data.",Warehousing,404
default_lmincentivepay,"Contains operational, reference, configuration, and supporting data for lmincentivepay.",Warehousing,203
default_lminteraction,"contains Routes, Shipping. Contains Configuration, Master Data data.",Warehousing,206
default_lpn_disposition,"Contains operational, reference, configuration, and supporting data for lpn disposition.",Warehousing,208
default_pickpack,"contains Routes, Shipping. Contains Configuration, Master Data data.",Warehousing,171
default_pix,"Contains operational, reference, configuration, and supporting data for pix.",Warehousing,193
default_putaway,"contains Putaway. Contains Configuration, Master Data data.",Warehousing,240
default_receiving,"Contains operational, reference, configuration, and supporting data for receiving.",Warehousing,311
default_sorting,"Contains operational, reference, configuration, and supporting data for sorting.",Warehousing,235
default_task,"Contains operational, reference, configuration, and supporting data for task.",Warehousing,230
default_workrelease,"Contains operational, reference, configuration, and supporting data for workrelease.",Warehousing,241
default_yard_management,"Contains operational, reference, configuration, and supporting data for yard management.",Warehousing,294
"""


def _parse_bool(raw: str, default: bool = True) -> bool:
    value = (raw or "").strip().lower()
    if not value:
        return default
    return value in {"1", "true", "yes", "y"}


def _parse_int(raw: str, default: int) -> int:
    value = (raw or "").strip()
    if not value:
        return default
    return int(value)


def _split_csv_list(raw: str) -> list[str]:
    return [part.strip() for part in (raw or "").split(",") if part.strip()]


def _jdbc_url(database: str = "information_schema") -> str:
    return (
        f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{database}"
        "?zeroDateTimeBehavior=convertToNull&autoReconnect=true"
        "&characterEncoding=UTF-8&characterSetResults=UTF-8"
    )


def _jdbc_read(sql_subquery: str, database: str = "information_schema", alias: str = "src"):
    dbtable = f"({sql_subquery}) {alias}"
    return (
        spark.read.format("jdbc")
        .option("url", _jdbc_url(database))
        .option("dbtable", dbtable)
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PWD)
        .option("driver", MYSQL_JDBC_DRIVER)
        .option("fetchsize", "10000")
        .load()
    )


def _quote_ident(name: str) -> str:
    if not IDENTIFIER_PATTERN.fullmatch(name):
        raise ValueError(f"Invalid identifier: {name!r}")
    return f"`{name}`"


def _rank_insert_ts(col_name: str, data_type: str) -> tuple:
    """Lower score = better insert-frequency timestamp.

    Prefer exact estate columns CREATED_TIMESTAMP then UPDATED_TIMESTAMP,
    then other create/update hint names, then any remaining datetime col.
    """
    name_u = col_name.upper()
    dtype = (data_type or "").lower()
    is_dt = any(t in dtype for t in DATETIME_TYPES)
    if not is_dt:
        return (99, name_u)
    if name_u == PREFERRED_CREATE_COL:
        return (0, name_u)
    if name_u == PREFERRED_UPDATE_COL:
        return (1, name_u)
    if name_u in CREATE_NAME_HINTS or any(h in name_u for h in ("CREATE", "INSERT")):
        return (2, name_u)
    if name_u in UPDATE_NAME_HINTS or any(h in name_u for h in ("UPDATE", "MODIF", "LAST_UPD")):
        return (3, name_u)
    return (5, name_u)


def _pick_timestamp_column(columns: list[dict]) -> Optional[dict]:
    """Pick one frequency column: CREATED_TIMESTAMP > UPDATED_TIMESTAMP > other hints."""
    ranked = sorted(
        ((_rank_insert_ts(c["column_name"], c["data_type"]), c) for c in columns),
        key=lambda item: item[0],
    )
    for score, col in ranked:
        if score[0] < 99:
            return col
    return None


def _load_frequency_rows(csv_path: str) -> list[dict]:
    text = None
    path = (csv_path or "").strip()
    if path:
        try:
            text = dbutils.fs.head(path if path.startswith("dbfs:") or path.startswith("/") else path, 2_000_000)
            # dbutils.fs.head returns string; local/Volume paths may need spark read fallback
        except Exception as exc:
            print(f"Could not read csv via dbutils.fs.head({path!r}): {exc}")
            try:
                pdf = spark.read.option("header", True).csv(path).toPandas()
                return pdf.to_dict(orient="records")
            except Exception as exc2:
                print(f"Could not read csv via spark.read.csv({path!r}): {exc2}")
                print("Falling back to embedded Frequency.csv content.")
    if text is None:
        text = EMBEDDED_FREQUENCY_CSV
    reader = csv.DictReader(io.StringIO(text))
    return list(reader)


def _classify_cadence(
    *,
    rows_1h: Optional[int],
    rows_24h: Optional[int],
    rows_7d: Optional[int],
    max_ts,
    hourly_min_rows_1h: int,
    hourly_avg_per_hour: float,
    daily_min_rows_7d: int,
    rare_idle_days: int,
) -> tuple[str, str]:
    now = datetime.utcnow()
    if max_ts is None and not any(v for v in (rows_1h, rows_24h, rows_7d)):
        return "UNKNOWN", "No usable timestamp values"
    if max_ts is not None:
        try:
            max_dt = max_ts.to_pydatetime() if hasattr(max_ts, "to_pydatetime") else max_ts
            if isinstance(max_dt, datetime) and max_dt < now - timedelta(days=rare_idle_days):
                return "RARE", f"max_ts older than {rare_idle_days} days"
        except Exception:
            pass

    r1 = int(rows_1h or 0)
    r24 = int(rows_24h or 0)
    r7 = int(rows_7d or 0)
    avg_per_hour = r24 / 24.0

    if r1 >= hourly_min_rows_1h:
        return "HOURLY", f"rows_last_1h={r1} >= {hourly_min_rows_1h}"
    if avg_per_hour >= hourly_avg_per_hour and r24 > 0:
        return "HOURLY", f"avg_rows_per_hour_24h={avg_per_hour:.2f} >= {hourly_avg_per_hour}"
    if r7 >= daily_min_rows_7d or r24 > 0:
        return "DAILY", f"rows_last_7d={r7}, rows_last_24h={r24}"
    if max_ts is not None:
        return "RARE", "timestamp present but little/no recent inserts"
    return "UNKNOWN", "Could not classify"


MODE = dbutils.widgets.get("mode").strip().lower()
CONTINUE_ON_ERROR = _parse_bool(dbutils.widgets.get("continue_on_error"), True)
HOURLY_MIN_ROWS_1H = _parse_int(dbutils.widgets.get("hourly_min_rows_1h"), 1)
HOURLY_AVG_PER_HOUR = float(dbutils.widgets.get("hourly_avg_per_hour") or 5)
DAILY_MIN_ROWS_7D = _parse_int(dbutils.widgets.get("daily_min_rows_7d"), 1)
RARE_IDLE_DAYS = _parse_int(dbutils.widgets.get("rare_idle_days"), 14)
MAX_TABLES_PER_DB = _parse_int(dbutils.widgets.get("max_tables_per_db"), 0)
MAX_TABLES_TOTAL = _parse_int(dbutils.widgets.get("max_tables_total"), 500)
OUTPUT_CSV_PATH = dbutils.widgets.get("output_csv_path").strip()
BUSINESS_AREA_FILTER = {x.lower() for x in _split_csv_list(dbutils.widgets.get("business_area_filter"))}
DATABASES_FILTER = {x.lower() for x in _split_csv_list(dbutils.widgets.get("databases_filter"))}

INPUT_CSV_PATH = dbutils.widgets.get("frequency_csv_path").strip()
print("INPUT / OUTPUT")
print(f"  frequency_csv_path (INPUT) : {INPUT_CSV_PATH or '(blank → embedded Frequency.csv)'}")
print(f"  output_csv_path    (OUTPUT): {OUTPUT_CSV_PATH or '(MISSING — set this widget)'}")
print(
    {
        "mode": MODE,
        "hourly_min_rows_1h": HOURLY_MIN_ROWS_1H,
        "hourly_avg_per_hour": HOURLY_AVG_PER_HOUR,
        "daily_min_rows_7d": DAILY_MIN_ROWS_7D,
        "rare_idle_days": RARE_IDLE_DAYS,
        "max_tables_per_db": MAX_TABLES_PER_DB,
        "max_tables_total": MAX_TABLES_TOTAL,
        "business_area_filter": sorted(BUSINESS_AREA_FILTER) or "ALL",
        "databases_filter": sorted(DATABASES_FILTER) or "ALL",
    }
)

# COMMAND ----------

if MODE == "preview":
    database = dbutils.widgets.get("database").strip()
    table = dbutils.widgets.get("table").strip()
    row_limit = _parse_int(dbutils.widgets.get("row_limit"), 100)
    if not database or not table:
        raise ValueError("Set both 'database' and 'table' for preview mode.")
    _quote_ident(database)
    _quote_ident(table)

    pk_sql = f"""
    SELECT
      kcu.ORDINAL_POSITION AS pk_ordinal,
      kcu.COLUMN_NAME AS column_name,
      c.DATA_TYPE AS data_type
    FROM information_schema.TABLE_CONSTRAINTS tc
    JOIN information_schema.KEY_COLUMN_USAGE kcu
      ON  tc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA
      AND tc.CONSTRAINT_NAME   = kcu.CONSTRAINT_NAME
      AND tc.TABLE_SCHEMA      = kcu.TABLE_SCHEMA
      AND tc.TABLE_NAME        = kcu.TABLE_NAME
    JOIN information_schema.COLUMNS c
      ON  c.TABLE_SCHEMA = kcu.TABLE_SCHEMA
      AND c.TABLE_NAME   = kcu.TABLE_NAME
      AND c.COLUMN_NAME  = kcu.COLUMN_NAME
    WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
      AND tc.TABLE_SCHEMA = '{database}'
      AND tc.TABLE_NAME   = '{table}'
    ORDER BY kcu.ORDINAL_POSITION
    """
    pk_df = _jdbc_read(pk_sql)
    print(f"=== PRIMARY KEY: `{database}`.`{table}` ===")
    display(pk_df)

    cols_sql = f"""
    SELECT ORDINAL_POSITION AS ordinal_position, COLUMN_NAME AS column_name,
           DATA_TYPE AS data_type, COLUMN_TYPE AS column_type
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = '{database}' AND TABLE_NAME = '{table}'
    ORDER BY ORDINAL_POSITION
    """
    cols_df = _jdbc_read(cols_sql)
    print(f"=== COLUMNS: `{database}`.`{table}` ===")
    display(cols_df)

    preview_sql = f"SELECT * FROM {_quote_ident(database)}.{_quote_ident(table)} LIMIT {row_limit}"
    preview_df = _jdbc_read(preview_sql, database=database, alias="preview_src")
    print(f"=== PREVIEW ({row_limit} rows) ===")
    display(preview_df)
    dbutils.notebook.exit("preview_complete")

# COMMAND ----------

# Frequency mode
freq_rows = _load_frequency_rows(dbutils.widgets.get("frequency_csv_path"))
selected_dbs = []
for row in freq_rows:
    db_name = (row.get("Database") or "").strip()
    business_area = (row.get("Business Area") or "").strip()
    if not db_name or not IDENTIFIER_PATTERN.fullmatch(db_name):
        continue
    if DATABASES_FILTER and db_name.lower() not in DATABASES_FILTER:
        continue
    if BUSINESS_AREA_FILTER and business_area.lower() not in BUSINESS_AREA_FILTER:
        continue
    selected_dbs.append(
        {
            "database": db_name,
            "database_description": row.get("Database Description") or "",
            "business_area": business_area,
            "csv_table_count": row.get("Number of Tables") or "",
        }
    )

print(f"Selected databases: {len(selected_dbs)}")
for item in selected_dbs[:20]:
    print(f"  - {item['database']} ({item['business_area']})")
if len(selected_dbs) > 20:
    print(f"  ... +{len(selected_dbs) - 20} more")

# COMMAND ----------

discovery = []  # tables with chosen timestamp column
for db_meta in selected_dbs:
    database = db_meta["database"]
    print(f"\nDiscovering tables in {database} ...")
    try:
        tables_sql = f"""
        SELECT TABLE_NAME AS table_name, TABLE_ROWS AS approx_rows
        FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = '{database}'
          AND TABLE_TYPE = 'BASE TABLE'
        ORDER BY TABLE_NAME
        """
        tables = _jdbc_read(tables_sql).collect()
        if MAX_TABLES_PER_DB > 0:
            tables = tables[:MAX_TABLES_PER_DB]

        ts_sql = f"""
        SELECT TABLE_NAME AS table_name, COLUMN_NAME AS column_name, DATA_TYPE AS data_type
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = '{database}'
          AND DATA_TYPE IN ('datetime', 'timestamp', 'date', 'time')
        ORDER BY TABLE_NAME, ORDINAL_POSITION
        """
        ts_rows = _jdbc_read(ts_sql).collect()
        ts_by_table = {}
        for r in ts_rows:
            ts_by_table.setdefault(r["table_name"], []).append(
                {"column_name": r["column_name"], "data_type": r["data_type"]}
            )

        for t in tables:
            table_name = t["table_name"]
            ts_cols = ts_by_table.get(table_name, [])
            chosen = _pick_timestamp_column(ts_cols)
            discovery.append(
                {
                    **db_meta,
                    "table": table_name,
                    "approx_rows": t["approx_rows"],
                    "timestamp_columns": ",".join(c["column_name"] for c in ts_cols),
                    "frequency_column": None if chosen is None else chosen["column_name"],
                    "frequency_column_type": None if chosen is None else chosen["data_type"],
                }
            )
        print(f"  tables={len(tables)} with_ts={sum(1 for t in tables if ts_by_table.get(t['table_name']))}")
    except Exception as exc:
        msg = f"discovery_failed: {exc}"
        print(f"  ERROR {database}: {msg}")
        if not CONTINUE_ON_ERROR:
            raise
        discovery.append({**db_meta, "table": None, "error": msg})

print(f"\nDiscovered table entries: {len(discovery)}")

# COMMAND ----------

# Probe insert activity for tables that have a timestamp column.
probe_targets = [d for d in discovery if d.get("table") and d.get("frequency_column")]
if MAX_TABLES_TOTAL > 0:
    probe_targets = probe_targets[:MAX_TABLES_TOTAL]

print(f"Probing {len(probe_targets)} tables for insert frequency "
      f"(cap max_tables_total={MAX_TABLES_TOTAL})...")

results = []
for idx, item in enumerate(probe_targets, start=1):
    database = item["database"]
    table = item["table"]
    ts_col = item["frequency_column"]
    print(f"[{idx}/{len(probe_targets)}] {database}.{table} via {ts_col}")
    row_out = {
        **item,
        "rows_last_1h": None,
        "rows_last_24h": None,
        "rows_last_7d": None,
        "min_ts": None,
        "max_ts": None,
        "recommended_cadence": None,
        "reason": None,
        "error": None,
    }
    try:
        q_db = _quote_ident(database)
        q_tbl = _quote_ident(table)
        q_ts = _quote_ident(ts_col)
        stats_sql = f"""
        SELECT
          MIN({q_ts}) AS min_ts,
          MAX({q_ts}) AS max_ts,
          SUM(CASE WHEN {q_ts} >= (UTC_TIMESTAMP() - INTERVAL 1 HOUR) THEN 1 ELSE 0 END) AS rows_last_1h,
          SUM(CASE WHEN {q_ts} >= (UTC_TIMESTAMP() - INTERVAL 24 HOUR) THEN 1 ELSE 0 END) AS rows_last_24h,
          SUM(CASE WHEN {q_ts} >= (UTC_TIMESTAMP() - INTERVAL 7 DAY) THEN 1 ELSE 0 END) AS rows_last_7d
        FROM {q_db}.{q_tbl}
        """
        stats = _jdbc_read(stats_sql, database=database, alias="freq_src").collect()
        if stats:
            s = stats[0]
            row_out["min_ts"] = s["min_ts"]
            row_out["max_ts"] = s["max_ts"]
            row_out["rows_last_1h"] = int(s["rows_last_1h"] or 0)
            row_out["rows_last_24h"] = int(s["rows_last_24h"] or 0)
            row_out["rows_last_7d"] = int(s["rows_last_7d"] or 0)
        cadence, reason = _classify_cadence(
            rows_1h=row_out["rows_last_1h"],
            rows_24h=row_out["rows_last_24h"],
            rows_7d=row_out["rows_last_7d"],
            max_ts=row_out["max_ts"],
            hourly_min_rows_1h=HOURLY_MIN_ROWS_1H,
            hourly_avg_per_hour=HOURLY_AVG_PER_HOUR,
            daily_min_rows_7d=DAILY_MIN_ROWS_7D,
            rare_idle_days=RARE_IDLE_DAYS,
        )
        row_out["recommended_cadence"] = cadence
        row_out["reason"] = reason
    except Exception as exc:
        row_out["recommended_cadence"] = "ERROR"
        row_out["reason"] = "probe_failed"
        row_out["error"] = str(exc)
        print(f"  ERROR: {exc}")
        if not CONTINUE_ON_ERROR:
            raise
    results.append(row_out)

# Tables without timestamp columns → UNKNOWN (default daily review)
no_ts = [
    {
        **d,
        "rows_last_1h": None,
        "rows_last_24h": None,
        "rows_last_7d": None,
        "min_ts": None,
        "max_ts": None,
        "recommended_cadence": "UNKNOWN",
        "reason": "no datetime/timestamp column",
        "error": None,
    }
    for d in discovery
    if d.get("table") and not d.get("frequency_column")
]
# Respect total cap for display consistency: include remaining UNKNOWN only if room
remaining = max(0, MAX_TABLES_TOTAL - len(results)) if MAX_TABLES_TOTAL > 0 else len(no_ts)
results.extend(no_ts[:remaining])

print(f"\nResult rows: {len(results)}")

# COMMAND ----------

from pyspark.sql import Row
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

result_schema = StructType(
    [
        StructField("business_area", StringType(), True),
        StructField("database", StringType(), True),
        StructField("table", StringType(), True),
        StructField("approx_rows", LongType(), True),
        StructField("frequency_column", StringType(), True),
        StructField("frequency_column_type", StringType(), True),
        StructField("timestamp_columns", StringType(), True),
        StructField("rows_last_1h", LongType(), True),
        StructField("rows_last_24h", LongType(), True),
        StructField("rows_last_7d", LongType(), True),
        StructField("min_ts", TimestampType(), True),
        StructField("max_ts", TimestampType(), True),
        StructField("recommended_cadence", StringType(), True),
        StructField("reason", StringType(), True),
        StructField("error", StringType(), True),
    ]
)


def _as_long(value):
    if value is None or value == "":
        return None
    return int(value)


result_rows = []
for r in results:
    if not r.get("table"):
        continue
    result_rows.append(
        Row(
            business_area=r.get("business_area"),
            database=r.get("database"),
            table=r.get("table"),
            approx_rows=_as_long(r.get("approx_rows")),
            frequency_column=r.get("frequency_column"),
            frequency_column_type=r.get("frequency_column_type"),
            timestamp_columns=r.get("timestamp_columns"),
            rows_last_1h=_as_long(r.get("rows_last_1h")),
            rows_last_24h=_as_long(r.get("rows_last_24h")),
            rows_last_7d=_as_long(r.get("rows_last_7d")),
            min_ts=r.get("min_ts"),
            max_ts=r.get("max_ts"),
            recommended_cadence=r.get("recommended_cadence"),
            reason=r.get("reason"),
            error=r.get("error"),
        )
    )

results_df = spark.createDataFrame(result_rows, schema=result_schema)
results_df = results_df.orderBy("recommended_cadence", "business_area", "database", "table")

print("=== CADENCE SUMMARY ===")
display(results_df.groupBy("recommended_cadence").count().orderBy("recommended_cadence"))

print("=== HOURLY CANDIDATES ===")
display(results_df.filter("recommended_cadence = 'HOURLY'"))

print("=== DAILY CANDIDATES ===")
display(results_df.filter("recommended_cadence = 'DAILY'"))

print("=== FULL RESULTS ===")
display(results_df)

# Always write a single CSV to the OUTPUT path widget.
if not OUTPUT_CSV_PATH:
    raise ValueError("Set widget 'output_csv_path' (e.g. /FileStore/mysql_table_frequency/cadence_results.csv)")

pdf = results_df.toPandas()
csv_text = pdf.to_csv(index=False)

# Normalize path for dbutils.fs.put (expects dbfs:/ or /Volumes/...)
out_path = OUTPUT_CSV_PATH
if out_path.startswith("/FileStore/") or out_path.startswith("/databricks-datasets/"):
    out_path = f"dbfs:{out_path}"
elif out_path.startswith("/") and not out_path.startswith("/Volumes/") and not out_path.startswith("dbfs:"):
    # treat other absolute non-Volume paths as DBFS
    out_path = f"dbfs:{out_path}"

parent = "/".join(out_path.rstrip("/").split("/")[:-1])
if parent and parent not in {"dbfs:", "/Volumes", "dbfs:/"}:
    try:
        dbutils.fs.mkdirs(parent)
    except Exception as exc:
        print(f"mkdirs warning for {parent}: {exc}")

dbutils.fs.put(out_path, csv_text, overwrite=True)
print("=" * 72)
print("INPUT : Frequency DB list "
      f"({'embedded Frequency.csv' if not dbutils.widgets.get('frequency_csv_path').strip() else dbutils.widgets.get('frequency_csv_path').strip()})")
print(f"OUTPUT: {out_path}")
print(f"ROWS  : {len(pdf)}")
print("=" * 72)
