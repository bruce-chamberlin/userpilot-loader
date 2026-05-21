#!/usr/bin/env python3
"""
UserPilot Data Sync → Azure SQL Loader

Actual blob structure (confirmed):
  YYYY-MM-DD/all_events.ndjson.gz          →  userpilot_events    (incremental by date)
  YYYY-MM-DD/users/identify_user.ndjson.gz →  userpilot_users     (incremental upsert by date)
  YYYY-MM-DD/companies/identify_company.ndjson.gz → userpilot_companies (incremental upsert by date)

Tables and columns are created automatically. Metadata fields are flattened into
meta_<key> NVARCHAR columns, added dynamically as new keys are discovered.

Usage:
    python load_userpilot.py              # load everything
    python load_userpilot.py --events     # events only
    python load_userpilot.py --users      # users only
    python load_userpilot.py --companies  # companies only
    python load_userpilot.py --since 2026-02-01  # skip dates before this
    python load_userpilot.py --rerun 2026-02-01  # force-reload a specific date
"""

import os
import re
import sys
import gzip
import json
import logging
import argparse
from datetime import datetime, date
from typing import Iterator, Optional

from dotenv import load_dotenv

try:
    from azure.storage.blob import BlobServiceClient
except ImportError:
    sys.exit("Missing dependency: pip install azure-storage-blob")

try:
    import pyodbc
except ImportError:
    sys.exit("Missing dependency: pip install pyodbc")

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# Silence the verbose Azure SDK HTTP request/response logging
logging.getLogger("azure.core.pipeline.policies.http_logging_policy").setLevel(logging.WARNING)
logging.getLogger("azure.storage.blob").setLevel(logging.WARNING)

# ── Config ────────────────────────────────────────────────────────────────────

def _require(name: str) -> str:
    val = os.environ.get(name)
    if not val:
        sys.exit(f"Missing required environment variable: {name}")
    return val

BLOB_CONN_STR  = _require("AZURE_STORAGE_CONNECTION_STRING")
BLOB_CONTAINER = _require("AZURE_STORAGE_CONTAINER")
BLOB_PREFIX    = os.environ.get("AZURE_STORAGE_PREFIX", "").rstrip("/")
SQL_CONN_STR   = _require("AZURE_SQL_CONNECTION_STRING")
BATCH_SIZE     = int(os.environ.get("BATCH_SIZE", "2000"))

# Pre-declared SQL types for known UserPilot metadata fields.
# Unknown keys discovered at runtime get NVARCHAR(MAX).
KNOWN_META_TYPES: dict[str, str] = {
    "interaction_id":     "NVARCHAR(200)",
    "parent_id":          "NVARCHAR(200)",
    "submission_id":      "NVARCHAR(200)",
    "status":             "NVARCHAR(100)",
    "variant":            "NVARCHAR(200)",
    "is_dismissed":       "NVARCHAR(10)",
    "never_show_again":   "NVARCHAR(10)",
    "score":              "NVARCHAR(50)",
    "total_dismissed":    "NVARCHAR(50)",
    "article_url":        "NVARCHAR(1000)",
    "article_title":      "NVARCHAR(500)",
    "feedback":           "NVARCHAR(MAX)",
    "survey_question":    "NVARCHAR(MAX)",
    "follow_up_question": "NVARCHAR(MAX)",
}

# ── Column name sanitization ──────────────────────────────────────────────────

def meta_col(key: str) -> str:
    """Convert a metadata key to a safe SQL column name prefixed with meta_."""
    safe = re.sub(r"[^a-zA-Z0-9_]", "_", key)
    if safe[:1].isdigit():
        safe = f"_{safe}"
    return f"meta_{safe[:100]}"   # cap length to keep names sane


# ── Database connection ───────────────────────────────────────────────────────

def get_conn() -> pyodbc.Connection:
    conn = pyodbc.connect(SQL_CONN_STR, autocommit=False)
    conn.fast_executemany = True
    return conn


# ── Schema management ─────────────────────────────────────────────────────────

def ensure_schema(conn: pyodbc.Connection) -> None:
    """Create all required tables if they do not already exist."""
    cur = conn.cursor()

    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'etl_load_log')
        CREATE TABLE etl_load_log (
            id           INT IDENTITY PRIMARY KEY,
            source_type  VARCHAR(50)    NOT NULL,
            blob_path    NVARCHAR(500),
            load_date    DATE,
            loaded_at    DATETIME2      NOT NULL DEFAULT GETUTCDATE(),
            row_count    INT,
            status       VARCHAR(20)    NOT NULL,
            error_msg    NVARCHAR(MAX)
        )
    """)

    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'userpilot_events')
        CREATE TABLE userpilot_events (
            internal_event_id NVARCHAR(200)  NOT NULL,
            app_token         NVARCHAR(200),
            event_type        NVARCHAR(100),
            event_name        NVARCHAR(500),
            user_id           NVARCHAR(500),
            company_id        NVARCHAR(500),
            source            NVARCHAR(100),
            inserted_at       DATETIME2,
            hostname          NVARCHAR(500),
            pathname          NVARCHAR(1000),
            screen_width      INT,
            screen_height     INT,
            device_type       NVARCHAR(100),
            user_agent        NVARCHAR(1000),
            operating_system  NVARCHAR(100),
            browser           NVARCHAR(100),
            browser_language  NVARCHAR(50),
            session           NVARCHAR(100),
            country_code      NVARCHAR(10),
            metadata          NVARCHAR(MAX),
            etl_partition_date DATE,
            etl_loaded_at     DATETIME2 DEFAULT GETUTCDATE(),
            CONSTRAINT PK_userpilot_events PRIMARY KEY (internal_event_id)
        )
    """)

    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'userpilot_users')
        CREATE TABLE userpilot_users (
            user_id       NVARCHAR(500) NOT NULL,
            app_token     NVARCHAR(200),
            company_id    NVARCHAR(500),
            inserted_at   DATETIME2,
            metadata      NVARCHAR(MAX),
            etl_loaded_at DATETIME2 DEFAULT GETUTCDATE(),
            CONSTRAINT PK_userpilot_users PRIMARY KEY (user_id)
        )
    """)

    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'userpilot_companies')
        CREATE TABLE userpilot_companies (
            company_id    NVARCHAR(500) NOT NULL,
            app_token     NVARCHAR(200),
            inserted_at   DATETIME2,
            metadata      NVARCHAR(MAX),
            etl_loaded_at DATETIME2 DEFAULT GETUTCDATE(),
            CONSTRAINT PK_userpilot_companies PRIMARY KEY (company_id)
        )
    """)

    conn.commit()
    log.info("Schema ready")


def table_columns(conn: pyodbc.Connection, table: str) -> set[str]:
    """Return the lowercased set of column names for a table."""
    cur = conn.cursor()
    cur.execute(
        "SELECT LOWER(COLUMN_NAME) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = ?",
        table,
    )
    return {r[0] for r in cur.fetchall()}


def ensure_meta_columns(
    conn: pyodbc.Connection, table: str, keys: set[str], existing: set[str]
) -> set[str]:
    """
    Add any meta_* columns not yet in the table.
    Returns the updated set of existing column names (lowercased).
    """
    cur = conn.cursor()
    for key in sorted(keys):
        col = meta_col(key)
        if col.lower() not in existing:
            sql_type = KNOWN_META_TYPES.get(key, "NVARCHAR(MAX)")
            try:
                cur.execute(f"ALTER TABLE [{table}] ADD [{col}] {sql_type}")
                conn.commit()
                existing.add(col.lower())
                log.info(f"  + [{table}].[{col}]  {sql_type}")
            except Exception as exc:
                log.warning(f"  Could not add [{col}]: {exc}")
                conn.rollback()
    return existing


# ── Load tracking ─────────────────────────────────────────────────────────────

def already_loaded(conn: pyodbc.Connection, source_type: str, blob_path: str) -> bool:
    cur = conn.cursor()
    cur.execute(
        "SELECT TOP 1 1 FROM etl_load_log WHERE source_type=? AND blob_path=? AND status='success'",
        source_type, blob_path,
    )
    return cur.fetchone() is not None


def log_load(
    conn: pyodbc.Connection,
    source_type: str,
    blob_path: str,
    load_date: Optional[date],
    row_count: int,
    status: str,
    error_msg: Optional[str] = None,
) -> None:
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO etl_load_log (source_type,blob_path,load_date,row_count,status,error_msg)"
        " VALUES (?,?,?,?,?,?)",
        source_type, blob_path, load_date, row_count, status, error_msg,
    )
    conn.commit()


# ── Blob helpers ──────────────────────────────────────────────────────────────

def get_container(blob_client: BlobServiceClient):
    return blob_client.get_container_client(BLOB_CONTAINER)


def list_blobs(blob_client: BlobServiceClient, prefix: str) -> list:
    return list(get_container(blob_client).list_blobs(name_starts_with=prefix))


def iter_ndjson(blob_client: BlobServiceClient, blob_name: str) -> Iterator[dict]:
    """Stream-parse an NDJSON blob. Handles both plain and gzip-compressed files."""
    cc = get_container(blob_client)
    raw = cc.download_blob(blob_name).readall()

    # Decompress if gzipped
    if blob_name.endswith(".gz"):
        raw = gzip.decompress(raw)

    text = raw.decode("utf-8", errors="replace")
    for line in text.splitlines():
        line = line.strip()
        if line:
            try:
                yield json.loads(line)
            except json.JSONDecodeError as exc:
                log.warning(f"  Skipping bad JSON in {blob_name}: {exc}")


# ── Value coercion ────────────────────────────────────────────────────────────

def to_int(v) -> Optional[int]:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def to_str(v) -> Optional[str]:
    return str(v) if v is not None else None


def parse_meta(raw) -> dict:
    """Normalise a metadata value that may be a dict, JSON string, or None."""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


# ── Bulk insert ───────────────────────────────────────────────────────────────

def bulk_insert(conn: pyodbc.Connection, table: str, rows: list[dict]) -> int:
    """
    Insert a batch of dicts into the table.
    All dicts in `rows` must share the same key set.
    Respects SQL Server's 2100-parameter limit per statement.
    """
    if not rows:
        return 0
    cols = list(rows[0].keys())
    col_list = ", ".join(f"[{c}]" for c in cols)
    placeholders = ", ".join("?" for _ in cols)
    sql = f"INSERT INTO [{table}] ({col_list}) VALUES ({placeholders})"
    max_batch = max(1, 2000 // len(cols))   # stay safely under 2100 params
    cur = conn.cursor()
    total = 0
    for i in range(0, len(rows), max_batch):
        batch = rows[i : i + max_batch]
        cur.executemany(sql, [[r.get(c) for c in cols] for r in batch])
        total += len(batch)
    conn.commit()
    return total


# ── Event loader ──────────────────────────────────────────────────────────────

def build_event_row(rec: dict, meta: dict, partition_date: str, existing_cols: set[str]) -> dict:
    row: dict = {
        "internal_event_id": to_str(rec.get("internal_event_id")),
        "app_token":         to_str(rec.get("app_token")),
        "event_type":        to_str(rec.get("event_type")),
        "event_name":        to_str(rec.get("event_name")),
        "user_id":           to_str(rec.get("user_id")),
        "company_id":        to_str(rec.get("company_id")),
        "source":            to_str(rec.get("source")),
        "inserted_at":       to_str(rec.get("inserted_at")),
        "hostname":          to_str(rec.get("hostname")),
        "pathname":          to_str(rec.get("pathname")),
        "screen_width":      to_int(rec.get("screen_width")),
        "screen_height":     to_int(rec.get("screen_height")),
        "device_type":       to_str(rec.get("device_type")),
        "user_agent":        to_str(rec.get("user_agent")),
        "operating_system":  to_str(rec.get("operating_system")),
        "browser":           to_str(rec.get("browser")),
        "browser_language":  to_str(rec.get("browser_language")),
        "session":           to_str(rec.get("session")),
        "country_code":      to_str(rec.get("country_code")),
        "metadata":          json.dumps(meta) if meta else None,
        "etl_partition_date": partition_date,
    }
    for key, val in meta.items():
        col = meta_col(key)
        if col.lower() in existing_cols:
            row[col] = to_str(val)
    return row


def load_events(
    conn: pyodbc.Connection,
    blob_client: BlobServiceClient,
    since: Optional[str] = None,
    rerun_date: Optional[str] = None,
) -> None:
    prefix = f"{BLOB_PREFIX}/" if BLOB_PREFIX else ""
    all_blobs = list_blobs(blob_client, prefix)

    # Group blobs by date folder
    date_blobs: dict[str, list[str]] = {}
    for b in all_blobs:
        name: str = b.name
        rel = name[len(prefix):]              # strip the prefix
        parts = rel.split("/")
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", parts[0]):
            continue                           # not a date folder
        folder_date = parts[0]
        if since and folder_date < since:
            continue
        # Only pick up the top-level all_events.ndjson.gz in each date folder
        # (ignore subdirectory files like feature_tags/, interaction/, etc.)
        if len(parts) == 2 and parts[1].startswith("all_events"):
            date_blobs.setdefault(folder_date, []).append(name)

    if not date_blobs:
        log.warning("No all_events blobs found. Check AZURE_STORAGE_PREFIX and date folders.")
        return

    log.info(f"Found {len(date_blobs)} date partition(s)")
    existing_cols = table_columns(conn, "userpilot_events")

    for folder_date in sorted(date_blobs.keys()):
        blob_names = date_blobs[folder_date]
        log_key = f"events/{folder_date}"

        if rerun_date and folder_date != rerun_date:
            continue

        if already_loaded(conn, "events", log_key):
            log.info(f"  {folder_date}: already loaded, skipping")
            continue

        # Delete any partial rows from a previous failed attempt before inserting
        cur = conn.cursor()
        cur.execute("DELETE FROM userpilot_events WHERE etl_partition_date = ?", folder_date)
        deleted = cur.rowcount
        conn.commit()
        if deleted:
            log.info(f"  {folder_date}: cleared {deleted} partial rows from previous attempt")

        log.info(f"  {folder_date}: loading {len(blob_names)} file(s)")

        try:
            total_rows = 0
            chunk: list[dict] = []
            chunk_meta_keys: set[str] = set()

            def flush_chunk():
                nonlocal total_rows, chunk, chunk_meta_keys, existing_cols
                if not chunk:
                    return
                existing_cols = ensure_meta_columns(conn, "userpilot_events", chunk_meta_keys, existing_cols)
                rows = [build_event_row(r, r.pop("_meta"), folder_date, existing_cols) for r in chunk]
                n = bulk_insert(conn, "userpilot_events", rows)
                total_rows += n
                chunk = []
                chunk_meta_keys = set()

            for blob_name in blob_names:
                for rec in iter_ndjson(blob_client, blob_name):
                    if not rec.get("internal_event_id"):
                        continue              # skip records with no primary key
                    meta = parse_meta(rec.get("metadata"))
                    rec["_meta"] = meta
                    chunk_meta_keys.update(meta.keys())
                    chunk.append(rec)
                    if len(chunk) >= BATCH_SIZE:
                        flush_chunk()
            flush_chunk()

            log_load(conn, "events", log_key, date.fromisoformat(folder_date), total_rows, "success")
            log.info(f"  {folder_date}: {total_rows} rows inserted")

        except Exception as exc:
            log.error(f"  {folder_date}: failed — {exc}")
            log_load(conn, "events", log_key, date.fromisoformat(folder_date), 0, "error", str(exc))


# ── Upsert helper (used for users and companies) ──────────────────────────────

def upsert_batch(
    conn: pyodbc.Connection, table: str, pk_field: str, rows: list[dict]
) -> int:
    """
    MERGE-upsert a list of rows into the table on pk_field.
    All rows in the batch must share the same column set.
    Executes one MERGE per row (suitable for user/company volumes).
    """
    if not rows:
        return 0
    cols = list(rows[0].keys())
    non_pk_cols = [c for c in cols if c != pk_field]

    # Build MERGE SQL once for this batch (columns are uniform within a chunk)
    source_select = ", ".join(f"? AS [{c}]" for c in cols)
    set_clause    = ", ".join(f"T.[{c}] = S.[{c}]" for c in non_pk_cols)
    insert_cols   = ", ".join(f"[{c}]" for c in cols)
    insert_vals   = ", ".join(f"S.[{c}]" for c in cols)

    sql = (
        f"MERGE [{table}] AS T "
        f"USING (SELECT {source_select}) AS S "
        f"ON T.[{pk_field}] = S.[{pk_field}] "
        f"WHEN MATCHED THEN UPDATE SET {set_clause} "
        f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals});"
    )

    cur = conn.cursor()
    for row in rows:
        cur.execute(sql, [row.get(c) for c in cols])
    conn.commit()
    return len(rows)


# ── Incremental users / companies loader ──────────────────────────────────────
# These live at YYYY-MM-DD/users/identify_user.ndjson.gz
#                YYYY-MM-DD/companies/identify_company.ndjson.gz
# Same user/company can appear across many dates; we upsert on PK each time.

def build_user_row(rec: dict, meta: dict, existing_cols: set[str]) -> dict:
    row: dict = {
        "user_id":     to_str(rec.get("user_id")),
        "app_token":   to_str(rec.get("app_token")),
        "company_id":  to_str(rec.get("company_id")),
        "inserted_at": to_str(rec.get("inserted_at")),
        "metadata":    json.dumps(meta) if meta else None,
    }
    for key, val in meta.items():
        col = meta_col(key)
        if col.lower() in existing_cols:
            row[col] = to_str(val)
    return row


def build_company_row(rec: dict, meta: dict, existing_cols: set[str]) -> dict:
    row: dict = {
        "company_id":  to_str(rec.get("company_id")),
        "app_token":   to_str(rec.get("app_token")),
        "inserted_at": to_str(rec.get("inserted_at")),
        "metadata":    json.dumps(meta) if meta else None,
    }
    for key, val in meta.items():
        col = meta_col(key)
        if col.lower() in existing_cols:
            row[col] = to_str(val)
    return row


def load_incremental(
    conn: pyodbc.Connection,
    blob_client: BlobServiceClient,
    source_type: str,    # "users" or "companies"
    table: str,
    pk_field: str,
    date_subfolder: str, # "users" or "companies" — the subfolder inside each date dir
    blob_filename: str,  # "identify_user.ndjson.gz" or "identify_company.ndjson.gz"
    row_builder,
    since: Optional[str] = None,
    rerun_date: Optional[str] = None,
) -> None:
    prefix = f"{BLOB_PREFIX}/" if BLOB_PREFIX else ""
    all_blobs = list_blobs(blob_client, prefix)

    # Find per-date blobs matching YYYY-MM-DD/<date_subfolder>/<blob_filename>
    date_blobs: dict[str, str] = {}   # date → blob name
    for b in all_blobs:
        name: str = b.name
        rel = name[len(prefix):]
        parts = rel.split("/")
        if (
            len(parts) == 3
            and re.match(r"^\d{4}-\d{2}-\d{2}$", parts[0])
            and parts[1] == date_subfolder
            and parts[2] == blob_filename
        ):
            folder_date = parts[0]
            if since and folder_date < since:
                continue
            date_blobs[folder_date] = name

    if not date_blobs:
        log.warning(f"No {source_type} blobs found under date folders.")
        return

    log.info(f"  Found {len(date_blobs)} date partition(s) for {source_type}")
    existing_cols = table_columns(conn, table)

    for folder_date in sorted(date_blobs.keys()):
        blob_name = date_blobs[folder_date]
        log_key = f"{source_type}/{folder_date}"

        if rerun_date and folder_date != rerun_date:
            continue

        if not rerun_date and already_loaded(conn, source_type, log_key):
            log.info(f"  {folder_date}: already loaded, skipping")
            continue

        log.info(f"  {folder_date}: loading {source_type}")

        try:
            total_rows = 0
            chunk: list[dict] = []
            chunk_meta_keys: set[str] = set()

            def flush_chunk():
                nonlocal total_rows, chunk, chunk_meta_keys, existing_cols
                if not chunk:
                    return
                existing_cols = ensure_meta_columns(conn, table, chunk_meta_keys, existing_cols)
                rows = [row_builder(r, r.pop("_meta"), existing_cols) for r in chunk]
                rows = [r for r in rows if r.get(pk_field)]
                n = upsert_batch(conn, table, pk_field, rows)
                total_rows += n
                chunk = []
                chunk_meta_keys = set()

            for rec in iter_ndjson(blob_client, blob_name):
                meta = parse_meta(rec.get("metadata"))
                rec["_meta"] = meta
                chunk_meta_keys.update(meta.keys())
                chunk.append(rec)
                if len(chunk) >= BATCH_SIZE:
                    flush_chunk()
            flush_chunk()

            log_load(conn, source_type, log_key, date.fromisoformat(folder_date), total_rows, "success")
            log.info(f"  {folder_date}: {total_rows} {source_type} upserted")

        except Exception as exc:
            log.error(f"  {folder_date} {source_type}: failed — {exc}")
            log_load(conn, source_type, log_key, date.fromisoformat(folder_date), 0, "error", str(exc))


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Load UserPilot data from Azure Blob into Azure SQL")
    parser.add_argument("--events",    action="store_true", help="Load events only")
    parser.add_argument("--users",     action="store_true", help="Load users only")
    parser.add_argument("--companies", action="store_true", help="Load companies only")
    parser.add_argument("--since",     metavar="YYYY-MM-DD", help="Skip event dates before this date")
    parser.add_argument("--rerun",     metavar="YYYY-MM-DD", help="Force-reload a specific event date")
    args = parser.parse_args()

    run_all = not (args.events or args.users or args.companies)

    log.info("Connecting to Azure Blob Storage...")
    blob_client = BlobServiceClient.from_connection_string(BLOB_CONN_STR)

    log.info("Connecting to Azure SQL...")
    conn = get_conn()

    ensure_schema(conn)

    if run_all or args.events:
        log.info("=== Events ===")
        load_events(conn, blob_client, since=args.since, rerun_date=args.rerun)

    if run_all or args.users:
        log.info("=== Users ===")
        load_incremental(
            conn, blob_client, "users", "userpilot_users", "user_id",
            "users", "identify_user.ndjson.gz", build_user_row,
            since=args.since, rerun_date=args.rerun,
        )

    if run_all or args.companies:
        log.info("=== Companies ===")
        load_incremental(
            conn, blob_client, "companies", "userpilot_companies", "company_id",
            "companies", "identify_company.ndjson.gz", build_company_row,
            since=args.since, rerun_date=args.rerun,
        )

    conn.close()
    log.info("Done.")


if __name__ == "__main__":
    main()
