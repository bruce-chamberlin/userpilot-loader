#!/usr/bin/env python3
"""
UserPilot Bulk Loader — bcp-based fast pipeline

Two phases:

  Phase 1 — schema discovery (run once):
    Scans every blob, finds all metadata keys, adds meta_* columns to SQL.

    python bulk_load_userpilot.py --discover

  Phase 2 — bulk load (run to load / resume):
    Per date: download .ndjson.gz → parse → write TSV → bcp into Azure SQL → delete TSV.
    TSV files are deleted after each successful date, so peak disk use is one day at a time.

    python bulk_load_userpilot.py
    python bulk_load_userpilot.py --since 2026-02-01
    python bulk_load_userpilot.py --events
    python bulk_load_userpilot.py --users
    python bulk_load_userpilot.py --companies
    python bulk_load_userpilot.py --rerun 2026-02-01   # force-reload one date

Users and companies are small — they use pyodbc upsert (no bcp needed).
"""

import os, re, sys, gzip, json, logging, argparse, subprocess
from datetime import datetime, date, timezone
from pathlib import Path
from typing import Optional, Iterator
from dotenv import load_dotenv

try:
    from azure.storage.blob import BlobServiceClient
except ImportError:
    sys.exit("pip install azure-storage-blob")
try:
    import pyodbc
except ImportError:
    sys.exit("pip install pyodbc")

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)
logging.getLogger("azure.core.pipeline.policies.http_logging_policy").setLevel(logging.WARNING)
logging.getLogger("azure.storage.blob").setLevel(logging.WARNING)

# ── Config ─────────────────────────────────────────────────────────────────────

def _require(name: str) -> str:
    v = os.environ.get(name)
    if not v:
        sys.exit(f"Missing required env var: {name}")
    return v

BLOB_CONN_STR  = _require("AZURE_STORAGE_CONNECTION_STRING")
BLOB_CONTAINER = _require("AZURE_STORAGE_CONTAINER")
BLOB_PREFIX    = os.environ.get("AZURE_STORAGE_PREFIX", "").rstrip("/")
SQL_CONN_STR   = _require("AZURE_SQL_CONNECTION_STRING")
STAGING_DIR    = Path(os.environ.get("STAGING_DIR", "./staging"))
BCP_BATCH_SIZE = int(os.environ.get("BCP_BATCH_SIZE", "10000"))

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

# ── Utilities ──────────────────────────────────────────────────────────────────

def meta_col(key: str) -> str:
    safe = re.sub(r"[^a-zA-Z0-9_]", "_", key)
    if safe[:1].isdigit():
        safe = f"_{safe}"
    return f"meta_{safe[:100]}"

def clean(v) -> str:
    """Convert value to a TSV-safe string; empty string represents NULL (bcp -k)."""
    if v is None:
        return ""
    return (str(v)
            .replace("\t", " ")
            .replace("\r\n", " ")
            .replace("\n", " ")
            .replace("\r", " "))

def to_int(v) -> Optional[int]:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None

def parse_meta(raw) -> dict:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            p = json.loads(raw)
            return p if isinstance(p, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}

def parse_conn_str(s: str) -> tuple[str, str, str, str]:
    """Extract (server, database, uid, pwd) from an ODBC connection string."""
    p: dict[str, str] = {}
    for part in s.split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            p[k.strip().lower()] = v.strip()
    server = p.get("server", "").replace("tcp:", "")   # e.g. myserver.database.windows.net,1433
    return server, p.get("database", ""), p.get("uid", ""), p.get("pwd", "")

# ── Database ───────────────────────────────────────────────────────────────────

def get_conn() -> pyodbc.Connection:
    conn = pyodbc.connect(SQL_CONN_STR, autocommit=False)
    conn.fast_executemany = True
    return conn

def load_definitions(conn: pyodbc.Connection, client: BlobServiceClient) -> None:
    """
    Load event name lookup tables from the latest date's definition files.
    Creates userpilot_event_definitions (event_type, id) → (title, category, description).
    """
    cur = conn.cursor()
    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name='userpilot_event_definitions')
        CREATE TABLE userpilot_event_definitions (
            event_type  NVARCHAR(100) NOT NULL,
            id          NVARCHAR(50)  NOT NULL,
            title       NVARCHAR(500),
            category    NVARCHAR(200),
            description NVARCHAR(MAX),
            CONSTRAINT PK_userpilot_event_definitions PRIMARY KEY (event_type, id))
    """)
    conn.commit()

    # Find the latest date folder
    prefix = f"{BLOB_PREFIX}/" if BLOB_PREFIX else ""
    dates = set()
    for b in list_blobs(client, prefix):
        rel = b.name[len(prefix):]
        parts = rel.split("/")
        if len(parts) >= 2 and re.match(r"^\d{4}-\d{2}-\d{2}$", parts[0]):
            dates.add(parts[0])
    if not dates:
        log.warning("No date folders found for definitions.")
        return
    latest = sorted(dates)[-1]
    log.info(f"Loading definitions from {latest}...")

    definition_files = [
        ("labeled_events",   f"{latest}/labeled_events/labeled_events_definitions.ndjson"),
        ("feature_tags",     f"{latest}/feature_tags/feature_tags_definitions.ndjson"),
        ("tagged_pages",     f"{latest}/tagged_pages/tagged_pages_definitions.ndjson"),
        ("trackable_events", f"{latest}/trackable_events/trackable_events_definitions.ndjson"),
    ]

    total = 0
    for event_type, rel_path in definition_files:
        blob_name = f"{BLOB_PREFIX}/{rel_path}" if BLOB_PREFIX else rel_path
        try:
            raw = get_cc(client).download_blob(blob_name).readall().decode("utf-8")
            rows = []
            for line in raw.splitlines():
                if line.strip():
                    r = json.loads(line)
                    rows.append((event_type, str(r.get("id", "")),
                                 r.get("title"), r.get("category"), r.get("description")))
            for row in rows:
                cur.execute("""
                    MERGE userpilot_event_definitions AS T
                    USING (SELECT ? AS event_type,? AS id,? AS title,? AS category,? AS description) AS S
                    ON T.event_type=S.event_type AND T.id=S.id
                    WHEN MATCHED THEN UPDATE SET title=S.title,category=S.category,description=S.description
                    WHEN NOT MATCHED THEN INSERT (event_type,id,title,category,description)
                         VALUES (S.event_type,S.id,S.title,S.category,S.description);
                """, row)
            conn.commit()
            log.info(f"  {event_type}: {len(rows)} definitions")
            total += len(rows)
        except Exception as exc:
            log.warning(f"  {event_type}: could not load — {exc}")

    log.info(f"Definitions done — {total} total rows in userpilot_event_definitions")


def ensure_schema(conn: pyodbc.Connection) -> None:
    cur = conn.cursor()
    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name='etl_load_log')
        CREATE TABLE etl_load_log (
            id           INT IDENTITY PRIMARY KEY,
            source_type  VARCHAR(50)  NOT NULL,
            blob_path    NVARCHAR(500),
            load_date    DATE,
            loaded_at    DATETIME2    NOT NULL DEFAULT GETUTCDATE(),
            row_count    INT,
            status       VARCHAR(20)  NOT NULL,
            error_msg    NVARCHAR(MAX))
    """)
    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name='userpilot_events')
        CREATE TABLE userpilot_events (
            internal_event_id NVARCHAR(200) NOT NULL,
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
            CONSTRAINT PK_userpilot_events PRIMARY KEY (internal_event_id))
    """)
    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name='userpilot_users')
        CREATE TABLE userpilot_users (
            user_id       NVARCHAR(500) NOT NULL,
            app_token     NVARCHAR(200),
            company_id    NVARCHAR(500),
            inserted_at   DATETIME2,
            metadata      NVARCHAR(MAX),
            etl_loaded_at DATETIME2 DEFAULT GETUTCDATE(),
            CONSTRAINT PK_userpilot_users PRIMARY KEY (user_id))
    """)
    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name='userpilot_companies')
        CREATE TABLE userpilot_companies (
            company_id    NVARCHAR(500) NOT NULL,
            app_token     NVARCHAR(200),
            inserted_at   DATETIME2,
            metadata      NVARCHAR(MAX),
            etl_loaded_at DATETIME2 DEFAULT GETUTCDATE(),
            CONSTRAINT PK_userpilot_companies PRIMARY KEY (company_id))
    """)
    conn.commit()
    log.info("Schema ready")

def columns_ordered(conn: pyodbc.Connection, table: str) -> list[str]:
    """Return column names in their SQL ordinal order — must match TSV column order for bcp."""
    cur = conn.cursor()
    cur.execute(
        "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_NAME=? ORDER BY ORDINAL_POSITION", table)
    return [r[0] for r in cur.fetchall()]

def columns_set(conn: pyodbc.Connection, table: str) -> set[str]:
    return {c.lower() for c in columns_ordered(conn, table)}

def ensure_meta_columns(conn: pyodbc.Connection, table: str, keys: set[str]) -> None:
    existing = columns_set(conn, table)
    cur = conn.cursor()
    added: list[str] = []
    for key in sorted(keys):
        col = meta_col(key)
        if col.lower() not in existing:
            sql_type = KNOWN_META_TYPES.get(key, "NVARCHAR(MAX)")
            try:
                cur.execute(f"ALTER TABLE [{table}] ADD [{col}] {sql_type}")
                conn.commit()
                existing.add(col.lower())
                added.append(col)
            except Exception as exc:
                log.warning(f"  Could not add [{col}]: {exc}")
                conn.rollback()
    if added:
        log.info(f"  [{table}] +{len(added)} columns: {', '.join(added[:5])}{'…' if len(added) > 5 else ''}")

# ── Load tracking ──────────────────────────────────────────────────────────────

def already_loaded(conn: pyodbc.Connection, source_type: str, blob_path: str) -> bool:
    cur = conn.cursor()
    cur.execute(
        "SELECT TOP 1 1 FROM etl_load_log WHERE source_type=? AND blob_path=? AND status='success'",
        source_type, blob_path)
    return cur.fetchone() is not None

def log_load(conn: pyodbc.Connection, source_type: str, blob_path: str,
             load_date: Optional[date], row_count: int, status: str,
             error_msg: Optional[str] = None) -> None:
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO etl_load_log (source_type,blob_path,load_date,row_count,status,error_msg)"
        " VALUES (?,?,?,?,?,?)",
        source_type, blob_path, load_date, row_count, status, error_msg)
    conn.commit()

# ── Blob helpers ───────────────────────────────────────────────────────────────

def get_cc(client: BlobServiceClient):
    return client.get_container_client(BLOB_CONTAINER)

def list_blobs(client: BlobServiceClient, prefix: str) -> list:
    return list(get_cc(client).list_blobs(name_starts_with=prefix))

def download_gz(client: BlobServiceClient, blob_name: str) -> bytes:
    """Download a .ndjson.gz blob and return decompressed bytes."""
    raw = get_cc(client).download_blob(blob_name).readall()
    return gzip.decompress(raw)

def iter_ndjson(data: bytes) -> Iterator[dict]:
    for line in data.decode("utf-8", errors="replace").splitlines():
        line = line.strip()
        if line:
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                pass

# ── Discovery phase ────────────────────────────────────────────────────────────

def scan_blob_keys(client: BlobServiceClient, blob_name: str) -> set[str]:
    """Stream a blob collecting only metadata keys (fast — no record storage)."""
    keys: set[str] = set()
    for rec in iter_ndjson(download_gz(client, blob_name)):
        keys.update(parse_meta(rec.get("metadata")).keys())
    return keys

def run_discover(conn: pyodbc.Connection, client: BlobServiceClient) -> None:
    prefix = f"{BLOB_PREFIX}/" if BLOB_PREFIX else ""
    all_blobs = list_blobs(client, prefix)

    event_blobs, user_blobs, company_blobs = [], [], []
    for b in all_blobs:
        rel = b.name[len(prefix):]
        parts = rel.split("/")
        if len(parts) == 2 and parts[1].startswith("all_events"):
            event_blobs.append(b.name)
        elif len(parts) == 3 and parts[1] == "users":
            user_blobs.append(b.name)
        elif len(parts) == 3 and parts[1] == "companies":
            company_blobs.append(b.name)

    for label, blobs, table in [
        ("events",    event_blobs,   "userpilot_events"),
        ("users",     user_blobs,    "userpilot_users"),
        ("companies", company_blobs, "userpilot_companies"),
    ]:
        log.info(f"Scanning {len(blobs)} {label} blobs for metadata keys...")
        all_keys: set[str] = set()
        for i, blob_name in enumerate(blobs, 1):
            all_keys |= scan_blob_keys(client, blob_name)
            if i % 10 == 0:
                log.info(f"  {i}/{len(blobs)} scanned, {len(all_keys)} keys so far")
        ensure_meta_columns(conn, table, all_keys)
        log.info(f"  {label}: {len(all_keys)} metadata keys → schema updated")

    log.info("Discovery complete. Run without --discover to load data.")

# ── TSV writing ────────────────────────────────────────────────────────────────

def write_events_tsv(path: Path, records: list[dict], col_names: list[str],
                     partition_date: str) -> int:
    """
    Write event records as a tab-separated file in the exact column order of the SQL table.
    Returns the number of data rows written.
    """
    col_set = {c.lower() for c in col_names}
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    count = 0

    with open(path, "w", encoding="utf-8", newline="") as f:
        # Header row
        f.write("\t".join(col_names) + "\r\n")

        for rec in records:
            meta = parse_meta(rec.get("metadata"))
            row_dict: dict = {
                "internal_event_id": rec.get("internal_event_id"),
                "app_token":         rec.get("app_token"),
                "event_type":        rec.get("event_type"),
                "event_name":        rec.get("event_name"),
                "user_id":           rec.get("user_id"),
                "company_id":        rec.get("company_id"),
                "source":            rec.get("source"),
                "inserted_at":       rec.get("inserted_at"),
                "hostname":          rec.get("hostname"),
                "pathname":          rec.get("pathname"),
                "screen_width":      to_int(rec.get("screen_width")),
                "screen_height":     to_int(rec.get("screen_height")),
                "device_type":       rec.get("device_type"),
                "user_agent":        rec.get("user_agent"),
                "operating_system":  rec.get("operating_system"),
                "browser":           rec.get("browser"),
                "browser_language":  rec.get("browser_language"),
                "session":           rec.get("session"),
                "country_code":      rec.get("country_code"),
                "metadata":          json.dumps(meta) if meta else None,
                "etl_partition_date": partition_date,
                "etl_loaded_at":     now_str,
            }
            for key, val in meta.items():
                col = meta_col(key)
                if col.lower() in col_set:
                    row_dict[col] = val

            f.write("\t".join(clean(row_dict.get(c)) for c in col_names) + "\r\n")
            count += 1

    return count

# ── bcp ────────────────────────────────────────────────────────────────────────

def run_bcp(table: str, tsv_path: Path, expected_rows: int) -> tuple[int, bool]:
    server, database, uid, pwd = parse_conn_str(SQL_CONN_STR)
    err_path = tsv_path.with_suffix(".err")

    cmd = [
        "bcp", f"[{database}].[dbo].[{table}]", "in", str(tsv_path),
        "-S", server,
        "-d", database,
        "-U", uid,
        "-P", pwd,
        "-c",               # character (UTF-8) mode
        "-t", "\t",         # field terminator = tab
        "-F", "2",          # skip header row
        "-k",               # empty field = NULL
        "-b", str(BCP_BATCH_SIZE),
        "-e", str(err_path),
    ]

    log.info(f"    bcp → [{table}]  ({expected_rows:,} rows expected)")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=7200)
    output = (result.stdout + result.stderr).strip()

    match = re.search(r"([\d,]+)\s+rows? copied", output, re.IGNORECASE)
    copied = int(match.group(1).replace(",", "")) if match else 0

    if result.returncode != 0 or (expected_rows > 0 and copied == 0):
        log.error(f"    bcp failed (rc={result.returncode}):\n{output[:800]}")
        if err_path.exists() and err_path.stat().st_size > 0:
            log.error(f"    See error file: {err_path}")
        return 0, False

    log.info(f"    bcp: {copied:,} rows copied")
    if err_path.exists() and err_path.stat().st_size == 0:
        err_path.unlink()
    return copied, True

# ── Events loader ──────────────────────────────────────────────────────────────

def load_events(conn: pyodbc.Connection, client: BlobServiceClient,
                since: Optional[str] = None, rerun_date: Optional[str] = None) -> None:
    prefix = f"{BLOB_PREFIX}/" if BLOB_PREFIX else ""
    date_blobs: dict[str, str] = {}
    for b in list_blobs(client, prefix):
        rel = b.name[len(prefix):]
        parts = rel.split("/")
        if (len(parts) == 2
                and re.match(r"^\d{4}-\d{2}-\d{2}$", parts[0])
                and parts[1].startswith("all_events")):
            fd = parts[0]
            if since and fd < since:
                continue
            date_blobs[fd] = b.name

    if not date_blobs:
        log.warning("No all_events blobs found. Check AZURE_STORAGE_PREFIX.")
        return

    log.info(f"Found {len(date_blobs)} date partition(s) for events")
    STAGING_DIR.mkdir(exist_ok=True)

    for folder_date in sorted(date_blobs.keys()):
        blob_name = date_blobs[folder_date]
        log_key = f"events/{folder_date}"

        if rerun_date and folder_date != rerun_date:
            continue
        if already_loaded(conn, "events", log_key):
            log.info(f"  {folder_date}: already loaded, skipping")
            continue

        # Clear any partial rows from a previous failed attempt
        cur = conn.cursor()
        cur.execute("DELETE FROM userpilot_events WHERE etl_partition_date=?", folder_date)
        if cur.rowcount:
            log.info(f"  {folder_date}: cleared {cur.rowcount} partial rows")
        conn.commit()

        tsv_path = STAGING_DIR / f"events_{folder_date}.tsv"
        log.info(f"  {folder_date}: downloading ({blob_name.split('/')[-1]})...")

        try:
            data    = download_gz(client, blob_name)
            records = [r for r in iter_ndjson(data) if r.get("internal_event_id")]
            mb      = len(data) / 1024 / 1024
            log.info(f"  {folder_date}: {len(records):,} records ({mb:.1f} MB decompressed) → writing TSV...")

            col_names  = columns_ordered(conn, "userpilot_events")
            row_count  = write_events_tsv(tsv_path, records, col_names, folder_date)
            tsv_mb     = tsv_path.stat().st_size / 1024 / 1024
            log.info(f"  {folder_date}: TSV = {tsv_mb:.1f} MB — running bcp...")

            copied, ok = run_bcp("userpilot_events", tsv_path, row_count)

            if ok:
                log_load(conn, "events", log_key, date.fromisoformat(folder_date), copied, "success")
                log.info(f"  {folder_date}: ✓ done")
                tsv_path.unlink()
            else:
                log_load(conn, "events", log_key, date.fromisoformat(folder_date), 0, "error", "bcp failed — see .err file")

        except Exception as exc:
            log.error(f"  {folder_date}: failed — {exc}")
            log_load(conn, "events", log_key, date.fromisoformat(folder_date), 0, "error", str(exc))
            if tsv_path.exists():
                tsv_path.unlink()

# ── Users / Companies (pyodbc upsert — small data) ────────────────────────────

def upsert_batch(conn: pyodbc.Connection, table: str, pk_field: str,
                 rows: list[dict]) -> int:
    if not rows:
        return 0
    cols    = list(rows[0].keys())
    non_pk  = [c for c in cols if c != pk_field]
    src     = ", ".join(f"? AS [{c}]" for c in cols)
    upd     = ", ".join(f"T.[{c}]=S.[{c}]" for c in non_pk)
    ins_c   = ", ".join(f"[{c}]" for c in cols)
    ins_v   = ", ".join(f"S.[{c}]" for c in cols)
    sql     = (f"MERGE [{table}] AS T USING (SELECT {src}) AS S "
               f"ON T.[{pk_field}]=S.[{pk_field}] "
               f"WHEN MATCHED THEN UPDATE SET {upd} "
               f"WHEN NOT MATCHED THEN INSERT ({ins_c}) VALUES ({ins_v});")
    cur = conn.cursor()
    for row in rows:
        cur.execute(sql, [row.get(c) for c in cols])
    conn.commit()
    return len(rows)


def build_user_row(rec: dict, meta: dict, existing: set[str]) -> dict:
    row: dict = {
        "user_id":     str(rec["user_id"]) if rec.get("user_id") else None,
        "app_token":   rec.get("app_token"),
        "company_id":  rec.get("company_id"),
        "inserted_at": rec.get("inserted_at"),
        "metadata":    json.dumps(meta) if meta else None,
    }
    for k, v in meta.items():
        col = meta_col(k)
        if col.lower() in existing:
            row[col] = str(v) if v is not None else None
    return row


def build_company_row(rec: dict, meta: dict, existing: set[str]) -> dict:
    row: dict = {
        "company_id":  str(rec["company_id"]) if rec.get("company_id") else None,
        "app_token":   rec.get("app_token"),
        "inserted_at": rec.get("inserted_at"),
        "metadata":    json.dumps(meta) if meta else None,
    }
    for k, v in meta.items():
        col = meta_col(k)
        if col.lower() in existing:
            row[col] = str(v) if v is not None else None
    return row


def load_incremental(conn: pyodbc.Connection, client: BlobServiceClient,
                     source_type: str, table: str, pk_field: str,
                     date_subfolder: str, blob_filename: str, row_builder,
                     since: Optional[str] = None,
                     rerun_date: Optional[str] = None) -> None:
    prefix = f"{BLOB_PREFIX}/" if BLOB_PREFIX else ""
    date_blobs: dict[str, str] = {}
    for b in list_blobs(client, prefix):
        rel   = b.name[len(prefix):]
        parts = rel.split("/")
        if (len(parts) == 3
                and re.match(r"^\d{4}-\d{2}-\d{2}$", parts[0])
                and parts[1] == date_subfolder
                and parts[2] == blob_filename):
            fd = parts[0]
            if since and fd < since:
                continue
            date_blobs[fd] = b.name

    if not date_blobs:
        log.warning(f"No {source_type} blobs found.")
        return

    log.info(f"  Found {len(date_blobs)} date partition(s) for {source_type}")
    existing = columns_set(conn, table)

    for folder_date in sorted(date_blobs.keys()):
        blob_name = date_blobs[folder_date]
        log_key   = f"{source_type}/{folder_date}"

        if rerun_date and folder_date != rerun_date:
            continue
        if not rerun_date and already_loaded(conn, source_type, log_key):
            log.info(f"  {folder_date}: already loaded, skipping")
            continue

        log.info(f"  {folder_date}: loading {source_type}...")
        try:
            data    = download_gz(client, blob_name)
            total   = 0
            chunk:  list[dict] = []
            c_keys: set[str]   = set()

            def flush():
                nonlocal total, chunk, c_keys, existing
                if not chunk:
                    return
                ensure_meta_columns(conn, table, c_keys)
                existing = columns_set(conn, table)
                rows = [row_builder(r, parse_meta(r.get("metadata")), existing) for r in chunk]
                rows = [r for r in rows if r.get(pk_field)]
                total += upsert_batch(conn, table, pk_field, rows)
                chunk.clear()
                c_keys.clear()

            for rec in iter_ndjson(data):
                c_keys.update(parse_meta(rec.get("metadata")).keys())
                chunk.append(rec)
                if len(chunk) >= 500:
                    flush()
            flush()

            log_load(conn, source_type, log_key,
                     date.fromisoformat(folder_date), total, "success")
            log.info(f"  {folder_date}: ✓ {total} {source_type} upserted")

        except Exception as exc:
            log.error(f"  {folder_date} {source_type}: failed — {exc}")
            log_load(conn, source_type, log_key,
                     date.fromisoformat(folder_date), 0, "error", str(exc))

# ── Main ───────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="UserPilot bulk loader — bcp pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Typical usage:\n"
            "  1. python bulk_load_userpilot.py --discover   (run once to build schema)\n"
            "  2. python bulk_load_userpilot.py              (load everything)\n"
        ),
    )
    parser.add_argument("--discover",     action="store_true", help="Scan blobs, build full schema (run once first)")
    parser.add_argument("--definitions",  action="store_true", help="Load event name lookup table (userpilot_event_definitions)")
    parser.add_argument("--events",    action="store_true")
    parser.add_argument("--users",     action="store_true")
    parser.add_argument("--companies", action="store_true")
    parser.add_argument("--since",     metavar="YYYY-MM-DD", help="Skip dates before this")
    parser.add_argument("--rerun",     metavar="YYYY-MM-DD", help="Force-reload a specific date")
    args = parser.parse_args()

    run_all = not (args.events or args.users or args.companies or args.discover or args.definitions)

    log.info("Connecting to Azure Blob Storage...")
    client = BlobServiceClient.from_connection_string(BLOB_CONN_STR)

    log.info("Connecting to Azure SQL...")
    conn = get_conn()
    ensure_schema(conn)

    if args.discover:
        log.info("=== Discovery phase ===")
        run_discover(conn, client)
        conn.close()
        return

    if args.definitions:
        log.info("=== Event definitions ===")
        load_definitions(conn, client)
        conn.close()
        return

    if run_all or args.events:
        log.info("=== Events (bcp) ===")
        load_events(conn, client, since=args.since, rerun_date=args.rerun)

    if run_all or args.users:
        log.info("=== Users ===")
        load_incremental(
            conn, client, "users", "userpilot_users", "user_id",
            "users", "identify_user.ndjson.gz", build_user_row,
            since=args.since, rerun_date=args.rerun,
        )

    if run_all or args.companies:
        log.info("=== Companies ===")
        load_incremental(
            conn, client, "companies", "userpilot_companies", "company_id",
            "companies", "identify_company.ndjson.gz", build_company_row,
            since=args.since, rerun_date=args.rerun,
        )

    conn.close()
    log.info("Done.")


if __name__ == "__main__":
    main()
