##############################################################################
# Script_name: validate_clean_transform.py
#
# Objective: This script is designed to validate, cleanse and transform daily
# pharmacy order CSV files. It rejects corrupt files before parsing, cleans
# and deduplicates the records, quarantines rows that break business rules,
# calculates gross and net amounts, loads valid orders idempotently into
# PostgreSQL, archives processed files and logs a row-count reconciliation.
#
# Created by: Prerith M Philipose
#
# Created on: 22-12-2026
#
# Modified on: 22-12-2026
#
# Modified by: Prerith M Philipose
#
##############################################################################

# PSEUDOCODE:
# 1. Read database credentials, folder paths and validation rules from the INI configuration file.
# 2. Create the required folders, set up a timestamped log file, connect to PostgreSQL and create the table.
# 3. Scan the incoming folder: reject files that are too small or miss required columns (header-only read).
# 4. For each valid file, read the CSV, then trim and uppercase text, default missing rebates, parse mixed dates.
# 5. Drop duplicate order_ids (keep last) and cast numeric types.
# 6. Quarantine rows with non-positive quantity or an out-of-range rebate, then filter CANCELLED orders.
# 7. Calculate gross and net amounts, then truncate and reload the table in one transaction.
# 8. Validate the table, move the file to the archive folder and log the reconciliation.

import configparser
import logging
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import URL, create_engine
from sqlalchemy import text as sql_text

# ----------------------------------------------------------------------
# PART A: Configuration, logging, table initialization
# ----------------------------------------------------------------------

SCRIPT_NAME = Path(__file__).name

# Project root = parent of src/, so the script runs from any folder
BASE_DIR = Path(__file__).resolve().parent.parent
CONFIG_FILE = BASE_DIR / "config" / "settings.ini"

config = configparser.ConfigParser()
config.read(CONFIG_FILE)

db = config["database"]
paths = config["paths"]
validation = config["validation"]

INCOMING_DIR = BASE_DIR / paths["incoming_dir"]
ARCHIVE_DIR = BASE_DIR / paths["archive_dir"]
REJECTED_DIR = BASE_DIR / paths["rejected_dir"]
QUARANTINE_CSV = BASE_DIR / paths["quarantine_csv"]
SQL_INIT_FILE = BASE_DIR / paths["sql_init_file"]
LOG_FILE = BASE_DIR / paths["log_file"]

# validation_transform.log -> validation_transform_20261222_121500.log (one file per run)
LOG_FILE = LOG_FILE.with_name(f"{LOG_FILE.stem}_{datetime.now():%Y%m%d_%H%M%S}{LOG_FILE.suffix}")

MIN_FILE_SIZE_BYTES = validation.getint("min_file_size_bytes")
MAX_REBATE_PCT = validation.getfloat("max_rebate_pct")
# Also tolerates a value spread over several indented lines
REQUIRED_COLUMNS = [
    col.strip() for col in validation["required_columns"].replace("\n", ",").split(",") if col.strip()
]

# Make sure the working folders exist before anything is written
for folder in (ARCHIVE_DIR, REJECTED_DIR, QUARANTINE_CSV.parent, LOG_FILE.parent):
    folder.mkdir(parents=True, exist_ok=True)

# Log to console and file (no print statements)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_FILE),
    ],
)
log = logging.getLogger(__name__)

# URL.create handles special characters (like @) in the password safely
engine = create_engine(URL.create(
    "postgresql+psycopg2",
    username=db["user"],
    password=db["password"],
    host=db["host"],
    port=int(db["port"]),
    database=db["dbname"],
))

TEXT_COLUMNS = ["order_id", "drug_code", "hcp_name", "territory", "order_status"]
LOAD_COLUMNS = [
    "order_id", "drug_code", "hcp_name", "territory", "vials_qty", "unit_price_usd",
    "rebate_pct", "gross_amount_usd", "net_amount_usd", "order_date", "order_status",
]
QUARANTINE_COLUMNS = [
    "order_id", "drug_code", "hcp_name", "territory", "vials_qty", "unit_price_usd",
    "rebate_pct", "order_date", "order_status", "rejection_reason",
]


def timestamp_now() -> str:
    """Current time in the DD/MM/YYYY HH:MM:SS style used by the start and end log lines."""
    return datetime.now().strftime("%d/%m/%Y %H:%M:%S")


def test_connection() -> None:
    """Open a connection and run a trivial query to prove PostgreSQL is reachable."""
    with engine.connect() as conn:
        conn.execute(sql_text("SELECT 1"))


def init_schema() -> None:
    """Run the DDL script inside a transaction so the target table exists."""
    ddl = SQL_INIT_FILE.read_text()
    with engine.begin() as conn:
        conn.exec_driver_sql(ddl)


# ----------------------------------------------------------------------
# PART B: File-level validation gate
# ----------------------------------------------------------------------

def validate_file(path: Path):
    """Return a rejection reason, or None if the file passes both gates."""
    # Gate 1: size check on the file system, before anything is parsed
    size = path.stat().st_size
    if size < MIN_FILE_SIZE_BYTES:
        return f"Undersized payload: {size} bytes < {MIN_FILE_SIZE_BYTES} bytes minimum"

    # Gate 2: header check. nrows=0 reads only the column names
    try:
        header = pd.read_csv(path, nrows=0).columns.str.strip().tolist()
    except (pd.errors.EmptyDataError, pd.errors.ParserError) as err:
        return f"Unreadable header: {err}"

    missing = [col for col in REQUIRED_COLUMNS if col not in header]
    if missing:
        return f"Missing required column(s): {', '.join(missing)}"
    return None


def reject_file(path: Path, reason: str) -> None:
    """Log a WARNING with the reason and move the file to data/rejected/."""
    log.warning("REJECTED %s | %s", path.name, reason)
    shutil.move(str(path), str(REJECTED_DIR / path.name))
    log.warning("%s moved to %s", path.name, REJECTED_DIR.name)


# ----------------------------------------------------------------------
# PART C: Cleansing and transformation
# ----------------------------------------------------------------------

def cleanse(df: pd.DataFrame):
    """Apply the cleansing rules in the order given in the spec. Returns (df, duplicates_dropped)."""
    df = df.copy()
    df.columns = df.columns.str.strip()

    # Trim and uppercase the text columns
    for col in TEXT_COLUMNS:
        df[col] = df[col].str.strip().str.upper()

    # Missing or empty rebate -> 0.0
    df["rebate_pct"] = pd.to_numeric(df["rebate_pct"], errors="coerce").fillna(0.0)

    # Mixed formats (YYYY-MM-DD and DD/MM/YYYY) -> ISO dates
    df["order_date"] = pd.to_datetime(
        df["order_date"].str.strip(), format="mixed", dayfirst=True
    ).dt.date

    # Keep the LAST occurrence of each order_id
    before = len(df)
    df = df.drop_duplicates(subset=["order_id"], keep="last")
    duplicates_dropped = before - len(df)

    # Strict numeric types
    df["vials_qty"] = pd.to_numeric(df["vials_qty"]).astype("int64")
    df["unit_price_usd"] = pd.to_numeric(df["unit_price_usd"]).astype("float64")
    df["rebate_pct"] = df["rebate_pct"].astype("float64")

    return df.reset_index(drop=True), duplicates_dropped


# ----------------------------------------------------------------------
# PART D: Row-level quarantine rules and status filtering
# ----------------------------------------------------------------------

def apply_quarantine_rules(df: pd.DataFrame):
    """Split rows into (passed, quarantined). Quarantined rows get a rejection_reason."""
    mask_qty = df["vials_qty"] <= 0
    mask_rebate = (df["rebate_pct"] < 0) | (df["rebate_pct"] > MAX_REBATE_PCT)

    reason = pd.Series("", index=df.index)
    reason = reason.mask(mask_qty, "INVALID_QTY")
    reason = reason.mask(mask_rebate & ~mask_qty, "REBATE_OUT_OF_RANGE")
    reason = reason.mask(mask_rebate & mask_qty, "INVALID_QTY;REBATE_OUT_OF_RANGE")

    failed = mask_qty | mask_rebate
    quarantined = df[failed].copy()
    quarantined["rejection_reason"] = reason[failed]
    return df[~failed].copy(), quarantined


def filter_cancelled(df: pd.DataFrame):
    """Drop CANCELLED orders from the load. Returns (remaining, cancelled_count)."""
    cancelled_mask = df["order_status"] == "CANCELLED"
    return df[~cancelled_mask].copy(), int(cancelled_mask.sum())


# ----------------------------------------------------------------------
# PART E: Metrics, idempotent load, validation, reconciliation
# ----------------------------------------------------------------------

def add_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """Add gross_amount_usd and net_amount_usd."""
    df = df.copy()
    df["gross_amount_usd"] = (df["vials_qty"] * df["unit_price_usd"]).round(2)
    df["net_amount_usd"] = (df["gross_amount_usd"] * (1 - df["rebate_pct"] / 100)).round(2)
    return df


def load_to_db(df: pd.DataFrame) -> None:
    """Truncate and reload the table inside ONE transaction."""
    with engine.begin() as conn:
        conn.execute(sql_text("TRUNCATE TABLE stg_clean_pharmacy_orders"))
        if not df.empty:
            df[LOAD_COLUMNS].to_sql("stg_clean_pharmacy_orders", con=conn,
                                    if_exists="append", index=False)


def validate_table(df: pd.DataFrame):
    """Check the table row count and revenue totals against what was just loaded."""
    with engine.connect() as conn:
        row_count, total_gross, total_net = conn.execute(sql_text(
            "SELECT COUNT(*), COALESCE(SUM(gross_amount_usd), 0), COALESCE(SUM(net_amount_usd), 0) "
            "FROM stg_clean_pharmacy_orders"
        )).one()

    if row_count != len(df):
        raise RuntimeError(f"Expected {len(df)} row(s) in the table, found {row_count}")
    if abs(float(total_gross) - df["gross_amount_usd"].sum()) > 0.005 \
            or abs(float(total_net) - df["net_amount_usd"].sum()) > 0.005:
        raise RuntimeError("Revenue totals in the table differ from the loaded data")
    return row_count, float(total_gross), float(total_net)


def reconcile(source_rows: int, loaded: int, quarantined: int, duplicates: int, cancelled: int) -> None:
    """Control total: source = loaded + quarantined + duplicates + cancelled."""
    accounted = loaded + quarantined + duplicates + cancelled
    detail = (f"source_rows={source_rows} | loaded_rows={loaded} + quarantined_rows={quarantined} "
              f"+ duplicate_rows={duplicates} + cancelled_rows={cancelled} = {accounted}")
    if source_rows == accounted:
        log.info("Reconciliation BALANCED: %s", detail)
    else:
        log.error("Reconciliation FAILED: %s", detail)
        raise RuntimeError("Row counts do not reconcile")


def process_file(path: Path) -> None:
    """Run steps 4 to 10 for one file that passed the validation gate."""
    log.info("step_4: Reading CSV file %s", path.name)
    raw = pd.read_csv(path, dtype=str)
    source_rows = len(raw)
    log.info("step_4 successfully completed: %d row(s) read", source_rows)

    log.info("step_5: Cleansing and transforming data")
    df, duplicates = cleanse(raw)
    log.info("step_5 successfully completed: %d duplicate row(s) dropped, %d row(s) remain",
             duplicates, len(df))

    log.info("step_6: Applying quarantine rules and status filter")
    passed, quarantined = apply_quarantine_rules(df)
    quarantined[QUARANTINE_COLUMNS].to_csv(QUARANTINE_CSV, index=False)
    clean, cancelled = filter_cancelled(passed)
    log.info("step_6 successfully completed: %d row(s) quarantined to %s, %d cancelled order(s) filtered",
             len(quarantined), QUARANTINE_CSV.name, cancelled)

    log.info("step_7: Calculating metrics and loading into stg_clean_pharmacy_orders")
    clean = add_metrics(clean)
    load_to_db(clean)
    log.info("step_7 successfully completed: %d row(s) inserted", len(clean))

    log.info("step_8: Validating stg_clean_pharmacy_orders table started")
    row_count, total_gross, total_net = validate_table(clean)
    log.info("step_8 validation successfully completed: %d row(s) verified, gross $%s, net $%s",
             row_count, f"{total_gross:,.2f}", f"{total_net:,.2f}")

    log.info("step_9: Archiving %s", path.name)
    shutil.move(str(path), str(ARCHIVE_DIR / path.name))
    log.info("step_9 successfully completed: %s moved to %s", path.name, ARCHIVE_DIR.name)

    log.info("step_10: Reconciling row counts")
    reconcile(source_rows, len(clean), len(quarantined), duplicates, cancelled)
    log.info("step_10 successfully completed")


def main() -> int:
    log.info("%s started at %s", SCRIPT_NAME, timestamp_now())

    log.info("step_1: Reading configuration file started")
    log.info("step_1 completed successfully: configuration loaded from %s", CONFIG_FILE)

    log.info("step_2: Connecting to PostgreSQL")
    test_connection()
    log.info("step_2 connection to PostgreSQL successful")
    log.info("step_2: Initializing database tables")
    init_schema()
    log.info("step_2 completed successfully: database schema ready")

    log.info("step_3: File-level validation gate started")
    valid_files, rejected_count = [], 0
    for path in sorted(INCOMING_DIR.glob("*.csv")):
        log.info("Processing %s (%d bytes)", path.name, path.stat().st_size)
        reason = validate_file(path)
        if reason:
            reject_file(path, reason)
            rejected_count += 1
        else:
            log.info("%s passed the file gate: size OK, required columns OK", path.name)
            valid_files.append(path)
    log.info("step_3 completed successfully: %d file(s) passed, %d rejected",
             len(valid_files), rejected_count)

    for path in valid_files:
        try:
            process_file(path)
        except Exception:
            # One bad file must not stop the run
            log.exception("Processing failed for %s", path.name)
            if path.exists():
                reject_file(path, "Processing error (see traceback above)")

    log.info("%s completed at %s", SCRIPT_NAME, timestamp_now())
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        log.exception("Validation and transformation failed")
        sys.exit(1)