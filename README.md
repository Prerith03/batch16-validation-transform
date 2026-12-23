# batch16-validation-transform

Validates, cleanses and transforms daily pharmacy order CSV files. Corrupt files are rejected before
parsing, business-rule failures go to a quarantine CSV, and valid orders are loaded into PostgreSQL
with a row-count reconciliation.

## How it works
1. **Configuration:** credentials, paths and validation rules come from `config/settings.ini`.
2. **File gate:** every `*.csv` in `data/incoming/` must meet the minimum byte size and contain all
   required columns (header-only read). Failures are moved to `data/rejected/`.
3. **Cleansing:** trim and uppercase text, impute missing rebates with 0, parse mixed date formats,
   drop duplicate `order_id` values (keep last), cast numeric types.
4. **Quarantine rules:** `vials_qty <= 0` is `INVALID_QTY`, and a rebate outside 0 to 25 is
   `REBATE_OUT_OF_RANGE`. These rows go to `output/quarantined_orders.csv`.
5. **Status filter:** `CANCELLED` orders are excluded from the database and counted separately.
6. **Metrics and load:** gross and net amounts are calculated, then `stg_clean_pharmacy_orders` is
   truncated and reloaded in one transaction.
7. **Archive:** processed files move to `data/archive/`.
8. **Reconciliation:** `source_rows = loaded + quarantined + duplicates + cancelled`.
9. **Logging:** each run writes `logs/validation_transform_<timestamp>.log`.

## Setup
1. `pip install -r requirements.txt`
2. Copy `config/settings.example.ini` to `config/settings.ini` and enter real database credentials.

## Run
```bash
python src/validate_clean_transform.py
```

## Expected result
| Item | Result |
|---|---|
| `empty_corrupt.csv` | rejected (19 bytes, below the 50 byte minimum) |
| `pharmacy_orders_20261215.csv` | archived |
| Loaded to the database | 3 (ORD-1002, ORD-1001 with 12 vials, ORD-1006) |
| Quarantined | 2 (ORD-1003 `REBATE_OUT_OF_RANGE`, ORD-1004 `INVALID_QTY`) |
| Duplicates dropped | 1 (first ORD-1001) |
| Cancelled filtered | 1 (ORD-1005) |
| Reconciliation | 7 = 3 + 2 + 1 + 1 |
| Total gross / net | 19,600.00 / 18,460.00 |