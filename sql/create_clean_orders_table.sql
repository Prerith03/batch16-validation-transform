CREATE TABLE IF NOT EXISTS stg_clean_pharmacy_orders (
    order_id          VARCHAR(20) PRIMARY KEY,
    drug_code         VARCHAR(20) NOT NULL,
    hcp_name          VARCHAR(120) NOT NULL,
    territory         VARCHAR(20) NOT NULL,
    vials_qty         INT NOT NULL,
    unit_price_usd    NUMERIC(10, 2) NOT NULL,
    rebate_pct        NUMERIC(5, 2) NOT NULL,
    gross_amount_usd  NUMERIC(12, 2) NOT NULL,
    net_amount_usd    NUMERIC(12, 2) NOT NULL,
    order_date        DATE NOT NULL,
    order_status      VARCHAR(20) NOT NULL,
    loaded_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
