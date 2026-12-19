CREATE TABLE IF NOT EXISTS dim_date (
    business_date date PRIMARY KEY,
    year_no int GENERATED ALWAYS AS (extract(year from business_date)::int) STORED,
    month_no int GENERATED ALWAYS AS (extract(month from business_date)::int) STORED
);
CREATE TABLE IF NOT EXISTS batches (
    business_date date PRIMARY KEY REFERENCES dim_date,
    batch_id text UNIQUE NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS ingestion_audit (
    attempt bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id text NOT NULL,
    event text NOT NULL CHECK(event IN ('COMMITTED','SKIPPED','FAILED')),
    logged_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    detail text
);
CREATE TABLE IF NOT EXISTS quality (
    business_date date REFERENCES batches,
    dataset text,
    accepted bigint NOT NULL CHECK(accepted >= 0),
    rejected bigint NOT NULL CHECK(rejected >= 0),
    PRIMARY KEY (business_date, dataset)
);
CREATE TABLE IF NOT EXISTS dim_customers (
    business_date date REFERENCES batches,
    customer_id text,
    region text NOT NULL CHECK(region <> ''),
    PRIMARY KEY(business_date, customer_id)
);
CREATE TABLE IF NOT EXISTS dim_merchants (
    business_date date REFERENCES batches,
    merchant_id text,
    category text NOT NULL CHECK(category <> ''),
    PRIMARY KEY(business_date, merchant_id)
);
CREATE TABLE IF NOT EXISTS dim_accounts (
    business_date date REFERENCES batches,
    account_id text,
    customer_id text NOT NULL,
    PRIMARY KEY(business_date, account_id),
    FOREIGN KEY(business_date, customer_id) REFERENCES dim_customers
);
CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id text,
    business_date date REFERENCES batches,
    account_id text NOT NULL,
    merchant_id text NOT NULL,
    amount_paise bigint NOT NULL CHECK(amount_paise > 0),
    status text NOT NULL CHECK(status IN ('APPROVED','DECLINED')),
    PRIMARY KEY(business_date, transaction_id),
    FOREIGN KEY(business_date, account_id) REFERENCES dim_accounts,
    FOREIGN KEY(business_date, merchant_id) REFERENCES dim_merchants
);
-- An unknown source transaction is a reportable exception, not a load failure.
CREATE TABLE IF NOT EXISTS fact_settlements (
    settlement_id text,
    business_date date REFERENCES batches,
    transaction_id text NOT NULL,
    amount_paise bigint NOT NULL CHECK(amount_paise > 0),
    PRIMARY KEY(business_date, settlement_id)
);
CREATE INDEX IF NOT EXISTS settlement_lookup ON fact_settlements(business_date, transaction_id);
CREATE INDEX IF NOT EXISTS account_history ON fact_transactions(account_id, business_date);
CREATE INDEX IF NOT EXISTS merchant_history ON fact_transactions(merchant_id, business_date);
CREATE INDEX IF NOT EXISTS customer_accounts ON dim_accounts(business_date, customer_id);
