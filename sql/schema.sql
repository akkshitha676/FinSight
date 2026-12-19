CREATE TABLE IF NOT EXISTS batches (
  business_date TEXT PRIMARY KEY, input_sha256 TEXT NOT NULL, processed_at TEXT NOT NULL,
  transaction_rows INTEGER NOT NULL, ledger_rows INTEGER NOT NULL, rejected_rows INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS transactions (
  business_date TEXT NOT NULL, transaction_id TEXT NOT NULL, account_id TEXT NOT NULL,
  merchant_category TEXT NOT NULL, amount_paise BIGINT NOT NULL CHECK (amount_paise > 0),
  currency TEXT NOT NULL CHECK (currency = 'INR'), status TEXT NOT NULL CHECK (status IN ('APPROVED','DECLINED')),
  PRIMARY KEY (business_date, transaction_id)
);
CREATE TABLE IF NOT EXISTS ledger (
  business_date TEXT NOT NULL, ledger_id TEXT NOT NULL, transaction_id TEXT NOT NULL,
  amount_paise BIGINT NOT NULL CHECK (amount_paise > 0), currency TEXT NOT NULL CHECK (currency = 'INR'),
  PRIMARY KEY (business_date, ledger_id)
);
CREATE INDEX IF NOT EXISTS ledger_transaction_idx ON ledger(business_date, transaction_id);
CREATE TABLE IF NOT EXISTS quarantine (
  business_date TEXT NOT NULL, source TEXT NOT NULL, row_number INTEGER NOT NULL,
  reason TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(business_date,source,row_number)
);
CREATE VIEW IF NOT EXISTS reconciliation AS
WITH sums AS (
  SELECT business_date, transaction_id, COUNT(*) AS postings, SUM(amount_paise) AS ledger_paise
  FROM ledger GROUP BY business_date, transaction_id
),
keys AS (
  SELECT business_date, transaction_id FROM transactions
  UNION SELECT business_date, transaction_id FROM sums
)
SELECT k.business_date, k.transaction_id, t.status,
       COALESCE(t.amount_paise,0) AS transaction_paise,
       COALESCE(s.ledger_paise,0) AS ledger_paise,
       COALESCE(s.postings,0) AS postings,
       CASE WHEN t.status = 'APPROVED' THEN t.amount_paise ELSE 0 END AS expected_paise,
       COALESCE(s.ledger_paise,0) - CASE WHEN t.status = 'APPROVED' THEN t.amount_paise ELSE 0 END AS variance_paise,
       CASE
         WHEN t.transaction_id IS NULL THEN 'ORPHAN_LEDGER'
         WHEN t.status = 'DECLINED' AND s.postings IS NOT NULL THEN 'UNEXPECTED_SETTLEMENT'
         WHEN t.status = 'DECLINED' THEN 'NOT_APPLICABLE'
         WHEN s.postings IS NULL THEN 'MISSING_SETTLEMENT'
         WHEN s.postings > 1 THEN 'DUPLICATE_POSTING'
         WHEN s.ledger_paise <> t.amount_paise THEN 'AMOUNT_MISMATCH'
         ELSE 'MATCHED'
       END AS outcome
FROM keys k LEFT JOIN transactions t ON t.business_date=k.business_date AND t.transaction_id=k.transaction_id
LEFT JOIN sums s ON s.business_date=k.business_date AND s.transaction_id=k.transaction_id;
