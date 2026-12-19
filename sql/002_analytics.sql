CREATE OR REPLACE VIEW daily_summary AS
SELECT business_date, count(*) AS transactions,
       count(*) FILTER (WHERE status='DECLINED') AS declines,
       sum(CASE WHEN status='APPROVED' THEN amount_paise ELSE 0 END) AS approved_paise
FROM fact_transactions GROUP BY business_date;

CREATE OR REPLACE VIEW merchant_analytics AS
SELECT business_date, merchant_id, category, count(*) AS approvals,
       sum(amount_paise) AS volume_paise,
       dense_rank() OVER (PARTITION BY business_date ORDER BY sum(amount_paise) DESC) AS volume_rank
FROM fact_transactions JOIN dim_merchants USING (business_date, merchant_id)
WHERE status='APPROVED' GROUP BY business_date, merchant_id, category;

CREATE OR REPLACE VIEW account_rolling AS
WITH daily AS (
    SELECT account_id, business_date, sum(amount_paise) AS daily_paise
    FROM fact_transactions WHERE status='APPROVED' GROUP BY account_id, business_date
)
SELECT *, sum(daily_paise) OVER (
    PARTITION BY account_id ORDER BY business_date
    RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW
) AS seven_day_paise FROM daily;

CREATE OR REPLACE VIEW reconciliation AS
WITH postings AS (
    SELECT business_date, transaction_id, count(*) AS n, sum(amount_paise) AS posted
    FROM fact_settlements GROUP BY business_date, transaction_id
), paired AS (
    SELECT business_date, transaction_id, status, coalesce(n,0) AS postings,
           CASE WHEN status='APPROVED' THEN amount_paise ELSE 0 END AS expected_paise,
           coalesce(posted,0) AS posted_paise
    FROM fact_transactions FULL JOIN postings USING (business_date, transaction_id)
)
SELECT *, posted_paise - expected_paise AS variance_paise,
    CASE WHEN status IS NULL THEN 'ORPHAN_SETTLEMENT'
         WHEN status='DECLINED' AND postings>0 THEN 'UNEXPECTED_SETTLEMENT'
         WHEN status='DECLINED' THEN 'NOT_APPLICABLE'
         WHEN postings=0 THEN 'MISSING_SETTLEMENT'
         WHEN postings>1 THEN 'DUPLICATE_POSTING'
         WHEN posted_paise<>expected_paise THEN 'AMOUNT_MISMATCH'
         ELSE 'MATCHED' END AS outcome
FROM paired;

CREATE OR REPLACE VIEW reconciliation_exceptions AS
SELECT * FROM reconciliation WHERE outcome NOT IN ('MATCHED','NOT_APPLICABLE');

CREATE OR REPLACE VIEW quality_metrics AS
SELECT *, rejected::numeric / nullif(accepted+rejected,0) AS rejection_rate FROM quality;
