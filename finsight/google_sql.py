"""Parameterized GoogleSQL. Only validated project and dataset names are interpolated."""
import re

from .lake import COLUMNS


def namespace(project, dataset):
    if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project):
        raise ValueError("Invalid project ID")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,1023}", dataset):
        raise ValueError("Invalid dataset ID")
    return project + "." + dataset


def queries(project, dataset):
    ns = namespace(project, dataset)

    def source(name, history=False):
        if name not in COLUMNS:
            raise ValueError(name)
        predicate = "business_date = @day"
        if history:
            predicate = "business_date BETWEEN DATE_SUB(@day, INTERVAL 6 DAY) AND @day"
        return f"""(SELECT t.* FROM
          (SELECT * FROM `{ns}.{name}` WHERE {predicate}) t
          JOIN (SELECT * FROM `{ns}.batches` WHERE {predicate}) b
          USING (business_date,batch_id))"""

    tx = source("fact_transactions")
    recon = f"""
    WITH postings AS (
      SELECT business_date, transaction_id, COUNT(*) AS n,
             SUM(CAST(amount_paise AS NUMERIC)) AS posted
      FROM {source("fact_settlements")} GROUP BY business_date, transaction_id
    ), paired AS (
      SELECT business_date, transaction_id, status, COALESCE(n,0) AS postings,
             IF(status='APPROVED',amount_paise,0) AS expected_paise,
             COALESCE(posted,0) AS posted_paise
      FROM {tx} FULL OUTER JOIN postings USING (business_date,transaction_id)
    ), classified AS (
      SELECT *, posted_paise-expected_paise AS variance_paise,
        CASE WHEN status IS NULL THEN 'ORPHAN_SETTLEMENT'
             WHEN status='DECLINED' AND postings>0 THEN 'UNEXPECTED_SETTLEMENT'
             WHEN status='DECLINED' THEN 'NOT_APPLICABLE'
             WHEN postings=0 THEN 'MISSING_SETTLEMENT'
             WHEN postings>1 THEN 'DUPLICATE_POSTING'
             WHEN posted_paise<>expected_paise THEN 'AMOUNT_MISMATCH'
             ELSE 'MATCHED' END AS outcome
      FROM paired
    )
    """
    return {
        "counts": " UNION ALL ".join(
            f"SELECT '{name}' AS dataset, COUNT(*) AS records FROM {source(name)}"
            for name in COLUMNS if name not in ("batch_claims", "batches")),
        "daily": f"""SELECT business_date, COUNT(*) AS transactions,
          COUNTIF(status='DECLINED') AS declines,
          SUM(IF(status='APPROVED',CAST(amount_paise AS NUMERIC),0)) AS approved_paise
          FROM {tx} GROUP BY business_date""",
        "merchant": f"""SELECT business_date, merchant_id, category, COUNT(*) AS approvals,
          SUM(CAST(amount_paise AS NUMERIC)) AS volume_paise,
          DENSE_RANK() OVER (PARTITION BY business_date
            ORDER BY SUM(CAST(amount_paise AS NUMERIC)) DESC) AS volume_rank
          FROM {tx} JOIN {source("dim_merchants")} USING(business_date,merchant_id)
          WHERE status='APPROVED' GROUP BY business_date,merchant_id,category""",
        "rolling": f"""WITH daily AS (
          SELECT account_id,business_date,SUM(CAST(amount_paise AS NUMERIC)) AS daily_paise
          FROM {source("fact_transactions", True)} WHERE status='APPROVED'
          GROUP BY account_id,business_date)
          SELECT *, SUM(daily_paise) OVER (PARTITION BY account_id ORDER BY UNIX_DATE(business_date)
            RANGE BETWEEN 6 PRECEDING AND CURRENT ROW) AS seven_day_paise
          FROM daily QUALIFY business_date=@day""",
        "exceptions": recon + """SELECT transaction_id,outcome,postings,expected_paise,
          posted_paise,variance_paise FROM classified
          WHERE outcome NOT IN ('MATCHED','NOT_APPLICABLE')""",
        "outcomes": recon + """SELECT outcome,COUNT(*) AS records,SUM(variance_paise) AS net_paise,
          SUM(ABS(variance_paise)) AS absolute_paise FROM classified GROUP BY outcome""",
        "quality": f"""SELECT business_date,dataset,accepted,rejected,
          SAFE_DIVIDE(CAST(rejected AS BIGNUMERIC),accepted+rejected) AS rejection_rate
          FROM {source("quality")}""",
    }
