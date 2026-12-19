-- One input row per synthetic event. Time is in integer microseconds.
SELECT business_date,transaction_id,account_id,merchant_id,event_us,amount_paise,
       COUNT(*) OVER acct AS account_prior_count,
       AVG(amount_paise) OVER acct AS prior_mean_paise,
       AVG(1.0*amount_paise*amount_paise) OVER acct AS prior_mean_square,
       COALESCE(SUM(amount_paise) OVER (
          PARTITION BY account_id ORDER BY event_us
          RANGE BETWEEN 86400000000 PRECEDING AND 1 PRECEDING),0) AS prior_24h_paise,
       COUNT(*) OVER (PARTITION BY account_id ORDER BY event_us
          RANGE BETWEEN 300000000 PRECEDING AND 1 PRECEDING) AS account_5m,
       COUNT(*) OVER (PARTITION BY merchant_id ORDER BY event_us
          RANGE BETWEEN 300000000 PRECEDING AND 1 PRECEDING) AS merchant_5m,
       COUNT(*) OVER (PARTITION BY account_id,merchant_id ORDER BY event_us
          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_pair_count
FROM events
WINDOW acct AS (PARTITION BY account_id ORDER BY event_us
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
ORDER BY event_us
