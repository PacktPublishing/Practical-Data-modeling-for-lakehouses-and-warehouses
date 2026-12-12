SELECT versions, count(*) AS transactions
FROM (
	SELECT transaction_hk, count(*) AS versions
	FROM omnifin.raw_vault.sat_transaction_fintech
	WHERE load_dts >= TIMESTAMP '2026-11-01'
	GROUP BY transaction_hk
)
GROUP BY versions
ORDER BY versions;

SELECT round(count_if(transaction_status <> prev_status) / count(*), 3)
       AS status_changed_share
FROM (
  SELECT transaction_status,
         lag(transaction_status) OVER (
           PARTITION BY transaction_hk ORDER BY load_dts) AS prev_status
  FROM omnifin.raw_vault.sat_transaction_fintech
  WHERE load_dts >= TIMESTAMP'2026-11-01'
)
WHERE prev_status IS NOT NULL;