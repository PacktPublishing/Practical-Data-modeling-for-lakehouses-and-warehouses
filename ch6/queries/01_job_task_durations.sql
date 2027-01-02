-- Duration of each task of the overnight core banking job, over the last 30 days. Dialect: Databricks SQL.
-- To run it on your own workspace, replace the job_id with the ID of one of your jobs.
SELECT task_key,
       CAST(min(period_start_time) AS DATE) AS run_date,
       round((unix_timestamp(max(period_end_time))
            - unix_timestamp(min(period_start_time))) / 60) AS duration_minutes,
       max(result_state) AS result_state
FROM system.lakeflow.job_task_run_timeline
WHERE job_id = '738215004211873'
  AND period_start_time >= current_date() - INTERVAL 30 DAYS
GROUP BY task_key, run_id
ORDER BY run_date, task_key;
