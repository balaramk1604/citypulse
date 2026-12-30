-- Operational data-quality and pipeline-freshness scorecard
SELECT source, SUM(received) AS received, SUM(accepted) AS accepted, SUM(rejected) AS rejected,
  SUM(duplicate) AS duplicate, SUM(late) AS late,
  SUM(received) - SUM(accepted) - SUM(rejected) - SUM(duplicate) AS unaccounted,
  (SELECT COUNT(*) FROM refined.payment_reconciliation WHERE recon_status = 'PAID') AS reconciled_trips,
  MAX(finished_at) AS last_successful_run
FROM audit.processing_runs GROUP BY source ORDER BY source;
