WITH audit_metrics AS (
  SELECT
    (SELECT COUNT(*) FROM eng_ops_prod.bronze.repositories)
      + (SELECT COUNT(*) FROM eng_ops_prod.bronze.pull_requests)
      + (SELECT COUNT(*) FROM eng_ops_prod.bronze.issues) AS bronze_core_total,
    (SELECT COUNT(*) FROM eng_ops_prod.silver.silver_repositories_clean)
      + (SELECT COUNT(*) FROM eng_ops_prod.silver.silver_pull_requests_clean)
      + (SELECT COUNT(*) FROM eng_ops_prod.silver.silver_issues_clean) AS silver_core_clean_total,
    (SELECT COUNT(*) FROM eng_ops_prod.silver.silver_quarantine_github_events) AS quarantine_core_total,
    (SELECT COUNT(*) FROM eng_ops_prod.silver.silver_pull_requests_clean) AS silver_prs_clean,
    (SELECT COUNT(*) FROM eng_ops_prod.silver.silver_pull_requests_scd2 WHERE __END_AT IS NULL) AS active_scd2_prs,
    (SELECT COUNT(*) FROM eng_ops_prod.silver.silver_repositories_scd2 WHERE __END_AT IS NULL) AS active_scd2_repos,
    (SELECT COUNT(*) FROM eng_ops_prod.gold.gold_repo_health_summary) AS gold_repos_count,
    (SELECT COUNT(*) FROM eng_ops_prod.gold.gold_pr_velocity_fact WHERE pr_cycle_time_hours < 0) AS negative_cycle_time_prs
)
SELECT
  ASSERT_TRUE(
    bronze_core_total = (silver_core_clean_total + quarantine_core_total),
    CONCAT('SLA_BREACH_ROW_CONSERVATION: Bronze=', bronze_core_total, ' vs Clean+Quarantine=', silver_core_clean_total + quarantine_core_total)
  ) AS check_row_conservation,
  ASSERT_TRUE(
    quarantine_core_total <= CAST(bronze_core_total * 0.05 AS BIGINT),
    CONCAT('SLA_BREACH_QUARANTINE_CEILING: Quarantined=', quarantine_core_total, ' exceeds 5% of Bronze=', bronze_core_total)
  ) AS check_quarantine_ceiling,
  ASSERT_TRUE(
    active_scd2_prs = silver_prs_clean,
    CONCAT('SLA_BREACH_SCD2_UNIQUENESS: Active SCD2 PRs=', active_scd2_prs, ' vs Clean PRs=', silver_prs_clean)
  ) AS check_scd2_active_uniqueness,
  ASSERT_TRUE(
    gold_repos_count >= 1 AND gold_repos_count = active_scd2_repos,
    CONCAT('SLA_BREACH_GOLD_COMPLETENESS: Gold repos=', gold_repos_count, ' vs Active Silver repos=', active_scd2_repos)
  ) AS check_gold_completeness,
  ASSERT_TRUE(
    negative_cycle_time_prs = 0,
    CONCAT('SLA_BREACH_METRIC_INTEGRITY: Found ', negative_cycle_time_prs, ' PRs with negative cycle time')
  ) AS check_gold_metric_integrity
FROM audit_metrics;

SELECT
  repo_name,
  primary_language,
  total_commits,
  total_prs,
  merged_prs,
  pr_merge_rate_pct,
  avg_pr_cycle_time_hours,
  avg_time_to_first_review_hours,
  dora_lead_time_tier,
  total_issues,
  closed_issues,
  sla_breached_issues_count
FROM eng_ops_prod.gold.gold_repo_health_summary;