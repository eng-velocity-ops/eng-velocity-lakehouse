CREATE OR REFRESH MATERIALIZED VIEW eng_ops_prod.gold.gold_daily_dora_metrics
CLUSTER BY (repo_id, metric_date)
COMMENT 'Daily DORA throughput, lead time for changes, and commit velocity per repository'
AS
WITH daily_commits AS (
  SELECT
    repo_id,
    DATE(committed_at_ts) AS metric_date,
    COUNT(commit_sha) AS commits_count,
    COUNT(DISTINCT committer_email) AS active_committers_count
  FROM eng_ops_prod.silver.silver_commits_clean
  GROUP BY repo_id, DATE(committed_at_ts)
),
daily_prs AS (
  SELECT
    repo_id,
    created_date AS metric_date,
    COUNT(pr_id) AS prs_opened_count,
    SUM(CASE WHEN is_merged THEN 1 ELSE 0 END) AS prs_merged_count,
    ROUND(AVG(pr_cycle_time_hours), 2) AS avg_lead_time_hours,
    ROUND(AVG(time_to_first_review_hours), 2) AS avg_first_review_hours,
    SUM(total_lines_changed) AS total_lines_changed
  FROM eng_ops_prod.gold.gold_pr_velocity_fact
  GROUP BY repo_id, created_date
)
SELECT
  COALESCE(c.repo_id, p.repo_id) AS repo_id,
  COALESCE(r.repo_name, 'unknown') AS repo_name,
  COALESCE(r.repo_full_name, 'unknown') AS repo_full_name,
  COALESCE(c.metric_date, p.metric_date) AS metric_date,
  COALESCE(c.commits_count, 0) AS commits_count,
  COALESCE(c.active_committers_count, 0) AS active_committers_count,
  COALESCE(p.prs_opened_count, 0) AS prs_opened_count,
  COALESCE(p.prs_merged_count, 0) AS prs_merged_count,
  p.avg_lead_time_hours,
  p.avg_first_review_hours,
  COALESCE(p.total_lines_changed, 0) AS total_lines_changed,
  CURRENT_TIMESTAMP() AS gold_refreshed_at
FROM daily_commits c
FULL OUTER JOIN daily_prs p
  ON c.repo_id = p.repo_id AND c.metric_date = p.metric_date
LEFT JOIN eng_ops_prod.silver.silver_repositories_scd2 r
  ON COALESCE(c.repo_id, p.repo_id) = r.repo_id AND r.__END_AT IS NULL;

CREATE OR REFRESH MATERIALIZED VIEW eng_ops_prod.gold.gold_contributor_velocity
CLUSTER BY (repo_id, contributor_login)
COMMENT 'Per-contributor engineering output across PR authorship, code reviews, and issue triage'
AS
WITH activity_events AS (
  SELECT
    repo_id,
    author_login AS contributor_login,
    1 AS prs_authored,
    CASE WHEN is_merged THEN 1 ELSE 0 END AS prs_merged,
    total_lines_changed AS lines_changed,
    pr_cycle_time_hours,
    0 AS reviews_submitted,
    0 AS issues_opened
  FROM eng_ops_prod.gold.gold_pr_velocity_fact
  UNION ALL
  SELECT
    repo_id,
    reviewer_login AS contributor_login,
    0 AS prs_authored,
    0 AS prs_merged,
    0 AS lines_changed,
    CAST(NULL AS DOUBLE) AS pr_cycle_time_hours,
    1 AS reviews_submitted,
    0 AS issues_opened
  FROM eng_ops_prod.silver.silver_pr_reviews_clean
  UNION ALL
  SELECT
    repo_id,
    author_login AS contributor_login,
    0 AS prs_authored,
    0 AS prs_merged,
    0 AS lines_changed,
    CAST(NULL AS DOUBLE) AS pr_cycle_time_hours,
    0 AS reviews_submitted,
    1 AS issues_opened
  FROM eng_ops_prod.gold.gold_issue_resolution_fact
)
SELECT
  a.repo_id,
  COALESCE(r.repo_name, 'unknown') AS repo_name,
  a.contributor_login,
  SUM(a.prs_authored) AS prs_authored_count,
  SUM(a.prs_merged) AS prs_merged_count,
  SUM(a.lines_changed) AS total_lines_authored,
  ROUND(AVG(a.pr_cycle_time_hours), 2) AS avg_pr_cycle_time_hours,
  SUM(a.reviews_submitted) AS reviews_submitted_count,
  SUM(a.issues_opened) AS issues_opened_count,
  CURRENT_TIMESTAMP() AS gold_refreshed_at
FROM activity_events a
LEFT JOIN eng_ops_prod.silver.silver_repositories_scd2 r
  ON a.repo_id = r.repo_id AND r.__END_AT IS NULL
GROUP BY a.repo_id, r.repo_name, a.contributor_login;

CREATE OR REFRESH MATERIALIZED VIEW eng_ops_prod.gold.gold_repo_health_summary
CLUSTER BY (repo_id)
COMMENT 'Executive repository scorecard with DORA lead-time classification and issue SLA compliance'
AS
WITH pr_stats AS (
  SELECT
    repo_id,
    COUNT(pr_id) AS total_prs,
    SUM(CASE WHEN is_merged THEN 1 ELSE 0 END) AS merged_prs,
    ROUND(AVG(pr_cycle_time_hours), 2) AS avg_pr_cycle_time_hours,
    ROUND(AVG(time_to_first_review_hours), 2) AS avg_time_to_first_review_hours
  FROM eng_ops_prod.gold.gold_pr_velocity_fact
  GROUP BY repo_id
),
issue_stats AS (
  SELECT
    repo_id,
    COUNT(issue_id) AS total_issues,
    SUM(CASE WHEN issue_state = 'closed' THEN 1 ELSE 0 END) AS closed_issues,
    SUM(CASE WHEN is_sla_breached_48h THEN 1 ELSE 0 END) AS sla_breached_issues_count,
    ROUND(AVG(issue_resolution_hours), 2) AS avg_issue_resolution_hours
  FROM eng_ops_prod.gold.gold_issue_resolution_fact
  GROUP BY repo_id
),
commit_stats AS (
  SELECT
    repo_id,
    COUNT(commit_sha) AS total_commits
  FROM eng_ops_prod.silver.silver_commits_clean
  GROUP BY repo_id
)
SELECT
  r.repo_id,
  r.repo_name,
  r.repo_full_name,
  r.primary_language,
  r.default_branch,
  COALESCE(c.total_commits, 0) AS total_commits,
  COALESCE(p.total_prs, 0) AS total_prs,
  COALESCE(p.merged_prs, 0) AS merged_prs,
  COALESCE(ROUND(p.merged_prs * 100.0 / NULLIF(p.total_prs, 0), 1), 0.0) AS pr_merge_rate_pct,
  p.avg_pr_cycle_time_hours,
  p.avg_time_to_first_review_hours,
  CASE
    WHEN p.avg_pr_cycle_time_hours IS NULL THEN 'Unmeasured'
    WHEN p.avg_pr_cycle_time_hours < 24.0 THEN 'Elite (<24h)'
    WHEN p.avg_pr_cycle_time_hours <= 168.0 THEN 'High (1d-7d)'
    WHEN p.avg_pr_cycle_time_hours <= 720.0 THEN 'Medium (7d-30d)'
    ELSE 'Low (>30d)'
  END AS dora_lead_time_tier,
  COALESCE(i.total_issues, 0) AS total_issues,
  COALESCE(i.closed_issues, 0) AS closed_issues,
  COALESCE(i.sla_breached_issues_count, 0) AS sla_breached_issues_count,
  i.avg_issue_resolution_hours,
  CURRENT_TIMESTAMP() AS gold_refreshed_at
FROM eng_ops_prod.silver.silver_repositories_scd2 r
LEFT JOIN pr_stats p ON r.repo_id = p.repo_id
LEFT JOIN issue_stats i ON r.repo_id = i.repo_id
LEFT JOIN commit_stats c ON r.repo_id = c.repo_id
WHERE r.__END_AT IS NULL;