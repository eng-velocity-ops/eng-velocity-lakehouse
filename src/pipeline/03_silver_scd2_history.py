from pyspark import pipelines as dp

dp.create_streaming_table(
    name="silver_pull_requests_scd2",
    comment="SCD Type 2 lifecycle history for GitHub pull requests tracking state, draft, and merge transitions",
    cluster_by=["repo_id", "pr_id"],
)

dp.create_auto_cdc_from_snapshot_flow(
    target="silver_pull_requests_scd2",
    source="silver_pull_requests_clean",
    keys=["pr_id"],
    stored_as_scd_type=2,
    track_history_except_column_list=["silver_processed_at"],
)

dp.create_streaming_table(
    name="silver_issues_scd2",
    comment="SCD Type 2 lifecycle history for GitHub issues tracking open/closed state and triage transitions",
    cluster_by=["repo_id", "issue_id"],
)

dp.create_auto_cdc_from_snapshot_flow(
    target="silver_issues_scd2",
    source="silver_issues_clean",
    keys=["issue_id"],
    stored_as_scd_type=2,
    track_history_except_column_list=["silver_processed_at"],
)

dp.create_streaming_table(
    name="silver_repositories_scd2",
    comment="SCD Type 2 metadata history for GitHub repositories tracking branch, visibility, and archive changes",
    cluster_by=["repo_id"],
)

dp.create_auto_cdc_from_snapshot_flow(
    target="silver_repositories_scd2",
    source="silver_repositories_clean",
    keys=["repo_id"],
    stored_as_scd_type=2,
    track_history_except_column_list=["silver_processed_at"],
)