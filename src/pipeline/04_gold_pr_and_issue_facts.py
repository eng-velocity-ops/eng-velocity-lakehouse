from pyspark import pipelines as dp
from pyspark.sql import functions as F

GOLD_PREFIX = "eng_ops_prod.gold"


@dp.materialized_view(
    name=f"{GOLD_PREFIX}.gold_pr_velocity_fact",
    comment="Enriched pull request velocity fact table with cycle time, review turnaround, and code churn metrics",
    cluster_by=["repo_id", "created_date"],
    table_properties={"delta.dataSkippingNumIndexedCols": "64"},
)
def gold_pr_velocity_fact():
    prs = spark.read.table("silver_pull_requests_scd2").filter(F.col("__END_AT").isNull())
    repos = (
        spark.read.table("silver_repositories_scd2")
        .filter(F.col("__END_AT").isNull())
        .select("repo_id", "repo_name", "repo_full_name", "primary_language")
    )
    reviews = spark.read.table("silver_pr_reviews_clean")
    review_comments = spark.read.table("silver_pr_review_comments_clean")

    review_summary = reviews.groupBy("repo_id", "pr_number").agg(
        F.min("submitted_at_ts").alias("first_review_at_ts"),
        F.min(
            F.when(F.col("review_state") == "APPROVED", F.col("submitted_at_ts"))
        ).alias("first_approval_at_ts"),
        F.count("review_id").cast("int").alias("total_reviews_count"),
        F.sum(F.when(F.col("review_state") == "APPROVED", 1).otherwise(0)).cast("int").alias("approved_reviews_count"),
        F.sum(F.when(F.col("review_state") == "CHANGES_REQUESTED", 1).otherwise(0)).cast("int").alias("changes_requested_count"),
        F.countDistinct("reviewer_login").cast("int").alias("distinct_reviewers_count"),
    )

    inline_comments_summary = (
        review_comments.alias("rc")
        .join(
            reviews.select("review_id", "repo_id", "pr_number").alias("rv"),
            on=(F.col("rc.pull_request_review_id") == F.col("rv.review_id"))
            & (F.col("rc.repo_id") == F.col("rv.repo_id")),
            how="inner",
        )
        .groupBy(F.col("rv.repo_id").alias("repo_id"), F.col("rv.pr_number").alias("pr_number"))
        .agg(F.count("rc.review_comment_id").cast("int").alias("inline_review_comments_count"))
    )

    enriched = (
        prs.alias("p")
        .join(repos.alias("r"), on="repo_id", how="left")
        .join(review_summary.alias("rev"), on=["repo_id", "pr_number"], how="left")
        .join(inline_comments_summary.alias("ic"), on=["repo_id", "pr_number"], how="left")
    )

    first_review_hours = F.when(
        F.col("rev.first_review_at_ts").isNotNull() & (F.col("rev.first_review_at_ts") >= F.col("p.created_at_ts")),
        F.round((F.unix_timestamp("rev.first_review_at_ts") - F.unix_timestamp("p.created_at_ts")) / 3600.0, 2),
    )

    pr_cycle_hours = F.when(
        F.col("p.is_merged") & F.col("p.merged_at_ts").isNotNull() & (F.col("p.merged_at_ts") >= F.col("p.created_at_ts")),
        F.round((F.unix_timestamp("p.merged_at_ts") - F.unix_timestamp("p.created_at_ts")) / 3600.0, 2),
    )

    review_to_merge_hours = F.when(
        F.col("p.is_merged")
        & F.col("p.merged_at_ts").isNotNull()
        & F.col("rev.first_review_at_ts").isNotNull()
        & (F.col("p.merged_at_ts") >= F.col("rev.first_review_at_ts")),
        F.round((F.unix_timestamp("p.merged_at_ts") - F.unix_timestamp("rev.first_review_at_ts")) / 3600.0, 2),
    )

    pr_size_bucket = (
        F.when(F.col("p.total_lines_changed") <= 10, F.lit("XS (<=10 lines)"))
        .when(F.col("p.total_lines_changed") <= 100, F.lit("S (11-100 lines)"))
        .when(F.col("p.total_lines_changed") <= 500, F.lit("M (101-500 lines)"))
        .otherwise(F.lit("L (>500 lines)"))
    )

    return enriched.select(
        F.col("p.pr_id"),
        F.col("p.repo_id"),
        F.to_date("p.created_at_ts").alias("created_date"),
        F.to_date("p.merged_at_ts").alias("merged_date"),
        F.coalesce(F.col("r.repo_name"), F.lit("unknown")).alias("repo_name"),
        F.coalesce(F.col("r.repo_full_name"), F.lit("unknown")).alias("repo_full_name"),
        F.coalesce(F.col("r.primary_language"), F.lit("Unspecified")).alias("primary_language"),
        F.col("p.pr_number"),
        F.col("p.title").alias("pr_title"),
        F.col("p.pr_state"),
        F.col("p.is_draft"),
        F.col("p.is_merged"),
        F.col("p.author_login"),
        F.col("p.merged_by_login"),
        F.col("p.head_branch"),
        F.col("p.base_branch"),
        F.col("p.additions"),
        F.col("p.deletions"),
        F.col("p.changed_files"),
        F.col("p.total_lines_changed"),
        pr_size_bucket.alias("pr_size_bucket"),
        F.col("p.created_at_ts"),
        F.col("rev.first_review_at_ts"),
        F.col("rev.first_approval_at_ts"),
        F.col("p.closed_at_ts"),
        F.col("p.merged_at_ts"),
        F.coalesce(F.col("rev.total_reviews_count"), F.lit(0)).alias("total_reviews_count"),
        F.coalesce(F.col("rev.approved_reviews_count"), F.lit(0)).alias("approved_reviews_count"),
        F.coalesce(F.col("rev.changes_requested_count"), F.lit(0)).alias("changes_requested_count"),
        F.coalesce(F.col("rev.distinct_reviewers_count"), F.lit(0)).alias("distinct_reviewers_count"),
        F.coalesce(F.col("ic.inline_review_comments_count"), F.lit(0)).alias("inline_review_comments_count"),
        first_review_hours.alias("time_to_first_review_hours"),
        review_to_merge_hours.alias("review_to_merge_hours"),
        pr_cycle_hours.alias("pr_cycle_time_hours"),
        F.current_timestamp().alias("gold_refreshed_at"),
    )


@dp.materialized_view(
    name=f"{GOLD_PREFIX}.gold_issue_resolution_fact",
    comment="Enriched GitHub issue tracking fact table with first-response latency, resolution hours, and 48h SLA status",
    cluster_by=["repo_id", "issue_state"],
    table_properties={"delta.dataSkippingNumIndexedCols": "64"},
)
def gold_issue_resolution_fact():
    issues = spark.read.table("silver_issues_scd2").filter(F.col("__END_AT").isNull())
    repos = (
        spark.read.table("silver_repositories_scd2")
        .filter(F.col("__END_AT").isNull())
        .select("repo_id", "repo_name", "repo_full_name")
    )
    comments = spark.read.table("silver_issue_comments_clean")

    comment_summary = (
        comments.filter(F.col("issue_number").isNotNull())
        .groupBy("repo_id", "issue_number")
        .agg(
            F.min("created_at_ts").alias("first_comment_at_ts"),
            F.count("comment_id").cast("int").alias("total_comments_count"),
        )
    )

    enriched = (
        issues.alias("i")
        .join(repos.alias("r"), on="repo_id", how="left")
        .join(comment_summary.alias("c"), on=["repo_id", "issue_number"], how="left")
    )

    first_response_hours = F.when(
        F.col("c.first_comment_at_ts").isNotNull() & (F.col("c.first_comment_at_ts") >= F.col("i.created_at_ts")),
        F.round((F.unix_timestamp("c.first_comment_at_ts") - F.unix_timestamp("i.created_at_ts")) / 3600.0, 2),
    )

    resolution_hours = F.when(
        (F.col("i.issue_state") == "closed")
        & F.col("i.closed_at_ts").isNotNull()
        & (F.col("i.closed_at_ts") >= F.col("i.created_at_ts")),
        F.round((F.unix_timestamp("i.closed_at_ts") - F.unix_timestamp("i.created_at_ts")) / 3600.0, 2),
    )

    open_age_hours = F.round(
        (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("i.created_at_ts")) / 3600.0, 2
    )

    sla_breached = F.when(
        F.col("i.issue_state") == "closed",
        F.coalesce(resolution_hours > 48.0, F.lit(False)),
    ).otherwise(open_age_hours > 48.0)

    return enriched.select(
        F.col("i.issue_id"),
        F.col("i.repo_id"),
        F.coalesce(F.col("r.repo_name"), F.lit("unknown")).alias("repo_name"),
        F.coalesce(F.col("r.repo_full_name"), F.lit("unknown")).alias("repo_full_name"),
        F.col("i.issue_number"),
        F.col("i.title").alias("issue_title"),
        F.col("i.issue_state"),
        F.col("i.state_reason"),
        F.col("i.author_login"),
        F.col("i.milestone_number"),
        F.col("i.created_at_ts"),
        F.col("c.first_comment_at_ts"),
        F.col("i.closed_at_ts"),
        F.to_date("i.created_at_ts").alias("created_date"),
        F.to_date("i.closed_at_ts").alias("closed_date"),
        F.coalesce(F.col("c.total_comments_count"), F.lit(0)).alias("total_comments_count"),
        first_response_hours.alias("time_to_first_response_hours"),
        resolution_hours.alias("issue_resolution_hours"),
        sla_breached.alias("is_sla_breached_48h"),
        F.current_timestamp().alias("gold_refreshed_at"),
    )