from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_CATALOG = "eng_ops_prod"
BRONZE_SCHEMA = "bronze"

REPO_DQ_RULES = {
    "valid_repo_id": "repo_id IS NOT NULL AND repo_id > 0",
    "valid_repo_full_name": "repo_full_name IS NOT NULL AND LENGTH(TRIM(repo_full_name)) > 0",
    "valid_repo_created_at": "created_at_ts IS NOT NULL",
}

PR_DQ_RULES = {
    "valid_pr_id": "pr_id IS NOT NULL AND pr_id > 0",
    "valid_pr_repo_id": "repo_id IS NOT NULL AND repo_id > 0",
    "valid_pr_number": "pr_number IS NOT NULL AND pr_number > 0",
    "valid_pr_state": "pr_state IS NOT NULL AND pr_state IN ('open', 'closed', 'merged')",
    "valid_pr_created_at": "created_at_ts IS NOT NULL",
}

ISSUE_DQ_RULES = {
    "valid_issue_id": "issue_id IS NOT NULL AND issue_id > 0",
    "valid_issue_repo_id": "repo_id IS NOT NULL AND repo_id > 0",
    "valid_issue_number": "issue_number IS NOT NULL AND issue_number > 0",
    "valid_issue_state": "issue_state IS NOT NULL AND issue_state IN ('open', 'closed')",
    "valid_issue_created_at": "created_at_ts IS NOT NULL",
}


@dp.materialized_view(
    name="silver_repositories_clean",
    comment="Cleaned, typed GitHub repository master records from Bronze",
    cluster_by=["repo_id"],
)
@dp.expect_all_or_drop(REPO_DQ_RULES)
def silver_repositories_clean():
    df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.repositories")
    return df.select(
        F.col("id").cast("bigint").alias("repo_id"),
        F.trim(F.col("node_id")).alias("node_id"),
        F.col("owner_id").cast("bigint").alias("owner_id"),
        F.trim(F.col("name")).alias("repo_name"),
        F.trim(F.col("full_name")).alias("repo_full_name"),
        F.trim(F.col("description")).alias("description"),
        F.coalesce(F.nullif(F.trim(F.col("default_branch")), F.lit("")), F.lit("main")).alias("default_branch"),
        F.coalesce(F.nullif(F.trim(F.col("language")), F.lit("")), F.lit("Unspecified")).alias("primary_language"),
        F.nullif(F.trim(F.col("homepage")), F.lit("")).alias("homepage_url"),
        F.coalesce(F.col("private"), F.lit(False)).alias("is_private"),
        F.coalesce(F.col("fork"), F.lit(False)).alias("is_fork"),
        F.coalesce(F.col("archived"), F.lit(False)).alias("is_archived"),
        F.coalesce(F.col("forks_count"), F.lit(0)).cast("int").alias("forks_count"),
        F.coalesce(F.col("watchers_count"), F.lit(0)).cast("int").alias("watchers_count"),
        F.to_timestamp(F.col("created_at")).alias("created_at_ts"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at_ts"),
        F.current_timestamp().alias("silver_processed_at"),
    )


@dp.materialized_view(
    name="silver_pull_requests_clean",
    comment="Cleaned, typed GitHub pull requests with standardized keys and timestamps",
    cluster_by=["repo_id", "pr_state"],
)
@dp.expect_all_or_drop(PR_DQ_RULES)
def silver_pull_requests_clean():
    df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.pull_requests")
    return df.select(
        F.col("id").cast("bigint").alias("pr_id"),
        F.trim(F.col("node_id")).alias("node_id"),
        F.col("repository_id").cast("bigint").alias("repo_id"),
        F.col("number").cast("bigint").alias("pr_number"),
        F.trim(F.col("title")).alias("title"),
        F.trim(F.col("body")).alias("body"),
        F.lower(F.trim(F.col("state"))).alias("pr_state"),
        F.coalesce(F.col("draft"), F.lit(False)).alias("is_draft"),
        F.coalesce(
            F.col("merged"),
            F.col("merged_at").isNotNull(),
            F.lower(F.trim(F.col("state"))) == F.lit("merged"),
        ).alias("is_merged"),
        F.coalesce(F.col("locked"), F.lit(False)).alias("is_locked"),
        F.nullif(F.trim(F.col("active_lock_reason")), F.lit("")).alias("active_lock_reason"),
        F.coalesce(F.nullif(F.trim(F.col("user_login")), F.lit("")), F.lit("unknown")).alias("author_login"),
        F.nullif(F.trim(F.col("merged_by")), F.lit("")).alias("merged_by_login"),
        F.trim(F.col("head_ref")).alias("head_branch"),
        F.trim(F.col("head_sha")).alias("head_sha"),
        F.trim(F.col("base_ref")).alias("base_branch"),
        F.trim(F.col("base_sha")).alias("base_sha"),
        F.nullif(F.trim(F.col("merge_commit_sha")), F.lit("")).alias("merge_commit_sha"),
        F.col("base_repo_id").cast("bigint").alias("base_repo_id"),
        F.col("head_repo_id").cast("bigint").alias("head_repo_id"),
        F.coalesce(F.col("additions"), F.lit(0)).cast("int").alias("additions"),
        F.coalesce(F.col("deletions"), F.lit(0)).cast("int").alias("deletions"),
        F.coalesce(F.col("changed_files"), F.lit(0)).cast("int").alias("changed_files"),
        (F.coalesce(F.col("additions"), F.lit(0)) + F.coalesce(F.col("deletions"), F.lit(0))).cast("int").alias("total_lines_changed"),
        F.to_timestamp(F.col("created_at")).alias("created_at_ts"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at_ts"),
        F.to_timestamp(F.col("closed_at")).alias("closed_at_ts"),
        F.to_timestamp(F.col("merged_at")).alias("merged_at_ts"),
        F.current_timestamp().alias("silver_processed_at"),
    )


@dp.materialized_view(
    name="silver_issues_clean",
    comment="Cleaned, typed GitHub issues with standardized keys and timestamps",
    cluster_by=["repo_id", "issue_state"],
)
@dp.expect_all_or_drop(ISSUE_DQ_RULES)
def silver_issues_clean():
    df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.issues")
    return df.select(
        F.col("id").cast("bigint").alias("issue_id"),
        F.trim(F.col("node_id")).alias("node_id"),
        F.col("repository_id").cast("bigint").alias("repo_id"),
        F.col("number").cast("bigint").alias("issue_number"),
        F.trim(F.col("title")).alias("title"),
        F.trim(F.col("body")).alias("body"),
        F.lower(F.trim(F.col("state"))).alias("issue_state"),
        F.nullif(F.trim(F.col("state_reason")), F.lit("")).alias("state_reason"),
        F.coalesce(F.col("locked"), F.lit(False)).alias("is_locked"),
        F.nullif(F.trim(F.col("active_lock_reason")), F.lit("")).alias("active_lock_reason"),
        F.coalesce(F.nullif(F.trim(F.col("user_login")), F.lit("")), F.lit("unknown")).alias("author_login"),
        F.col("milestone_number").cast("bigint").alias("milestone_number"),
        F.to_timestamp(F.col("created_at")).alias("created_at_ts"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at_ts"),
        F.to_timestamp(F.col("closed_at")).alias("closed_at_ts"),
        F.current_timestamp().alias("silver_processed_at"),
    )


@dp.materialized_view(
    name="silver_quarantine_github_events",
    comment="NULL-safe dead-letter quarantine capturing rejected Bronze core records",
    cluster_by=["entity_type"],
)
def silver_quarantine_github_events():
    repos_df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.repositories")
    invalid_repos = repos_df.filter(
        F.col("id").isNull()
        | (F.col("id") <= 0)
        | F.col("full_name").isNull()
        | (F.length(F.trim(F.col("full_name"))) == 0)
        | F.to_timestamp(F.col("created_at")).isNull()
    ).select(
        F.lit("repository").alias("entity_type"),
        F.col("id").cast("bigint").alias("record_id"),
        F.col("id").cast("bigint").alias("repo_id"),
        F.when(F.col("id").isNull() | (F.col("id") <= 0), F.lit("INVALID_REPO_ID"))
        .when(F.col("full_name").isNull() | (F.length(F.trim(F.col("full_name"))) == 0), F.lit("MISSING_REPO_FULL_NAME"))
        .otherwise(F.lit("MISSING_OR_INVALID_CREATED_AT"))
        .alias("quarantine_reason"),
        F.to_json(F.struct("*")).alias("raw_payload_json"),
        F.current_timestamp().alias("quarantined_at"),
    )

    prs_df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.pull_requests")
    invalid_prs = prs_df.filter(
        F.col("id").isNull()
        | (F.col("id") <= 0)
        | F.col("repository_id").isNull()
        | (F.col("repository_id") <= 0)
        | F.col("number").isNull()
        | (F.col("number") <= 0)
        | F.col("state").isNull()
        | (~F.lower(F.trim(F.col("state"))).isin("open", "closed", "merged"))
        | F.to_timestamp(F.col("created_at")).isNull()
    ).select(
        F.lit("pull_request").alias("entity_type"),
        F.col("id").cast("bigint").alias("record_id"),
        F.col("repository_id").cast("bigint").alias("repo_id"),
        F.when(F.col("id").isNull() | (F.col("id") <= 0), F.lit("INVALID_PR_ID"))
        .when(F.col("repository_id").isNull() | (F.col("repository_id") <= 0), F.lit("INVALID_REPO_ID"))
        .when(F.col("number").isNull() | (F.col("number") <= 0), F.lit("INVALID_PR_NUMBER"))
        .when(
            F.col("state").isNull() | (~F.lower(F.trim(F.col("state"))).isin("open", "closed", "merged")),
            F.lit("INVALID_PR_STATE"),
        )
        .otherwise(F.lit("MISSING_OR_INVALID_CREATED_AT"))
        .alias("quarantine_reason"),
        F.to_json(F.struct("*")).alias("raw_payload_json"),
        F.current_timestamp().alias("quarantined_at"),
    )

    issues_df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.issues")
    invalid_issues = issues_df.filter(
        F.col("id").isNull()
        | (F.col("id") <= 0)
        | F.col("repository_id").isNull()
        | (F.col("repository_id") <= 0)
        | F.col("number").isNull()
        | (F.col("number") <= 0)
        | F.col("state").isNull()
        | (~F.lower(F.trim(F.col("state"))).isin("open", "closed"))
        | F.to_timestamp(F.col("created_at")).isNull()
    ).select(
        F.lit("issue").alias("entity_type"),
        F.col("id").cast("bigint").alias("record_id"),
        F.col("repository_id").cast("bigint").alias("repo_id"),
        F.when(F.col("id").isNull() | (F.col("id") <= 0), F.lit("INVALID_ISSUE_ID"))
        .when(F.col("repository_id").isNull() | (F.col("repository_id") <= 0), F.lit("INVALID_REPO_ID"))
        .when(F.col("number").isNull() | (F.col("number") <= 0), F.lit("INVALID_ISSUE_NUMBER"))
        .when(F.col("state").isNull() | (~F.lower(F.trim(F.col("state"))).isin("open", "closed")), F.lit("INVALID_ISSUE_STATE"))
        .otherwise(F.lit("MISSING_OR_INVALID_CREATED_AT"))
        .alias("quarantine_reason"),
        F.to_json(F.struct("*")).alias("raw_payload_json"),
        F.current_timestamp().alias("quarantined_at"),
    )

    return invalid_repos.unionByName(invalid_prs).unionByName(invalid_issues)