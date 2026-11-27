from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_CATALOG = "eng_ops_prod"
BRONZE_SCHEMA = "bronze"

COMMIT_DQ_RULES = {
    "valid_commit_sha": "commit_sha IS NOT NULL AND LENGTH(commit_sha) >= 7",
    "valid_commit_repo_id": "repo_id IS NOT NULL AND repo_id > 0",
    "valid_commit_date": "committed_at_ts IS NOT NULL",
}

ISSUE_COMMENT_DQ_RULES = {
    "valid_comment_id": "comment_id IS NOT NULL AND comment_id > 0",
    "valid_comment_repo_id": "repo_id IS NOT NULL AND repo_id > 0",
    "valid_comment_created_at": "created_at_ts IS NOT NULL",
}

PR_REVIEW_DQ_RULES = {
    "valid_review_id": "review_id IS NOT NULL AND review_id > 0",
    "valid_review_repo_id": "repo_id IS NOT NULL AND repo_id > 0",
    "valid_review_pr_number": "pr_number IS NOT NULL AND pr_number > 0",
    "valid_review_submitted_at": "submitted_at_ts IS NOT NULL",
}

PR_REVIEW_COMMENT_DQ_RULES = {
    "valid_review_comment_id": "review_comment_id IS NOT NULL AND review_comment_id > 0",
    "valid_review_comment_repo_id": "repo_id IS NOT NULL AND repo_id > 0",
    "valid_parent_review_id": "pull_request_review_id IS NOT NULL AND pull_request_review_id > 0",
    "valid_review_comment_created_at": "created_at_ts IS NOT NULL",
}


@dp.materialized_view(
    name="silver_commits_clean",
    comment="Cleaned, typed GitHub commits with normalized author identity and conventional commit classification",
    cluster_by=["repo_id", "committed_at_ts"],
)
@dp.expect_all_or_drop(COMMIT_DQ_RULES)
def silver_commits_clean():
    df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.commits")
    parsed_type = F.lower(
        F.regexp_extract(
            F.trim(F.col("message")),
            r"^(feat|fix|docs|chore|refactor|test|ci|build)(\(|:)",
            1,
        )
    )
    return df.select(
        F.lower(F.trim(F.col("sha"))).alias("commit_sha"),
        F.col("repository_id").cast("bigint").alias("repo_id"),
        F.trim(F.col("message")).alias("commit_message"),
        F.coalesce(F.nullif(parsed_type, F.lit("")), F.lit("other")).alias("commit_type"),
        F.coalesce(F.nullif(F.trim(F.col("author_name")), F.lit("")), F.lit("unknown")).alias("author_name"),
        F.lower(F.nullif(F.trim(F.col("author_email")), F.lit(""))).alias("author_email"),
        F.coalesce(F.nullif(F.trim(F.col("committer_name")), F.lit("")), F.lit("unknown")).alias("committer_name"),
        F.lower(F.nullif(F.trim(F.col("committer_email")), F.lit(""))).alias("committer_email"),
        F.to_timestamp(F.col("committer_date")).alias("committed_at_ts"),
        F.current_timestamp().alias("silver_processed_at"),
    )


@dp.materialized_view(
    name="silver_issue_comments_clean",
    comment="Cleaned GitHub issue and PR conversation comments with extracted parent issue_number",
    cluster_by=["repo_id", "issue_number"],
)
@dp.expect_all_or_drop(ISSUE_COMMENT_DQ_RULES)
def silver_issue_comments_clean():
    df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.issue_comments")
    extracted_issue_num = F.nullif(
        F.regexp_extract(F.trim(F.col("issue_url")), r"/issues/(\d+)$", 1),
        F.lit(""),
    ).cast("bigint")
    return df.select(
        F.col("id").cast("bigint").alias("comment_id"),
        F.trim(F.col("node_id")).alias("node_id"),
        F.col("repository_id").cast("bigint").alias("repo_id"),
        extracted_issue_num.alias("issue_number"),
        F.trim(F.col("issue_url")).alias("issue_url"),
        F.trim(F.col("body")).alias("comment_body"),
        F.coalesce(F.nullif(F.trim(F.col("user_login")), F.lit("")), F.lit("unknown")).alias("author_login"),
        F.upper(F.nullif(F.trim(F.col("author_association")), F.lit(""))).alias("author_association"),
        F.to_timestamp(F.col("created_at")).alias("created_at_ts"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at_ts"),
        F.current_timestamp().alias("silver_processed_at"),
    )


@dp.materialized_view(
    name="silver_pr_reviews_clean",
    comment="Cleaned formal GitHub pull request reviews with standardized PR foreign keys and states",
    cluster_by=["repo_id", "pr_number"],
)
@dp.expect_all_or_drop(PR_REVIEW_DQ_RULES)
def silver_pr_reviews_clean():
    df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.pull_request_reviews")
    return df.select(
        F.col("id").cast("bigint").alias("review_id"),
        F.trim(F.col("node_id")).alias("node_id"),
        F.col("repository_id").cast("bigint").alias("repo_id"),
        F.col("pull_request_number").cast("bigint").alias("pr_number"),
        F.upper(F.trim(F.col("state"))).alias("review_state"),
        F.trim(F.col("body")).alias("review_body"),
        F.coalesce(F.nullif(F.trim(F.col("user_login")), F.lit("")), F.lit("unknown")).alias("reviewer_login"),
        F.upper(F.nullif(F.trim(F.col("author_association")), F.lit(""))).alias("author_association"),
        F.lower(F.nullif(F.trim(F.col("commit_sha")), F.lit(""))).alias("commit_sha"),
        F.to_timestamp(F.col("submitted_at")).alias("submitted_at_ts"),
        F.current_timestamp().alias("silver_processed_at"),
    )


@dp.materialized_view(
    name="silver_pr_review_comments_clean",
    comment="Cleaned inline code-review diff comments with file paths and parent review foreign keys",
    cluster_by=["repo_id", "pull_request_review_id"],
)
@dp.expect_all_or_drop(PR_REVIEW_COMMENT_DQ_RULES)
def silver_pr_review_comments_clean():
    df = spark.read.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.pull_request_review_comments")
    return df.select(
        F.col("id").cast("bigint").alias("review_comment_id"),
        F.trim(F.col("node_id")).alias("node_id"),
        F.col("repository_id").cast("bigint").alias("repo_id"),
        F.col("pull_request_review_id").cast("bigint").alias("pull_request_review_id"),
        F.trim(F.col("path")).alias("file_path"),
        F.trim(F.col("diff_hunk")).alias("diff_hunk"),
        F.trim(F.col("body")).alias("comment_body"),
        F.lower(F.nullif(F.trim(F.col("commit_id")), F.lit(""))).alias("commit_sha"),
        F.coalesce(F.nullif(F.trim(F.col("user_login")), F.lit("")), F.lit("unknown")).alias("author_login"),
        F.upper(F.nullif(F.trim(F.col("author_association")), F.lit(""))).alias("author_association"),
        F.to_timestamp(F.col("created_at")).alias("created_at_ts"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at_ts"),
        F.current_timestamp().alias("silver_processed_at"),
    )