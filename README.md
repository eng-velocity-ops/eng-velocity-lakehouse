# Engineering Velocity & DORA Intelligence Lakehouse (`eng-velocity-lakehouse`)

An end-to-end, production-grade Data Engineering Lakehouse built on **Databricks (Serverless)** and **Unity Catalog** that ingests live GitHub engineering telemetry, enforces declarative data contracts with dead-letter quarantine routing, tracks Slowly Changing Dimension Type 2 (SCD2) entity lifecycles, and serves executive **DORA** and developer velocity analytics via **AI/BI Dashboards** and **Databricks Genie**.

---

## Architecture Overview

```text
┌──────────────────────────────────────────────────────────────────────────────────┐
│                              GITHUB ORGANIZATION                                 │
│                       eng-velocity-ops/eng-velocity-lakehouse                    │
│     (Repositories, Pull Requests, Issues, Commits, Reviews, Review Comments)     │
└────────────────────────────────────────┬─────────────────────────────────────────┘
                                         │ Unity Catalog CONNECTION (OAuth U2M)
                                         ▼
┌──────────────────────────────────────────────────────────────────────────────────┐
│  STAGE 2: BRONZE LAYER — Lakeflow Connect Managed GitHub Ingestion               │
│  Catalog: eng_ops_prod.bronze (7 Managed Delta Tables)                           │
│  • Incremental Upserts: commits, issues, issue_comments, pr_review_comments      │
│  • Full-Refresh Snapshots: repositories, pull_requests, pull_request_reviews     │
└────────────────────────────────────────┬─────────────────────────────────────────┘
                                         │
                                         ▼
┌──────────────────────────────────────────────────────────────────────────────────┐
│  STAGES 3 & 4: CONSOLIDATED LAKEFLOW SPARK DECLARATIVE PIPELINE (SDP)            │
│  Pipeline: eng_velocity_silver_gold_sdp (Serverless • Triggered • Incremental)   │
│                                                                                  │
│  ┌────────────────────────────────────────────────────────────────────────────┐  │
│  │ SILVER LAYER (eng_ops_prod.silver — 11 Datasets)                           │  │
│  │ • Typed & Cleansed MVs (7): repositories, pull_requests, issues, commits,  │  │
│  │   issue_comments, pr_reviews, pr_review_comments                           │  │
│  │ • Data Contracts: @dp.expect_all_or_drop + NULL-safe Dead-Letter Quarantine│  │
│  │   (silver_quarantine_github_events)                                        │  │
│  │ • SCD Type 2 History (3): dp.create_auto_cdc_from_snapshot_flow()          │  │
│  │   tracking __START_AT / __END_AT on pull_requests, issues, repositories    │  │
│  └─────────────────────────────────────┬──────────────────────────────────────┘  │
│                                        │                                         │
│                                        ▼                                         │
│  ┌────────────────────────────────────────────────────────────────────────────┐  │
│  │ GOLD LAYER (eng_ops_prod.gold — 5 Polyglot Materialized Views)             │  │
│  │ • Python Fact MVs (04_gold_pr_and_issue_facts.py):                         │  │
│  │   gold_pr_velocity_fact, gold_issue_resolution_fact                        │  │
│  │ • SQL Rollup MVs (05_gold_dora_and_contributor_mvs.sql):                   │  │
│  │   gold_daily_dora_metrics, gold_contributor_velocity,                      │  │
│  │   gold_repo_health_summary                                                 │  │
│  └────────────────────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────┬─────────────────────────────────────────┘
                                         │
                                         ▼
┌──────────────────────────────────────────────────────────────────────────────────┐
│  STAGE 5: OBSERVABILITY & WORKFLOW ORCHESTRATION                                 │
│  Job DAG: eng_velocity_lakehouse_orchestrator                                    │
│  [1. ingest_github_bronze] ──► [2. transform_silver_gold_sdp] ──► [3. SQL SLA]   │
│  • 06_sla_quality_checks.sql enforces 5 ASSERT_TRUE circuit-breaker invariants   │
└────────────────────────────────────────┬─────────────────────────────────────────┘
                                         │
                                         ▼
┌──────────────────────────────────────────────────────────────────────────────────┐
│  STAGE 6: EXECUTIVE SERVING & SELF-SERVICE ANALYTICS                             │
│  • AI/BI Dashboard: Engineering Velocity & DORA Control Tower (.lvdash.json)     │
│  • Genie Space: Engineering Velocity & DORA Analyst (Grounded on Gold MVs)       │
└──────────────────────────────────────────────────────────────────────────────────┘