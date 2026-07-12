# ABC Hub — Modern Data Platform (ETL Submission)

Mini Project 01 — Zuu Crew Machine Learning Academy

## Project Structure

```
submission/
├── README.md                              — this file
├── sql/
│   ├── 01_create_database.sql             — CREATE DATABASE
│   ├── 02_create_schema.sql               — CREATE SCHEMA analytics
│   ├── 03_create_dimension_tables.sql     — dim_date, dim_month, dim_customer,
│   │                                          dim_content, dim_warehouse,
│   │                                          dim_inventory_item
│   ├── 04_create_fact_tables.sql          — fact_customer_daily_activity,
│   │                                          fact_content_monthly_performance,
│   │                                          fact_inventory_daily_utilisation
│   └── 05_supporting_views_indexes.sql    — etl_error_log, etl_watermark,
│                                              indexes, reporting views,
│                                              one stored function
├── etl_scripts/
│   ├── 01_extraction_queries.sql          — joined extraction SQL used in
│   │                                          NiFi ExecuteSQL processors
│   └── 02_fact_aggregation_queries.sql    — fact-building aggregation SQL
├── config/
│   └── nifi_controller_services_config.md — controller service settings
├── ABC_Hub_ETL_Flow.json                  — exported NiFi flow definition
│                                              (export this from your canvas
│                                              before final submission —
│                                              see "Exporting your flow" below)
└── report/
    └── (Q1–Q8 written report, diagrams — assembled separately)
```

## Software Versions Used

- **Apache NiFi**: 2.10.0
- **PostgreSQL**: 14+ (any recent PostgreSQL 13–16 will work; adjust if your
  installed version differs)
- **PostgreSQL JDBC Driver**: latest from [jdbc.postgresql.org](https://jdbc.postgresql.org/)

## Installation Steps

1. Install PostgreSQL and confirm it's running (`psql --version`).
2. Install Apache NiFi 2.10.0 (or your version) and start it; confirm the
   UI is reachable, typically `https://localhost:8443/nifi` or
   `http://localhost:8080/nifi`.
3. Download the PostgreSQL JDBC driver `.jar` and place it somewhere NiFi
   can read, e.g. `/opt/nifi/drivers/postgresql.jar`.
4. Ensure the two operational and analytical databases both exist and are
   reachable on the host/port NiFi will connect to.

## Database Configuration

Run the scripts in `sql/` **in numeric order**, connected to PostgreSQL:

```bash
psql -U postgres -f sql/01_create_database.sql
psql -U postgres -d abchub_analytics -f sql/02_create_schema.sql
psql -U postgres -d abchub_analytics -f sql/03_create_dimension_tables.sql
psql -U postgres -d abchub_analytics -f sql/04_create_fact_tables.sql
psql -U postgres -d abchub_analytics -f sql/05_supporting_views_indexes.sql
```

The operational database (`abchub_operational`) is assumed to already
exist, populated from the ERD supplied with the assignment — these scripts
only build the **analytical** side.

See `config/nifi_controller_services_config.md` for the exact connection
pool settings, in particular the `?currentSchema=analytics` JDBC URL
parameter, which is required for NiFi to see the tables created above.

## Instructions for Executing the NiFi Workflow

1. Import `ABC_Hub_ETL_Flow.json` (File → Import from Registry / Upload
   Template, depending on your NiFi version), or rebuild manually per the
   build guide if working from a fresh canvas.
2. Configure the two `DBCPConnectionPool` controller services with your
   actual database credentials (left blank in the exported flow for
   security — see `config/nifi_controller_services_config.md`).
3. Enable all controller services (lightning bolt icon) and confirm each
   shows green before starting any processors.
4. Start the `01_Extract` process group first. Confirm data reaches the
   `02_Transform` group (check queue counts on the connecting ports).
5. Start `02_Transform`. Check `analytics.etl_error_log` periodically for
   unexpectedly high rejected-record counts.
6. Start the dimension-loading processors inside `03_Load` **before** the
   fact-building sub-groups — fact loading depends on dimension surrogate
   keys already existing (referential integrity requirement).
7. Start the three fact-building sub-groups last.
8. Verify: `SELECT COUNT(*) FROM analytics.fact_customer_daily_activity;`
   (and the other two fact tables) return non-zero counts.
9. Re-run the whole pipeline a second time without new source data — row
   counts should **not** increase, confirming the UPSERT / SCD2 logic
   correctly prevents duplicate records on repeated execution (Task 3).

### Exporting your flow for submission
Right-click the root `ABC_Hub_ETL` process group → **Download flow
definition** (or via the NiFi Registry if you're using one) to produce
`ABC_Hub_ETL_Flow.json`. Confirm sensitive properties (DB passwords) are
excluded or replaced with placeholders before including it in your
submission archive.

## Assumptions Made During Implementation

- **Address selection**: each customer's `dim_customer.city`/`country` is
  resolved from the address row where `address_type = 'primary'`. Customers
  with no primary-flagged address will show `NULL` city/country.
- **Primary genre**: `dim_content.primary_genre` is resolved as the genre
  with the lowest `genre_id` associated with that content item, rather than
  modelling the full many-to-many genre relationship. A bridge table is the
  documented alternative if genre-level breakdown analysis becomes a firm
  requirement.
- **Incremental extraction watermark**: the operational schema has no
  `updated_at` audit columns, so incremental extraction uses each table's
  auto-incrementing primary key (`QueryDatabaseTableRecord`'s
  Maximum-value Columns) as the watermark. This assumes source rows are
  append-only.
- **Known limitation**: `rental.return_date` and `support_ticket.closed_date`
  are updated on existing rows after initial insert (e.g. when an item is
  returned or a ticket is closed). Primary-key-based incremental extraction
  captures the row's creation but not this later update. Documented here as
  an accepted simplification for this project's scope; a production system
  would add a database trigger to maintain a real `updated_at` column.
- **SCD strategy**: `dim_customer` is the only Type 2 (historized)
  dimension; `dim_content`, `dim_warehouse`, and `dim_inventory_item` are
  Type 1 (overwrite), on the assumption that historical tracking of
  content/warehouse/inventory attribute changes isn't analytically
  significant for the reporting requirements gathered in Question 3.
- **Fact aggregation approach**: fact tables are populated via SQL
  `GROUP BY` aggregation queries run directly against the operational
  database (see `etl_scripts/02_fact_aggregation_queries.sql`), rather than
  row-level aggregation inside NiFi record processors — SQL aggregation is
  more efficient and auditable at this data volume.
- **Utilisation percentage**: intentionally **not** stored as a column in
  `fact_inventory_daily_utilisation` since it isn't meaningful at daily
  grain (see Question 7 write-up); it's calculated by
  `vw_inventory_utilisation_monthly` at query time instead.
- **Average rating**: stored as `rating_sum` / `rating_count` rather than a
  pre-computed average, for the same non-additivity reason, and derived by
  `vw_content_monthly_performance_enriched`.
