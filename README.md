# simple-dv-tool

> [!WARNING]
> **Archived.** This project is no longer maintained. It was the first of three iterations:
> 1. **simple-dv-tool** (this repo): hand-written SQL for Hive / MySQL → BigQuery
> 2. **[ibis-dv-tool](https://github.com/sarath-mec/ibis-dv-tool)**: rebuilt on [Ibis](https://ibis-project.org/) to support many databases (see [Next iteration](#next-iteration-ibis-dv-tool))
> 3. **[diffdb-core](https://github.com/sarath-mec/diffdb-core)**: cross-database table diffing by recursive checksum
>    bisection, with SQL dialects defined in YAML. This is the maintained successor.
>
> This repo is kept only as a reference for the batched aggregate-fingerprint approach described below.

A small data validation tool for migrations (Hive / MySQL / BigQuery → BigQuery).
It checks that a migrated table matches its source **without copying any rows**.
Instead it compares aggregate fingerprints of both tables, batch by batch.

## The core idea

Row-level diffs across two engines are expensive: you have to export, ship, and join billions of rows.
This tool pushes small aggregate queries down to each engine and compares only the results:

| Per batch   | Per column, per batch |
|-------------|-----------------------|
| `COUNT(1)`  | `COUNT(DISTINCT c)`, `COUNT(c IS NULL)`, `MIN(c)`, `MAX(c)` |

If every batch has the same row count, and every column has the same distinct count, null count, min and max,
the tables are very likely identical. When something doesn't match, you know **which column** and **which key range**
to look at, and the tool gives you the exact drill-down SQL for both sides.

### Why COUNT, MIN and MAX

These functions are chosen because **every engine supports them on numeric, string and date/timestamp columns**.
One query template therefore covers every column of a table, whatever its type, with no per-type logic:

| Metric | Numeric | String | Date / Timestamp |
|---|---|---|---|
| `COUNT(DISTINCT c)` | ✓ | ✓ | ✓ |
| `COUNT(c IS NULL)` | ✓ | ✓ | ✓ |
| `MIN(c)` / `MAX(c)` | ✓ smallest / largest | ✓ first / last by sort order | ✓ earliest / latest |

By contrast, `SUM` or `AVG` only work on numbers, and hashing or checksums are written differently in every engine.
The aggregates above are also cheap: they need a single scan, and only one small row per batch comes back.

### Batching on the same key ranges on both sides

```
SOURCE                                             TARGET (BigQuery)
──────                                             ─────────────────
RANK() OVER (ORDER BY key) / COUNT(*) * N          CREATE TEMP TABLE _batch_limits_  ← source [min,max] per batch
  → batch 0..N                                     LEFT JOIN on key BETWEEN lower AND upper
GROUP BY batch → metrics + [min(key),max(key)] ─▶  GROUP BY batch → same metrics
                                                   rows outside every range → batch -1 ("extra in target")
```

* **SUMMARY mode** (`num_of_batches > 0`): The source is split into N roughly equal batches by ranking on `batch_split_key`.
  The **source's** key range for each batch is sent to the target as a temp table, so both sides are aggregated over the
  same key ranges. That way a missing or extra row shows up in exactly one batch. Target rows that fall in no source
  range go to batch `-1`.
* **DETAILED mode** (`num_of_batches = 0`, or a MySQL source): one batch per key value. Use it for small tables.
  For one-row batches, only the value itself is compared.

### Comparing in DuckDB

Both metric frames are wide (`unq_col`, `null_col`, `min_col`, `max_col` …). They are unpivoted and full-outer-joined on
`(batch, metric, column)` in DuckDB, giving one long `src_value` / `tgt_value` table.

### Type-tolerant matching rules (in SQL, not code)

Engines render values differently (`1` vs `1.0`, `2024-01-01` vs `2024-01-01 00:00:00+00`, local vs UTC timestamps).
The rules that decide a "match" are a BigQuery UDF (`sql/results_schema.sql` → `matching_rules`). You can tune them without
re-running anything, because the `test_results` view re-evaluates every stored run. Each verdict comes with a reason:

* exact equal / both NULL / NULL-like strings (`''`, `<NA>`, `Unspecified`)
* integers equal after rounding; floats equal at 2 decimals
* same date part; timestamps equal to the second
* whole-hour timezone shifts, accepted only for allow-listed audit columns
* `[Datatype Mismatch]` prefix when the source and target types aren't compatible

### Schema mapping first, heavy queries later

Columns are matched by name, or through `cols_override`. The tool prints the mapping table first:
ignored, `ARRAY`, extra-in-source and extra-in-target columns are flagged and excluded. Run Steps 1–5 of the notebook and iterate on
`cols_override` / `ignored_cols` / `filter_string` until the mapping and SQL look right, then run the heavy steps.

## Usage

Everything is in **`dv_compare.ipynb`**, one cell per step:

| Step | What happens |
|------|--------------|
| 1 | Configuration (job settings, connections file, optional results dataset) |
| 2 | Imports, helpers & `Validator` class |
| 3 | Validate arguments, pick SUMMARY / DETAILED mode |
| 4 | Connect, print source/target column mapping |
| 5 | Preview generated SQL |
| 6 | Run source aggregate, build batch ranges |
| 7 | Run target aggregate (BigQuery temp table of source ranges) |
| 8 | Compare in DuckDB |
| 9 | Save CSV (+ BigQuery results tables) |

Run steps 1 to 5 as many times as you need, adjusting `cols_override` / `ignored_cols` / `filter_string` until the
mapping and SQL look right. Then run 6 to 9.

```bash
pip install -r requirements.txt jupyter
cp examples/connections.example.yaml connections.yaml   # git-ignored; secrets via ${ENV_VARS}
gcloud auth application-default login                    # for BigQuery
jupyter lab dv_compare.ipynb
```

Job settings (Step 1):

| key | meaning |
|-----|---------|
| `src_conn`, `tgt_conn` | connection names from `connections.yaml` (target must be BigQuery) |
| `src_table`, `tgt_table` | `dataset.table` |
| `batch_split_key` | unique, high-cardinality STRING/INTEGER column (source name) |
| `num_of_batches` | e.g. 100/500/1000 for big tables; `0` → DETAILED |
| `filter_string` | SQL predicate without `WHERE`; column names are translated for the target automatically |
| `ignored_cols` | columns to skip |
| `cols_override` | `{source_col: target_col}` when names differ |
| `RESULTS_DATASET` | `project.dataset` to persist results, or `None` for CSV only |

### Persisted results (optional)

Run `sql/results_schema.sql` once in your results dataset. Then:

```sql
SELECT * FROM `my-project.dv_results.test_results`
WHERE run_id = 202411301200 AND NOT matching.flag;
```

Each row includes `src_query` and `tgt_query`: ready-to-run SQL that recomputes that metric for that batch on each side.

## Next iteration: ibis-dv-tool

This tool works, but supporting each new database means more hand-written SQL:

* **SQL is built from strings.** Every query is an f-string with backtick quoting, `RANK() OVER`, and BigQuery temp-table
  scripting. Those are dialect-specific details that only work on some engines.
* **Each engine needs its own code.** Hive `DESCRIBE` output has to be parsed differently from MySQL's, MySQL needs a
  `COLLATE` override for string `MIN`/`MAX`, MySQL can't use RANK-based batching, and the target can only be BigQuery
  because summary mode depends on its scripting.
* **It validates one table at a time.** Every job is configured by hand: table names, column overrides, split key.

**[ibis-dv-tool](https://github.com/sarath-mec/ibis-dv-tool)** keeps the same core idea: aggregate fingerprints,
key-range batches applied to both sides, and drill-down SQL for each difference. But it builds every query as an
[Ibis](https://ibis-project.org/) expression instead of a SQL string. Ibis compiles each expression to the dialect of
whichever backend it runs on: SQL Server, Postgres, MySQL, BigQuery, Snowflake, DuckDB and many more. So:

* **Any supported pair works** as source and target, not just Hive/MySQL → BigQuery, with no SQL templates per database.
* **It works on whole databases, not single tables.** A metadata view with the same columns in every database lets it
  map all tables and columns at once using fuzzy name matching, and produce a YAML config you can review.
* **It can also compare individual rows.** For tables small enough to pull into pandas, it matches rows on the primary
  key and reports cell-level differences, alongside the aggregate summary mode.

## Tips

* Pick a `filter_string` that prunes partitions. Before a big run, check that the source and target row counts under that
  filter are close.
* A `batch_split_key` with NULLs still works (NULLs go to batch 0), but a NOT NULL key gives cleaner ranges.
* MySQL sources use binary collation for string MIN/MAX, so their ordering matches BigQuery.
