#!/usr/bin/env python3
"""
simple-dv-tool : aggregate-based data validation between a source table and a target table.

Instead of moving rows around, the tool pushes aggregate queries down to both engines,
pulls back a small "metrics" frame from each side, and compares them locally with DuckDB.

Per column it computes:  COUNT(DISTINCT c), COUNT(c IS NULL), MIN(c), MAX(c)
Per batch it computes:   COUNT(1)

Two modes:
  SUMMARY  - source rows are ranked on `batch_split_key` and bucketed into N batches.
             The [min, max] key range of every source batch is shipped to the target
             as a temp table, so the target is aggregated over the *same* key ranges.
             Target rows outside every source range land in batch -1 ("extra in target").
  DETAILED - one batch per distinct `batch_split_key` value (small tables / MySQL).

Usage:
  python dv_compare.py --job examples/job.yaml --connections connections.yaml [--plan] [--save]
"""
import argparse
import getpass
import json
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from inspect import cleandoc
from pathlib import Path

import duckdb
import pandas as pd
import yaml
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from tabulate import tabulate

SUPPORTED_SOURCES = ("hive", "mysql", "bigquery")
SUPPORTED_TARGETS = ("bigquery",)  # SUMMARY mode relies on BigQuery scripting (temp table + select)


class InvalidError(Exception):
    pass


def log(msg="", sep=True):
    print(msg)
    if sep:
        print("-" * 100)


# ---------------------------------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------------------------------
@dataclass
class Job:
    src_conn: str
    src_table: str
    tgt_conn: str
    tgt_table: str
    batch_split_key: str
    num_of_batches: int = 100
    filter_string: str = ""
    ignored_cols: list = field(default_factory=list)
    cols_override: dict = field(default_factory=dict)  # { "source_col": "target_col" }

    def validate(self, connections):
        for key in ("src_conn", "src_table", "tgt_conn", "tgt_table", "batch_split_key"):
            if not isinstance(getattr(self, key), str) or not getattr(self, key):
                raise InvalidError(f"[ERROR] '{key}' is mandatory and must be a non-empty string")
        for key in ("src_table", "tgt_table"):
            if len(getattr(self, key).split(".")) < 2:
                raise InvalidError(f"[ERROR] '{key}' must be qualified as <dataset>.<table>")
        if not isinstance(self.num_of_batches, int):
            raise InvalidError("[ERROR] 'num_of_batches' must be an integer")
        if not isinstance(self.filter_string, str) or re.search(r"\bWHERE\b", self.filter_string, re.I):
            raise InvalidError("[ERROR] 'filter_string' must be a string without the WHERE keyword")
        if not isinstance(self.ignored_cols, list) or not all(isinstance(c, str) for c in self.ignored_cols):
            raise InvalidError("[ERROR] 'ignored_cols' must be a list of strings")
        if not isinstance(self.cols_override, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in self.cols_override.items()
        ):
            raise InvalidError("[ERROR] 'cols_override' must be a dict of str -> str")
        for key, allowed in (("src_conn", SUPPORTED_SOURCES), ("tgt_conn", SUPPORTED_TARGETS)):
            name = getattr(self, key)
            if name not in connections:
                raise InvalidError(f"[ERROR] '{key}' = {name} not in connections {list(connections)}")
            if connections[name]["type"] not in allowed:
                raise InvalidError(f"[ERROR] '{key}' type must be one of {allowed}")


def load_connections(path):
    """Connections YAML; values may reference env vars, e.g. password: ${MYSQL_PASSWORD}."""
    raw = Path(path).read_text()
    return yaml.safe_load(os.path.expandvars(raw))


# ---------------------------------------------------------------------------------------------------
# Validator
# ---------------------------------------------------------------------------------------------------
class Validator:
    def __init__(self, job: Job, connections: dict):
        self.job = job
        self.conns = connections
        self.user = getpass.getuser()
        self.run_id = int(datetime.now(timezone.utc).strftime("%Y%m%d%H%M"))
        self.src_type = connections[job.src_conn]["type"]
        self.tgt_type = connections[job.tgt_conn]["type"]

        if job.num_of_batches <= 0:
            self.validation, why = "DETAILED", f"num_of_batches = {job.num_of_batches}"
        elif self.src_type == "mysql":
            self.validation, why = "DETAILED", "MySQL source (no RANK on older versions; tables are usually small)"
        else:
            self.validation, why = "SUMMARY", f"num_of_batches = {job.num_of_batches}"
        log(f"[INFO] run_id: {self.run_id} | user: {self.user} | Validation Mode: {self.validation} ({why})")

    # ---- Step 1: connections ----------------------------------------------------------------------
    def _engine(self, conn_name, table):
        info = self.conns[conn_name]
        ctype = info["type"]
        if ctype == "hive":
            engine = create_engine(f"hive://{info['host']}:{info.get('port', 10000)}/default")
        elif ctype == "bigquery":
            engine = create_engine(f"bigquery://{info.get('billing_project', info['project'])}")
        elif ctype == "mysql":
            engine = create_engine(
                f"mysql+pymysql://{info['user']}:{info['password']}@{info['host']}:{info.get('port', 3306)}"
                f"/{table.split('.')[0]}"
            )
        else:
            raise InvalidError(f"[ERROR] Unsupported connection type: {ctype}")
        quoted = ".".join(f"`{x}`" for x in table.split("."))
        if ctype == "bigquery":
            quoted = f"`{info['project']}`.{quoted}"
        return engine, quoted

    def connect(self):
        self.src_engine, self.src_tq = self._engine(self.job.src_conn, self.job.src_table)
        self.tgt_engine, self.tgt_tq = self._engine(self.job.tgt_conn, self.job.tgt_table)
        log(f"[INFO] Source: {self.job.src_conn} {self.src_tq}\n[INFO] Target: {self.job.tgt_conn} {self.tgt_tq}")

    # ---- Step 2: schema mapping -------------------------------------------------------------------
    def _columns(self, ctype, engine, table_quoted):
        try:
            if ctype == "bigquery":
                project, dataset, table = table_quoted.split(".")
                df = pd.read_sql(
                    f"SELECT column_name, data_type FROM {project}.{dataset}.INFORMATION_SCHEMA.COLUMNS "
                    f"WHERE table_name = '{table.strip('`')}' ORDER BY ordinal_position",
                    engine,
                )
                col_f, type_f = "column_name", "data_type"
            else:
                df = pd.read_sql(f"DESCRIBE {table_quoted}", engine)
                if ctype == "hive":  # Hive DESCRIBE appends partition info after an empty row
                    empty = df[df["col_name"].isna() | df["col_name"].str.strip().eq("")].index
                    if len(empty):
                        df = df.loc[: min(empty) - 1]
                    col_f, type_f = "col_name", "data_type"
                else:
                    col_f, type_f = "Field", "Type"
        except OperationalError as ex:
            if "not found" in str(ex).lower():
                raise InvalidError(f"[ERROR] Table {table_quoted} does not exist.")
            raise

        cols = {}
        for col, dtype in zip(df[col_f], df[type_f]):
            dtype = str(dtype).upper()
            if ctype == "mysql":  # normalise MySQL types to the BigQuery-ish vocabulary used by the rules
                if "INT" in dtype:
                    dtype = "INTEGER"
                elif "CHAR" in dtype or "ENUM" in dtype or "TEXT" in dtype:
                    dtype = "STRING"
            cols[col] = dtype
        return cols

    def map_schema(self):
        """Builds src->tgt column mapping. Columns are matched by name (or `cols_override`);
        ignored / array / unmatched columns are reported and excluded."""
        src = self._columns(self.src_type, self.src_engine, self.src_tq)
        tgt = self._columns(self.tgt_type, self.tgt_engine, self.tgt_tq)

        missing = [c for c in self.job.ignored_cols if c not in src and c not in tgt]
        if missing:
            log(f"[WARNING] ignored_cols not found in either table: {missing}")

        self.src_tgt_cols, self.src_tgt_dtypes, rows, used_tgt = {}, {}, [], set()
        for scol, stype in src.items():
            tcol = self.job.cols_override.get(scol, scol)
            ttype = tgt.get(tcol)
            if scol in self.job.ignored_cols:
                reason = "*Parameter*"
            elif "ARRAY<" in stype:
                reason = "*Source:ARRAY*"
            elif ttype is None:
                reason = "*Extra:Source*"
            else:
                reason = ""
                self.src_tgt_cols[scol] = tcol
                self.src_tgt_dtypes[scol] = (stype, ttype)
            if ttype is not None:
                used_tgt.add(tcol)
            rows.append([scol, stype, reason, tcol if ttype else None, ttype])
        for tcol, ttype in tgt.items():
            if tcol not in used_tgt:
                reason = "*Parameter*" if tcol in self.job.ignored_cols else "*Extra:Target*"
                rows.append([None, None, reason, tcol, ttype])

        log(tabulate(rows, headers=["Source Column", "Source Type", "Ignored", "Target Column", "Target Type"],
                     tablefmt="psql"), False)
        log("** Ignored columns are excluded from validation. Fix `cols_override` / `ignored_cols` if needed.")

        key = self.job.batch_split_key
        if key not in self.src_tgt_cols:
            raise InvalidError(f"[ERROR] batch_split_key `{key}` is not a mapped column")
        self.split_dtype = self.src_tgt_dtypes[key][0]
        self.quote = "" if "INT" in self.split_dtype else "'"

        # Prefix filter columns with alias T. and translate names for the target side
        src_f = tgt_f = self.job.filter_string or "1=1"
        for scol, tcol in self.src_tgt_cols.items():
            if re.search(rf"\b{re.escape(scol)}\b", self.job.filter_string):
                src_f = re.sub(rf"\b{re.escape(scol)}\b", f"T.`{scol}`", src_f)
                tgt_f = re.sub(rf"\b{re.escape(scol)}\b", f"T.`{tcol}`", tgt_f)
        self.filters = {"src": src_f, "tgt": tgt_f}
        log(f"[INFO] Split key `{key}` = {self.split_dtype} ({'quoted' if self.quote else 'unquoted'})\n"
            f"[INFO] Source filter: {src_f}\n[INFO] Target filter: {tgt_f}")

        # MySQL: binary collation so MIN/MAX of strings matches BigQuery byte ordering
        self.collate = {}
        if self.src_type == "mysql":
            for scol, (stype, _) in self.src_tgt_dtypes.items():
                if stype == "STRING":
                    self.collate[scol] = " COLLATE utf8_bin"
                elif stype == "JSON":
                    self.collate[scol] = " COLLATE utf8mb4_bin"

    # ---- Step 3: metric queries -------------------------------------------------------------------
    def _metrics(self, side, skip_key):
        parts = []
        for scol, tcol in self.src_tgt_cols.items():
            if skip_key and scol == self.job.batch_split_key:
                continue
            c = scol if side == "src" else tcol
            coll = self.collate.get(scol, "") if side == "src" else ""
            parts.append(
                "  --\n"
                f"  COUNT(DISTINCT `{c}`) AS `unq_{scol}`,\n"
                f"  COUNT(CASE WHEN `{c}` IS NULL THEN 1 END) AS `null_{scol}`,\n"
                f"  MIN(`{c}`{coll}) AS `min_{scol}`,\n"
                f"  MAX(`{c}`{coll}) AS `max_{scol}`"
            )
        return ",\n".join(parts)

    def source_query(self):
        key = self.job.batch_split_key
        if self.validation == "DETAILED":
            return cleandoc(f"""
                SELECT
                  T.`{key}` AS `_batch_`,
                  COUNT(1) AS `_batch_rows_`,
                __METRICS__
                FROM {self.src_tq} T
                WHERE {self.filters['src']}
                GROUP BY T.`{key}`
                ORDER BY T.`{key}`
                """).replace("__METRICS__", self._metrics("src", skip_key=True))
        return cleandoc(f"""
            WITH batch_result AS
            (
            SELECT T.*,
              CAST((RANK() OVER(ORDER BY T.`{key}`) / COUNT(1) OVER() * {self.job.num_of_batches}) AS INT) AS `_batch_`
            FROM {self.src_tq} T
            WHERE {self.filters['src']}
            )
            SELECT
              `_batch_`,
              COUNT(1) AS `_batch_rows_`,
            __METRICS__
            FROM batch_result
            GROUP BY `_batch_`
            ORDER BY `_batch_`
            """).replace("__METRICS__", self._metrics("src", skip_key=False))

    def target_query(self):
        tkey = self.src_tgt_cols[self.job.batch_split_key]
        if self.validation == "DETAILED":
            return cleandoc(f"""
                SELECT
                  T.`{tkey}` AS `_batch_`,
                  COUNT(1) AS `_batch_rows_`,
                __METRICS__
                FROM {self.tgt_tq} T
                WHERE {self.filters['tgt']}
                GROUP BY T.`{tkey}`
                ORDER BY T.`{tkey}`
                """).replace("__METRICS__", self._metrics("tgt", skip_key=True))
        q = self.quote
        values = ",\n".join(
            f"    ( {b}, {q}{v['lower_limit']}{q}, {q}{v['upper_limit']}{q}, {v['_batch_rows_']} )"
            for b, v in self.src_batches.items() if b != -1
        )
        return cleandoc(f"""
            CREATE TEMPORARY TABLE `_batch_limits_` (
                `_batch_`      INT64,
                `lower_limit`  {self.split_dtype},
                `upper_limit`  {self.split_dtype},
                `_batch_rows_` INT64
            );
            INSERT INTO `_batch_limits_` (`_batch_`, `lower_limit`, `upper_limit`, `_batch_rows_`)
              VALUES
            __VALUES__;

            SELECT
              COALESCE(B.`_batch_`, -1) AS `_batch_`,
              COUNT(1) AS `_batch_rows_`,
            __METRICS__
            FROM {self.tgt_tq} T
                 LEFT JOIN `_batch_limits_` B
                   ON ( ( T.`{tkey}` BETWEEN B.`lower_limit` AND B.`upper_limit` ) OR
                        ( B.`_batch_` = 0 AND T.`{tkey}` IS NULL ) )
            WHERE {self.filters['tgt']}
            GROUP BY 1
            ORDER BY 1;
            """).replace("__VALUES__", values).replace("__METRICS__", self._metrics("tgt", skip_key=False))

    # ---- Step 4: run source, derive batch ranges, run target --------------------------------------
    def run_source(self):
        query = self.source_query()
        log(f"[INFO] Source query:\n{query};")
        self.src_df = pd.read_sql(query, self.src_engine)
        if self.src_df.empty:
            raise InvalidError("[ERROR] No rows found in Source")
        log(f"[INFO] Source batches: {len(self.src_df)} | mapped columns: {len(self.src_tgt_cols)}")

        self.src_batches = {}
        if self.validation == "SUMMARY":
            key = self.job.batch_split_key
            b = (self.src_df[["_batch_", f"min_{key}", f"max_{key}", "_batch_rows_"]]
                 .rename(columns={f"min_{key}": "lower_limit", f"max_{key}": "upper_limit"})
                 .set_index("_batch_").sort_index().to_dict(orient="index"))
            if self.quote:  # escape string limits for SQL literals
                for v in b.values():
                    if v["lower_limit"] is None or v["upper_limit"] is None:
                        log(f"[WARNING] {key} contains NULL values")
                    v["lower_limit"] = str(v["lower_limit"]).replace("\\", "\\\\").replace("'", "\\'")
                    v["upper_limit"] = str(v["upper_limit"]).replace("\\", "\\\\").replace("'", "\\'")
            b[-1] = {"lower_limit": "<EXTRA BATCH IN TARGET>", "upper_limit": "<EXTRA BATCH IN TARGET>",
                     "_batch_rows_": -1}
            self.src_batches = b
            log(tabulate([{"_batch_": k, **v} for k, v in b.items()], headers="keys", tablefmt="psql"), False)

    def run_target(self):
        query = self.target_query()
        log(f"[INFO] Target query:\n{query}")
        self.tgt_df = pd.read_sql(query, self.tgt_engine)
        if self.tgt_df.empty:
            raise InvalidError("[ERROR] No rows found in Target")
        log(f"[INFO] Target batches: {len(self.tgt_df)}")

    # ---- Step 5: compare --------------------------------------------------------------------------
    @staticmethod
    def _unpivot(df):
        df_match = df.astype({c: "string" for c in df.columns[1:]})
        df_match = df_match.apply(lambda col: col.map(lambda x: None if pd.isna(x) else x))
        return duckdb.sql("""
            WITH unpivoted AS (
              UNPIVOT df_match ON COLUMNS(* EXCLUDE (_batch_)) INTO NAME col_name VALUE value
            )
            SELECT u._batch_ AS batch, CAST(d._batch_rows_ AS INTEGER) AS batch_rows, u.col_name, u.value
            FROM unpivoted u JOIN df_match d ON (u._batch_ = d._batch_)
            """).df()

    def compare(self):
        sdf, tdf = self._unpivot(self.src_df), self._unpivot(self.tgt_df)  # noqa: F841 (used by duckdb)
        df = duckdb.sql("""
            WITH combined AS (
              SELECT
                COALESCE(S.batch, T.batch) AS batch,
                COALESCE(S.batch_rows, 1) = 1 AND COALESCE(T.batch_rows, 1) = 1 AS single_row_batch,
                regexp_extract(COALESCE(S.col_name, T.col_name), '^([a-z]*)_(.*)', ['metric', 'col_name']) AS col_split,
                S.value AS src_value,
                T.value AS tgt_value
              FROM sdf S FULL OUTER JOIN tdf T ON (S.batch = T.batch AND S.col_name = T.col_name)
            ),
            splitted AS (
              SELECT * EXCLUDE (col_split),
                CASE col_split['metric']
                  WHEN 'unq'  THEN 'DISTINCT Counts'
                  WHEN 'null' THEN 'NULL Counts'
                  WHEN 'min'  THEN 'MIN Value'
                  WHEN 'max'  THEN 'MAX Value'
                  ELSE 'BATCH Rows'
                END AS metric,
                col_split['col_name'] AS col_name
              FROM combined
            )
            SELECT
              batch,
              CASE WHEN metric = 'BATCH Rows' THEN '_batch_rows_' ELSE col_name END AS col_name,
              -- a 1-row batch only needs the value itself (MAX == MIN == the value)
              CASE WHEN single_row_batch AND metric = 'MAX Value' THEN 'SINGLE Value' ELSE metric END AS metric,
              CASE WHEN metric = 'BATCH Rows' AND src_value IS NULL THEN '0' ELSE src_value END AS src_value,
              CASE WHEN metric = 'BATCH Rows' AND tgt_value IS NULL THEN '0' ELSE tgt_value END AS tgt_value
            FROM splitted
            WHERE NOT single_row_batch OR metric IN ('BATCH Rows', 'MAX Value')
            """).df()

        if self.validation == "DETAILED":
            df["lower_limit"] = df["upper_limit"] = ""
        else:
            df["lower_limit"] = df["batch"].map(lambda b: str(self.src_batches.get(b, {}).get("lower_limit", "")))
            df["upper_limit"] = df["batch"].map(lambda b: str(self.src_batches.get(b, {}).get("upper_limit", "")))
        self.result = df[["batch", "col_name", "metric", "src_value", "tgt_value", "lower_limit", "upper_limit"]]

        raw = self.result[self.result["src_value"].fillna("<NULL>") != self.result["tgt_value"].fillna("<NULL>")]
        log(f"[INFO] {len(self.result)} checks | {len(raw)} raw (string-exact) differences "
            f"-- see matching_rules() in sql/results_schema.sql for type/timezone aware matching")
        if not raw.empty:
            log(tabulate(raw.head(50), headers="keys", tablefmt="psql", showindex=False), False)
        return self.result

    # ---- Step 6: persist --------------------------------------------------------------------------
    def save_csv(self, out_dir="results"):
        Path(out_dir).mkdir(exist_ok=True)
        path = Path(out_dir) / f"{self.run_id}_{self.job.tgt_table}.csv"
        self.result.to_csv(path, index=False)
        log(f"[INFO] Results written to {path}")

    def save_bigquery(self, project, dataset):
        """Writes run metadata + nested results; see sql/results_schema.sql for the DDL & views."""
        from google.cloud import bigquery

        key, tkey, q = self.job.batch_split_key, self.src_tgt_cols[self.job.batch_split_key], self.quote
        df = self.result.copy()
        df["run_id"] = self.run_id
        df["batch"] = df["batch"].astype("string")

        tmpl = {"DISTINCT Counts": "COUNT(DISTINCT `{c}`)", "NULL Counts": "COUNT(CASE WHEN `{c}` IS NULL THEN 1 END)",
                "MIN Value": "MIN(`{c}`)", "MAX Value": "MAX(`{c}`)", "SINGLE Value": "`{c}`", "BATCH Rows": "COUNT(1)"}
        df["src_select_clause"] = df.apply(lambda r: "SELECT " + tmpl[r.metric].format(c=r.col_name), axis=1)
        df["tgt_select_clause"] = df.apply(
            lambda r: "SELECT " + tmpl[r.metric].format(c=self.src_tgt_cols.get(r.col_name, r.col_name)), axis=1)
        if self.validation == "DETAILED":
            df["src_batch_clause"] = f"  AND T.`{key}` = {q}" + df["batch"] + q
            df["tgt_batch_clause"] = f"  AND T.`{tkey}` = {q}" + df["batch"] + q
        else:
            df["src_batch_clause"] = f"  AND T.`{key}` BETWEEN {q}" + df["lower_limit"] + f"{q} AND {q}" + df["upper_limit"] + q
            df["tgt_batch_clause"] = f"  AND T.`{tkey}` BETWEEN {q}" + df["lower_limit"] + f"{q} AND {q}" + df["upper_limit"] + q
            extra = df["batch"] == "-1"
            df.loc[extra, "src_batch_clause"] = f"  AND T.`{key}` <EXTRA IN TARGET & NOT BETWEEN ANY SOURCE BATCH RANGE>"
            df.loc[extra, "tgt_batch_clause"] = f"  AND T.`{tkey}` <EXTRA IN TARGET & NOT BETWEEN ANY SOURCE BATCH RANGE>"

        df["dtype"] = df["col_name"].map(lambda c: ":".join(self.src_tgt_dtypes[c]) if c in self.src_tgt_dtypes else None)
        mapped = df["col_name"].map(self.src_tgt_cols)
        renamed = mapped.notna() & (mapped != df["col_name"])
        df.loc[renamed, "col_name"] = df["col_name"] + ":" + mapped  # "src_col:tgt_col" when names differ

        client = bigquery.Client(project=project)
        runs, results = f"{project}.{dataset}.test_runs", f"{project}.{dataset}.__test_results_v1"
        for table in (runs, results):
            client.query(f"DELETE FROM `{table}` WHERE run_id = {self.run_id}").result()

        run_row = {
            "run_id": self.run_id, "user": self.user, "validation": self.validation,
            "src_conn": self.job.src_conn, "src_table": self.job.src_table,
            "tgt_conn": self.job.tgt_conn, "tgt_table": self.job.tgt_table,
            "src_from_clause": f"FROM {self.src_tq} T\nWHERE {self.filters['src']}",
            "tgt_from_clause": f"FROM {self.tgt_tq} T\nWHERE {self.filters['tgt']}",
            "settings": {k: getattr(self.job, k) for k in
                         ("batch_split_key", "num_of_batches", "filter_string", "ignored_cols", "cols_override")},
        }
        client.load_table_from_json([run_row], runs).result()

        nested = duckdb.sql("""
            WITH per_col AS (
              SELECT run_id, batch, lower_limit, upper_limit, col_name, dtype, src_batch_clause, tgt_batch_clause,
                     ARRAY_AGG(struct_pack(metric, src_value, tgt_value, src_select_clause, tgt_select_clause)) AS tests
              FROM df GROUP BY ALL
            )
            SELECT run_id, batch, lower_limit, upper_limit, src_batch_clause, tgt_batch_clause,
                   ARRAY_AGG(struct_pack(col_name, dtype, tests)) AS cols
            FROM per_col GROUP BY ALL
            """).df()
        client.load_table_from_json(json.loads(nested.to_json(orient="records")), results).result()
        log(f"[INFO] Saved. Mismatches:\nSELECT * FROM `{project}.{dataset}.test_results`\n"
            f"WHERE run_id = {self.run_id} AND NOT matching.flag")


# ---------------------------------------------------------------------------------------------------
def main(argv=None):
    p = argparse.ArgumentParser(description="Aggregate-based source vs target data validation")
    p.add_argument("--job", required=True, help="Job YAML (see examples/job.yaml)")
    p.add_argument("--connections", default="connections.yaml", help="Connections YAML")
    p.add_argument("--plan", action="store_true", help="Map schema and print queries only; do not run them")
    p.add_argument("--save", metavar="PROJECT.DATASET", help="Also write results to BigQuery results dataset")
    p.add_argument("--out-dir", default="results", help="Local CSV output directory")
    a = p.parse_args(argv)

    connections = load_connections(a.connections)
    job = Job(**yaml.safe_load(Path(a.job).read_text()))
    try:
        job.validate(connections)
        v = Validator(job, connections)
        v.connect()
        v.map_schema()
        if a.plan:
            log(f"[PLAN] Source query:\n{v.source_query()};")
            if v.validation == "DETAILED":
                log(f"[PLAN] Target query:\n{v.target_query()};")
            else:
                log("[PLAN] Target query is generated after the source run (it embeds source batch ranges).")
            return 0
        v.run_source()
        v.run_target()
        v.compare()
        v.save_csv(a.out_dir)
        if a.save:
            project, dataset = a.save.split(".", 1)
            v.save_bigquery(project, dataset)
    except InvalidError as e:
        log(str(e))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
