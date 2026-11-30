-- =========================================================================================================
-- simple-dv-tool : BigQuery results store + matching rules
--
-- Replace `dv_results` with your <project>.<dataset> (and create the dataset first), then run once.
--   test_runs            : one row per run, with the arguments used
--   __test_results_v1    : nested results (batch -> cols -> tests); compact to load
--   check_dtypes()       : flags source/target type pairs that are not compatible
--   matching_rules()     : decides whether a src/tgt metric pair "matches" (type & timezone tolerant)
--   test_results (view)  : flattened results with matching flag + ready-to-run src/tgt drill-down SQL
-- =========================================================================================================
DROP TABLE IF EXISTS dv_results.test_runs;
CREATE TABLE dv_results.test_runs (
  run_id INTEGER,
  user STRING,
  validation STRING,
  src_conn STRING,
  src_table STRING,
  tgt_conn STRING,
  tgt_table STRING,
  src_from_clause STRING,
  tgt_from_clause STRING,
  settings JSON
);

--==========================================================================================================
DROP TABLE IF EXISTS dv_results.__test_results_v1;
CREATE TABLE dv_results.__test_results_v1 (
  run_id INTEGER,
  batch STRING,
  lower_limit STRING,
  upper_limit STRING,
  src_batch_clause STRING,
  tgt_batch_clause STRING,
  cols ARRAY<STRUCT<col_name STRING, dtype STRING,
                tests ARRAY<STRUCT<metric STRING, src_value STRING, tgt_value STRING, src_select_clause STRING, tgt_select_clause STRING>>>>
);
--==========================================================================================================
--==========================================================================================================
-- Rules defined to confirm that data it is matching
------------------------------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dv_results.check_dtypes (
  stype STRING, ttype STRING, flag BOOLEAN, logic STRING
)
RETURNS STRUCT<flag BOOLEAN, logic STRING>
AS (
  CASE

    WHEN stype = 'STRING' AND ttype = 'STRING'
    THEN STRUCT(flag, logic)

    WHEN stype LIKE '%BOOL%' AND ttype LIKE '%BOOL%'
    THEN STRUCT(flag, logic)

    WHEN stype LIKE '%INT%' AND ( ttype LIKE '%INT%' OR REGEXP_CONTAINS(stype, '^(FLOAT|DOUBLE|NUMERIC).*$') )
    THEN STRUCT(flag, logic)

    WHEN REGEXP_CONTAINS(stype, '^(FLOAT|DOUBLE|NUMERIC).*$') AND REGEXP_CONTAINS(ttype, '^(FLOAT|DOUBLE|NUMERIC).*$')
    THEN STRUCT(flag, logic)

    WHEN stype = 'DATE' AND ttype IN ('DATE','TIMESTAMP','DATETIME')
    THEN STRUCT(flag, logic)

    WHEN stype IN ('TIMESTAMP','DATETIME') AND ttype IN ('TIMESTAMP','DATETIME')
    THEN STRUCT(flag, logic)

    ELSE STRUCT(flag, '[Datatype Mismatch] ' || logic)

  END
);
------------------------------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dv_results.matching_rules (
  validation STRING, src_conn STRING, tgt_conn STRING,
  col_name STRING, stype STRING, ttype STRING,
  metric STRING, src_value STRING, tgt_value STRING )
RETURNS STRUCT<flag BOOLEAN, logic STRING>
AS (
  CASE
    -- Only Value Metrics
    WHEN metric IN ('MAX Value', 'MIN Value', 'SINGLE Value') THEN
      CASE

        -- Both Source and Target Value Equal
        WHEN src_value = tgt_value
        THEN dv_results.check_dtypes(stype, ttype, TRUE, 'Both Equal Value')

        -- Both Source and Target Value Null
        WHEN src_value IS NULL AND tgt_value IS NULL
        THEN dv_results.check_dtypes(stype, ttype, TRUE, 'Both NULL Value')

        -- Both Source and Target Null, Empy, <NA> or Unspecified String
        WHEN COALESCE(NULLIF(NULLIF(src_value, '<NA>'), 'Unspecified'),'') = COALESCE(NULLIF(NULLIF(tgt_value, '<NA>'), 'Unspecified'),'')
        THEN dv_results.check_dtypes(stype, ttype, TRUE, 'Either NULL, Empty, <NA> or Unspecified String')

        -- Source or Target Integer : Both Source and Target are Equal Integer (with null values considered as 0)
        WHEN ( stype LIKE '%INT%' OR ttype LIKE '%INT%' )
          AND COALESCE(ROUND(SAFE_CAST(src_value AS NUMERIC), 0), 0.0) = COALESCE(ROUND(SAFE_CAST(tgt_value AS NUMERIC), 0), 0.0)
        THEN dv_results.check_dtypes(stype, ttype, TRUE, 'Both Equal as Integer (NULL=0)')

        -- Source or Target Numeric or Like Number : Both Source and Target are Equal Rounded Float (with null values considered as 0)
        WHEN REGEXP_CONTAINS(src_value, r'^\d+(\.\d+)?$') AND REGEXP_CONTAINS(tgt_value, r'^\d+(\.\d+)?$')
          AND COALESCE(ROUND(SAFE_CAST(src_value AS NUMERIC), 2), 0.0) = COALESCE(ROUND(SAFE_CAST(tgt_value AS NUMERIC), 2), 0.0)
        THEN
          CASE

            WHEN ( REGEXP_CONTAINS(stype, '^(FLOAT|DOUBLE|NUMERIC).*$') OR REGEXP_CONTAINS(ttype, '^(FLOAT|DOUBLE|NUMERIC).*$') )
            THEN dv_results.check_dtypes(stype, ttype, TRUE, 'Both Equal as Rounded Float (NULL=0)')

            ELSE dv_results.check_dtypes(stype, ttype, TRUE, 'Both Equal as Rounded String (NULL=0)')
          END

        -- Source/Target Date : Both Source and Target are same Date
        WHEN ( stype IN ('DATE') OR ( stype IN ('STRING') AND ttype IN ('DATE') ) )
          AND SUBSTR(src_value, 1, 10) = SUBSTR(tgt_value, 1, 10)
        THEN dv_results.check_dtypes(stype, ttype, TRUE, 'Both Same Date')

        -- Source/Target Timestamp : Both Source and Target are Timestamp with Timezone Diff and Column Names with specific patterns
        -- (source timestamps are rendered without zone, BigQuery TIMESTAMPs with %Ez)
        WHEN stype IN ('TIMESTAMP','DATETIME') AND ttype IN ('TIMESTAMP','DATETIME')
        THEN
          CASE

            WHEN ABS(TIMESTAMP_DIFF(SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', src_value), SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S%Ez', tgt_value), SECOND)/3600) = 0.0
            THEN dv_results.check_dtypes(stype, ttype, TRUE, 'Both Same Timestamp in seconds')

            WHEN ABS(TIMESTAMP_DIFF(SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', src_value), SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S%Ez', tgt_value), SECOND)/3600)  IN (1.0,2.0,3.0,4.0,5.0)
            THEN
              CASE

                -- Columns allowed to differ by whole hours (e.g. audit timestamps stored in local time at source)
                WHEN REGEXP_CONTAINS(col_name, '(?i)^(datecreate|dateupdated|created_at|updated_at)(:.*|$)')
                THEN dv_results.check_dtypes(stype, ttype, TRUE,  'date(create|update) [when columns] | Timezone Diff of ' || CAST(ABS(TIMESTAMP_DIFF(SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', src_value), SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S%Ez', tgt_value), SECOND)/3600) AS STRING) || ' Hours')

                ELSE dv_results.check_dtypes(stype, ttype, FALSE, col_name || ' | Timezone Diff of ' || CAST(ABS(TIMESTAMP_DIFF(SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', src_value), SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S%Ez', tgt_value), SECOND)/3600) AS STRING) || ' Hours')
              END

            ELSE dv_results.check_dtypes(stype, ttype, FALSE, 'Both Different Timestamp(seconds)')
          END

        -- Source/Target Date but as String : Both Source and Target are same Date
        WHEN SAFE.PARSE_DATE('%Y-%m-%d', src_value) = SAFE.PARSE_DATE('%Y-%m-%d', tgt_value)
        THEN dv_results.check_dtypes(stype, ttype, TRUE, 'Both Same Date Part as String')

        -- Both Source and Target Values are not matching
        ELSE dv_results.check_dtypes(stype, ttype, FALSE, '[ERROR] Values not matching')

      END

    -- Other Count Metrics - DISTINCT Counts, NULL Counts, BATCH Rows
    ELSE
      CASE

        -- Both  Source and Target Counts Equal
        WHEN src_value = tgt_value
        THEN STRUCT(TRUE AS flag, 'Both Equal Counts' AS logic)  -- dv_results.check_dtypes not called for Count Checks

        -- Both Source and Target Counts are not matching
        ELSE  STRUCT(FALSE AS flag, '[ERROR] Counts not matching' AS logic)  -- dv_results.check_dtypes not called for Count Checks

      END
  END
);
--==========================================================================================================
CREATE OR REPLACE VIEW dv_results.test_results
AS
SELECT
  I.run_id,
  R.batch,
  C.col_name,
  C.dtype,
  dv_results.matching_rules(
          I.validation, I.src_conn, I.tgt_conn,
          C.col_name, SPLIT(C.dtype, ':')[OFFSET(0)], SPLIT(C.dtype, ':')[OFFSET(1)],  -- stype and ttype
          T.metric, NULLIF(T.src_value,'<NA>'), NULLIF(T.tgt_value,'<NA>') ) AS matching,  --<NA> Data Fixed
  T.metric,
  NULLIF(T.src_value,'<NA>') AS src_value,
  NULLIF(T.tgt_value,'<NA>') AS tgt_value,
  T.src_select_clause || '\n' || I.src_from_clause || '\n' || R.src_batch_clause AS src_query,
  T.tgt_select_clause || '\n' || I.tgt_from_clause || '\n' || R.tgt_batch_clause AS tgt_query
FROM dv_results.__test_results_v1 R
     JOIN dv_results.test_runs I
       ON (I.run_id = R.run_id)
     LEFT JOIN UNNEST(R.cols) AS C
     LEFT JOIN UNNEST(C.tests) AS T;
--==========================================================================================================
CREATE OR REPLACE VIEW dv_results._test_results_wide
AS
SELECT
  I.* EXCEPT(src_from_clause, tgt_from_clause),
  R.batch,
  C.col_name,
  C.dtype,
  dv_results.matching_rules(
          I.validation, I.src_conn, I.tgt_conn,
          C.col_name, SPLIT(C.dtype, ':')[OFFSET(0)], SPLIT(C.dtype, ':')[OFFSET(1)],  -- stype and ttype
          T.metric, NULLIF(T.src_value,'<NA>'), NULLIF(T.tgt_value,'<NA>') ) AS matching,  --<NA> Data Fixed
  T.metric,
  NULLIF(T.src_value,'<NA>') AS src_value,
  NULLIF(T.tgt_value,'<NA>') AS tgt_value,
  T.src_select_clause || '\n' || I.src_from_clause || '\n' || R.src_batch_clause AS src_query,
  T.tgt_select_clause || '\n' || I.tgt_from_clause || '\n' || R.tgt_batch_clause AS tgt_query
FROM dv_results.__test_results_v1 R
     JOIN dv_results.test_runs I
       ON (I.run_id = R.run_id)
     LEFT JOIN UNNEST(R.cols) AS C
     LEFT JOIN UNNEST(C.tests) AS T;
--==========================================================================================================
CREATE OR REPLACE VIEW dv_results._test_run_params
AS
SELECT
  run_id, user,
  'run_id = ' || run_id || '\n' || 'user = "' || user || '"' AS ids,
  'src_conn = "' || src_conn || '"\n' ||
  'src_table = "' || src_table || '"\n' ||
  'tgt_conn = "' || tgt_conn || '"\n' ||
  'tgt_table = "' || tgt_table || '"\n' ||
  'batch_split_key = ' || COALESCE(TO_JSON_STRING(settings.batch_split_key),'None') || '\n' ||
  'num_of_batches = ' || COALESCE(TO_JSON_STRING(settings.num_of_batches), '-999') || '\n' ||
  'filter_string = ' || COALESCE(TO_JSON_STRING(settings.filter_string), 'None') || '\n' ||
  'ignored_cols = ' || COALESCE(TO_JSON_STRING(settings.ignored_cols), 'None') || '\n' ||
  'cols_override = ' || COALESCE(TO_JSON_STRING(settings.cols_override), 'None') AS params
FROM dv_results.test_runs;
--==========================================================================================================
SELECT
  params,
  ARRAY_AGG(STRUCT(run_id, user) ORDER BY run_id DESC) AS all_runs,
  COUNT(*) AS num_runs,
  MAX(run_id) AS last_run_id
FROM dv_results._test_run_params
GROUP BY 1
ORDER BY 1;
--==========================================================================================================
SELECT ids || '\n' || params AS full_params,
FROM dv_results._test_run_params;
--==========================================================================================================
