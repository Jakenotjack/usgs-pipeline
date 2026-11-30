-- Replace <CURATED_TABLE> with the table created by the successful crawler.
-- Replace all four <GLUE_...> values from this run's etl-audit.json.
-- The crawler target must be this run's curated/run_id=<RUN_ID>/ prefix.

WITH measured AS (
    SELECT COUNT(*) AS athena_rows
    FROM ds4300_usgs.<CURATED_TABLE>
),
expected AS (
    SELECT
        CAST(<GLUE_INPUT_ROWS> AS BIGINT) AS glue_input_rows,
        CAST(<GLUE_REJECTED_ROWS> AS BIGINT) AS glue_rejected_rows,
        CAST(<GLUE_SUPERSEDED_ROWS> AS BIGINT) AS glue_superseded_rows,
        CAST(<GLUE_OUTPUT_ROWS> AS BIGINT) AS glue_output_rows
)
SELECT
    athena_rows,
    glue_input_rows,
    glue_rejected_rows,
    glue_superseded_rows,
    glue_output_rows,
    glue_input_rows
        - glue_rejected_rows
        - glue_superseded_rows
        - glue_output_rows AS glue_equation_delta,
    athena_rows - glue_output_rows AS row_delta,
    (
        glue_input_rows =
            glue_rejected_rows + glue_superseded_rows + glue_output_rows
        AND athena_rows = glue_output_rows
    ) AS reconciled
FROM measured
CROSS JOIN expected;
