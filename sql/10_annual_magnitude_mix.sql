-- Export the result as annual_magnitude_mix.csv.
-- Each denominator includes only events with a reported magnitude.

WITH scoped AS (
    SELECT
        event_year,
        CASE
            WHEN magnitude >= 4.5 AND magnitude < 5.0 THEN '4.5–<5'
            WHEN magnitude >= 5.0 AND magnitude < 6.0 THEN '5–<6'
            WHEN magnitude >= 6.0 THEN '≥6'
        END AS magnitude_band
    FROM ds4300_usgs.<CURATED_TABLE>
    WHERE magnitude IS NOT NULL
      AND magnitude >= 4.5
),
band_counts AS (
    SELECT event_year, magnitude_band, COUNT(*) AS event_count
    FROM scoped
    WHERE magnitude_band IS NOT NULL
    GROUP BY event_year, magnitude_band
),
annual AS (
    SELECT event_year, SUM(event_count) AS annual_total
    FROM band_counts
    GROUP BY event_year
)
SELECT
    b.event_year,
    b.magnitude_band,
    b.event_count,
    a.annual_total,
    100.0 * b.event_count / a.annual_total AS percentage
FROM band_counts b
JOIN annual a ON b.event_year = a.event_year
ORDER BY
    b.event_year,
    CASE b.magnitude_band
        WHEN '4.5–<5' THEN 1
        WHEN '5–<6' THEN 2
        WHEN '≥6' THEN 3
    END;
