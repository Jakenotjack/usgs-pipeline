-- Export the result as geographic_heatmap_5deg.csv.
-- Bins are half-open except that +180 and +90 belong to the final cells.

WITH valid_coordinates AS (
    SELECT longitude, latitude
    FROM ds4300_usgs.<CURATED_TABLE>
    WHERE longitude BETWEEN -180.0 AND 180.0
      AND latitude BETWEEN -90.0 AND 90.0
),
binned AS (
    SELECT
        CASE
            WHEN longitude = 180.0 THEN 175.0
            ELSE FLOOR(longitude / 5.0) * 5.0
        END AS longitude_lower,
        CASE
            WHEN latitude = 90.0 THEN 85.0
            ELSE FLOOR(latitude / 5.0) * 5.0
        END AS latitude_lower
    FROM valid_coordinates
)
SELECT
    longitude_lower,
    longitude_lower + 2.5 AS longitude_center,
    latitude_lower,
    latitude_lower + 2.5 AS latitude_center,
    COUNT(*) AS event_count
FROM binned
GROUP BY longitude_lower, latitude_lower
ORDER BY latitude_lower, longitude_lower;
