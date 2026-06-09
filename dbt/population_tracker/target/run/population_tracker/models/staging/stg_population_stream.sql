
  
  create view "population_tracker"."main"."stg_population_stream__dbt_tmp" as (
    

SELECT
    country,
    event_type,
    CAST(event_count AS INTEGER) AS event_count,
    CAST(window_start AS TIMESTAMP) AS window_start,
    CAST(window_end AS TIMESTAMP) AS window_end
FROM read_json_auto('s3://population-lake/raw/stream_counts/*.json')
  );
