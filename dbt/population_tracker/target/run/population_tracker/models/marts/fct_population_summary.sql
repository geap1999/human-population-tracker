
  
    
    

    create  table
      "population_tracker"."main"."fct_population_summary__dbt_tmp"
  
    as (
      

WITH stream AS (
    SELECT
        country,
        SUM(CASE WHEN event_type = 'BIRTH' THEN event_count ELSE 0 END) AS births,
        SUM(CASE WHEN event_type = 'DEATH' THEN event_count ELSE 0 END) AS deaths,
        MAX(window_end) AS last_window_end
    FROM "population_tracker"."main"."stg_population_stream"
    GROUP BY country
),
metrics AS (
    SELECT
        country_name,
        country_code,
        gdp_per_capita,
        life_expectancy,
        continent
    FROM "population_tracker"."main"."population_metrics"
)
SELECT
    stream.country,
    stream.births,
    stream.deaths,
    (stream.births - stream.deaths) AS net_change,
    stream.last_window_end,
    metrics.country_code,
    metrics.gdp_per_capita,
    metrics.life_expectancy,
    metrics.continent
FROM stream
LEFT JOIN metrics ON stream.country = metrics.country_name
    );
  
  