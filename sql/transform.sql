
CREATE TABLE IF NOT EXISTS `INTEGRATION.weather_metrics_refined`
(
    event_timestamp TIMESTAMP,  
    event_date DATE,           
    temperature FLOAT64,       
    humidity INT64,            
    city STRING,               
    integrated_at TIMESTAMP    
)
PARTITION BY event_date;     

MERGE INTO `INTEGRATION.weather_metrics_refined` T
USING (
  SELECT 
    PARSE_TIMESTAMP('%Y-%m-%dT%H:%M', timestamp) as event_timestamp,
    DATE(PARSE_TIMESTAMP('%Y-%m-%dT%H:%M', timestamp)) as event_date,
    CAST(temperature AS FLOAT64) as temperature,
    CAST(humidity AS INT64) as humidity,
    city,
    CURRENT_TIMESTAMP() as integrated_at
  FROM (
    SELECT *, 
           ROW_NUMBER() OVER(PARTITION BY timestamp, city ORDER BY timestamp DESC) as rn
    FROM `SANDBOX_meteo.bronze_weather_data`
  )
  WHERE rn = 1
) S
ON T.event_timestamp = S.event_timestamp AND T.city = S.city

WHEN MATCHED THEN
  UPDATE SET 
    T.temperature = S.temperature, 
    T.humidity = S.humidity, 
    T.integrated_at = S.integrated_at
WHEN NOT MATCHED THEN
  INSERT (event_timestamp, event_date, temperature, humidity, city, integrated_at)
  VALUES (S.event_timestamp, S.event_date, S.temperature, S.humidity, S.city, S.integrated_at);