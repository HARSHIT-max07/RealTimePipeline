-- Total Records

SELECT COUNT(*) AS total_records
FROM clickstream_data;


-- Preview Data

SELECT *
FROM clickstream_data
LIMIT 10;


-- Count Events

SELECT
    event,
    COUNT(*) AS total_events
FROM clickstream_data
GROUP BY event;


-- Top 10 Most Clicked Products

SELECT
    product_id,
    COUNT(*) AS clicks
FROM clickstream_data
GROUP BY product_id
ORDER BY clicks DESC
LIMIT 10;


-- Most Active Users

SELECT
    user_id,
    COUNT(*) AS total_clicks
FROM clickstream_data
GROUP BY user_id
ORDER BY total_clicks DESC
LIMIT 10;