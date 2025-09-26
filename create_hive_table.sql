-- Hive table creation script for ELK audit data
-- This creates an external table that can query the migrated JSON data

-- Create database for audit data
CREATE DATABASE IF NOT EXISTS audit_data;
USE audit_data;

-- Create external table for JSON data
CREATE EXTERNAL TABLE IF NOT EXISTS audit_records (
    -- Define your JSON fields here based on your actual data structure
    -- Example fields - adjust based on your actual JSON structure
    id STRING,
    timestamp STRING,
    user_id STRING,
    decision_type STRING,
    amount DECIMAL(15,2),
    status STRING,
    raw_data STRING  -- Store the complete JSON as string
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
STORED AS TEXTFILE
LOCATION '/audit_data'
TBLPROPERTIES (
    'serialization.format' = '1',
    'field.delim' = '\n',
    'skip.header.line.count' = '0'
);

-- Add partitions dynamically (run this after migration)
-- Example for daily partitions:
-- ALTER TABLE audit_records ADD PARTITION (year=2024, month=1, day=1) 
-- LOCATION '/audit_data/year=2024/month=01/day=01';

-- Create a view for easier querying with proper data types
CREATE VIEW IF NOT EXISTS audit_records_typed AS
SELECT 
    id,
    from_unixtime(unix_timestamp(timestamp, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''')) as timestamp,
    user_id,
    decision_type,
    amount,
    status,
    raw_data
FROM audit_records;

-- Example queries for audit data
-- Query by date range
-- SELECT * FROM audit_records_typed 
-- WHERE year = 2024 AND month = 1 AND day BETWEEN 1 AND 31;

-- Query by decision type
-- SELECT decision_type, COUNT(*) as count 
-- FROM audit_records_typed 
-- WHERE year = 2024 
-- GROUP BY decision_type;

-- Query by user
-- SELECT * FROM audit_records_typed 
-- WHERE user_id = 'specific_user_id' 
-- AND year = 2024;
