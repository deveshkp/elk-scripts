# ELK to Hadoop Migration Solution

A memory-efficient solution for migrating large datasets (10TB+) from Elasticsearch to Hadoop HDFS with date partitioning and robust error handling.

## Features

- **Memory-efficient streaming** - No memory issues with large datasets
- **Date partitioning** - Automatic partitioning by date (daily/monthly/yearly)
- **Automatic retry** - Handles network timeouts and failures
- **Progress tracking** - Real-time progress monitoring
- **Data validation** - Comprehensive validation of migrated data
- **Configurable batching** - Adjustable batch sizes based on available memory

## Architecture

```
Passive ELK Cluster → Python Script → Cloudera HDFS
     (10TB JSON)      (Streaming)    (Partitioned by Date)
```

## Prerequisites

- Python 3.7+
- Elasticsearch 7.0+
- Cloudera Hadoop/HDFS
- Passive ELK cluster (recommended)

## Installation

1. **Clone or download the migration scripts**

2. **Install Python dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Configure environment variables:**
   ```bash
   cp config.env .env
   # Edit .env with your actual configuration
   ```

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `ES_HOST` | Elasticsearch host | localhost |
| `ES_PORT` | Elasticsearch port | 9200 |
| `ES_USERNAME` | Elasticsearch username | (empty) |
| `ES_PASSWORD` | Elasticsearch password | (empty) |
| `ES_INDEX` | Elasticsearch index name | audit_data |
| `HDFS_HOST` | HDFS namenode host | localhost |
| `HDFS_PORT` | HDFS port | 9000 |
| `HDFS_USER` | HDFS user | hdfs |
| `HDFS_BASE_PATH` | HDFS base path | /audit_data |
| `BATCH_SIZE` | Batch size for processing | 1000 |
| `MAX_MEMORY_MB` | Maximum memory usage | 2048 |
| `DATE_FIELD` | Date field name | timestamp |
| `PARTITION_GRANULARITY` | Partition granularity | daily |

## Usage

### Basic Migration

```bash
python elk_to_hadoop_migration.py
```

### Migration with Date Range

```bash
python elk_to_hadoop_migration.py --start-date 2024-01-01 --end-date 2024-12-31
```

### Custom Configuration

```bash
python elk_to_hadoop_migration.py \
  --batch-size 2000 \
  --max-memory 4096 \
  --partition-granularity monthly
```

### Command Line Options

- `--start-date`: Start date for migration (YYYY-MM-DD)
- `--end-date`: End date for migration (YYYY-MM-DD)
- `--batch-size`: Batch size for processing
- `--max-memory`: Maximum memory usage in MB
- `--partition-granularity`: Date partitioning granularity (daily/monthly/yearly)

## Data Organization

The migrated data will be organized in HDFS as:

```
/audit_data/
├── year=2024/month=01/day=01/
│   ├── part-20240101_120000-1000.json
│   ├── part-20240101_120500-1000.json
│   └── ...
├── year=2024/month=01/day=02/
└── ...
```

## Querying Migrated Data

### Using Hive

1. **Create Hive table:**
   ```bash
   hive -f create_hive_table.sql
   ```

2. **Query by date range:**
   ```sql
   SELECT * FROM audit_records_typed 
   WHERE year = 2024 AND month = 1 AND day BETWEEN 1 AND 31;
   ```

3. **Query by decision type:**
   ```sql
   SELECT decision_type, COUNT(*) as count 
   FROM audit_records_typed 
   WHERE year = 2024 
   GROUP BY decision_type;
   ```

### Using Impala

```sql
-- Query with Impala for better performance
SELECT * FROM audit_records_typed 
WHERE year = 2024 AND month = 1;
```

## Validation

After migration, validate the data integrity:

```bash
python validate_migration.py \
  --es-host your-es-host \
  --hdfs-host your-hdfs-host \
  --es-index audit_data \
  --hdfs-path /audit_data
```

The validation script will:
- Compare record counts between ELK and HDFS
- Validate data integrity with sample records
- Check date partitioning structure
- Generate detailed validation report

## Monitoring

### Memory Usage
The script automatically monitors memory usage and adjusts batch sizes:
- Reduces batch size if memory usage is high
- Increases batch size if memory usage is low
- Logs memory usage and batch size changes

### Progress Tracking
- Real-time progress logging
- Processing rate monitoring
- Error tracking and retry attempts
- Detailed migration statistics

## Troubleshooting

### Common Issues

1. **Memory Issues:**
   - Reduce `BATCH_SIZE` in configuration
   - Increase `MAX_MEMORY_MB` if you have more RAM
   - Use a machine with more memory

2. **Timeout Issues:**
   - Increase `RETRY_DELAY` in configuration
   - Check network connectivity
   - Use passive ELK cluster

3. **Connection Issues:**
   - Verify Elasticsearch and HDFS connectivity
   - Check authentication credentials
   - Ensure proper network access

### Logs

- Migration logs: `elk_to_hadoop_migration.log`
- Validation logs: `migration_validation.log`
- Console output for real-time monitoring

## Performance Tuning

### For Large Datasets (10TB+)

1. **Use passive ELK cluster** - Dedicated resources
2. **Increase batch size** - If you have sufficient memory
3. **Use multiple workers** - Run multiple migration processes
4. **Optimize HDFS** - Ensure HDFS is properly configured

### Example Configuration for 10TB

```bash
export BATCH_SIZE=5000
export MAX_MEMORY_MB=8192
export RETRY_ATTEMPTS=5
export RETRY_DELAY=60
```

## Security Considerations

- Use secure authentication for Elasticsearch and HDFS
- Encrypt data in transit
- Ensure proper access controls
- Audit migration activities

## Support

For issues or questions:
1. Check the logs for error details
2. Verify configuration settings
3. Test with small data samples first
4. Ensure all prerequisites are met

## License

This migration solution is provided as-is for internal use.
