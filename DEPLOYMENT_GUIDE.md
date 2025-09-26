# ELK to Hadoop Migration - Deployment Guide

## Where to Run the Migration Script

### Recommended Setup

Run the migration script on a **separate migration server** that has network access to both your ELK cluster and HDFS cluster.

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   ELK Cluster   │    │ Migration Server│    │  HDFS Cluster   │
│                 │    │                 │    │                 │
│ • Elasticsearch │◄──►│ • Python Script │◄──►│ • HDFS Namenode │
│ • Logstash      │    │ • Memory Monitor│    │ • Datanodes     │
│ • Kibana        │    │ • Progress Track│    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Migration Server Requirements

### Hardware Requirements
- **CPU:** 4+ cores (for parallel processing)
- **RAM:** 8GB+ (adjustable with `MAX_MEMORY_MB` config)
- **Network:** High bandwidth to both ELK and HDFS
- **Storage:** 10GB+ (for logs and temporary files)

### Software Requirements
- **OS:** Linux (CentOS/RHEL/Ubuntu) or Windows
- **Python:** 3.7 or higher
- **Network Access:** To both ELK and HDFS clusters

## Network Configuration

### ELK Cluster Access
The migration server needs access to:
- **Port 9200:** Elasticsearch HTTP API
- **Port 9300:** Elasticsearch transport (if using transport client)
- **Authentication:** Username/password or API key

### HDFS Cluster Access
The migration server needs access to:
- **Port 9000:** HDFS Namenode
- **Port 50070:** HDFS Web UI (optional)
- **HDFS Client:** Proper HDFS client configuration

## Step-by-Step Deployment

### 1. Prepare Migration Server

```bash
# Install Python 3.7+
sudo yum install python3 python3-pip  # CentOS/RHEL
# or
sudo apt-get install python3 python3-pip  # Ubuntu

# Install Git (if cloning from repository)
sudo yum install git  # CentOS/RHEL
# or
sudo apt-get install git  # Ubuntu
```

### 2. Download Migration Scripts

```bash
# Create migration directory
mkdir -p /opt/elk-migration
cd /opt/elk-migration

# Download scripts (or copy from your local machine)
# Place all migration files here:
# - elk_to_hadoop_migration.py
# - validate_migration.py
# - test_connections.py
# - requirements.txt
# - config.env
# - create_hive_table.sql
```

### 3. Install Dependencies

```bash
# Create virtual environment
python3 -m venv elk_migration_env
source elk_migration_env/bin/activate

# Install Python packages
pip install -r requirements.txt
```

### 4. Configure Network Access

#### Test ELK Access
```bash
# Test Elasticsearch connectivity
curl -X GET "http://your-elasticsearch-host:9200/_cluster/health?pretty"

# Test with authentication (if required)
curl -X GET "http://username:password@your-elasticsearch-host:9200/_cluster/health?pretty"
```

#### Test HDFS Access
```bash
# Test HDFS connectivity
hdfs dfs -ls /

# Or using Python
python3 -c "
import hdfs3
client = hdfs3.HDFileSystem(host='your-hdfs-host', port=9000)
print('HDFS root:', client.ls('/'))
"
```

### 5. Configure Migration Script

```bash
# Copy and edit configuration
cp config.env .env
nano .env
```

Update `.env` with your actual values:
```bash
# Elasticsearch Configuration
ES_HOST=your-elasticsearch-host
ES_PORT=9200
ES_USERNAME=your-username
ES_PASSWORD=your-password
ES_INDEX=audit_data

# HDFS Configuration
HDFS_HOST=your-hdfs-namenode-host
HDFS_PORT=9000
HDFS_USER=hdfs
HDFS_BASE_PATH=/audit_data

# Migration Settings
BATCH_SIZE=1000
MAX_MEMORY_MB=2048
DATE_FIELD=timestamp
PARTITION_GRANULARITY=daily
```

### 6. Test Connections

```bash
# Test all connections
python test_connections.py
```

Expected output:
```
ELK to Hadoop Migration - Connection Test
==================================================
Configuration:
  Elasticsearch: your-elasticsearch-host:9200
  HDFS: your-hdfs-host:9000
  Index: audit_data

Testing Elasticsearch connection to your-elasticsearch-host:9200...
✅ Elasticsearch connected successfully
   Cluster: your-cluster-name
   Version: 7.15.0

Testing HDFS connection to your-hdfs-host:9000...
✅ HDFS connected successfully
   Host: your-hdfs-host
   Port: 9000

Testing Elasticsearch index 'audit_data'...
✅ Index 'audit_data' accessible
   Document count: 1,000,000

Test Results:
====================
Elasticsearch: ✅ PASS
HDFS: ✅ PASS
Index Access: ✅ PASS

🎉 All tests passed! Ready for migration.
```

## Running the Migration

### 1. Start Migration

```bash
# Activate virtual environment
source elk_migration_env/bin/activate

# Run migration (basic)
python elk_to_hadoop_migration.py

# Run migration with date range
python elk_to_hadoop_migration.py --start-date 2024-01-01 --end-date 2024-12-31

# Run migration with custom settings
python elk_to_hadoop_migration.py \
  --batch-size 2000 \
  --max-memory 4096 \
  --partition-granularity daily
```

### 2. Monitor Progress

The script provides real-time monitoring:
- Memory usage and batch size adjustments
- Processing rate (records per second)
- Progress updates every 10,000 records
- Error handling and retry attempts

### 3. Validate Results

```bash
# Validate migrated data
python validate_migration.py
```

## Alternative Deployment Options

### Option 1: Run on ELK Cluster (Not Recommended)
- **Pros:** Direct access to data
- **Cons:** Impacts production performance, memory constraints
- **Use Case:** Only for small datasets or testing

### Option 2: Run on HDFS Cluster (Not Recommended)
- **Pros:** Direct access to HDFS
- **Cons:** Impacts cluster stability, not designed for client operations
- **Use Case:** Not recommended

### Option 3: Run on Separate Server (Recommended)
- **Pros:** No impact on production systems, dedicated resources
- **Cons:** Requires additional server
- **Use Case:** Production migrations, large datasets

## Troubleshooting

### Connection Issues
```bash
# Test network connectivity
ping your-elasticsearch-host
ping your-hdfs-host

# Test port accessibility
telnet your-elasticsearch-host 9200
telnet your-hdfs-host 9000
```

### Memory Issues
```bash
# Monitor memory usage
free -h
top -p $(pgrep -f elk_to_hadoop_migration.py)

# Adjust memory settings
export MAX_MEMORY_MB=4096
export BATCH_SIZE=500
```

### Performance Issues
```bash
# Monitor network usage
iftop -i eth0

# Monitor disk I/O
iostat -x 1
```

## Security Considerations

1. **Network Security:**
   - Use VPN or secure network connections
   - Encrypt data in transit
   - Use authentication for all connections

2. **Access Control:**
   - Use dedicated service accounts
   - Limit permissions to minimum required
   - Audit all migration activities

3. **Data Protection:**
   - Ensure data is not stored locally
   - Use secure temporary storage
   - Clean up temporary files after migration

## Support

For issues or questions:
1. Check the logs: `elk_to_hadoop_migration.log`
2. Verify network connectivity
3. Test with small data samples first
4. Ensure all prerequisites are met
