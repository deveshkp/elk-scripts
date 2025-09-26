#!/usr/bin/env python3
"""
ELK to Hadoop HDFS Migration Script
Memory-efficient streaming migration for large datasets (10TB+)
Supports date partitioning and automatic retry mechanisms
"""

import os
import sys
import json
import logging
import argparse
from datetime import datetime, timedelta
from typing import Iterator, Dict, Any, Optional
import time
import psutil
from pathlib import Path

# Elasticsearch imports
from elasticsearch import Elasticsearch
from elasticsearch.helpers import scan

# Hadoop/HDFS imports
import hdfs3
from hdfs3 import HDFileSystem

# Configuration
class Config:
    # Elasticsearch settings
    ES_HOST = os.getenv('ES_HOST', 'localhost')
    ES_PORT = int(os.getenv('ES_PORT', '9200'))
    ES_USERNAME = os.getenv('ES_USERNAME', '')
    ES_PASSWORD = os.getenv('ES_PASSWORD', '')
    ES_INDEX = os.getenv('ES_INDEX', 'audit_data')
    
    # HDFS settings
    HDFS_HOST = os.getenv('HDFS_HOST', 'localhost')
    HDFS_PORT = int(os.getenv('HDFS_PORT', '9000'))
    HDFS_USER = os.getenv('HDFS_USER', 'hdfs')
    HDFS_BASE_PATH = os.getenv('HDFS_BASE_PATH', '/audit_data')
    
    # Migration settings
    BATCH_SIZE = int(os.getenv('BATCH_SIZE', '1000'))
    MAX_MEMORY_MB = int(os.getenv('MAX_MEMORY_MB', '2048'))
    RETRY_ATTEMPTS = int(os.getenv('RETRY_ATTEMPTS', '3'))
    RETRY_DELAY = int(os.getenv('RETRY_DELAY', '30'))
    
    # Date partitioning
    DATE_FIELD = os.getenv('DATE_FIELD', 'timestamp')
    PARTITION_GRANULARITY = os.getenv('PARTITION_GRANULARITY', 'daily')  # daily, monthly, yearly

class MemoryMonitor:
    """Monitor memory usage and adjust batch size accordingly"""
    
    def __init__(self, max_memory_mb: int):
        self.max_memory_mb = max_memory_mb
        self.current_batch_size = Config.BATCH_SIZE
        
    def check_memory(self) -> bool:
        """Check if memory usage is within limits"""
        memory_percent = psutil.virtual_memory().percent
        memory_mb = psutil.virtual_memory().used / (1024 * 1024)
        
        if memory_mb > self.max_memory_mb:
            # Reduce batch size if memory is high
            self.current_batch_size = max(100, self.current_batch_size // 2)
            logging.warning(f"Memory usage high ({memory_mb:.1f}MB), reducing batch size to {self.current_batch_size}")
            return False
        elif memory_mb < self.max_memory_mb * 0.5:
            # Increase batch size if memory is low
            self.current_batch_size = min(5000, self.current_batch_size * 2)
            logging.info(f"Memory usage low ({memory_mb:.1f}MB), increasing batch size to {self.current_batch_size}")
        
        return True
    
    def get_batch_size(self) -> int:
        """Get current recommended batch size"""
        return self.current_batch_size

class DatePartitioner:
    """Handle date-based partitioning for HDFS"""
    
    def __init__(self, date_field: str, granularity: str):
        self.date_field = date_field
        self.granularity = granularity
        
    def get_partition_path(self, record: Dict[str, Any]) -> str:
        """Generate partition path based on date field"""
        try:
            date_value = record.get(self.date_field)
            if not date_value:
                # Use current date if no date field
                date_value = datetime.now().isoformat()
            
            # Parse date
            if isinstance(date_value, str):
                date_obj = datetime.fromisoformat(date_value.replace('Z', '+00:00'))
            else:
                date_obj = date_value
            
            # Generate partition path based on granularity
            if self.granularity == 'daily':
                return f"year={date_obj.year}/month={date_obj.month:02d}/day={date_obj.day:02d}"
            elif self.granularity == 'monthly':
                return f"year={date_obj.year}/month={date_obj.month:02d}"
            elif self.granularity == 'yearly':
                return f"year={date_obj.year}"
            else:
                raise ValueError(f"Unsupported partition granularity: {self.granularity}")
                
        except Exception as e:
            logging.error(f"Error parsing date field {self.date_field}: {e}")
            # Fallback to current date
            now = datetime.now()
            return f"year={now.year}/month={now.month:02d}/day={now.day:02d}"

class ELKToHadoopMigrator:
    """Main migration class"""
    
    def __init__(self, config: Config):
        self.config = config
        self.memory_monitor = MemoryMonitor(config.MAX_MEMORY_MB)
        self.date_partitioner = DatePartitioner(config.DATE_FIELD, config.PARTITION_GRANULARITY)
        
        # Initialize connections
        self.es_client = self._init_elasticsearch()
        self.hdfs_client = self._init_hdfs()
        
        # Setup logging
        self._setup_logging()
        
    def _init_elasticsearch(self) -> Elasticsearch:
        """Initialize Elasticsearch client"""
        try:
            es_config = {
                'hosts': [{'host': self.config.ES_HOST, 'port': self.config.ES_PORT}],
                'timeout': 60,
                'max_retries': 3,
                'retry_on_timeout': True
            }
            
            if self.config.ES_USERNAME and self.config.ES_PASSWORD:
                es_config['http_auth'] = (self.config.ES_USERNAME, self.config.ES_PASSWORD)
            
            client = Elasticsearch(**es_config)
            
            # Test connection
            if not client.ping():
                raise ConnectionError("Cannot connect to Elasticsearch")
            
            logging.info(f"Connected to Elasticsearch at {self.config.ES_HOST}:{self.config.ES_PORT}")
            return client
            
        except Exception as e:
            logging.error(f"Failed to connect to Elasticsearch: {e}")
            raise
    
    def _init_hdfs(self) -> HDFileSystem:
        """Initialize HDFS client"""
        try:
            client = HDFileSystem(host=self.config.HDFS_HOST, port=self.config.HDFS_PORT)
            
            # Test connection
            if not client.exists('/'):
                raise ConnectionError("Cannot connect to HDFS")
            
            logging.info(f"Connected to HDFS at {self.config.HDFS_HOST}:{self.config.HDFS_PORT}")
            return client
            
        except Exception as e:
            logging.error(f"Failed to connect to HDFS: {e}")
            raise
    
    def _setup_logging(self):
        """Setup logging configuration"""
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler('elk_to_hadoop_migration.log'),
                logging.StreamHandler(sys.stdout)
            ]
        )
    
    def get_data_count(self) -> int:
        """Get total number of documents in the index"""
        try:
            result = self.es_client.count(index=self.config.ES_INDEX)
            count = result['count']
            logging.info(f"Total documents in index {self.config.ES_INDEX}: {count:,}")
            return count
        except Exception as e:
            logging.error(f"Failed to get document count: {e}")
            return 0
    
    def stream_elasticsearch_data(self, query: Optional[Dict] = None) -> Iterator[Dict[str, Any]]:
        """Stream data from Elasticsearch using scroll API"""
        try:
            # Default query to get all documents
            if query is None:
                query = {"query": {"match_all": {}}}
            
            # Use scan for memory-efficient streaming
            for doc in scan(
                self.es_client,
                query=query,
                index=self.config.ES_INDEX,
                size=self.memory_monitor.get_batch_size(),
                scroll='5m',
                timeout='60s'
            ):
                yield doc['_source']
                
        except Exception as e:
            logging.error(f"Error streaming data from Elasticsearch: {e}")
            raise
    
    def write_to_hdfs(self, records: list, partition_path: str) -> bool:
        """Write records to HDFS with date partitioning"""
        try:
            # Create full HDFS path
            hdfs_path = f"{self.config.HDFS_BASE_PATH}/{partition_path}"
            
            # Ensure directory exists
            if not self.hdfs_client.exists(hdfs_path):
                self.hdfs_client.makedirs(hdfs_path)
            
            # Generate unique filename
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"part-{timestamp}-{len(records)}.json"
            full_path = f"{hdfs_path}/{filename}"
            
            # Write records as JSON lines
            with self.hdfs_client.open(full_path, 'wb') as f:
                for record in records:
                    json_line = json.dumps(record) + '\n'
                    f.write(json_line.encode('utf-8'))
            
            logging.info(f"Written {len(records)} records to {full_path}")
            return True
            
        except Exception as e:
            logging.error(f"Failed to write to HDFS: {e}")
            return False
    
    def migrate_data(self, start_date: Optional[str] = None, end_date: Optional[str] = None):
        """Main migration method"""
        try:
            logging.info("Starting ELK to Hadoop migration...")
            
            # Get total count
            total_count = self.get_data_count()
            if total_count == 0:
                logging.warning("No data found in the index")
                return
            
            # Build query with date range if provided
            query = None
            if start_date or end_date:
                date_range = {}
                if start_date:
                    date_range['gte'] = start_date
                if end_date:
                    date_range['lte'] = end_date
                
                query = {
                    "query": {
                        "range": {
                            self.config.DATE_FIELD: date_range
                        }
                    }
                }
            
            # Migration statistics
            processed_count = 0
            failed_count = 0
            batch_count = 0
            start_time = time.time()
            
            # Process data in batches
            current_batch = []
            current_partition = None
            
            for record in self.stream_elasticsearch_data(query):
                # Check memory usage
                if not self.memory_monitor.check_memory():
                    # Write current batch if memory is high
                    if current_batch:
                        self._write_batch(current_batch, current_partition)
                        current_batch = []
                
                # Get partition for this record
                partition_path = self.date_partitioner.get_partition_path(record)
                
                # If partition changed, write current batch
                if current_partition and current_partition != partition_path:
                    if current_batch:
                        self._write_batch(current_batch, current_partition)
                        current_batch = []
                
                current_partition = partition_path
                current_batch.append(record)
                
                # Write batch when it reaches the target size
                if len(current_batch) >= self.memory_monitor.get_batch_size():
                    if self._write_batch(current_batch, current_partition):
                        processed_count += len(current_batch)
                        batch_count += 1
                    else:
                        failed_count += len(current_batch)
                    
                    current_batch = []
                
                # Progress logging
                if processed_count % 10000 == 0:
                    elapsed = time.time() - start_time
                    rate = processed_count / elapsed if elapsed > 0 else 0
                    logging.info(f"Processed {processed_count:,} records ({rate:.1f} records/sec)")
            
            # Write remaining batch
            if current_batch:
                if self._write_batch(current_batch, current_partition):
                    processed_count += len(current_batch)
                    batch_count += 1
                else:
                    failed_count += len(current_batch)
            
            # Final statistics
            elapsed = time.time() - start_time
            logging.info(f"Migration completed!")
            logging.info(f"Total processed: {processed_count:,}")
            logging.info(f"Total failed: {failed_count:,}")
            logging.info(f"Total batches: {batch_count}")
            logging.info(f"Total time: {elapsed:.2f} seconds")
            logging.info(f"Average rate: {processed_count/elapsed:.1f} records/sec")
            
        except Exception as e:
            logging.error(f"Migration failed: {e}")
            raise
    
    def _write_batch(self, batch: list, partition_path: str) -> bool:
        """Write a batch of records to HDFS with retry logic"""
        for attempt in range(self.config.RETRY_ATTEMPTS):
            try:
                if self.write_to_hdfs(batch, partition_path):
                    return True
            except Exception as e:
                logging.warning(f"Attempt {attempt + 1} failed: {e}")
                if attempt < self.config.RETRY_ATTEMPTS - 1:
                    time.sleep(self.config.RETRY_DELAY)
        
        logging.error(f"Failed to write batch after {self.config.RETRY_ATTEMPTS} attempts")
        return False

def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(description='Migrate ELK data to Hadoop HDFS')
    parser.add_argument('--start-date', help='Start date for migration (YYYY-MM-DD)')
    parser.add_argument('--end-date', help='End date for migration (YYYY-MM-DD)')
    parser.add_argument('--batch-size', type=int, help='Batch size for processing')
    parser.add_argument('--max-memory', type=int, help='Maximum memory usage in MB')
    parser.add_argument('--partition-granularity', choices=['daily', 'monthly', 'yearly'], 
                       help='Date partitioning granularity')
    
    args = parser.parse_args()
    
    # Override config with command line arguments
    if args.batch_size:
        Config.BATCH_SIZE = args.batch_size
    if args.max_memory:
        Config.MAX_MEMORY_MB = args.max_memory
    if args.partition_granularity:
        Config.PARTITION_GRANULARITY = args.partition_granularity
    
    # Create migrator and run migration
    try:
        migrator = ELKToHadoopMigrator(Config())
        migrator.migrate_data(args.start_date, args.end_date)
    except Exception as e:
        logging.error(f"Migration failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
