#!/usr/bin/env python3
"""
Migration Validation Script
Validates data integrity and completeness after ELK to Hadoop migration
"""

import os
import sys
import json
import logging
from datetime import datetime
from typing import Dict, Any, List
import argparse

# Elasticsearch imports
from elasticsearch import Elasticsearch

# Hadoop/HDFS imports
import hdfs3
from hdfs3 import HDFileSystem

class MigrationValidator:
    """Validate migrated data integrity and completeness"""
    
    def __init__(self, es_host: str, es_port: int, hdfs_host: str, hdfs_port: int, 
                 es_index: str, hdfs_path: str):
        self.es_host = es_host
        self.es_port = es_port
        self.hdfs_host = hdfs_host
        self.hdfs_port = hdfs_port
        self.es_index = es_index
        self.hdfs_path = hdfs_path
        
        # Initialize connections
        self.es_client = self._init_elasticsearch()
        self.hdfs_client = self._init_hdfs()
        
        # Setup logging
        self._setup_logging()
    
    def _init_elasticsearch(self) -> Elasticsearch:
        """Initialize Elasticsearch client"""
        try:
            client = Elasticsearch([{'host': self.es_host, 'port': self.es_port}])
            if not client.ping():
                raise ConnectionError("Cannot connect to Elasticsearch")
            logging.info(f"Connected to Elasticsearch at {self.es_host}:{self.es_port}")
            return client
        except Exception as e:
            logging.error(f"Failed to connect to Elasticsearch: {e}")
            raise
    
    def _init_hdfs(self) -> HDFileSystem:
        """Initialize HDFS client"""
        try:
            client = HDFileSystem(host=self.hdfs_host, port=self.hdfs_port)
            if not client.exists('/'):
                raise ConnectionError("Cannot connect to HDFS")
            logging.info(f"Connected to HDFS at {self.hdfs_host}:{self.hdfs_port}")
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
                logging.FileHandler('migration_validation.log'),
                logging.StreamHandler(sys.stdout)
            ]
        )
    
    def get_elasticsearch_count(self) -> int:
        """Get total document count from Elasticsearch"""
        try:
            result = self.es_client.count(index=self.es_index)
            count = result['count']
            logging.info(f"Elasticsearch document count: {count:,}")
            return count
        except Exception as e:
            logging.error(f"Failed to get Elasticsearch count: {e}")
            return 0
    
    def get_hdfs_count(self) -> int:
        """Get total record count from HDFS"""
        try:
            total_count = 0
            if not self.hdfs_client.exists(self.hdfs_path):
                logging.warning(f"HDFS path {self.hdfs_path} does not exist")
                return 0
            
            # Walk through all files in the HDFS path
            for root, dirs, files in self.hdfs_client.walk(self.hdfs_path):
                for file in files:
                    if file.endswith('.json'):
                        file_path = os.path.join(root, file)
                        try:
                            with self.hdfs_client.open(file_path, 'r') as f:
                                # Count lines in JSON file
                                file_count = sum(1 for line in f)
                                total_count += file_count
                                logging.debug(f"File {file_path}: {file_count} records")
                        except Exception as e:
                            logging.warning(f"Error reading file {file_path}: {e}")
            
            logging.info(f"HDFS record count: {total_count:,}")
            return total_count
        except Exception as e:
            logging.error(f"Failed to get HDFS count: {e}")
            return 0
    
    def validate_data_integrity(self, sample_size: int = 1000) -> bool:
        """Validate data integrity by comparing sample records"""
        try:
            logging.info(f"Validating data integrity with sample size: {sample_size}")
            
            # Get sample from Elasticsearch
            es_sample = self._get_elasticsearch_sample(sample_size)
            if not es_sample:
                logging.error("Failed to get Elasticsearch sample")
                return False
            
            # Get sample from HDFS
            hdfs_sample = self._get_hdfs_sample(sample_size)
            if not hdfs_sample:
                logging.error("Failed to get HDFS sample")
                return False
            
            # Compare samples
            es_ids = {record.get('id') for record in es_sample if record.get('id')}
            hdfs_ids = {record.get('id') for record in hdfs_sample if record.get('id')}
            
            # Check for common IDs
            common_ids = es_ids.intersection(hdfs_ids)
            es_only = es_ids - hdfs_ids
            hdfs_only = hdfs_ids - es_ids
            
            logging.info(f"Common IDs: {len(common_ids)}")
            logging.info(f"ES only IDs: {len(es_only)}")
            logging.info(f"HDFS only IDs: {len(hdfs_only)}")
            
            # Validate a few common records
            validation_passed = True
            for record_id in list(common_ids)[:10]:  # Check first 10 common records
                es_record = next((r for r in es_sample if r.get('id') == record_id), None)
                hdfs_record = next((r for r in hdfs_sample if r.get('id') == record_id), None)
                
                if es_record and hdfs_record:
                    if not self._compare_records(es_record, hdfs_record):
                        logging.error(f"Record {record_id} validation failed")
                        validation_passed = False
                    else:
                        logging.debug(f"Record {record_id} validation passed")
            
            return validation_passed
            
        except Exception as e:
            logging.error(f"Data integrity validation failed: {e}")
            return False
    
    def _get_elasticsearch_sample(self, size: int) -> List[Dict[str, Any]]:
        """Get sample records from Elasticsearch"""
        try:
            query = {
                "query": {"match_all": {}},
                "size": size
            }
            result = self.es_client.search(index=self.es_index, body=query)
            return [hit['_source'] for hit in result['hits']['hits']]
        except Exception as e:
            logging.error(f"Failed to get Elasticsearch sample: {e}")
            return []
    
    def _get_hdfs_sample(self, size: int) -> List[Dict[str, Any]]:
        """Get sample records from HDFS"""
        try:
            sample_records = []
            if not self.hdfs_client.exists(self.hdfs_path):
                return []
            
            # Walk through files and collect records
            for root, dirs, files in self.hdfs_client.walk(self.hdfs_path):
                for file in files:
                    if file.endswith('.json') and len(sample_records) < size:
                        file_path = os.path.join(root, file)
                        try:
                            with self.hdfs_client.open(file_path, 'r') as f:
                                for line in f:
                                    if len(sample_records) >= size:
                                        break
                                    try:
                                        record = json.loads(line.strip())
                                        sample_records.append(record)
                                    except json.JSONDecodeError:
                                        continue
                        except Exception as e:
                            logging.warning(f"Error reading file {file_path}: {e}")
            
            return sample_records
        except Exception as e:
            logging.error(f"Failed to get HDFS sample: {e}")
            return []
    
    def _compare_records(self, es_record: Dict[str, Any], hdfs_record: Dict[str, Any]) -> bool:
        """Compare two records for equality"""
        try:
            # Remove metadata fields that might differ
            es_clean = {k: v for k, v in es_record.items() if not k.startswith('_')}
            hdfs_clean = {k: v for k, v in hdfs_record.items() if not k.startswith('_')}
            
            # Compare key fields
            key_fields = ['id', 'timestamp', 'user_id', 'decision_type', 'amount', 'status']
            for field in key_fields:
                if field in es_clean and field in hdfs_clean:
                    if es_clean[field] != hdfs_clean[field]:
                        logging.debug(f"Field {field} differs: ES={es_clean[field]}, HDFS={hdfs_clean[field]}")
                        return False
            
            return True
        except Exception as e:
            logging.error(f"Error comparing records: {e}")
            return False
    
    def validate_partitioning(self) -> bool:
        """Validate that data is properly partitioned by date"""
        try:
            logging.info("Validating date partitioning...")
            
            if not self.hdfs_client.exists(self.hdfs_path):
                logging.error(f"HDFS path {self.hdfs_path} does not exist")
                return False
            
            # Check partition structure
            partitions_found = set()
            for root, dirs, files in self.hdfs_client.walk(self.hdfs_path):
                if 'year=' in root and 'month=' in root:
                    partitions_found.add(root)
            
            logging.info(f"Found {len(partitions_found)} partitions")
            for partition in sorted(partitions_found):
                logging.info(f"  {partition}")
            
            return len(partitions_found) > 0
            
        except Exception as e:
            logging.error(f"Partition validation failed: {e}")
            return False
    
    def run_full_validation(self) -> bool:
        """Run complete validation suite"""
        try:
            logging.info("Starting full migration validation...")
            
            # Count validation
            es_count = self.get_elasticsearch_count()
            hdfs_count = self.get_hdfs_count()
            
            if es_count == 0:
                logging.error("No data found in Elasticsearch")
                return False
            
            if hdfs_count == 0:
                logging.error("No data found in HDFS")
                return False
            
            # Count comparison
            count_match = es_count == hdfs_count
            logging.info(f"Count validation: {'PASSED' if count_match else 'FAILED'}")
            logging.info(f"  Elasticsearch: {es_count:,}")
            logging.info(f"  HDFS: {hdfs_count:,}")
            logging.info(f"  Difference: {abs(es_count - hdfs_count):,}")
            
            # Data integrity validation
            integrity_passed = self.validate_data_integrity()
            logging.info(f"Data integrity validation: {'PASSED' if integrity_passed else 'FAILED'}")
            
            # Partitioning validation
            partitioning_passed = self.validate_partitioning()
            logging.info(f"Partitioning validation: {'PASSED' if partitioning_passed else 'FAILED'}")
            
            # Overall result
            overall_passed = count_match and integrity_passed and partitioning_passed
            logging.info(f"Overall validation: {'PASSED' if overall_passed else 'FAILED'}")
            
            return overall_passed
            
        except Exception as e:
            logging.error(f"Full validation failed: {e}")
            return False

def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(description='Validate ELK to Hadoop migration')
    parser.add_argument('--es-host', default='localhost', help='Elasticsearch host')
    parser.add_argument('--es-port', type=int, default=9200, help='Elasticsearch port')
    parser.add_argument('--hdfs-host', default='localhost', help='HDFS host')
    parser.add_argument('--hdfs-port', type=int, default=9000, help='HDFS port')
    parser.add_argument('--es-index', default='audit_data', help='Elasticsearch index')
    parser.add_argument('--hdfs-path', default='/audit_data', help='HDFS path')
    parser.add_argument('--sample-size', type=int, default=1000, help='Sample size for validation')
    
    args = parser.parse_args()
    
    # Create validator and run validation
    try:
        validator = MigrationValidator(
            es_host=args.es_host,
            es_port=args.es_port,
            hdfs_host=args.hdfs_host,
            hdfs_port=args.hdfs_port,
            es_index=args.es_index,
            hdfs_path=args.hdfs_path
        )
        
        success = validator.run_full_validation()
        sys.exit(0 if success else 1)
        
    except Exception as e:
        logging.error(f"Validation failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
