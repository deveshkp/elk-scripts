#!/usr/bin/env python3
"""
Connection Test Script
Test connections to Elasticsearch and HDFS before running migration
"""

import os
import sys
import logging
from elasticsearch import Elasticsearch
import hdfs3
from hdfs3 import HDFileSystem

def test_elasticsearch_connection(host: str, port: int, username: str = None, password: str = None):
    """Test Elasticsearch connection"""
    try:
        print(f"Testing Elasticsearch connection to {host}:{port}...")
        
        es_config = {
            'hosts': [{'host': host, 'port': port}],
            'timeout': 30
        }
        
        if username and password:
            es_config['http_auth'] = (username, password)
        
        client = Elasticsearch(**es_config)
        
        # Test ping
        if not client.ping():
            print("❌ Elasticsearch ping failed")
            return False
        
        # Test cluster info
        info = client.info()
        print(f"✅ Elasticsearch connected successfully")
        print(f"   Cluster: {info['cluster_name']}")
        print(f"   Version: {info['version']['number']}")
        
        return True
        
    except Exception as e:
        print(f"❌ Elasticsearch connection failed: {e}")
        return False

def test_hdfs_connection(host: str, port: int):
    """Test HDFS connection"""
    try:
        print(f"Testing HDFS connection to {host}:{port}...")
        
        client = HDFileSystem(host=host, port=port)
        
        # Test root access
        if not client.exists('/'):
            print("❌ HDFS root access failed")
            return False
        
        # Test write access
        test_path = '/tmp/elk_migration_test'
        try:
            with client.open(test_path, 'wb') as f:
                f.write(b'test')
            
            if client.exists(test_path):
                client.rm(test_path)
                print("✅ HDFS connected successfully")
                print(f"   Host: {host}")
                print(f"   Port: {port}")
                return True
            else:
                print("❌ HDFS write test failed")
                return False
                
        except Exception as e:
            print(f"❌ HDFS write test failed: {e}")
            return False
        
    except Exception as e:
        print(f"❌ HDFS connection failed: {e}")
        return False

def test_elasticsearch_index(host: str, port: int, index: str, username: str = None, password: str = None):
    """Test Elasticsearch index access"""
    try:
        print(f"Testing Elasticsearch index '{index}'...")
        
        es_config = {
            'hosts': [{'host': host, 'port': port}],
            'timeout': 30
        }
        
        if username and password:
            es_config['http_auth'] = (username, password)
        
        client = Elasticsearch(**es_config)
        
        # Check if index exists
        if not client.indices.exists(index=index):
            print(f"❌ Index '{index}' does not exist")
            return False
        
        # Get index stats
        stats = client.indices.stats(index=index)
        doc_count = stats['indices'][index]['total']['docs']['count']
        
        print(f"✅ Index '{index}' accessible")
        print(f"   Document count: {doc_count:,}")
        
        return True
        
    except Exception as e:
        print(f"❌ Index access failed: {e}")
        return False

def main():
    """Main test function"""
    print("ELK to Hadoop Migration - Connection Test")
    print("=" * 50)
    
    # Get configuration from environment or use defaults
    es_host = os.getenv('ES_HOST', 'localhost')
    es_port = int(os.getenv('ES_PORT', '9200'))
    es_username = os.getenv('ES_USERNAME', '')
    es_password = os.getenv('ES_PASSWORD', '')
    es_index = os.getenv('ES_INDEX', 'audit_data')
    
    hdfs_host = os.getenv('HDFS_HOST', 'localhost')
    hdfs_port = int(os.getenv('HDFS_PORT', '9000'))
    
    print(f"Configuration:")
    print(f"  Elasticsearch: {es_host}:{es_port}")
    print(f"  HDFS: {hdfs_host}:{hdfs_port}")
    print(f"  Index: {es_index}")
    print()
    
    # Test connections
    es_ok = test_elasticsearch_connection(es_host, es_port, es_username, es_password)
    hdfs_ok = test_hdfs_connection(hdfs_host, hdfs_port)
    
    if es_ok:
        index_ok = test_elasticsearch_index(es_host, es_port, es_index, es_username, es_password)
    else:
        index_ok = False
    
    print()
    print("Test Results:")
    print("=" * 20)
    print(f"Elasticsearch: {'✅ PASS' if es_ok else '❌ FAIL'}")
    print(f"HDFS: {'✅ PASS' if hdfs_ok else '❌ FAIL'}")
    print(f"Index Access: {'✅ PASS' if index_ok else '❌ FAIL'}")
    
    if es_ok and hdfs_ok and index_ok:
        print("\n🎉 All tests passed! Ready for migration.")
        return 0
    else:
        print("\n❌ Some tests failed. Please fix the issues before running migration.")
        return 1

if __name__ == "__main__":
    sys.exit(main())
