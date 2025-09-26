#!/bin/bash
# ELK to Hadoop Migration Deployment Script

set -e

echo "ELK to Hadoop Migration - Deployment Script"
echo "==========================================="

# Check if Python 3 is available
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 is required but not installed."
    exit 1
fi

echo "✅ Python 3 found: $(python3 --version)"

# Check if pip is available
if ! command -v pip3 &> /dev/null; then
    echo "❌ pip3 is required but not installed."
    exit 1
fi

echo "✅ pip3 found"

# Create virtual environment
echo "Creating virtual environment..."
python3 -m venv elk_migration_env
source elk_migration_env/bin/activate

echo "✅ Virtual environment created"

# Install dependencies
echo "Installing Python dependencies..."
pip install -r requirements.txt

echo "✅ Dependencies installed"

# Create configuration file if it doesn't exist
if [ ! -f .env ]; then
    echo "Creating configuration file..."
    cp config.env .env
    echo "✅ Configuration file created (.env)"
    echo "⚠️  Please edit .env with your actual configuration values"
else
    echo "✅ Configuration file already exists (.env)"
fi

# Make scripts executable
chmod +x elk_to_hadoop_migration.py
chmod +x validate_migration.py
chmod +x test_connections.py

echo "✅ Scripts made executable"

# Test connections
echo "Testing connections..."
python test_connections.py

echo ""
echo "Deployment completed successfully!"
echo ""
echo "Next steps:"
echo "1. Edit .env file with your actual configuration"
echo "2. Run: python test_connections.py (to verify connections)"
echo "3. Run: python elk_to_hadoop_migration.py (to start migration)"
echo "4. Run: python validate_migration.py (to validate results)"
echo ""
echo "For more information, see README.md"
