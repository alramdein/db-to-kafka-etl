#!/bin/bash

# Example script to run the data pipeline

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== Data Pipeline Example ===${NC}"

# Check if .env file exists
if [ ! -f .env ]; then
    echo -e "${RED}Error: .env file not found${NC}"
    echo "Please create a .env file with the required configuration"
    exit 1
fi

# Check if table name is provided
if [ -z "$1" ]; then
    echo -e "${RED}Error: Table name is required${NC}"
    echo "Usage: $0 <table_name>"
    echo "Example: $0 users"
    exit 1
fi

TABLE_NAME=$1

echo -e "${YELLOW}Building application...${NC}"
go build -o data-pipeline .

if [ $? -ne 0 ]; then
    echo -e "${RED}Build failed${NC}"
    exit 1
fi

echo -e "${GREEN}Build successful${NC}"
echo -e "${YELLOW}Starting data pipeline for table: $TABLE_NAME${NC}"

# Run the application
./data-pipeline -table "$TABLE_NAME"

if [ $? -eq 0 ]; then
    echo -e "${GREEN}Data pipeline completed successfully${NC}"
else
    echo -e "${RED}Data pipeline failed${NC}"
    exit 1
fi
