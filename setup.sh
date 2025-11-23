#!/bin/bash

echo "=================================================="
echo "   Kafka Streams Demo - Setup Script"
echo "=================================================="
echo ""

# Check Java version
echo "Checking Java version..."
if command -v java &> /dev/null; then
    java_version=$(java -version 2>&1 | awk -F '"' '/version/ {print $2}' | cut -d. -f1)
    if [ "$java_version" -ge 17 ]; then
        echo "✓ Java $java_version detected"
    else
        echo "✗ Java 17 or higher required. Found Java $java_version"
        exit 1
    fi
else
    echo "✗ Java not found. Please install Java 17 or higher"
    exit 1
fi

# Check Docker
echo "Checking Docker..."
if command -v docker &> /dev/null; then
    echo "✓ Docker detected"
else
    echo "✗ Docker not found. Please install Docker"
    exit 1
fi

# Check Docker Compose
echo "Checking Docker Compose..."
if command -v docker-compose &> /dev/null || docker compose version &> /dev/null; then
    echo "✓ Docker Compose detected"
else
    echo "✗ Docker Compose not found. Please install Docker Compose"
    exit 1
fi

echo ""
echo "=================================================="
echo "   Starting Kafka Infrastructure"
echo "=================================================="
echo ""

# Start Kafka
docker-compose up -d

echo ""
echo "Waiting for Kafka to be ready..."
sleep 10

echo ""
echo "=================================================="
echo "   Setup Complete!"
echo "=================================================="
echo ""
echo "Next steps:"
echo ""
echo "1. Build the project:"
echo "   ./gradlew build"
echo ""
echo "2. Open 3 terminals and run:"
echo ""
echo "   Terminal 1 (Streams App):"
echo "   ./gradlew :kafka-streams-app:run"
echo ""
echo "   Terminal 2 (Consumer):"
echo "   ./gradlew :kafka-consumer:run"
echo ""
echo "   Terminal 3 (Producer):"
echo "   ./gradlew :kafka-producer:run"
echo ""
echo "3. View Kafka UI:"
echo "   http://localhost:8080"
echo ""
echo "=================================================="

