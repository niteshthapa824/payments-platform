#!/bin/bash
# Startup script for Payments Platform
echo "🚀 Starting Payments Platform..."

# Wait for Kafka to be ready
echo "⏳ Waiting for Kafka to be ready..."
sleep 30

# Create Kafka topics if they don't exist
echo "📝 Creating Kafka topics..."
docker exec payments-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic payments.raw --partitions 3 --replication-factor 1 --if-not-exists
docker exec payments-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic payments.processed --partitions 3 --replication-factor 1 --if-not-exists
docker exec payments-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic payments.deadletter --partitions 1 --replication-factor 1 --if-not-exists

echo "✅ Kafka topics created"

# Wait for Spark to be ready
echo "⏳ Waiting for Spark to be ready..."
sleep 20

# Start the streaming processors in the background
echo "🔄 Starting streaming processors..."

# Start bronze processor
echo "Starting Bronze Processor..."
docker exec payments-spark-master python3 /opt/spark/work/streaming/bronze_processor.py &
BRONZE_PID=$!

# Wait a moment
sleep 5

# Start report generator
echo "Starting Report Generator..."
docker exec payments-spark-master python3 /opt/spark/work/streaming/report_generator.py &
REPORT_PID=$!

echo "✅ Streaming processors started:"
echo "  - Bronze Processor PID: $BRONZE_PID"
echo "  - Report Generator PID: $REPORT_PID"
echo ""
echo "📊 Reports will be generated in:"
echo "  - /opt/spark/reports/settlement_reports/"
echo "  - /opt/spark/reports/fraud_alerts/"
echo ""
echo "🌐 Access points:"
echo "  - Spark Master UI: http://localhost:8080"
echo "  - Kafka: localhost:9092"
echo "  - PostgreSQL: localhost:5432"
echo "  - Airflow: http://localhost:8081"
echo ""
echo "📋 To check status:"
echo "  docker exec payments-spark-master ps aux"
echo "  docker exec payments-kafka kafka-topics --bootstrap-server localhost:9092 --list"
echo ""
echo "💾 To copy reports to host:"
echo "  docker cp payments-spark-master:/opt/spark/reports/ ./reports/"
echo ""
echo "🛑 To stop: Press Ctrl+C"
echo ""

# Wait for interrupt
trap "echo '🛑 Stopping processors...'; kill $BRONZE_PID $REPORT_PID 2>/dev/null; exit 0" INT
wait
