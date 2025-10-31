#!/bin/bash
"""
Simple script to run the streaming processors in Docker
"""
echo "Starting Payments Platform Streaming Processors..."

# Start bronze processor in background
echo "Starting Bronze Processor..."
python3 /opt/spark/streaming/bronze_processor.py &
BRONZE_PID=$!

# Wait a moment
sleep 3

# Start report generator in background
echo "Starting Report Generator..."
python3 /opt/spark/streaming/report_generator.py &
REPORT_PID=$!

echo "Both processors started:"
echo "  Bronze Processor PID: $BRONZE_PID"
echo "  Report Generator PID: $REPORT_PID"
echo ""
echo "Reports will be generated in:"
echo "  - Settlement Reports: /opt/spark/reports/settlement_reports/"
echo "  - Fraud Alerts: /opt/spark/reports/fraud_alerts/"
echo ""
echo "To check if processors are running: ps aux | grep python3"
echo "To stop processors: kill $BRONZE_PID $REPORT_PID"
echo ""
echo "Press Ctrl+C to stop..."

# Wait for interrupt
trap "echo 'Stopping processors...'; kill $BRONZE_PID $REPORT_PID 2>/dev/null; exit 0" INT
wait
