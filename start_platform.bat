@echo off
echo 🚀 Starting Payments Platform...
echo.

echo ⏳ Waiting for services to be ready...
timeout /t 30 /nobreak >nul

echo 📝 Creating Kafka topics...
docker exec payments-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic payments.raw --partitions 3 --replication-factor 1 --if-not-exists
docker exec payments-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic payments.processed --partitions 3 --replication-factor 1 --if-not-exists
docker exec payments-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic payments.deadletter --partitions 1 --replication-factor 1 --if-not-exists

echo ✅ Kafka topics created

echo ⏳ Waiting for Spark to be ready...
timeout /t 20 /nobreak >nul

echo 🔄 Starting streaming processors...

echo Starting Bronze Processor...
start "Bronze Processor" cmd /k "docker exec payments-spark-master python3 /opt/spark/work/streaming/bronze_processor.py"

timeout /t 5 /nobreak >nul

echo Starting Report Generator...
start "Report Generator" cmd /k "docker exec payments-spark-master python3 /opt/spark/work/streaming/report_generator.py"

echo.
echo ✅ Streaming processors started!
echo.
echo 📊 Reports will be generated in:
echo   - /opt/spark/reports/settlement_reports/
echo   - /opt/spark/reports/fraud_alerts/
echo.
echo 🌐 Access points:
echo   - Spark Master UI: http://localhost:8080
echo   - Kafka: localhost:9092
echo   - PostgreSQL: localhost:5432
echo   - Airflow: http://localhost:8081
echo.
echo 📋 To check status:
echo   docker exec payments-spark-master ps aux
echo   docker exec payments-kafka kafka-topics --bootstrap-server localhost:9092 --list
echo.
echo 💾 To copy reports to host:
echo   docker cp payments-spark-master:/opt/spark/reports/ ./reports/
echo.
echo 🛑 To stop: Close the command windows or press Ctrl+C
echo.
pause
