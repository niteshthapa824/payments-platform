@echo off
REM Windows Batch Script - WORKING VERSION
REM Payments Data Platform Startup Script

echo Starting Payments Data Platform...
echo =====================================

echo Building and starting services...
docker-compose up -d zookeeper kafka postgres spark-master spark-worker

echo Waiting for core services...
timeout /t 30 /nobreak >nul

echo Setting up Kafka topics...
docker exec payments-kafka python /app/kafka_topics.py

echo Setting up PostgreSQL schema...
docker exec payments-postgres psql -U payments_user -d payments_warehouse -f /docker-entrypoint-initdb.d/init.sql

echo Starting data pipeline services...
docker-compose up -d airflow-webserver airflow-scheduler

echo Waiting for Airflow...
timeout /t 20 /nobreak >nul

echo Starting Kafka producer...
docker-compose up -d kafka-producer

echo Starting Spark streaming job...
docker exec payments-spark-master bash -c "cd /opt/spark/work/streaming && python bronze_processor.py"

echo.
echo All services started successfully!
echo.
echo Access Points:
echo    Kafka (external): localhost:9092
echo    PostgreSQL: localhost:5432
echo    Spark Master UI: http://localhost:8080
echo    Airflow UI: http://localhost:8081
echo.
echo Useful Commands:
echo    View logs: docker-compose logs -f [service_name]
echo    Stop all: docker-compose down
echo    Restart service: docker-compose restart [service_name]
echo.
echo Payments Data Platform is ready!
echo    Check the Airflow UI for DAG status and reports.
echo.
pause
