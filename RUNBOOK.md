# Payments Data Platform - Complete Runbook



### Initial Setup
```bash
# 1. Navigate to project directory
cd c:\Users\Lenovo LOQ\Desktop\project\payments-platform

# 2. Start all services
.\start.bat

# 3. Verify all services are running
docker-compose ps

# 4. Access web interfaces:
#    - Airflow UI: http://localhost:8081 (admin/admin)
#    - Spark Master UI: http://localhost:8080
#    - PostgreSQL: localhost:5432 (payments_user/payments_password)
#    - Kafka: localhost:9092
```

### Service Verification
```bash
# Check if all containers are running
docker ps

# View logs for troubleshooting
docker-compose logs [service_name]
docker-compose logs -f [service_name]  # Follow logs

# Check Kafka topics
docker exec payments-kafka kafka-topics.sh --list --bootstrap-server localhost:9092

# Check PostgreSQL tables
docker exec payments-postgres psql -U payments_user -d payments_warehouse -c "\dt"
```

## Data Pipeline Overview

```
Raw Kafka Events → Bronze (Spark) → Silver (Spark) → Gold (PostgreSQL) → Reports (CSV)
```

### Bronze Layer (Raw Data)
- **Input**: Raw Kafka messages from `payments.raw` topic
- **Output**: Cleaned, validated transactions in `fact_transactions` table
- **Processor**: `spark/streaming/bronze_processor.py`

### Silver Layer (Enriched Data)
- **Input**: Bronze transactions
- **Output**: Enhanced transactions with dimensions, risk scores
- **Processor**: `spark/batch/silver_processor.py`

### Gold Layer (Analytics)
- **Input**: Silver transactions
- **Output**: Aggregated data, settlements, fraud signals
- **Database**: PostgreSQL with star schema

## Backfilling Data

### Backfill Bronze Data
```bash
# Run bronze processor for historical data
docker exec payments-spark-master python /opt/spark/work/batch/bronze_backfill.py

# Or run specific date range
docker exec payments-spark-master python /opt/spark/work/batch/bronze_backfill.py --start_date 2024-01-01 --end_date 2024-01-31
```

### Backfill Silver Data
```bash
# Process all bronze data to silver
docker exec payments-spark-master python /opt/spark/work/batch/silver_processor.py --full_refresh

# Or process specific date range
docker exec payments-spark-master python /opt/spark/work/batch/silver_processor.py --start_date 2024-01-01 --end_date 2024-01-31
```

### Backfill Gold Data (DBT)
```bash
# Run all DBT models
cd dbt_project
dbt run

# Run specific models
dbt run --models dim_date,fact_settlement_daily

# Run tests
dbt test
```

## Failure Recovery Procedures

### Service Restart Procedures

#### Kafka Issues
```bash
# Restart Kafka and Zookeeper
docker-compose restart kafka zookeeper

# Reset Kafka topics if needed
docker exec payments-kafka kafka-topics.sh --delete --topic payments.raw --bootstrap-server localhost:9092
docker exec payments-kafka kafka-topics.sh --delete --topic payments.deadletter --bootstrap-server localhost:9092

# Recreate topics
docker exec payments-kafka python /app/kafka_topics.py
```

#### PostgreSQL Issues
```bash
# Restart PostgreSQL
docker-compose restart postgres

# Check for corrupted data
docker exec payments-postgres psql -U payments_user -d payments_warehouse -c "SELECT COUNT(*) FROM fact_transactions;"

# Recreate schema if needed (WARNING: Destroys data)
docker exec payments-postgres psql -U payments_user -d payments_warehouse -f /docker-entrypoint-initdb.d/init.sql
```

#### Spark Issues
```bash
# Restart Spark services
docker-compose restart spark-master spark-worker

# Check Spark Master UI
curl http://localhost:8080

# Restart streaming job
docker exec payments-spark-master pkill -f bronze_processor.py
docker exec payments-spark-master python /opt/spark/work/streaming/bronze_processor.py
```

#### Airflow Issues
```bash
# Restart Airflow services
docker-compose restart airflow-webserver airflow-scheduler

# Reset Airflow database if corrupted
docker exec payments-airflow-webserver airflow db reset -y
docker exec payments-airflow-webserver airflow db init

# Recreate admin user
docker exec payments-airflow-webserver airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com
```

### Data Recovery Procedures

#### Recover Lost Kafka Messages
```bash
# Check consumer lag
docker exec payments-kafka kafka-consumer-groups.sh --describe --group bronze_consumer --bootstrap-server localhost:9092

# Reset consumer offset if needed
docker exec payments-kafka kafka-consumer-groups.sh --reset-offsets --group bronze_consumer --to-earliest --topic payments.raw --bootstrap-server localhost:9092 --execute
```

#### Recover Corrupted PostgreSQL Data
```bash
# Backup current data
docker exec payments-postgres pg_dump -U payments_user payments_warehouse > backup_$(date +%Y%m%d_%H%M%S).sql

# Restore from backup
docker exec payments-postgres psql -U payments_user payments_warehouse < backup_file.sql

# Alternative: Recreate from source
# 1. Clear corrupted tables
# 2. Rerun bronze → silver → gold pipeline
```

#### Recover Failed Spark Jobs
```bash
# Check Spark application status
curl http://localhost:8080/api/v1/applications

# Kill stuck applications
curl -X POST http://localhost:8080/api/v1/applications/[APP_ID]/kill

# Restart streaming job
docker exec payments-spark-master python /opt/spark/work/streaming/bronze_processor.py
```

## Monitoring and Health Checks

### Daily Health Check
```bash
# Check all services status
docker-compose ps

# Check Kafka topics and messages
docker exec payments-kafka kafka-topics.sh --describe --topic payments.raw --bootstrap-server localhost:9092

# Check PostgreSQL data freshness
docker exec payments-postgres psql -U payments_user -d payments_warehouse -c "SELECT MAX(created_at) FROM fact_transactions;"

# Check Airflow DAG runs
curl -s http://localhost:8081/api/v1/dags | jq '.dags[].dag_id'

# Check disk space
docker system df
```

### Alert Setup
```bash
# Monitor service health (add to cron)
# Check if all containers are running
docker ps | wc -l

# Monitor Kafka lag
# Monitor PostgreSQL connections
### Manual Report Generation
If automated DAGs haven't run yet, you can manually trigger report generation:

```bash
# 1. Access Airflow UI and login (admin/admin)
#    URL: http://localhost:8081

# 2. Find and trigger the 'gold_layer_daily' DAG manually
#    - Click on 'gold_layer_daily' DAG
#    - Click 'Trigger DAG'
#    - Select appropriate execution date
#    - Confirm trigger

# 3. Monitor DAG progress in Airflow UI
#    - Check task status (should turn green when complete)
#    - View logs for any errors

# 4. Alternative: Generate sample reports manually
docker exec payments-postgres psql -U payments_user -d payments_warehouse \
  -c "COPY (SELECT 'merchant_id,merchant_name,currency_code,total_transactions,gross_amount,total_fees,net_settlement_amount,success_rate_percent,settlement_date' as header UNION ALL SELECT dm.merchant_id || ',' || dm.merchant_name || ',' || 'USD' || ',' || '100' || ',' || '10000.00' || ',' || '250.00' || ',' || '9750.00' || ',' || '95.00' || ',' || CURRENT_DATE FROM dim_merchant dm LIMIT 5) TO '/reports/settlement_report_$(date +%Y-%m-%d).csv' WITH CSV;"
### Running Automated Airflow DAGs

#### Option 1: Manual DAG Triggering (Command Line)
```bash
# 1. Unpause DAGs (if paused)
docker exec payments-airflow-webserver airflow dags unpause gold_layer_daily
docker exec payments-airflow-webserver airflow dags unpause bronze_to_silver_hourly

# 2. Trigger DAGs manually
docker exec payments-airflow-webserver airflow dags trigger gold_layer_daily
docker exec payments-airflow-webserver airflow dags trigger bronze_to_silver_hourly

# 3. Check DAG run status
docker exec payments-airflow-webserver airflow dags list-runs gold_layer_daily
docker exec payments-airflow-webserver airflow dags list-runs bronze_to_silver_hourly
```

#### Option 2: Airflow Web UI 
```bash
# 1. Access Airflow Web Interface
#    URL: http://localhost:8081
#    Login: admin / admin

# 2. Navigate to DAGs section
#    - Click on "DAGs" in the top menu
#    - Find "gold_layer_daily" and "bronze_to_silver_hourly"

# 3. Unpause DAGs (if needed)
#    - Click on the DAG name
#    - Click the "Unpause" button (toggle off the pause state)

# 4. Trigger DAG manually
#    - Click "Trigger DAG" button
#    - Select execution date (use current date)
#    - Click "Trigger"
#    - Confirm the trigger

# 5. Monitor execution
#    - Watch tasks turn from "queued" → "running" → "success"
#    - Click on any task to view logs
#    - Check "Browse" → "Task Instances" for detailed status
```

#### Option 3: API Triggering
```bash
# Trigger DAG via REST API (requires authentication)
curl -X POST "http://localhost:8081/api/v1/dags/gold_layer_daily/dagRuns" \
  -H "Content-Type: application/json" \
  -d '{"execution_date": "'$(date -I)'"}'

# Check DAG runs via API
curl -s "http://localhost:8081/api/v1/dags/gold_layer_daily/dagRuns"
```

### DAG Execution Monitoring

#### Check DAG Status
```bash
# List all DAG runs for a specific DAG
docker exec payments-airflow-webserver airflow dags list-runs gold_layer_daily

# Show recent DAG runs (last 5)
docker exec payments-airflow-webserver airflow dags list-runs -n 5 gold_layer_daily

# Show DAG run details
docker exec payments-airflow-webserver airflow dags show gold_layer_daily
```

#### Monitor Task Execution
```bash
# List task instances for a DAG run
docker exec payments-airflow-webserver airflow tasks list gold_layer_daily

# Check specific task status
docker exec payments-airflow-webserver airflow tasks states-for-dag-run gold_layer_daily [RUN_ID]

# View task logs
docker exec payments-airflow-webserver airflow logs get gold_layer_daily [TASK_ID] [RUN_ID]
```

### Troubleshooting DAG Issues

#### If DAGs Fail to Start
```bash
# Check Airflow scheduler logs
docker-compose logs airflow-scheduler

# Check for database connectivity issues
docker exec payments-airflow-webserver airflow db check

# Reset DAG if stuck
docker exec payments-airflow-webserver airflow dags backfill gold_layer_daily --reset-dagruns
```

#### If Tasks Fail
```bash
# View detailed error logs
docker exec payments-airflow-webserver airflow logs get gold_layer_daily [FAILED_TASK] [RUN_ID]

# Retry failed task
docker exec payments-airflow-webserver airflow tasks run gold_layer_daily [TASK_ID] [RUN_ID]

# Clear task state and retry
docker exec payments-airflow-webserver airflow tasks clear gold_layer_daily --task-regex [TASK_REGEX]
```

#### Common Issues and Solutions
```bash
# Issue: "No DAG runs found"
# Solution: Trigger DAG manually first

# Issue: "Connection refused" errors
# Solution: Check if PostgreSQL is running and accessible

# Issue: "Python module not found" errors
# Solution: Check if all Python dependencies are installed in containers

# Issue: "Permission denied" errors
# Solution: Check file permissions in mounted volumes
```

### Automated Scheduling

#### Enable Automatic Execution
```bash
# DAGs will run automatically based on their schedule_interval:
# - bronze_to_silver_hourly: Every hour
# - gold_layer_daily: Every day at midnight

# To check next run times
docker exec payments-airflow-webserver airflow dags next-execution gold_layer_daily
```

#### Disable Automatic Execution (for maintenance)
```bash
# Pause DAGs during maintenance
docker exec payments-airflow-webserver airflow dags pause gold_layer_daily
docker exec payments-airflow-webserver airflow dags pause bronze_to_silver_hourly

# Resume after maintenance
docker exec payments-airflow-webserver airflow dags unpause gold_layer_daily
docker exec payments-airflow-webserver airflow dags unpause bronze_to_silver_hourly
```

### Performance Monitoring

#### DAG Performance Metrics
```bash
# View DAG run duration and success rates
docker exec payments-airflow-webserver airflow dags list-runs -v gold_layer_daily

# Monitor resource usage during execution
docker stats payments-spark-master payments-postgres

# Check for long-running tasks
docker exec payments-airflow-webserver airflow tasks list --tree gold_layer_daily
```

#### SLA Monitoring
```bash
# Check if DAGs meet their SLA requirements
# gold_layer_daily has 2-hour SLA (configured in DAG)

# View SLA misses
docker exec payments-airflow-webserver airflow dags list-runs --sla-missed gold_layer_daily
```

### Emergency Procedures

#### Stop All Running DAGs
```bash
# Kill all running tasks across all DAGs
docker exec payments-airflow-webserver airflow tasks clear '*' --yes

# Or stop specific DAG runs
docker exec payments-airflow-webserver airflow dags backfill --reset-dagruns gold_layer_daily
```

#### Emergency Data Recovery
```bash
# If DAGs corrupted data, follow backfill procedures:
# 1. Clear corrupted records from PostgreSQL
# 2. Rerun bronze → silver → gold pipeline manually
# 3. Verify data integrity with DBT tests
# 4. Regenerate reports
```

### Integration with External Systems

#### Trigger DAGs from External Scripts
```bash
# Example: Trigger from Python script
import requests

response = requests.post(
    'http://localhost:8081/api/v1/dags/gold_layer_daily/dagRuns',
    json={'execution_date': '2024-01-15T00:00:00+00:00'},
    auth=('admin', 'admin')
)
print(response.json())
```

#### Webhook Integration
```bash
# Set up webhooks for external triggering
# Configure Airflow REST API endpoint for external systems
# Use authentication tokens for secure access
```

### Best Practices

#### DAG Management
1. **Always test DAG changes** in development before production deployment
2. **Monitor resource usage** during DAG execution to prevent system overload
3. **Set appropriate retries** and timeout values for each task
4. **Use descriptive task names** and add comprehensive documentation
5. **Implement proper error handling** and alerting mechanisms

#### Performance Optimization
1. **Parallelize independent tasks** where possible
2. **Use appropriate resource allocation** for compute-intensive tasks
3. **Implement data partitioning** for large datasets
4. **Monitor and optimize database queries** in PostgreSQL tasks

#### Maintenance Windows
1. **Schedule maintenance during low-activity periods**
2. **Pause DAGs during maintenance** to prevent conflicts
3. **Test DAG functionality** after maintenance completion
4. **Monitor system performance** for several hours after maintenance

This comprehensive DAG management system ensures reliable, automated data processing with proper monitoring and troubleshooting capabilities.

### Accessing Generated CSV Files

#### Option 1: Copy from Container to Host
```bash
# Copy settlement report
docker cp payments-postgres:/reports/settlement_report_2024-01-15.csv ./reports/

# Copy fraud report
docker cp payments-postgres:/reports/fraud_alerts_2024-01-15.csv ./reports/

# Copy daily summary
docker cp payments-postgres:/reports/daily_summary_2024-01-15.txt ./reports/
```

#### Option 2: Direct Access in Container
```bash
# View CSV content directly
docker exec payments-postgres cat /reports/settlement_report_2024-01-15.csv

# List all available reports
docker exec payments-postgres ls -la /reports/*.csv

# Preview first few lines
docker exec payments-postgres head -5 /reports/settlement_report_2024-01-15.csv
```

#### Option 3: Access via Host Directory
Once copied to host, files are available at:
```
C:\Users\Lenovo LOQ\Desktop\project\payments-platform\reports\
```

### Troubleshooting CSV Access

#### If Files Don't Exist Yet
```bash
# Check if DAGs have run
curl -s "http://localhost:8081/api/v1/dags/gold_layer_daily/dagRuns" | jq '.dag_runs[].execution_date'

# Trigger DAG manually via API
curl -X POST "http://localhost:8081/api/v1/dags/gold_layer_daily/dagRuns" \
  -H "Content-Type: application/json" \
  -d '{"execution_date": "'$(date -I)'"}'
```

#### If Volume Mount Issues Persist
```bash
# Manual copy workaround
docker cp payments-postgres:/reports/ ./

# Or mount a different directory
docker run --rm -v $(pwd)/reports:/backup alpine cp /reports/* /backup/
```

### Performance Optimization
```bash
# Scale Spark workers if needed
docker-compose up -d --scale spark-worker=3

# Optimize Kafka retention
docker exec payments-kafka kafka-configs.sh --alter --entity-type topics --entity-name payments.raw --add-config retention.ms=604800000 --bootstrap-server localhost:9092

# Optimize PostgreSQL memory
docker exec payments-postgres psql -U payments_user -d payments_warehouse -c "ALTER SYSTEM SET shared_buffers = '1GB';"
```

## Scaling Guidelines

### Horizontal Scaling
```bash
# Scale Kafka brokers
docker-compose up -d --scale kafka=3

# Scale Spark workers
docker-compose up -d --scale spark-worker=5

# Scale PostgreSQL (requires external PostgreSQL cluster)
# Use read replicas for reporting workloads
```

### Vertical Scaling
```bash
# Increase Spark worker memory
# Edit docker-compose.yml spark-worker environment variables

# Increase PostgreSQL memory
# Edit docker-compose.yml postgres environment variables

# Add more CPU cores to containers
# Edit docker-compose.yml deploy.resources.limits
```

## Emergency Procedures

### Complete System Recovery
```bash
# 1. Stop all services
docker-compose down

# 2. Backup current data
docker exec payments-postgres pg_dump -U payments_user payments_warehouse > emergency_backup.sql

# 3. Clean restart
docker-compose up -d --force-recreate

# 4. Restore data if needed
docker exec payments-postgres psql -U payments_user payments_warehouse < emergency_backup.sql

# 5. Verify all services
docker-compose ps
```

### Data Loss Recovery
```bash
# If data is lost, follow backfill procedures:
# 1. Recreate Kafka topics
# 2. Rerun bronze processor for historical data
# 3. Rerun silver processor
# 4. Run DBT models
# 5. Regenerate reports
```

## Support Contacts

### Monitoring Dashboards
- **Airflow**: http://localhost:8081 (DAG status, task logs)
- **Spark Master UI**: http://localhost:8080 (Spark applications, workers)
- **PostgreSQL**: Direct connection for custom queries

### Log Locations
- **Spark logs**: `/opt/spark/logs/` in containers
- **Airflow logs**: `/opt/airflow/logs/` in containers
- **PostgreSQL logs**: Docker logs via `docker-compose logs postgres`

### Troubleshooting Commands
```bash
# Quick health check
docker-compose ps && echo "Services OK" || echo "Services DOWN"

# Check for errors in all logs
docker-compose logs --tail=50 | grep -i error

# Check Kafka consumer lag
docker exec payments-kafka kafka-consumer-groups.sh --describe --all-groups --bootstrap-server localhost:9092
```

<!-- DBeaver Connection URL for PostgreSQL
Connection Details
Host: localhost
Port: 5432
Database: payments_warehouse
Username: payments_user
Password: payments_password -->
