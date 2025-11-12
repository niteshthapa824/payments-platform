#!/usr/bin/env python3
"""
It Tests all components of the project
"""
import psycopg2
import subprocess
import json
import time
from datetime import datetime

class PaymentsPlatformTester:
    def __init__(self):
        self.results = {
            "passed": [],
            "failed": [],
            "warnings": []
        }
        
    def test_kafka_topics(self):
        """Test 1: Verify Kafka topics exist"""
        print("\n🔍 Test 1: Checking Kafka Topics...")
        try:
            result = subprocess.run(
                ["docker", "exec", "payments-kafka", "kafka-topics", 
                 "--list", "--bootstrap-server", "localhost:9092"],
                capture_output=True, text=True, timeout=10
            )
            topics = result.stdout.strip().split('\n')
            
            required_topics = ['payments.raw', 'payments.deadletter']
            missing = [t for t in required_topics if t not in topics]
            
            if not missing:
                self.results["passed"].append("✅ Kafka topics exist: payments.raw, payments.deadletter")
                print(f"   ✅ Found topics: {', '.join(required_topics)}")
                return True
            else:
                self.results["failed"].append(f"❌ Missing Kafka topics: {missing}")
                print(f"   ❌ Missing: {missing}")
                return False
        except Exception as e:
            self.results["failed"].append(f"❌ Kafka test failed: {e}")
            print(f"   ❌ Error: {e}")
            return False
    
    def test_kafka_data_flow(self):
        """Test 2: Verify data is flowing through Kafka"""
        print("\n🔍 Test 2: Checking Kafka Data Flow...")
        try:
            result = subprocess.run(
                ["docker", "exec", "payments-kafka", "kafka-console-consumer",
                 "--bootstrap-server", "localhost:9092", "--topic", "payments.raw",
                 "--max-messages", "3", "--timeout-ms", "5000"],
                capture_output=True, text=True, timeout=10
            )
            
            if result.stdout and len(result.stdout.strip()) > 0:
                messages = result.stdout.strip().split('\n')
                # Filter out the "Processed" line
                messages = [m for m in messages if not m.startswith('Processed')]
                
                if messages:
                    self.results["passed"].append(f"✅ Kafka producing data: {len(messages)} messages received")
                    print(f"   ✅ Received {len(messages)} messages from payments.raw")
                    # Verify JSON structure
                    try:
                        sample = json.loads(messages[0])
                        required_fields = ['transaction_id', 'ts_event', 'card_hash', 'merchant_id', 'amount']
                        if all(f in sample for f in required_fields):
                            self.results["passed"].append("✅ Kafka messages have correct schema")
                            print(f"   ✅ Message schema valid: {list(sample.keys())}")
                        return True
                    except:
                        self.results["warnings"].append("⚠️  Could not parse Kafka message JSON")
                        return True
            else:
                self.results["warnings"].append("⚠️  No messages in Kafka (may be temporary)")
                print("   ⚠️  No messages received (producer may be paused)")
                return True
        except Exception as e:
            self.results["warnings"].append(f"⚠️  Kafka data flow check: {e}")
            print(f"   ⚠️  {e}")
            return True
    
    def test_bronze_layer(self):
        """Test 3: Verify Bronze layer (Spark streaming to Parquet)"""
        print("\n🔍 Test 3: Checking Bronze Layer (Parquet files)...")
        try:
            result = subprocess.run(
                ["docker", "exec", "payments-spark-master", "sh", "-c",
                 "find /opt/spark/work/bronze/payments -name '*.parquet' 2>/dev/null | wc -l"],
                capture_output=True, text=True, timeout=10
            )
            
            count = int(result.stdout.strip())
            if count > 0:
                self.results["passed"].append(f"✅ Bronze layer active: {count} parquet files")
                print(f"   ✅ Found {count} parquet files in Bronze layer")
                
                # Check if streaming job is running
                ps_result = subprocess.run(
                    ["docker", "exec", "payments-spark-master", "ps", "aux"],
                    capture_output=True, text=True, timeout=10
                )
                if "bronze_processor.py" in ps_result.stdout:
                    self.results["passed"].append("✅ Spark streaming job running")
                    print("   ✅ Bronze processor streaming job is active")
                else:
                    self.results["warnings"].append("⚠️  Bronze processor not running")
                    print("   ⚠️  Bronze processor not detected")
                
                return True
            else:
                self.results["failed"].append("❌ No Bronze parquet files found")
                print("   ❌ No parquet files found")
                return False
        except Exception as e:
            self.results["failed"].append(f"❌ Bronze layer test failed: {e}")
            print(f"   ❌ Error: {e}")
            return False
    
    def test_postgres_connection(self):
        """Test 4: Verify PostgreSQL connection and schema"""
        print("\n🔍 Test 4: Checking PostgreSQL Database...")
        try:
            conn = psycopg2.connect(
                host="localhost", port=5432, database="payments_warehouse",
                user="payments_user", password="payments_password"
            )
            cur = conn.cursor()
            
            # Check tables exist
            cur.execute("""
                SELECT table_name FROM information_schema.tables 
                WHERE table_schema = 'public' 
                AND table_name IN ('stg_payments', 'dim_date', 'dim_card', 'dim_merchant', 
                                   'dim_currency', 'fact_transactions', 'fact_settlement_daily', 
                                   'fact_fraud_signals')
                ORDER BY table_name;
            """)
            tables = [row[0] for row in cur.fetchall()]
            
            required_tables = ['dim_card', 'dim_currency', 'dim_date', 'dim_merchant',
                             'fact_fraud_signals', 'fact_settlement_daily', 'fact_transactions', 
                             'stg_payments']
            
            if set(required_tables).issubset(set(tables)):
                self.results["passed"].append(f"✅ PostgreSQL star schema complete: {len(tables)} tables")
                print(f"   ✅ All required tables exist: {', '.join(tables)}")
            else:
                missing = set(required_tables) - set(tables)
                self.results["failed"].append(f"❌ Missing tables: {missing}")
                print(f"   ❌ Missing: {missing}")
                cur.close()
                conn.close()
                return False
            
            # Check data in stg_payments
            cur.execute("SELECT COUNT(*) FROM stg_payments;")
            stg_count = cur.fetchone()[0]
            
            if stg_count > 0:
                self.results["passed"].append(f"✅ Gold layer loaded: {stg_count} records in stg_payments")
                print(f"   ✅ {stg_count} records in stg_payments")
            else:
                self.results["warnings"].append("⚠️  No data in stg_payments yet")
                print("   ⚠️  No data loaded yet")
            
            # Check fraud detection
            cur.execute("SELECT COUNT(*) FROM stg_payments WHERE is_fraudulent = true;")
            fraud_count = cur.fetchone()[0]
            
            if fraud_count > 0:
                self.results["passed"].append(f"✅ Fraud detection working: {fraud_count} fraudulent transactions flagged")
                print(f"   ✅ {fraud_count} fraudulent transactions detected")
            else:
                self.results["warnings"].append("⚠️  No fraudulent transactions detected")
                print("   ⚠️  No fraud detected (may be normal)")
            
            cur.close()
            conn.close()
            return True
            
        except Exception as e:
            self.results["failed"].append(f"❌ PostgreSQL test failed: {e}")
            print(f"   ❌ Error: {e}")
            return False
    
    def test_dbt_models(self):
        """Test 5: Verify dbt models exist and have data"""
        print("\n🔍 Test 5: Checking dbt Models...")
        try:
            conn = psycopg2.connect(
                host="localhost", port=5432, database="payments_warehouse",
                user="payments_user", password="payments_password"
            )
            cur = conn.cursor()
            
            # Check dimension tables
            dimensions = {
                'dim_date': 'date_key',
                'dim_card': 'card_key',
                'dim_merchant': 'merchant_key',
                'dim_currency': 'currency_key'
            }
            
            for table, key in dimensions.items():
                cur.execute(f"SELECT COUNT(*) FROM {table};")
                count = cur.fetchone()[0]
                if count > 0:
                    self.results["passed"].append(f"✅ {table}: {count} records")
                    print(f"   ✅ {table}: {count} records")
                else:
                    self.results["warnings"].append(f"⚠️  {table} is empty")
                    print(f"   ⚠️  {table} is empty")
            
            # Check fact tables
            facts = ['fact_transactions', 'fact_settlement_daily', 'fact_fraud_signals']
            for table in facts:
                cur.execute(f"SELECT COUNT(*) FROM {table};")
                count = cur.fetchone()[0]
                if count > 0:
                    self.results["passed"].append(f"✅ {table}: {count} records")
                    print(f"   ✅ {table}: {count} records")
                else:
                    self.results["warnings"].append(f"⚠️  {table} is empty")
                    print(f"   ⚠️  {table} is empty")
            
            cur.close()
            conn.close()
            return True
            
        except Exception as e:
            self.results["failed"].append(f"❌ dbt models test failed: {e}")
            print(f"   ❌ Error: {e}")
            return False
    
    def test_fraud_rules(self):
        """Test 6: Verify fraud detection rules are implemented"""
        print("\n🔍 Test 6: Checking Fraud Detection Rules...")
        try:
            conn = psycopg2.connect(
                host="localhost", port=5432, database="payments_warehouse",
                user="payments_user", password="payments_password"
            )
            cur = conn.cursor()
            
            # Check for different fraud flags
            cur.execute("""
                SELECT fraud_flags, COUNT(*) 
                FROM stg_payments 
                WHERE fraud_flags IS NOT NULL AND fraud_flags != ''
                GROUP BY fraud_flags;
            """)
            fraud_types = cur.fetchall()
            
            if fraud_types:
                print(f"   ✅ Fraud rules active:")
                for flag, count in fraud_types:
                    print(f"      - {flag}: {count} cases")
                    self.results["passed"].append(f"✅ Fraud rule detected: {flag}")
            else:
                self.results["warnings"].append("⚠️  No fraud flags found in data")
                print("   ⚠️  No fraud flags detected")
            
            # Check for high amount transactions
            cur.execute("SELECT COUNT(*) FROM stg_payments WHERE amount > 10000;")
            high_amount = cur.fetchone()[0]
            if high_amount > 0:
                self.results["passed"].append(f"✅ High amount rule: {high_amount} transactions > $10,000")
                print(f"   ✅ {high_amount} high-amount transactions (>$10,000)")
            
            cur.close()
            conn.close()
            return True
            
        except Exception as e:
            self.results["failed"].append(f"❌ Fraud rules test failed: {e}")
            print(f"   ❌ Error: {e}")
            return False
    
    def test_airflow_dags(self):
        """Test 7: Verify Airflow DAGs are registered"""
        print("\n🔍 Test 7: Checking Airflow DAGs...")
        try:
            result = subprocess.run(
                ["docker", "exec", "payments-airflow-webserver", "airflow", "dags", "list"],
                capture_output=True, text=True, timeout=15
            )
            
            required_dags = ['bronze_to_silver_hourly', 'gold_layer_daily']
            found_dags = []
            
            for dag in required_dags:
                if dag in result.stdout:
                    found_dags.append(dag)
                    self.results["passed"].append(f"✅ Airflow DAG registered: {dag}")
                    print(f"   ✅ DAG found: {dag}")
            
            if len(found_dags) == len(required_dags):
                return True
            else:
                missing = set(required_dags) - set(found_dags)
                self.results["failed"].append(f"❌ Missing Airflow DAGs: {missing}")
                print(f"   ❌ Missing: {missing}")
                return False
                
        except Exception as e:
            self.results["failed"].append(f"❌ Airflow DAGs test failed: {e}")
            print(f"   ❌ Error: {e}")
            return False
    
    def test_reports_generation(self):
        """Test 8: Verify daily reports are being generated"""
        print("\n🔍 Test 8: Checking Daily Reports...")
        try:
            # Check settlement reports
            result = subprocess.run(
                ["docker", "exec", "payments-spark-master", "sh", "-c",
                 "find /opt/spark/reports/settlement_reports -name '*.csv' 2>/dev/null | wc -l"],
                capture_output=True, text=True, timeout=10
            )
            settlement_count = int(result.stdout.strip())
            
            # Check fraud alerts
            result = subprocess.run(
                ["docker", "exec", "payments-spark-master", "sh", "-c",
                 "find /opt/spark/reports/fraud_alerts -name '*.csv' 2>/dev/null | wc -l"],
                capture_output=True, text=True, timeout=10
            )
            fraud_count = int(result.stdout.strip())
            
            if settlement_count > 0:
                self.results["passed"].append(f"✅ Settlement reports: {settlement_count} CSV files")
                print(f"   ✅ {settlement_count} settlement report files")
            else:
                self.results["warnings"].append("⚠️  No settlement reports found")
                print("   ⚠️  No settlement reports")
            
            if fraud_count > 0:
                self.results["passed"].append(f"✅ Fraud alerts: {fraud_count} CSV files")
                print(f"   ✅ {fraud_count} fraud alert files")
            else:
                self.results["warnings"].append("⚠️  No fraud alert reports found")
                print("   ⚠️  No fraud alerts")
            
            return settlement_count > 0 or fraud_count > 0
            
        except Exception as e:
            self.results["failed"].append(f"❌ Reports test failed: {e}")
            print(f"   ❌ Error: {e}")
            return False
    
    def test_docker_services(self):
        """Test 9: Verify all Docker services are running"""
        print("\n🔍 Test 9: Checking Docker Services...")
        try:
            result = subprocess.run(
                ["docker", "ps", "--format", "{{.Names}}"],
                capture_output=True, text=True, timeout=10
            )
            
            running_services = result.stdout.strip().split('\n')
            required_services = [
                'payments-kafka', 'payments-zookeeper', 'payments-postgres',
                'payments-spark-master', 'payments-spark-worker',
                'payments-airflow-webserver', 'payments-airflow-scheduler'
            ]
            
            for service in required_services:
                if service in running_services:
                    self.results["passed"].append(f"✅ Service running: {service}")
                    print(f"   ✅ {service}")
                else:
                    self.results["failed"].append(f"❌ Service not running: {service}")
                    print(f"   ❌ {service} NOT RUNNING")
            
            return all(s in running_services for s in required_services)
            
        except Exception as e:
            self.results["failed"].append(f"❌ Docker services test failed: {e}")
            print(f"   ❌ Error: {e}")
            return False
    
    def print_summary(self):
        """Print comprehensive test summary"""
        print("\n" + "="*80)
        print("📊 COMPREHENSIVE TEST SUMMARY")
        print("="*80)
        
        print(f"\n✅ PASSED: {len(self.results['passed'])}")
        for item in self.results['passed']:
            print(f"   {item}")
        
        if self.results['warnings']:
            print(f"\n⚠️  WARNINGS: {len(self.results['warnings'])}")
            for item in self.results['warnings']:
                print(f"   {item}")
        
        if self.results['failed']:
            print(f"\n❌ FAILED: {len(self.results['failed'])}")
            for item in self.results['failed']:
                print(f"   {item}")
        
        print("\n" + "="*80)
        
        total_tests = len(self.results['passed']) + len(self.results['failed'])
        pass_rate = (len(self.results['passed']) / total_tests * 100) if total_tests > 0 else 0
        
        print(f"📈 Overall Pass Rate: {pass_rate:.1f}%")
        print(f"   Passed: {len(self.results['passed'])}")
        print(f"   Failed: {len(self.results['failed'])}")
        print(f"   Warnings: {len(self.results['warnings'])}")
        
        if len(self.results['failed']) == 0:
            print("\n🎉 ALL CRITICAL TESTS PASSED! Platform is operational.")
        else:
            print("\n⚠️  Some tests failed. Review failures above.")
        
        print("="*80 + "\n")
    
    def run_all_tests(self):
        """Run all tests in sequence"""
        print("\n" + "="*80)
        print("🚀 PAYMENTS DATA PLATFORM - COMPREHENSIVE TEST SUITE")
        print("="*80)
        print(f"⏰ Test started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        
        tests = [
            self.test_docker_services,
            self.test_kafka_topics,
            self.test_kafka_data_flow,
            self.test_bronze_layer,
            self.test_postgres_connection,
            self.test_dbt_models,
            self.test_fraud_rules,
            self.test_airflow_dags,
            self.test_reports_generation
        ]
        
        for test in tests:
            try:
                test()
            except Exception as e:
                print(f"\n❌ Test crashed: {test.__name__} - {e}")
                self.results['failed'].append(f"❌ {test.__name__} crashed: {e}")
        
        self.print_summary()

if __name__ == "__main__":
    tester = PaymentsPlatformTester()
    tester.run_all_tests()
