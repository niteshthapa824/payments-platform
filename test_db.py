#!/usr/bin/env python3
"""Quick database test script"""
import psycopg2

try:
    conn = psycopg2.connect(
        host="localhost",
        port=5432,
        database="payments_warehouse",
        user="payments_user",
        password="payments_password"
    )
    cur = conn.cursor()
    
    # Check tables
    cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name;")
    tables = cur.fetchall()
    print(f"\n✅ Tables in database: {len(tables)}")
    for table in tables:
        print(f"  - {table[0]}")
    
    # Check stg_payments count
    cur.execute("SELECT COUNT(*) FROM stg_payments;")
    count = cur.fetchone()[0]
    print(f"\n✅ Records in stg_payments: {count}")
    
    # Check recent data
    if count > 0:
        cur.execute("SELECT transaction_id, amount, merchant_id, is_fraudulent FROM stg_payments ORDER BY processed_at DESC LIMIT 5;")
        recent = cur.fetchall()
        print(f"\n✅ Recent transactions:")
        for row in recent:
            print(f"  - {row[0]}: ${row[1]} at {row[2]} (fraud: {row[3]})")
    
    cur.close()
    conn.close()
    print("\n✅ Database connection successful!")
    
except Exception as e:
    print(f"\n❌ Error: {e}")
