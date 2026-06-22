import os
import logging
import time
from typing import List, Dict, Any, Optional
import psycopg2
from psycopg2.pool import ThreadedConnectionPool
from psycopg2.extras import RealDictCursor

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/enterprise")

_pool: Optional[ThreadedConnectionPool] = None

def get_connection_pool() -> ThreadedConnectionPool:
    """
    Returns or initializes the global thread-safe database connection pool.
    
    Includes a retry loop to tolerate startup race conditions (e.g. Postgres boot time).
    """
    global _pool
    if _pool is None:
        logger.info("Initializing ThreadedConnectionPool...")
        retries = 5
        for i in range(retries):
            try:
                _pool = ThreadedConnectionPool(minconn=2, maxconn=10, dsn=DATABASE_URL)
                break
            except psycopg2.OperationalError as e:
                if i == retries - 1:
                    raise e
                logger.warning(f"Database connection failed, retrying in 2s... ({i+1}/{retries})")
                time.sleep(2)
    return _pool

def close_connection_pool() -> None:
    """Closes all active connections in the database connection pool."""
    global _pool
    if _pool is not None:
        logger.info("Closing ThreadedConnectionPool...")
        _pool.closeall()
        _pool = None

def init_db() -> None:
    """
    Creates the mock schema and seeds it with reference dataset.
    
    Expected to run once on application startup.
    """
    pool = get_connection_pool()
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS employees (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(100) NOT NULL,
                    department VARCHAR(100) NOT NULL,
                    role VARCHAR(100) NOT NULL,
                    salary DECIMAL(12, 2) NOT NULL,
                    ssn VARCHAR(11) NOT NULL
                );
            """)
            
            cur.execute("""
                CREATE TABLE IF NOT EXISTS customers (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(100) NOT NULL,
                    email VARCHAR(150) UNIQUE NOT NULL,
                    subscription_tier VARCHAR(50) NOT NULL
                );
            """)
            
            cur.execute("""
                CREATE TABLE IF NOT EXISTS transactions (
                    id SERIAL PRIMARY KEY,
                    customer_id INT REFERENCES customers(id),
                    amount DECIMAL(12, 2) NOT NULL,
                    date DATE NOT NULL
                );
            """)
            conn.commit()

            cur.execute("SELECT COUNT(*) FROM employees;")
            if cur.fetchone()[0] == 0:
                logger.info("Seeding initial mock tables dataset...")
                
                employees = [
                    ("Alice Smith", "Engineering", "Principal Engineer", 160000.00, "999-12-3456"),
                    ("Bob Jones", "Engineering", "Software Engineer", 110000.00, "999-23-4567"),
                    ("Charlie Brown", "Finance", "Financial Analyst", 95000.00, "999-34-5678"),
                    ("Diana Prince", "HR", "HR Director", 125000.00, "999-45-6789"),
                    ("Evan Wright", "Marketing", "Marketing Specialist", 80000.00, "999-56-7890")
                ]
                cur.executemany(
                    "INSERT INTO employees (name, department, role, salary, ssn) VALUES (%s, %s, %s, %s, %s);",
                    employees
                )

                customers = [
                    ("Acme Corp", "contact@acme.com", "Enterprise"),
                    ("Beta Industries", "info@betaind.com", "Enterprise"),
                    ("Globex Corporation", "sales@globex.com", "Professional"),
                    ("Initech LLC", "support@initech.com", "Standard"),
                    ("Umbrella Corp", "admin@umbrella.corp", "Enterprise")
                ]
                cur.executemany(
                    "INSERT INTO customers (name, email, subscription_tier) VALUES (%s, %s, %s);",
                    customers
                )
                
                cur.execute("SELECT id FROM customers ORDER BY id;")
                customer_ids = [row[0] for row in cur.fetchall()]
                
                transactions = [
                    (customer_ids[0], 5000.00, "2026-01-15"),
                    (customer_ids[1], 12000.00, "2026-02-20"),
                    (customer_ids[2], 1500.00, "2026-03-05"),
                    (customer_ids[3], 450.00, "2026-03-12"),
                    (customer_ids[4], 25000.00, "2026-04-01"),
                    (customer_ids[0], 5000.00, "2026-05-15")
                ]
                cur.executemany(
                    "INSERT INTO transactions (customer_id, amount, date) VALUES (%s, %s, %s);",
                    transactions
                )
                conn.commit()
    except Exception as e:
        conn.rollback()
        logger.error(f"Failed mock database schema setup: {e}")
        raise e
    finally:
        pool.putconn(conn)

def execute_query(sql: str, params: Optional[tuple] = None) -> List[Dict[str, Any]]:
    """
    Executes a read or write SQL query against the connection pool.
    
    Ensures safe resource acquisition and transaction committing/rollback.
    """
    pool = get_connection_pool()
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            if cur.description:
                return cur.fetchall()
            conn.commit()
            return [{"rows_affected": cur.rowcount}]
    except Exception as e:
        conn.rollback()
        logger.error(f"Database execution error on '{sql}': {e}")
        raise e
    finally:
        pool.putconn(conn)
