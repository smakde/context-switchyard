import os
import logging
from typing import List, Dict, Any, Optional
import psycopg2
from psycopg2.extras import RealDictCursor

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/enterprise")

def get_connection():
    """Establishes a connection to the PostgreSQL database."""
    return psycopg2.connect(DATABASE_URL)

def init_db():
    """Initializes the database schema and seeds it with mock data."""
    logger.info("Initializing database...")
    conn = None
    try:
        conn = get_connection()
        cur = conn.cursor()
        
        # Create Tables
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

        # Seed Mock Data if empty
        cur.execute("SELECT COUNT(*) FROM employees;")
        if cur.fetchone()[0] == 0:
            logger.info("Seeding database with mock data...")
            # Employees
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

            # Customers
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
            
            # Fetch customer IDs for transaction references
            cur.execute("SELECT id FROM customers ORDER BY id;")
            customer_ids = [row[0] for row in cur.fetchall()]
            
            # Transactions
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
            logger.info("Database seeding completed.")
            
        cur.close()
    except Exception as e:
        logger.error(f"Error initializing database: {e}")
        if conn:
            conn.rollback()
        raise e
    finally:
        if conn:
            conn.close()

def execute_query(sql: str, params: Optional[tuple] = None) -> List[Dict[str, Any]]:
    """Executes a SQL query and returns the results as a list of dictionaries."""
    conn = get_connection()
    try:
        # Use RealDictCursor to return rows as dictionaries
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            if cur.description: # check if query returns rows (e.g. SELECT)
                return cur.fetchall()
            conn.commit()
            return [{"rows_affected": cur.rowcount}]
    except Exception as e:
        conn.rollback()
        logger.error(f"SQL execution error for query '{sql}': {e}")
        raise e
    finally:
        conn.close()
