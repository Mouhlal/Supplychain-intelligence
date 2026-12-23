import psycopg

from ingestion.cdc.simulation.config import DB_CONFIG


def get_connection():
    return psycopg.connect(**DB_CONFIG)


def test_connection():
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT current_database(), current_user;")

            database, user = cursor.fetchone()

            print(f"Database: {database}")
            print(f"User: {user}")

            cursor.execute("""
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = 'transactional';
            """)

            table_count = cursor.fetchone()[0]

            print(f"Transactional tables: {table_count}")

            assert table_count == 7

            print("PostgreSQL connection: OK")


if __name__ == "__main__":
    test_connection()