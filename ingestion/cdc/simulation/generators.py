import random
from uuid import uuid4

from faker import Faker

from ingestion.cdc.simulation.database import get_connection


fake = Faker("pt_BR")

STATES = ["SP", "RJ", "MG", "BA", "PR", "SC", "RS", "PE", "CE"]

CATEGORIES = [
    "informatica_acessorios",
    "beleza_saude",
    "esporte_lazer",
    "moveis_decoracao",
    "telefonia",
    "relogios_presentes",
    "utilidades_domesticas",
]


def generate_id():
    return uuid4().hex


def generate_customer():
    return (
        generate_id(),
        generate_id(),
        fake.postcode().replace("-", "")[:5],
        fake.city().lower(),
        random.choice(STATES),
    )


def generate_product():
    return (
        generate_id(),
        random.choice(CATEGORIES),
        random.randint(20, 60),
        random.randint(100, 1000),
        random.randint(1, 6),
        random.randint(100, 15000),
        random.randint(10, 80),
        random.randint(5, 60),
        random.randint(10, 70),
    )


def generate_seller():
    return (
        generate_id(),
        fake.postcode().replace("-", "")[:5],
        fake.city().lower(),
        random.choice(STATES),
    )

def seed_reference_data(
    n_customers=100,
    n_products=50,
    n_sellers=20,
):
    with get_connection() as conn:
        with conn.cursor() as cursor:

            cursor.executemany("""
                INSERT INTO transactional.customers (
                    customer_id,
                    customer_unique_id,
                    customer_zip_code_prefix,
                    customer_city,
                    customer_state
                )
                VALUES (%s, %s, %s, %s, %s)
            """, [
                generate_customer()
                for _ in range(n_customers)
            ])

            cursor.executemany("""
                INSERT INTO transactional.products (
                    product_id,
                    product_category_name,
                    product_name_lenght,
                    product_description_lenght,
                    product_photos_qty,
                    product_weight_g,
                    product_length_cm,
                    product_height_cm,
                    product_width_cm
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, [
                generate_product()
                for _ in range(n_products)
            ])

            cursor.executemany("""
                INSERT INTO transactional.sellers (
                    seller_id,
                    seller_zip_code_prefix,
                    seller_city,
                    seller_state
                )
                VALUES (%s, %s, %s, %s)
            """, [
                generate_seller()
                for _ in range(n_sellers)
            ])

        conn.commit()

    print(f"Customers generated: {n_customers}")
    print(f"Products generated: {n_products}")
    print(f"Sellers generated: {n_sellers}")
    print("Reference data generation: SUCCESS")


if __name__ == "__main__":
    seed_reference_data()