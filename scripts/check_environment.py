
import sys
import pandas as pd
import numpy as np
import pyarrow as pa
import sqlalchemy
import dotenv
import pytest

print("=" * 50)
print("SUPPLY CHAIN INTELLIGENCE")
print("Environment Check")
print("=" * 50)

print(f"Python     : {sys.version.split()[0]}")
print(f"Pandas     : {pd.__version__}")
print(f"NumPy      : {np.__version__}")
print(f"PyArrow    : {pa.__version__}")
print(f"SQLAlchemy : {sqlalchemy.__version__}")
print(f"Pytest     : {pytest.__version__}")

df = pd.DataFrame({
    "order_id": ["ORD001", "ORD002", "ORD003"],
    "amount": [250, 400, 150]
})

print("\nTest DataFrame :")
print(df)

print(f"\nTotal amount : {df['amount'].sum()}")

print("\nEnvironment successfully configured!")
