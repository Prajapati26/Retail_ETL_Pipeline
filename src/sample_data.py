from pathlib import Path
import random
from datetime import datetime, timedelta
import pandas as pd
import numpy as np


def generate_source_data(project_root):
    source = Path(project_root) / "data" / "source"
    source.mkdir(parents=True, exist_ok=True)
    random.seed(42)
    np.random.seed(42)
    now = datetime.now()

    customers = []
    cities = ["Seattle", "Austin", "Boston", "Chicago", "Denver", "Miami"]
    for i in range(1, 151):
        modified = now - timedelta(days=random.randint(0, 120), hours=random.randint(0, 23))
        customers.append({
            "CustomerID": i,
            "CustomerName": f"Customer {i}",
            "Email": f"customer{i}@example.com" if i != 7 else "invalid-email",
            "City": random.choice(cities),
            "RegistrationDate": (now - timedelta(days=random.randint(100, 1000))).strftime("%Y-%m-%d"),
            "ModifiedDate": modified.strftime("%Y-%m-%d %H:%M:%S"),
        })
    customers.append(customers[0].copy())
    customers.append({
        "CustomerID": 999,
        "CustomerName": None,
        "Email": "bad-email",
        "City": "Phoenix",
        "RegistrationDate": "not-a-date",
        "ModifiedDate": now.strftime("%Y-%m-%d %H:%M:%S"),
    })
    pd.DataFrame(customers).to_csv(source / "customers.csv", index=False)

    products = []
    categories = ["Electronics", "Clothing", "Home", "Sports", "Grocery"]
    for i in range(1, 81):
        products.append({
            "ProductID": i,
            "ProductName": f"Product {i}",
            "Category": random.choice(categories),
            "UnitPrice": round(random.uniform(5, 500), 2) if i != 12 else -20,
            "ModifiedDate": (now - timedelta(days=random.randint(0, 90))).strftime("%Y-%m-%d %H:%M:%S"),
        })
    products.append(products[0].copy())
    pd.DataFrame(products).to_csv(source / "products.csv", index=False)

    stores = []
    regions = ["West", "South", "Northeast", "Midwest"]
    for i in range(1, 21):
        stores.append({
            "StoreID": i,
            "StoreName": f"Retail Store {i}",
            "City": random.choice(cities),
            "Region": random.choice(regions),
        })
    stores.append(stores[0].copy())
    pd.DataFrame(stores).to_csv(source / "stores.csv", index=False)

    orders = []
    for i in range(1, 501):
        order_date = now - timedelta(days=random.randint(0, 60))
        modified = order_date + timedelta(hours=random.randint(1, 48))
        quantity = random.randint(1, 5) if i != 50 else -2
        orders.append({
            "OrderID": i,
            "CustomerID": random.randint(1, 150),
            "ProductID": random.randint(1, 80),
            "StoreID": random.randint(1, 20),
            "Quantity": quantity,
            "UnitPrice": round(random.uniform(5, 500), 2),
            "OrderDate": order_date.strftime("%Y-%m-%d"),
            "ModifiedDate": modified.strftime("%Y-%m-%d %H:%M:%S"),
            "OrderStatus": random.choice(["Completed", "Completed", "Completed", "Cancelled", "Returned"]),
        })
    orders.append(orders[0].copy())
    orders.append({
        "OrderID": 9999,
        "CustomerID": 999,
        "ProductID": 999,
        "StoreID": 999,
        "Quantity": None,
        "UnitPrice": -5,
        "OrderDate": "bad-date",
        "ModifiedDate": now.strftime("%Y-%m-%d %H:%M:%S"),
        "OrderStatus": "Completed",
    })
    pd.DataFrame(orders).to_csv(source / "orders.csv", index=False)
