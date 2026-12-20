import os

from pyiceberg.catalog import load_catalog

WAREHOUSE_PATH = os.path.abspath("./warehouse")
os.makedirs(WAREHOUSE_PATH, exist_ok=True)

def get_catalog():
    return load_catalog(
        "default",
        type="sql", uri=f"sqlite:///{WAREHOUSE_PATH}/pyiceberg_catalog.db", warehouse=f"file://{WAREHOUSE_PATH}"
    )
