import os
from pyiceberg.catalog import load_catalog

# путь к каталогу hw6 где лежат все таблицы ДЗ6
WAREHOUSE_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "hw6", "warehouse"))
os.makedirs(WAREHOUSE_PATH, exist_ok=True)

def get_catalog():
    return load_catalog(
        "default",
        **{
            "type": "sql",
            "uri": f"sqlite:///{WAREHOUSE_PATH}/pyiceberg_catalog.db",
            "warehouse": f"file://{WAREHOUSE_PATH}",
        }
    )