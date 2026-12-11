import os
import pyarrow.csv as pv
import pyarrow as pa
from catalog_setup import get_catalog

HERE = os.path.dirname(os.path.abspath(__file__))
csv_path = os.path.join(HERE, "..", "it_vacancies_2024.csv")

# разделитель - запятая; кавычки внутри полей PyArrow обрабатывает сам
parse_options = pv.ParseOptions(delimiter=",")
table = pv.read_csv(csv_path, parse_options=parse_options)

# все колонки - строки
string_schema = pa.schema([pa.field(f.name, pa.string()) for f in table.schema])
table = table.cast(string_schema)

catalog = get_catalog()
catalog.create_namespace_if_not_exists("bronze")
if catalog.table_exists("bronze.vacancies_raw"):
    catalog.drop_table("bronze.vacancies_raw")
iceberg_table = catalog.create_table("bronze.vacancies_raw", schema=table.schema)
iceberg_table.append(table)

print(f"Bronze записано строк: {len(iceberg_table.scan().to_arrow())}")
print(f"Колонки: {iceberg_table.schema().column_names}")