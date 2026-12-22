from catalog_setup import get_catalog
import pandas as pd

catalog = get_catalog()
silver = catalog.load_table("silver.vacancies_clean")
df = silver.scan().to_arrow().to_pandas()

# Сортировка - от новых к старым, при равной дате - по vacancy_id убыв
df = df.sort_values(by=["published_at_ts", "vacancy_id"], ascending=[False, False])

# Дедупликация по description , оставляем первую (самую новую)
df = df.drop_duplicates(subset=["description"], keep="first")

# Первые 150
batch = df.head(150).copy()
batch = batch[["vacancy_id", "name", "description"]]
batch.to_csv("batch_150.csv", index=False)

print(f"Подготовлено {len(batch)} вакансий")
print(batch.head(3).to_string(index=False))