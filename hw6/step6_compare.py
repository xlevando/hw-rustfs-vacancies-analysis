from catalog_setup import get_catalog

catalog = get_catalog()

# 1- загружаем две таблицы  
table_hw3 = catalog.load_table("gold.salary_by_skills")       # порог 30, тег hw3
table_v10 = catalog.load_table("gold.salary_by_skills_v10")   # порог 10

# 2- читаем данные  
hw3_df = table_hw3.scan().to_arrow().to_pandas()
v10_df = table_v10.scan().to_arrow().to_pandas()

print(f"hw3 (порог 30): {len(hw3_df)} строк")
print(f"v10 (порог 10): {len(v10_df)} строк")
print(f"Разница: {len(v10_df) - len(hw3_df)}")

# 3- история снапшотов таблицы hw3  
print("\n=== История снапшотов gold.salary_by_skills (hw3) ===")
for snap in table_hw3.snapshots():
    op = snap.summary.get("operation") if snap.summary else "N/A"
    print(f"ID: {snap.snapshot_id}, время: {snap.timestamp_ms}, операция: {op}")

# 4- проверка тега hw3  
hw3_snap = table_hw3.snapshot_by_name("hw3")
if hw3_snap:
    print(f"\nТег hw3 найден: snapshot {hw3_snap.snapshot_id}")
else:
    print("\nТег hw3 НЕ найден")

# 5- сравнение топ-10 пар  
hw3_pairs = hw3_df[hw3_df["skill_stack"].str.count("&") == 1].nlargest(10, "vacancy_count")
v10_pairs = v10_df[v10_df["skill_stack"].str.count("&") == 1].nlargest(10, "vacancy_count")

print("\n=== Топ-10 пар в hw3 (порог 30) ===")
print(hw3_pairs[["skill_stack", "vacancy_count", "median_salary"]].to_string(index=False))

print("\n=== Топ-10 пар в v10 (порог 10) ===")
print(v10_pairs[["skill_stack", "vacancy_count", "median_salary"]].to_string(index=False))

# 6- сравнение топ-10 троек  
hw3_triples = hw3_df[hw3_df["skill_stack"].str.count("&") == 2].nlargest(10, "vacancy_count")
v10_triples = v10_df[v10_df["skill_stack"].str.count("&") == 2].nlargest(10, "vacancy_count")

print("\n=== Топ-10 троек в hw3 (порог 30) ===")
print(hw3_triples[["skill_stack", "vacancy_count", "median_salary"]].to_string(index=False))

print("\n=== Топ-10 троек в v10 (порог 10) ===")
print(v10_triples[["skill_stack", "vacancy_count", "median_salary"]].to_string(index=False))