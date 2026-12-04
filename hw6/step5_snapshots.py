from catalog_setup import get_catalog

catalog = get_catalog()
table = catalog.load_table("gold.salary_by_skills")

# помечаем текущий снапшот как hw3
current_snapshot = table.current_snapshot()
if current_snapshot:
    table.manage_snapshots().create_tag(
        current_snapshot.snapshot_id, "hw3"
    ).commit()
    print(f"Метка hw3 установлена на snapshot: {current_snapshot.snapshot_id}")
else:
    print("Нет текущего снапшота")