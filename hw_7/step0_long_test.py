import time
import pandas as pd
import requests

OLLAMA_URL = "http://localhost:11434/api/generate"
MODEL = "llama3.2:3b"

def ask_ollama(prompt: str) -> str:
    resp = requests.post(OLLAMA_URL, json={
        "model": MODEL,
        "prompt": prompt,
        "stream": False,
        "keep_alive": "30m",
        "options": {"temperature": 0.1}
    }, timeout=120)
    return resp.json()["response"].strip().lower()

def detect_format_whole(text: str) -> str:
    prompt = f"""Определи формат работы в вакансии. Ответь одним словом: офис, гибрид, удалённо или не указано.
Текст: {text[:3000]}
Ответ:"""
    ans = ask_ollama(prompt)
    for f in ["удалённо", "гибрид", "офис"]:
        if f in ans:
            return f
    return "не указано"

def detect_format_chunks(text: str, chunk_size: int = 1000) -> str:
    """Вопрос о формате по частям (чанкам), с объединением ответов."""
    chunks = [text[i:i+chunk_size] for i in range(0, min(len(text), 3000), chunk_size)]
    answers = []
    for chunk in chunks:
        prompt = f"""Определи формат работы в части описания вакансии. Ответь одним словом: офис, гибрид, удалённо или не указано.
Текст: {chunk}
Ответ:"""
        answers.append(ask_ollama(prompt))

    # Объединение: если хоть один чанк сказал "гибрид" или "удалённо" - итог соот-щий
    for fmt in ["удалённо", "гибрид"]:
        if any(fmt in ans for ans in answers):
            return fmt
    if any("офис" in ans for ans in answers):
        return "офис"
    return "не указано"

# Загрузка 20 самых длинных вакансий
df = pd.read_csv("batch_150.csv")
df["desc_len"] = df["description"].fillna("").str.len()
top20 = df.nlargest(20, "desc_len").copy()

print(f"Тестируем {len(top20)} самых длинных вакансий (длина от {top20['desc_len'].min()} до {top20['desc_len'].max()} символов)\n")

results = []
for idx, row in top20.iterrows():
    text = f"{row['name']} {row['description']}"

    # Замер по целому тексту
    t0 = time.perf_counter()
    fmt_whole = detect_format_whole(text)
    time_whole = time.perf_counter() - t0

    # Замер по чанкам
    t0 = time.perf_counter()
    fmt_chunks = detect_format_chunks(text)
    time_chunks = time.perf_counter() - t0

    changed = fmt_whole != fmt_chunks
    results.append({
        "vacancy_id": row["vacancy_id"],
        "len": row["desc_len"],
        "whole": fmt_whole,
        "chunks": fmt_chunks,
        "changed": changed,
        "time_whole": round(time_whole, 2),
        "time_chunks": round(time_chunks, 2),
    })
    print(f"ID {row['vacancy_id']} (len={row['desc_len']}): whole={fmt_whole}, chunks={fmt_chunks}, changed={changed}, time {time_whole:.2f}s → {time_chunks:.2f}s")

df_res = pd.DataFrame(results)
n_changed = df_res["changed"].sum()
avg_time_whole = df_res["time_whole"].mean()
avg_time_chunks = df_res["time_chunks"].mean()
ratio = avg_time_chunks / avg_time_whole if avg_time_whole > 0 else 0

print("\n" + "="*50)
print(f"Изменений ответа: {n_changed} из {len(df_res)}")
print(f"Среднее время (целый текст): {avg_time_whole:.2f} сек")
print(f"Среднее время (чанки): {avg_time_chunks:.2f} сек")
print(f"Во сколько раз выросло время: {ratio:.2f}x")
print("="*50)

df_res.to_csv("logs/long_test_results.csv", index=False)
print("Результаты сохранены в logs/long_test_results.csv")