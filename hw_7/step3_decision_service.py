import json
import time
from datetime import datetime
import requests
from kafka import KafkaConsumer, KafkaProducer

def ask_ollama(prompt: str) -> str:
    resp = requests.post("http://localhost:11434/api/generate", json={
        "model": "llama3.2:3b",
        "prompt": prompt,
        "stream": False,
        "keep_alive": "30m",          # держим модель в памяти между запросами
        "options": {"temperature": 0.1},  # воспроизводимость ответов
    }, timeout=120)
    return resp.json()["response"].strip()

def detect_grade_llm(text: str) -> str:
    prompt = f"""Определи грейд специалиста в вакансии. Ответь одним словом: junior, middle, senior, lead или unknown.
Текст: {text[:3000]}
Ответ:"""
    ans = ask_ollama(prompt).lower()
    for g in ["junior", "middle", "senior", "lead"]:
        if g in ans:
            return g
    return "unknown"

def _ask_format_chunk(chunk: str) -> str:
    prompt = f"""Определи формат работы в части описания вакансии. Ответь одним словом: офис, гибрид, удалённо или не указано.
Текст: {chunk}
Ответ:"""
    ans = ask_ollama(prompt)
    for f in ["удалённо", "гибрид", "офис"]:
        if f in ans:
            return f
    return "не указано"

def detect_format_llm(text: str) -> str:
    # Короткий текст — один запрос
    if len(text) <= 1500:
        prompt = f"""Определи формат работы в вакансии. Ответь одним словом: офис, гибрид, удалённо или не указано.
Текст: {text}
Ответ:"""
        ans = ask_ollama(prompt)
        for f in ["удалённо", "гибрид", "офис"]:
            if f in ans:
                return f
        return "не указано"

    # Длинный текст - режем на чанки по 1000 символов
    chunks = [text[i:i+1000] for i in range(0, min(len(text), 3000), 1000)]
    answers = [_ask_format_chunk(c) for c in chunks]

    # Объединение (приоритет "удалённо" > "гибрид" > "офис")
    for fmt in ["удалённо", "гибрид"]:
        if any(fmt in ans for ans in answers):
            return fmt
    if any("офис" in ans for ans in answers):
        return "офис"
    return "не указано"

consumer = KafkaConsumer(
    "vacancies",
    bootstrap_servers="localhost:9092",
    group_id="decision-service-llm-v3",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

print("Decision Service (LLM) запущен, ждём сообщения...")
for msg in consumer:
    vacancy = msg.value
    text = f"{vacancy['name']} {vacancy['description']}"

    answer = {
        "vacancy_id": vacancy["vacancy_id"],
        "grade": detect_grade_llm(text),
        "work_format": detect_format_llm(text),
        "model": "llama3.2:3b",
        "answered_at": datetime.now().isoformat(timespec="seconds"),
    }
    producer.send("answers", value=answer)
    consumer.commit()
    print(f"Обработано: {answer['vacancy_id']} — {answer['grade']} / {answer['work_format']}")