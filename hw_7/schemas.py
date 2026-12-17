VACANCY_SCHEMA = {
    "vacancy_id": "int",
    "name": "string",
    "description": "string",
    "sent_at": "string (ISO 8601)",
}

ANSWER_SCHEMA = {
    "vacancy_id": "int",
    "grade": "string (junior/middle/senior/lead/unknown)",
    "work_format": "string (офис/гибрид/удалённо/не указано)",
    "model": "string",
    "answered_at": "string (ISO 8601)",
}