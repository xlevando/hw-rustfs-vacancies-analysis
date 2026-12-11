import os

ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "rustfsadmin")
SECRET_KEY = os.getenv("S3_SECRET_KEY", "rustfsadmin")

BUCKET = os.getenv("S3_BUCKET", "hh-lake")
OBJECT_KEY = os.getenv("S3_KEY", "cpp_vacancies.csv")

CSV_SEP = "\t"
CSV_ENCODING = "utf-8-sig"

# размер сплита в байтах (4 MB)
SPLIT = int(os.getenv("SPLIT", str(4 * 1024 * 1024)))
REDUCERS = int(os.getenv("REDUCERS", "8"))