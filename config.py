import os
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
OWNER_ID_RAW = os.getenv("OWNER_ID")

DB_HOST = os.getenv("DB_HOST")
DB_PORT = int(os.getenv("DB_PORT", 5432))
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN is not set in .env")

if not OWNER_ID_RAW:
    raise RuntimeError("OWNER_ID is not set in .env")

try:
    OWNER_ID = int(OWNER_ID_RAW)
except ValueError as exc:
    raise RuntimeError("OWNER_ID must be an integer") from exc

if not DB_HOST:
    raise RuntimeError("DB_HOST is not set in .env")

if not DB_NAME:
    raise RuntimeError("DB_NAME is not set in .env")

if not DB_USER:
    raise RuntimeError("DB_USER is not set in .env")

if not DB_PASSWORD:
    raise RuntimeError("DB_PASSWORD is not set in .env")
