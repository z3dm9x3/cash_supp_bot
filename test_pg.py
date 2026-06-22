import asyncio

import asyncpg
from dotenv import load_dotenv
import os

load_dotenv()


async def main():
    conn = await asyncpg.connect(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "5432")),
        database=os.getenv("DB_NAME", "cash_supp_db"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", ""),
        ssl=False,
 	timeout=5,
    )

    print(await conn.fetchval("SELECT version();"))
    await conn.close()


asyncio.run(main())
