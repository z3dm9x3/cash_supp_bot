import asyncpg

from config import DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD

pool: asyncpg.Pool | None = None


async def connect_db() -> None:
    global pool

    pool = await asyncpg.create_pool(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


async def close_db() -> None:
    if pool is not None:
        await pool.close()


async def init_db() -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")

    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS groups (
                chat_id BIGINT PRIMARY KEY,
                title TEXT NOT NULL,
                is_active BOOLEAN NOT NULL DEFAULT TRUE,
                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMP NOT NULL DEFAULT NOW()
            )
        """)

        await conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id BIGSERIAL PRIMARY KEY,
                tg_id BIGINT UNIQUE NOT NULL,
                tg_username TEXT,
                mel_id TEXT UNIQUE,
                phone TEXT,
                phone_geo TEXT,
                role TEXT NOT NULL DEFAULT 'user',
                first_seen_at TIMESTAMP NOT NULL DEFAULT NOW(),
                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMP NOT NULL DEFAULT NOW()
            )
        """)


async def add_or_update_group(chat_id: int, title: str) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")

    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO groups (chat_id, title, is_active)
            VALUES ($1, $2, TRUE)
            ON CONFLICT (chat_id) DO UPDATE SET
                title = EXCLUDED.title,
                is_active = TRUE,
                updated_at = NOW()
        """, chat_id, title)


async def deactivate_group(chat_id: int) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")

    async with pool.acquire() as conn:
        await conn.execute("""
            UPDATE groups
            SET is_active = FALSE,
                updated_at = NOW()
            WHERE chat_id = $1
        """, chat_id)


async def get_active_groups() -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")

    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT chat_id, title
            FROM groups
            WHERE is_active = TRUE
            ORDER BY created_at ASC
        """)

    return [dict(row) for row in rows]


async def find_active_groups_by_title(query: str) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")

    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT chat_id, title
            FROM groups
            WHERE is_active = TRUE
              AND title ILIKE $1
            ORDER BY title ASC
        """, f"%{query}%")

    return [dict(row) for row in rows]


async def create_or_update_user(
    tg_id: int,
    tg_username: str | None,
) -> dict:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")

    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            INSERT INTO users (tg_id, tg_username)
            VALUES ($1, $2)
            ON CONFLICT (tg_id) DO UPDATE SET
                tg_username = EXCLUDED.tg_username,
                updated_at = NOW()
            RETURNING
                id,
                tg_id,
                tg_username,
                mel_id,
                phone,
                phone_geo,
                role,
                first_seen_at,
                created_at,
                updated_at
        """, tg_id, tg_username)

    return dict(row)
