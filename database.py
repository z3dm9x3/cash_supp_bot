from __future__ import annotations

from datetime import datetime
from enum import Enum

import asyncpg

from config import DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD

pool: asyncpg.Pool | None = None


class GroupType(str, Enum):
    INCOME = "INCOME"
    COORDINATOR = "COORDINATOR"
    SUPPORT = "SUPPORT"
    OPERATOR = "OPERATOR"
    KASSA = "KASSA"
    LOGS = "LOGS"
    NEWS = "NEWS"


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
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS groups (
                chat_id BIGINT PRIMARY KEY,
                title TEXT NOT NULL,
                role TEXT DEFAULT 'INCOME',
                is_active BOOLEAN NOT NULL DEFAULT TRUE,
                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMP NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            ALTER TABLE groups
            ADD COLUMN IF NOT EXISTS role TEXT DEFAULT 'INCOME'
            """
        )
        await conn.execute("ALTER TABLE groups ALTER COLUMN role DROP NOT NULL")
        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_groups_role
            ON groups (role)
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                id BIGSERIAL PRIMARY KEY,
                tg_id BIGINT UNIQUE NOT NULL,
                tg_username TEXT,
                mel_id TEXT UNIQUE,
                phone TEXT,
                phone_geo TEXT,
                role TEXT NOT NULL DEFAULT 'user',
                access_level INT NOT NULL DEFAULT 1,
                first_seen_at TIMESTAMP NOT NULL DEFAULT NOW(),
                last_seen_at TIMESTAMP NULL,
                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMP NOT NULL DEFAULT NOW()
            )
            """
        )

        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS access_level INT NOT NULL DEFAULT 1")
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMP NULL")

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pushes (
                id SERIAL PRIMARY KEY,
                scheduled_at TIMESTAMPTZ NULL,
                published_at TIMESTAMPTZ NULL,
                status TEXT NOT NULL,
                author_user_id BIGINT NOT NULL,
                created_at TIMESTAMPTZ DEFAULT now(),
                source_chat_id BIGINT NOT NULL,
                source_message_id BIGINT NOT NULL,
                text TEXT NOT NULL,
                text_preview TEXT NOT NULL,
                error_text TEXT NULL
            )
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS push_deliveries (
                id SERIAL PRIMARY KEY,
                push_id INT NOT NULL,
                chat_id BIGINT NOT NULL,
                title TEXT NOT NULL,
                delivered_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )

        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_push_deliveries_push_id
            ON push_deliveries (push_id)
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS command_groups (
                id SERIAL PRIMARY KEY,
                code TEXT UNIQUE NOT NULL,
                title TEXT NOT NULL,
                access_level INT NOT NULL,
                is_active BOOLEAN DEFAULT TRUE
            )
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS commands_list (
                id SERIAL PRIMARY KEY,
                command TEXT UNIQUE NOT NULL,
                title TEXT NOT NULL,
                description TEXT,
                group_code TEXT NOT NULL,
                is_active BOOLEAN DEFAULT TRUE
            )
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS custom_command_access (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                command TEXT NOT NULL
            )
            """
        )

        await conn.execute(
            """
            INSERT INTO command_groups (code, title, access_level, is_active)
            VALUES
                ('public', 'public', 1, TRUE),
                ('support', 'support', 3, TRUE),
                ('manager', 'manager', 8, TRUE),
                ('admin', 'admin', 9, TRUE),
                ('dev', 'dev', 0, TRUE)
            ON CONFLICT (code) DO NOTHING
            """
        )
        await conn.execute("UPDATE command_groups SET access_level = 3 WHERE code = 'support'")

        await conn.execute(
            """
            INSERT INTO commands_list (command, title, description, group_code, is_active)
            VALUES
                ('/start', 'start', 'Без проверки уровня', 'public', TRUE),
                ('/help', 'help', NULL, 'public', TRUE),
                ('/user', 'user', NULL, 'public', TRUE),
                ('/user_list', 'user_list', NULL, 'support', TRUE),
                ('/push', 'push', NULL, 'support', TRUE),
                ('/push_now', 'push_now', NULL, 'support', TRUE),
                ('/push_list', 'push_list', NULL, 'support', TRUE),
                ('/push_cancel', 'push_cancel', NULL, 'support', TRUE),
                ('/push_delete', 'push_delete', NULL, 'support', TRUE),
                ('/groups', 'groups', NULL, 'manager', TRUE),
                ('/group_list', 'group_list', NULL, 'manager', TRUE),
                ('/group_type', 'group_type', NULL, 'manager', TRUE),
                ('/dev_admin', 'dev_admin', NULL, 'dev', TRUE),
                ('/dev_support', 'dev_support', NULL, 'dev', TRUE),
                ('/dev_user', 'dev_user', NULL, 'dev', TRUE),
                ('/dev_ban', 'dev_ban', NULL, 'dev', TRUE),
                ('/dev_unban', 'dev_unban', NULL, 'dev', TRUE),
                ('/dev_iam', 'dev_iam', NULL, 'dev', TRUE)
            ON CONFLICT (command) DO NOTHING
            """
        )
        await conn.execute("UPDATE commands_list SET group_code = 'public' WHERE command = '/user'")
        await conn.execute(
            """
            UPDATE groups
            SET role = COALESCE(role, 'KASSA')
            """
        )


async def add_or_update_group(
    chat_id: int,
    title: str,
    role: GroupType = GroupType.KASSA,
) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO groups (chat_id, title, role, is_active)
            VALUES ($1, $2, $3, TRUE)
            ON CONFLICT (chat_id) DO UPDATE SET
                title = EXCLUDED.title,
                is_active = TRUE,
                updated_at = NOW()
            """,
            chat_id,
            title,
            role.value,
        )


async def get_group_by_chat_id(chat_id: int) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM groups WHERE chat_id = $1", chat_id)
    return dict(row) if row else None


async def update_group_type(chat_id: int, role: GroupType | None) -> bool:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            UPDATE groups
            SET role = $2,
                updated_at = NOW()
            WHERE chat_id = $1
            """,
            chat_id,
            role.value if role else None,
        )
    return result == "UPDATE 1"


async def deactivate_group(chat_id: int) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE groups
            SET is_active = FALSE,
                updated_at = NOW()
            WHERE chat_id = $1
            """,
            chat_id,
        )


async def get_active_groups() -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT chat_id, title, role
            FROM groups
            WHERE is_active = TRUE
            ORDER BY created_at ASC
            """
        )
    return [dict(row) for row in rows]


async def get_push_target_groups() -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT chat_id, title, role
            FROM groups
            WHERE is_active = TRUE
              AND role = 'KASSA'
            ORDER BY created_at ASC
            """
        )
    return [dict(row) for row in rows]


async def get_active_groups_by_type(role: GroupType) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT chat_id, title, role
            FROM groups
            WHERE is_active = TRUE
              AND role = $1
            ORDER BY created_at ASC
            """,
            role.value,
        )
    return [dict(row) for row in rows]


async def find_active_groups_by_title(query: str) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT chat_id, title, role
            FROM groups
            WHERE is_active = TRUE
              AND title ILIKE $1
            ORDER BY title ASC
            """,
            f"%{query}%",
        )
    return [dict(row) for row in rows]


async def create_or_update_user(
    tg_id: int,
    tg_username: str | None,
    role: str = "user",
    access_level: int = 1,
) -> dict:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO users (tg_id, tg_username, role, access_level, last_seen_at)
            VALUES ($1, $2, $3, $4, NOW())
            ON CONFLICT (tg_id) DO UPDATE SET
                tg_username = EXCLUDED.tg_username,
                role = EXCLUDED.role,
                access_level = EXCLUDED.access_level,
                last_seen_at = NOW(),
                updated_at = NOW()
            RETURNING *
            """,
            tg_id,
            tg_username,
            role,
            access_level,
        )
    return dict(row)


async def get_user_by_id(user_id: int) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM users WHERE id = $1", user_id)
    return dict(row) if row else None


async def get_user_by_tg_id(tg_id: int) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM users WHERE tg_id = $1", tg_id)
    return dict(row) if row else None


async def get_user_by_username(username: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM users WHERE tg_username ILIKE $1", username)
    return dict(row) if row else None


async def get_user_by_mel_id(mel_id: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM users WHERE mel_id = $1", mel_id)
    return dict(row) if row else None


async def list_users(role: str | None = None, exclude_role: str | None = None) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        if role is not None:
            rows = await conn.fetch(
                """
                SELECT *
                FROM users
                WHERE role = $1
                ORDER BY id ASC
                """,
                role,
            )
        elif exclude_role is not None:
            rows = await conn.fetch(
                """
                SELECT *
                FROM users
                WHERE role <> $1
                ORDER BY id ASC
                """,
                exclude_role,
            )
        else:
            rows = await conn.fetch("SELECT * FROM users ORDER BY id ASC")
    return [dict(row) for row in rows]


async def get_command_group(code: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM command_groups WHERE code = $1 AND is_active = TRUE",
            code,
        )
    return dict(row) if row else None


async def list_active_commands() -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM commands_list WHERE is_active = TRUE ORDER BY id ASC"
        )
    return [dict(row) for row in rows]


async def user_has_custom_access(user_id: int, command: str) -> bool:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT 1 FROM custom_command_access WHERE user_id = $1 AND command = $2",
            user_id,
            command,
        )
    return row is not None


async def create_push(
    scheduled_at: datetime | None,
    status: str,
    author_user_id: int,
    source_chat_id: int,
    source_message_id: int,
    text: str,
    text_preview: str,
) -> dict:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO pushes (
                scheduled_at,
                status,
                author_user_id,
                source_chat_id,
                source_message_id,
                text,
                text_preview
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING *
            """,
            scheduled_at,
            status,
            author_user_id,
            source_chat_id,
            source_message_id,
            text,
            text_preview,
        )
    return dict(row)


async def list_pushes() -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT *
            FROM pushes
            WHERE status <> 'удален'
            ORDER BY created_at DESC, id DESC
            """
        )
    return [dict(row) for row in rows]


async def get_push_by_id(push_id: int) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM pushes WHERE id = $1", push_id)
    return dict(row) if row else None


async def get_latest_pending_push_for_source(
    source_chat_id: int,
    source_message_id: int,
) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT *
            FROM pushes
            WHERE source_chat_id = $1
              AND source_message_id = $2
              AND status = 'отложен'
            ORDER BY scheduled_at DESC NULLS LAST, id DESC
            LIMIT 1
            """,
            source_chat_id,
            source_message_id,
        )
    return dict(row) if row else None


async def get_due_pushes(now: datetime) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT *
            FROM pushes
            WHERE status = 'отложен'
              AND scheduled_at IS NOT NULL
              AND scheduled_at <= $1
            ORDER BY scheduled_at ASC, id ASC
            """,
            now,
        )
    return [dict(row) for row in rows]


async def update_push_status(
    push_id: int,
    status: str,
    published_at: datetime | None = None,
    error_text: str | None = None,
) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE pushes
            SET status = $2,
                published_at = COALESCE($3, published_at),
                error_text = $4
            WHERE id = $1
            RETURNING *
            """,
            push_id,
            status,
            published_at,
            error_text,
        )
    return dict(row) if row else None


async def schedule_push(push_id: int, scheduled_at: datetime, status: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE pushes
            SET scheduled_at = $2,
                status = $3
            WHERE id = $1
            RETURNING *
            """,
            push_id,
            scheduled_at,
            status,
        )
    return dict(row) if row else None


async def cancel_push(push_id: int) -> dict | None:
    return await update_push_status(push_id, "отменен")


async def delete_push(push_id: int) -> dict | None:
    return await update_push_status(push_id, "удален")


async def hard_delete_push(push_id: int) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM push_deliveries WHERE push_id = $1", push_id)
        await conn.execute("DELETE FROM pushes WHERE id = $1", push_id)
        await conn.execute(
            """
            SELECT setval(
                pg_get_serial_sequence('pushes', 'id'),
                COALESCE((SELECT MAX(id) FROM pushes), 0) + 1,
                false
            )
            """
        )


async def record_push_deliveries(push_id: int, groups: list[dict]) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    if not groups:
        return
    async with pool.acquire() as conn:
        await conn.executemany(
            """
            INSERT INTO push_deliveries (push_id, chat_id, title)
            VALUES ($1, $2, $3)
            """,
            [(push_id, group["chat_id"], group["title"]) for group in groups],
        )


async def list_push_deliveries(push_id: int) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT *
            FROM push_deliveries
            WHERE push_id = $1
            ORDER BY delivered_at ASC, id ASC
            """,
            push_id,
        )
    return [dict(row) for row in rows]


async def clear_database() -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute(
            """
            TRUNCATE TABLE
                push_deliveries,
                pushes,
                custom_command_access,
                users,
                groups
            RESTART IDENTITY CASCADE
            """
        )
