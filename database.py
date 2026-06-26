from __future__ import annotations

from datetime import date, datetime, time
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
    POLYGON_LOGS = "POLYGON_LOGS"
    DB = "DB"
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
            CREATE TABLE IF NOT EXISTS "РџРѕР»РёРіРѕРЅ" (
                "ID Р·Р°РїРёСЃРё" BIGSERIAL PRIMARY KEY,
                "Р”Р°С‚Р°" DATE NOT NULL,
                "Р’СЂРµРјСЏ" TIME NOT NULL,
                "РЎР»РѕС‚" INT NOT NULL,
                "РќР°Р·РІР°РЅРёРµ РєР°СЃСЃС‹" TEXT NOT NULL,
                tg_id BIGINT NOT NULL,
                status TEXT NOT NULL DEFAULT 'booked',
                reminder_sent_at TIMESTAMPTZ NULL,
                no_confirm_notice_sent_at TIMESTAMPTZ NULL,
                link_sent_at TIMESTAMPTZ NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            DO $$
            DECLARE
                c record;
            BEGIN
                FOR c IN
                    SELECT conname
                    FROM pg_constraint
                    WHERE conrelid = '"РџРѕР»РёРіРѕРЅ"'::regclass
                      AND contype = 'c'
                LOOP
                    EXECUTE format('ALTER TABLE "РџРѕР»РёРіРѕРЅ" DROP CONSTRAINT %I', c.conname);
                END LOOP;
            END $$;
            """
        )
        await conn.execute(
            """
            ALTER TABLE "РџРѕР»РёРіРѕРЅ"
            ADD CONSTRAINT polygon_slot_range_check
            CHECK ("РЎР»РѕС‚" BETWEEN 1 AND 16)
            """
        )
        await conn.execute('ALTER TABLE "РџРѕР»РёРіРѕРЅ" ADD COLUMN IF NOT EXISTS tg_id BIGINT NOT NULL DEFAULT 0')
        await conn.execute("ALTER TABLE \"РџРѕР»РёРіРѕРЅ\" ALTER COLUMN tg_id DROP DEFAULT")
        await conn.execute('ALTER TABLE "РџРѕР»РёРіРѕРЅ" ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT \'booked\'')
        await conn.execute('ALTER TABLE "РџРѕР»РёРіРѕРЅ" ADD COLUMN IF NOT EXISTS reminder_sent_at TIMESTAMPTZ NULL')
        await conn.execute('ALTER TABLE "РџРѕР»РёРіРѕРЅ" ADD COLUMN IF NOT EXISTS no_confirm_notice_sent_at TIMESTAMPTZ NULL')
        await conn.execute('ALTER TABLE "РџРѕР»РёРіРѕРЅ" ADD COLUMN IF NOT EXISTS link_sent_at TIMESTAMPTZ NULL')
        await conn.execute('ALTER TABLE "РџРѕР»РёРіРѕРЅ" ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()')
        await conn.execute('ALTER TABLE "РџРѕР»РёРіРѕРЅ" ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()')
        await conn.execute('ALTER TABLE "РџРѕР»РёРіРѕРЅ" ADD COLUMN IF NOT EXISTS polygon_username TEXT NULL')
        await conn.execute("DROP INDEX IF EXISTS idx_polygon_active_slot")
        await conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_polygon_active_slot
            ON "РџРѕР»РёРіРѕРЅ" ("Р”Р°С‚Р°", "Р’СЂРµРјСЏ", "РЎР»РѕС‚")
            WHERE status IN ('booked', 'confirmed', 'repeat_request', 'in_work')
            """
        )
        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_polygon_reminders
            ON "РџРѕР»РёРіРѕРЅ" ("Р”Р°С‚Р°", "Р’СЂРµРјСЏ", status, reminder_sent_at, link_sent_at)
            """
        )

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
            CREATE TABLE IF NOT EXISTS polygon_bans (
                id BIGSERIAL PRIMARY KEY,
                polygon_username TEXT UNIQUE NOT NULL,
                banned_by_tg_id BIGINT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cashlist_versions (
                id BIGSERIAL PRIMARY KEY,
                stored_name TEXT NOT NULL,
                original_filename TEXT NOT NULL,
                file_data BYTEA NOT NULL,
                version INT NOT NULL,
                status TEXT NOT NULL DEFAULT 'Active',
                source_chat_id BIGINT NOT NULL,
                source_message_id BIGINT NOT NULL,
                uploaded_by_tg_id BIGINT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_cashlist_versions_one_active
            ON cashlist_versions ((status))
            WHERE status = 'Active'
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS tag_list (
                tag_id BIGSERIAL PRIMARY KEY,
                title TEXT UNIQUE NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS geo_list (
                geo_id BIGSERIAL PRIMARY KEY,
                title TEXT UNIQUE NOT NULL,
                currency TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS manager_list (
                manager_id BIGSERIAL PRIMARY KEY,
                title TEXT UNIQUE NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cash_contacts (
                id BIGSERIAL PRIMARY KEY,
                tg_username TEXT UNIQUE NOT NULL,
                role TEXT NOT NULL DEFAULT 'casher',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS manager_contacts (
                id BIGSERIAL PRIMARY KEY,
                manager_id BIGINT NULL REFERENCES manager_list(manager_id) ON DELETE SET NULL,
                tg_username TEXT UNIQUE NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cash_contact_bindings (
                id BIGSERIAL PRIMARY KEY,
                cash_id BIGINT NULL,
                tg_username TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (cash_id, tg_username)
            )
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS polygon_registration_requests (
                id BIGSERIAL PRIMARY KEY,
                tg_id BIGINT NOT NULL,
                tg_username TEXT NULL,
                request_type TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                cash_id BIGINT NULL,
                cash_name TEXT NULL,
                manager_id BIGINT NULL,
                manager_name TEXT NULL,
                source_text TEXT NULL,
                decision_by_tg_id BIGINT NULL,
                decided_at TIMESTAMPTZ NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_polygon_registration_requests_status
            ON polygon_registration_requests (status, request_type)
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cash_list (
                cash_id BIGSERIAL PRIMARY KEY,
                version_id BIGINT NOT NULL REFERENCES cashlist_versions(id) ON DELETE CASCADE,
                number INT NOT NULL,
                title TEXT NOT NULL,
                tag_id BIGINT NULL REFERENCES tag_list(tag_id),
                manager_id BIGINT NULL REFERENCES manager_list(manager_id),
                fg INT NOT NULL,
                geo_id BIGINT NULL REFERENCES geo_list(geo_id),
                contacts TEXT NULL,
                start_date TEXT NULL,
                currency TEXT NULL,
                account_number TEXT NULL,
                extra_names TEXT NULL,
                combo TEXT NOT NULL,
                source_row INT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_cash_list_version_id ON cash_list (version_id)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_cash_list_number ON cash_list (number)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_cash_list_fg ON cash_list (fg)")
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cash_name_aliases (
                id BIGSERIAL PRIMARY KEY,
                cash_id BIGINT NOT NULL REFERENCES cash_list(cash_id) ON DELETE CASCADE,
                alias TEXT NOT NULL,
                normalized_alias TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (cash_id, normalized_alias)
            )
            """
        )
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_cash_name_aliases_norm ON cash_name_aliases (normalized_alias)")

        await conn.execute(
            """
            INSERT INTO command_groups (code, title, access_level, is_active)
            VALUES
                ('public', 'public', 1, TRUE),
                ('casher', 'casher', 2, TRUE),
                ('manager', 'manager', 3, TRUE),
                ('support', 'support', 4, TRUE),
                ('admin', 'admin', 9, TRUE),
                ('dev', 'dev', 0, TRUE)
            ON CONFLICT (code) DO NOTHING
            """
        )
        await conn.execute("UPDATE command_groups SET access_level = 2 WHERE code = 'casher'")
        await conn.execute("UPDATE command_groups SET access_level = 3 WHERE code = 'manager'")
        await conn.execute("UPDATE command_groups SET access_level = 4 WHERE code = 'support'")

        await conn.execute(
            """
            INSERT INTO commands_list (command, title, description, group_code, is_active)
            VALUES
                ('/start', 'start', 'Р‘РµР· РїСЂРѕРІРµСЂРєРё СѓСЂРѕРІРЅСЏ', 'public', TRUE),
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
                ('/dev_manager', 'dev_manager', NULL, 'dev', TRUE),
                ('/dev_casher', 'dev_casher', NULL, 'dev', TRUE),
                ('/dev_user', 'dev_user', NULL, 'dev', TRUE),
                ('/dev_ban', 'dev_ban', NULL, 'dev', TRUE),
                ('/dev_unban', 'dev_unban', NULL, 'dev', TRUE),
                ('/dev_iam', 'dev_iam', NULL, 'dev', TRUE),
                ('/admin1138', 'admin1138', NULL, 'dev', TRUE),
                ('/dev_poly', 'dev_poly', NULL, 'dev', TRUE),
                ('/dev_db_cash', 'dev_db_cash', NULL, 'dev', TRUE),
                ('/hpoly', 'hpoly', NULL, 'admin', TRUE),
                ('/sync_sheets', 'sync_sheets', NULL, 'admin', TRUE),
                ('/polygon', 'polygon', NULL, 'support', TRUE),
                ('/polyban', 'polyban', NULL, 'support', TRUE),
                ('/polyunban', 'polyunban', NULL, 'support', TRUE)
            ON CONFLICT (command) DO NOTHING
            """
        )
        await conn.execute("UPDATE commands_list SET group_code = 'public' WHERE command = '/user'")
        await conn.execute("UPDATE commands_list SET group_code = 'dev' WHERE command = '/admin1138'")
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


async def get_command_group(code: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM command_groups WHERE code = $1", code)
    return dict(row) if row else None


async def list_active_commands() -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT *
            FROM commands_list
            WHERE is_active = TRUE
            ORDER BY command ASC
            """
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


async def list_users(role: str | None = None, exclude_role: str | None = None) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    clauses: list[str] = []
    params: list[object] = []
    if role is not None:
        clauses.append(f"role = ${len(params) + 1}")
        params.append(role)
    if exclude_role is not None:
        clauses.append(f"role <> ${len(params) + 1}")
        params.append(exclude_role)
    query = "SELECT * FROM users"
    if clauses:
        query += " WHERE " + " AND ".join(clauses)
    query += " ORDER BY id ASC"
    async with pool.acquire() as conn:
        rows = await conn.fetch(query, *params)
    return [dict(row) for row in rows]


async def clear_users() -> int:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM custom_command_access")
            result = await conn.execute("DELETE FROM users")
    return int(result.split()[-1])


async def find_cash_by_name(query: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    normalized = _normalize_cash_alias(query)
    raw = query.strip()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT
                c.*,
                m.title AS manager,
                g.title AS geo,
                t.title AS tag
            FROM cash_list c
            LEFT JOIN manager_list m ON m.manager_id = c.manager_id
            LEFT JOIN geo_list g ON g.geo_id = c.geo_id
            LEFT JOIN tag_list t ON t.tag_id = c.tag_id
            WHERE LOWER(c.title) = LOWER($2)
               OR EXISTS (
                    SELECT 1
                    FROM cash_name_aliases a
                    WHERE a.cash_id = c.cash_id
                      AND a.normalized_alias = $1
                )
            ORDER BY CASE WHEN LOWER(c.title) = LOWER($2) THEN 0 ELSE 1 END, c.cash_id DESC
            LIMIT 1
            """,
            normalized,
            raw,
        )
    return dict(row) if row else None


async def get_cash_contact_by_username(username: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    normalized = username.lstrip("@").lower()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT *
            FROM cash_contacts
            WHERE tg_username ILIKE $1
            """,
            normalized,
        )
    return dict(row) if row else None


async def get_manager_contact_by_username(username: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    normalized = username.lstrip("@").lower()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT mc.*, ml.title AS manager_name
            FROM manager_contacts mc
            LEFT JOIN manager_list ml ON ml.manager_id = mc.manager_id
            WHERE mc.tg_username ILIKE $1
            """,
            normalized,
        )
    return dict(row) if row else None


async def get_cash_by_contact_username(username: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    normalized = username.lstrip("@").lower()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT c.*
            FROM cash_contact_bindings b
            JOIN cash_list c ON c.cash_id = b.cash_id
            WHERE b.tg_username ILIKE $1
            ORDER BY b.updated_at DESC, b.id DESC
            LIMIT 1
            """,
            normalized,
        )
    return dict(row) if row else None


async def find_manager_by_name(query: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    raw = query.strip()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT *
            FROM manager_list
            WHERE title ILIKE $1
            ORDER BY CASE WHEN LOWER(title) = LOWER($2) THEN 0 ELSE 1 END, manager_id DESC
            LIMIT 1
            """,
            f"%{raw}%",
            raw,
        )
    return dict(row) if row else None


async def create_polygon_registration_request(
    *,
    tg_id: int,
    tg_username: str | None,
    request_type: str,
    cash_id: int | None = None,
    cash_name: str | None = None,
    manager_id: int | None = None,
    manager_name: str | None = None,
    source_text: str | None = None,
) -> dict:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO polygon_registration_requests (
                tg_id,
                tg_username,
                request_type,
                cash_id,
                cash_name,
                manager_id,
                manager_name,
                source_text
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            RETURNING *
            """,
            tg_id,
            tg_username,
            request_type,
            cash_id,
            cash_name,
            manager_id,
            manager_name,
            source_text,
        )
    return dict(row)


async def get_polygon_registration_request(request_id: int) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM polygon_registration_requests WHERE id = $1",
            request_id,
        )
    return dict(row) if row else None


async def update_polygon_registration_request_status(
    request_id: int,
    status: str,
    decision_by_tg_id: int | None = None,
) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE polygon_registration_requests
            SET status = $2,
                decision_by_tg_id = $3,
                decided_at = CASE WHEN $2 IN ('approved', 'rejected') THEN NOW() ELSE NULL END,
                updated_at = NOW()
            WHERE id = $1
              AND status = 'pending'
            RETURNING *
            """,
            request_id,
            status,
            decision_by_tg_id,
        )
    return dict(row) if row else None


async def approve_polygon_registration_request(request_id: int, decision_by_tg_id: int | None = None) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        async with conn.transaction():
            request = await conn.fetchrow(
                """
                UPDATE polygon_registration_requests
                SET status = 'approved',
                    decision_by_tg_id = $2,
                    decided_at = NOW(),
                    updated_at = NOW()
                WHERE id = $1 AND status = 'pending'
                RETURNING *
                """,
                request_id,
                decision_by_tg_id,
            )
            if not request:
                return None
            row = dict(request)
            username = (row.get("tg_username") or "").lstrip("@").lower()
            if row["request_type"] == "casher" and username:
                await conn.execute(
                    """
                    INSERT INTO cash_contacts (tg_username, role)
                    VALUES ($1, 'casher')
                    ON CONFLICT (tg_username) DO UPDATE SET
                        role = 'casher',
                        updated_at = NOW()
                    """,
                    username,
                )
                if row.get("cash_id") is not None:
                    await conn.execute(
                        """
                        INSERT INTO cash_contact_bindings (cash_id, tg_username)
                        VALUES ($1, $2)
                        ON CONFLICT (cash_id, tg_username) DO UPDATE SET updated_at = NOW()
                        """,
                        row.get("cash_id"),
                        username,
                    )
                await conn.execute(
                    """
                    UPDATE users
                    SET role = 'casher',
                        access_level = 2,
                        updated_at = NOW()
                    WHERE tg_id = $1
                    """,
                    row["tg_id"],
                )
            elif row["request_type"] == "manager" and username:
                await conn.execute(
                    """
                    INSERT INTO manager_contacts (manager_id, tg_username)
                    VALUES ($1, $2)
                    ON CONFLICT (tg_username) DO UPDATE SET
                        manager_id = EXCLUDED.manager_id,
                        updated_at = NOW()
                    """,
                    row.get("manager_id"),
                    username,
                )
                await conn.execute(
                    """
                    UPDATE users
                    SET role = 'manager',
                        access_level = 3,
                        updated_at = NOW()
                    WHERE tg_id = $1
                    """,
                    row["tg_id"],
                )
    return row


async def cancel_approved_polygon_registration_request(request_id: int, decision_by_tg_id: int | None = None) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        async with conn.transaction():
            request = await conn.fetchrow(
                """
                UPDATE polygon_registration_requests
                SET status = 'canceled',
                    decision_by_tg_id = $2,
                    decided_at = NULL,
                    updated_at = NOW()
                WHERE id = $1 AND status = 'approved'
                RETURNING *
                """,
                request_id,
                decision_by_tg_id,
            )
            if not request:
                return None
            row = dict(request)
            username = (row.get("tg_username") or "").lstrip("@").lower()
            if row["request_type"] == "casher" and username:
                await conn.execute("DELETE FROM cash_contact_bindings WHERE tg_username ILIKE $1", username)
                await conn.execute("DELETE FROM cash_contacts WHERE tg_username ILIKE $1", username)
            elif row["request_type"] == "manager" and username:
                await conn.execute("DELETE FROM manager_contacts WHERE tg_username ILIKE $1", username)
            await conn.execute(
                """
                UPDATE users
                SET role = 'user',
                    access_level = 1,
                    updated_at = NOW()
                WHERE tg_id = $1
                """,
                row["tg_id"],
            )
    return row


async def get_polygon_taken_counts(day: date) -> dict[time, int]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT "Время", COUNT(*) AS count
            FROM "Полигон"
            WHERE "Дата" = $1
              AND status IN ('booked', 'confirmed', 'repeat_request', 'in_work')
            GROUP BY "Время"
            """,
            day,
        )
    return {row["Время"]: int(row["count"]) for row in rows}


async def find_active_polygon_booking(
    cashbox_name: str,
    tg_id: int | None = None,
    check_tg: bool = False,
) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    active_statuses = ('booked', 'confirmed', 'repeat_request', 'in_work')
    async with pool.acquire() as conn:
        if check_tg and tg_id is not None:
            row = await conn.fetchrow(
                """
                SELECT *
                FROM "Полигон"
                WHERE LOWER("Название кассы") = LOWER($1)
                  AND tg_id = $2
                  AND status = ANY($3::text[])
                ORDER BY "Дата" DESC, "Время" DESC, "Слот" DESC
                LIMIT 1
                """,
                cashbox_name,
                tg_id,
                list(active_statuses),
            )
        else:
            row = await conn.fetchrow(
                """
                SELECT *
                FROM "Полигон"
                WHERE LOWER("Название кассы") = LOWER($1)
                  AND status = ANY($2::text[])
                ORDER BY "Дата" DESC, "Время" DESC, "Слот" DESC
                LIMIT 1
                """,
                cashbox_name,
                list(active_statuses),
            )
    return dict(row) if row else None


async def count_polygon_bookings_by_cashbox(cashbox_name: str) -> int:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        count = await conn.fetchval(
            """
            SELECT COUNT(*)
            FROM "Полигон"
            WHERE LOWER("Название кассы") = LOWER($1)
            """,
            cashbox_name,
        )
    return int(count or 0)


async def create_polygon_booking(
    *,
    day: date,
    booked_time: time,
    cashbox_name: str,
    tg_id: int,
    status: str,
) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    active_statuses = ('booked', 'confirmed', 'repeat_request', 'in_work')
    async with pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                """
                SELECT "Слот"
                FROM "Полигон"
                WHERE "Дата" = $1
                  AND "Время" = $2
                  AND status = ANY($3::text[])
                FOR UPDATE
                """,
                day,
                booked_time,
                list(active_statuses),
            )
            used_slots = {int(row["Слот"]) for row in rows}
            base_slot = ((booked_time.hour - 11) * 2) + 1
            slot_candidates = (base_slot, base_slot + 1)
            slot = next((candidate for candidate in slot_candidates if candidate not in used_slots), None)
            if slot is None:
                return None
            row = await conn.fetchrow(
                """
                INSERT INTO "Полигон" ("Дата", "Время", "Слот", "Название кассы", tg_id, status)
                VALUES ($1, $2, $3, $4, $5, $6)
                RETURNING *
                """,
                day,
                booked_time,
                slot,
                cashbox_name,
                tg_id,
                status,
            )
    return dict(row) if row else None

async def upsert_polygon_booking_from_sheet(
    *,
    day: date,
    booked_time: time,
    slot: int,
    cashbox_name: str,
    status: str,
) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        async with conn.transaction():
            existing = await conn.fetchrow(
                """
                SELECT *
                FROM "Полигон"
                WHERE "Дата" = $1
                  AND "Время" = $2
                  AND "Слот" = $3
                """,
                day,
                booked_time,
                slot,
            )
            if existing:
                row = await conn.fetchrow(
                    """
                    UPDATE "Полигон"
                    SET "Название кассы" = $4,
                        status = $5,
                        updated_at = NOW()
                    WHERE "Дата" = $1
                      AND "Время" = $2
                      AND "Слот" = $3
                    RETURNING *
                    """,
                    day,
                    booked_time,
                    slot,
                    cashbox_name,
                    status,
                )
            else:
                row = await conn.fetchrow(
                    """
                    INSERT INTO "Полигон" ("Дата", "Время", "Слот", "Название кассы", tg_id, status)
                    VALUES ($1, $2, $3, $4, 0, $5)
                    RETURNING *
                    """,
                    day,
                    booked_time,
                    slot,
                    cashbox_name,
                    status,
                )
    return dict(row) if row else None

async def get_polygon_booking(booking_id: int) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT p.*, u.tg_username
            FROM "Полигон" p
            LEFT JOIN users u ON u.tg_id = p.tg_id
            WHERE p."ID Р·Р°РїРёСЃРё" = $1
            """,
            booking_id,
        )
    return dict(row) if row else None


async def update_polygon_booking_status(booking_id: int, status: str) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE "Полигон"
            SET status = $2,
                updated_at = NOW()
            WHERE "ID Р·Р°РїРёСЃРё" = $1
            RETURNING *
            """,
            booking_id,
            status,
        )
    return dict(row) if row else None


async def list_polygon_bookings() -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT p.*, u.tg_username
            FROM "Полигон" p
            LEFT JOIN users u ON u.tg_id = p.tg_id
            ORDER BY p."Р”Р°С‚Р°" ASC, p."Р’СЂРµРјСЏ" ASC, p."РЎР»РѕС‚" ASC, p."ID Р·Р°РїРёСЃРё" ASC
            """
        )
    return [dict(row) for row in rows]


async def get_polygon_day_state(
    day: date,
    polygon_username: str | None,
    tg_id: int | None = None,
) -> dict:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    if tg_id is None:
        return {"blocking_count": 0, "repeat_count": 0}
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (WHERE status IN ('booked', 'repeat_request', 'in_work')) AS blocking_count,
                COUNT(*) FILTER (WHERE status IN ('confirmed', 'canceled', 'no_confirm', 'ran_zero')) AS repeat_count
            FROM "Полигон" p
            WHERE p."Дата" = $1
              AND p.tg_id = $2
            """,
            day,
            tg_id,
        )
    return {
        "blocking_count": int(row["blocking_count"] or 0),
        "repeat_count": int(row["repeat_count"] or 0),
    }

async def ban_polygon_username(polygon_username: str, banned_by_tg_id: int | None = None) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO polygon_bans (polygon_username, banned_by_tg_id)
            VALUES ($1, $2)
            ON CONFLICT (polygon_username) DO UPDATE SET
                banned_by_tg_id = EXCLUDED.banned_by_tg_id,
                updated_at = NOW()
            """,
            polygon_username,
            banned_by_tg_id,
        )


async def unban_polygon_username(polygon_username: str) -> bool:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        result = await conn.execute(
            "DELETE FROM polygon_bans WHERE polygon_username = $1",
            polygon_username,
        )
    return result == "DELETE 1"


async def is_polygon_username_banned(polygon_username: str | None) -> bool:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    if not polygon_username:
        return False
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT 1 FROM polygon_bans WHERE polygon_username = $1",
            polygon_username,
        )
    return row is not None


async def clear_polygon_bookings() -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute('DELETE FROM "Полигон"')


async def get_polygon_bookings_for_reminder(now_value: datetime) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT *
            FROM "Полигон"
            WHERE status IN ('booked', 'repeat_request')
              AND tg_id <> 0
              AND reminder_sent_at IS NULL
              AND (("Р”Р°С‚Р°"::timestamp + "Р’СЂРµРјСЏ") AT TIME ZONE 'Europe/Moscow') <= $1 + INTERVAL '15 minutes'
              AND (("Р”Р°С‚Р°"::timestamp + "Р’СЂРµРјСЏ") AT TIME ZONE 'Europe/Moscow') > $1
            ORDER BY "Р”Р°С‚Р°" ASC, "Р’СЂРµРјСЏ" ASC, "РЎР»РѕС‚" ASC
            """,
            now_value,
        )
    return [dict(row) for row in rows]


async def mark_polygon_reminder_sent(booking_id: int) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE "Полигон"
            SET reminder_sent_at = NOW(),
                updated_at = NOW()
            WHERE "ID Р·Р°РїРёСЃРё" = $1
            """,
            booking_id,
        )


async def get_polygon_bookings_without_confirmation(now_value: datetime) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT *
            FROM "Полигон"
            WHERE status IN ('booked', 'repeat_request')
              AND tg_id <> 0
              AND reminder_sent_at IS NOT NULL
              AND no_confirm_notice_sent_at IS NULL
              AND (("Р”Р°С‚Р°"::timestamp + "Р’СЂРµРјСЏ") AT TIME ZONE 'Europe/Moscow') <= $1 + INTERVAL '5 minutes'
              AND (("Р”Р°С‚Р°"::timestamp + "Р’СЂРµРјСЏ") AT TIME ZONE 'Europe/Moscow') > $1
            ORDER BY "Р”Р°С‚Р°" ASC, "Р’СЂРµРјСЏ" ASC, "РЎР»РѕС‚" ASC
            """,
            now_value,
        )
    return [dict(row) for row in rows]


async def mark_polygon_no_confirmation(booking_id: int) -> dict | None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE "Полигон"
            SET status = 'no_confirm',
                no_confirm_notice_sent_at = NOW(),
                updated_at = NOW()
            WHERE "ID Р·Р°РїРёСЃРё" = $1
              AND status IN ('booked', 'repeat_request')
            RETURNING *
            """,
            booking_id,
        )
    return dict(row) if row else None


async def get_confirmed_polygon_bookings_for_link(now_value: datetime) -> list[dict]:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT *
            FROM "Полигон"
            WHERE status = 'confirmed'
              AND tg_id <> 0
              AND link_sent_at IS NULL
              AND (("Р”Р°С‚Р°"::timestamp + "Р’СЂРµРјСЏ") AT TIME ZONE 'Europe/Moscow') <= $1 + INTERVAL '5 minutes'
              AND (("Р”Р°С‚Р°"::timestamp + "Р’СЂРµРјСЏ") AT TIME ZONE 'Europe/Moscow') > $1 - INTERVAL '1 minutes'
            ORDER BY "Р”Р°С‚Р°" ASC, "Р’СЂРµРјСЏ" ASC, "РЎР»РѕС‚" ASC
            """,
            now_value,
        )
    return [dict(row) for row in rows]


async def mark_polygon_link_sent(booking_id: int) -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE "Полигон"
            SET link_sent_at = NOW(),
                updated_at = NOW()
            WHERE "ID Р·Р°РїРёСЃРё" = $1
            """,
            booking_id,
        )



POLYGON_ACTIVE_STATUSES = ("booked", "confirmed", "repeat_request", "in_work")
POLYGON_SLOT_START_HOUR = 11
POLYGON_TABLE = "\u041f\u043e\u043b\u0438\u0433\u043e\u043d"
POLYGON_COL_ID = "ID \u0437\u0430\u043f\u0438\u0441\u0438"
POLYGON_COL_DATE = "\u0414\u0430\u0442\u0430"
POLYGON_COL_TIME = "\u0412\u0440\u0435\u043c\u044f"
POLYGON_COL_SLOT = "\u0421\u043b\u043e\u0442"
POLYGON_COL_CASHBOX = "\u041d\u0430\u0437\u0432\u0430\u043d\u0438\u0435 \u043a\u0430\u0441\u0441\u044b"


def _quote_ident(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _legacy_text_keys(value: str) -> list[str]:
    keys = [value]
    current = value
    for _ in range(2):
        try:
            current = current.encode("utf-8").decode("cp1251")
        except UnicodeError:
            break
        keys.append(current)
    return keys


def _polygon_aliases(row: dict | None) -> dict | None:
    if row is None:
        return None
    aliases = dict(row)
    for canonical in (POLYGON_COL_ID, POLYGON_COL_DATE, POLYGON_COL_TIME, POLYGON_COL_SLOT, POLYGON_COL_CASHBOX):
        if canonical not in aliases:
            continue
        for legacy in _legacy_text_keys(canonical):
            aliases.setdefault(legacy, aliases[canonical])
    return aliases


async def ensure_polygon_schema() -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    table = _quote_ident(POLYGON_TABLE)
    col_id = _quote_ident(POLYGON_COL_ID)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    col_cashbox = _quote_ident(POLYGON_COL_CASHBOX)
    async with pool.acquire() as conn:
        await conn.execute(
            f'''
            CREATE TABLE IF NOT EXISTS {table} (
                {col_id} BIGSERIAL PRIMARY KEY,
                {col_date} DATE NOT NULL,
                {col_time} TIME NOT NULL,
                {col_slot} INT NOT NULL,
                {col_cashbox} TEXT NOT NULL,
                tg_id BIGINT NOT NULL DEFAULT 0,
                polygon_username TEXT NULL,
                status TEXT NOT NULL DEFAULT 'booked',
                reminder_sent_at TIMESTAMPTZ NULL,
                no_confirm_notice_sent_at TIMESTAMPTZ NULL,
                link_sent_at TIMESTAMPTZ NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            '''
        )
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS tg_id BIGINT NOT NULL DEFAULT 0")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS polygon_username TEXT NULL")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'booked'")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col_id} BIGSERIAL")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col_date} DATE")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col_time} TIME")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col_slot} INT")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col_cashbox} TEXT")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS reminder_sent_at TIMESTAMPTZ NULL")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS no_confirm_notice_sent_at TIMESTAMPTZ NULL")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS link_sent_at TIMESTAMPTZ NULL")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()")
        await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()")
        await conn.execute("DROP INDEX IF EXISTS idx_polygon_active_slot")
        await conn.execute(
            f'''
            CREATE UNIQUE INDEX IF NOT EXISTS idx_polygon_active_slot_clean
            ON {table} ({col_date}, {col_time}, {col_slot})
            WHERE status IN ('booked', 'confirmed', 'repeat_request', 'in_work')
            '''
        )
        await conn.execute(
            f'''
            CREATE INDEX IF NOT EXISTS idx_polygon_reminders_clean
            ON {table} ({col_date}, {col_time}, status, reminder_sent_at, link_sent_at)
            '''
        )


async def get_polygon_taken_counts(day: date) -> dict[time, int]:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'''
            SELECT {col_time}, COUNT(*) AS count
            FROM {table}
            WHERE {col_date} = $1
              AND status = ANY($2::text[])
            GROUP BY {col_time}
            ''',
            day,
            list(POLYGON_ACTIVE_STATUSES),
        )
    return {row[POLYGON_COL_TIME]: int(row["count"]) for row in rows}


async def find_active_polygon_booking(
    cashbox_name: str,
    tg_id: int | None = None,
    check_tg: bool = False,
) -> dict | None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    col_cashbox = _quote_ident(POLYGON_COL_CASHBOX)
    async with pool.acquire() as conn:
        if check_tg and tg_id is not None:
            row = await conn.fetchrow(
                f'''
                SELECT *
                FROM {table}
                WHERE LOWER({col_cashbox}) = LOWER($1)
                  AND tg_id = $2
                  AND status = ANY($3::text[])
                ORDER BY {col_date} DESC, {col_time} DESC, {col_slot} DESC
                LIMIT 1
                ''',
                cashbox_name,
                tg_id,
                list(POLYGON_ACTIVE_STATUSES),
            )
        else:
            row = await conn.fetchrow(
                f'''
                SELECT *
                FROM {table}
                WHERE LOWER({col_cashbox}) = LOWER($1)
                  AND status = ANY($2::text[])
                ORDER BY {col_date} DESC, {col_time} DESC, {col_slot} DESC
                LIMIT 1
                ''',
                cashbox_name,
                list(POLYGON_ACTIVE_STATUSES),
            )
    return _polygon_aliases(dict(row)) if row else None


async def find_active_polygon_booking_for_user(tg_id: int) -> dict | None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f'''
            SELECT *
            FROM {table}
            WHERE tg_id = $1
              AND status = ANY($2::text[])
            ORDER BY {col_date} ASC, {col_time} ASC, {col_slot} ASC
            LIMIT 1
            ''',
            tg_id,
            list(POLYGON_ACTIVE_STATUSES),
        )
    return _polygon_aliases(dict(row)) if row else None


async def count_polygon_bookings_by_cashbox(cashbox_name: str) -> int:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_cashbox = _quote_ident(POLYGON_COL_CASHBOX)
    async with pool.acquire() as conn:
        count = await conn.fetchval(
            f'SELECT COUNT(*) FROM {table} WHERE LOWER({col_cashbox}) = LOWER($1)',
            cashbox_name,
        )
    return int(count or 0)


async def create_polygon_booking(
    *,
    day: date,
    booked_time: time,
    cashbox_name: str,
    tg_id: int,
    polygon_username: str | None = None,
    status: str = "booked",
) -> dict | None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    col_cashbox = _quote_ident(POLYGON_COL_CASHBOX)
    async with pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                f'''
                SELECT {col_slot}
                FROM {table}
                WHERE {col_date} = $1
                  AND {col_time} = $2
                  AND status = ANY($3::text[])
                FOR UPDATE
                ''',
                day,
                booked_time,
                list(POLYGON_ACTIVE_STATUSES),
            )
            used_slots = {int(row[POLYGON_COL_SLOT]) for row in rows}
            base_slot = ((booked_time.hour - POLYGON_SLOT_START_HOUR) * 2) + 1
            slot = next((candidate for candidate in (base_slot, base_slot + 1) if candidate not in used_slots), None)
            if slot is None:
                return None
            row = await conn.fetchrow(
                f'''
                INSERT INTO {table} ({col_date}, {col_time}, {col_slot}, {col_cashbox}, tg_id, polygon_username, status)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                RETURNING *
                ''',
                day,
                booked_time,
                slot,
                cashbox_name,
                tg_id,
                polygon_username,
                status,
            )
    return _polygon_aliases(dict(row)) if row else None


async def upsert_polygon_booking_from_sheet(
    *,
    day: date,
    booked_time: time,
    slot: int,
    cashbox_name: str,
    status: str,
) -> dict | None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    col_cashbox = _quote_ident(POLYGON_COL_CASHBOX)
    async with pool.acquire() as conn:
        existing = await conn.fetchrow(
            f'''
            SELECT *
            FROM {table}
            WHERE {col_date} = $1
              AND {col_time} = $2
              AND {col_slot} = $3
            ''',
            day,
            booked_time,
            slot,
        )
        if existing:
            row = await conn.fetchrow(
                f'''
                UPDATE {table}
                SET {col_cashbox} = $4,
                    status = $5,
                    updated_at = NOW()
                WHERE {col_date} = $1
                  AND {col_time} = $2
                  AND {col_slot} = $3
                RETURNING *
                ''',
                day,
                booked_time,
                slot,
                cashbox_name,
                status,
            )
        else:
            row = await conn.fetchrow(
                f'''
                INSERT INTO {table} ({col_date}, {col_time}, {col_slot}, {col_cashbox}, tg_id, status)
                VALUES ($1, $2, $3, $4, 0, $5)
                RETURNING *
                ''',
                day,
                booked_time,
                slot,
                cashbox_name,
                status,
            )
    return _polygon_aliases(dict(row)) if row else None


async def get_polygon_booking(booking_id: int) -> dict | None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_id = _quote_ident(POLYGON_COL_ID)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f'''
            SELECT p.*, u.tg_username
            FROM {table} p
            LEFT JOIN users u ON u.tg_id = p.tg_id
            WHERE p.{col_id} = $1
            ''',
            booking_id,
        )
    return _polygon_aliases(dict(row)) if row else None


async def update_polygon_booking_status(booking_id: int, status: str) -> dict | None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_id = _quote_ident(POLYGON_COL_ID)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f'''
            UPDATE {table}
            SET status = $2,
                updated_at = NOW()
            WHERE {col_id} = $1
            RETURNING *
            ''',
            booking_id,
            status,
        )
    return _polygon_aliases(dict(row)) if row else None


async def cancel_polygon_booking_for_user(booking_id: int, tg_id: int) -> dict | None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_id = _quote_ident(POLYGON_COL_ID)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f'''
            UPDATE {table}
            SET status = 'canceled',
                updated_at = NOW()
            WHERE {col_id} = $1
              AND tg_id = $2
              AND status = ANY($3::text[])
            RETURNING *
            ''',
            booking_id,
            tg_id,
            list(POLYGON_ACTIVE_STATUSES),
        )
    return _polygon_aliases(dict(row)) if row else None


async def list_polygon_bookings() -> list[dict]:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_id = _quote_ident(POLYGON_COL_ID)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'''
            SELECT p.*, u.tg_username
            FROM {table} p
            LEFT JOIN users u ON u.tg_id = p.tg_id
            ORDER BY p.{col_date} ASC, p.{col_time} ASC, p.{col_slot} ASC, p.{col_id} ASC
            '''
        )
    return [_polygon_aliases(dict(row)) for row in rows]


async def get_polygon_day_state(
    day: date,
    polygon_username: str | None,
    tg_id: int | None = None,
) -> dict:
    await ensure_polygon_schema()
    if tg_id is None and not polygon_username:
        return {"blocking_count": 0, "repeat_count": 0}
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f'''
            SELECT
                COUNT(*) FILTER (WHERE status IN ('booked', 'repeat_request', 'in_work')) AS blocking_count,
                COUNT(*) FILTER (WHERE status IN ('confirmed', 'canceled', 'no_confirm', 'ran_zero')) AS repeat_count
            FROM {table}
            WHERE {col_date} = $1
              AND (
                  ($2::text IS NOT NULL AND LOWER(polygon_username) = LOWER($2))
                  OR ($3::bigint IS NOT NULL AND tg_id = $3)
              )
            ''',
            day,
            polygon_username,
            tg_id,
        )
    return {
        "blocking_count": int(row["blocking_count"] or 0),
        "repeat_count": int(row["repeat_count"] or 0),
    }


async def clear_polygon_bookings() -> None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    async with pool.acquire() as conn:
        await conn.execute(f'DELETE FROM {table}')


async def get_polygon_bookings_for_reminder(now_value: datetime) -> list[dict]:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'''
            SELECT *
            FROM {table}
            WHERE status = 'booked'
              AND tg_id <> 0
              AND reminder_sent_at IS NULL
              AND (({col_date}::timestamp + {col_time}) AT TIME ZONE 'Europe/Moscow') <= $1 + INTERVAL '15 minutes'
              AND (({col_date}::timestamp + {col_time}) AT TIME ZONE 'Europe/Moscow') > $1
            ORDER BY {col_date} ASC, {col_time} ASC, {col_slot} ASC
            ''',
            now_value,
        )
    return [_polygon_aliases(dict(row)) for row in rows]


async def mark_polygon_reminder_sent(booking_id: int) -> None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_id = _quote_ident(POLYGON_COL_ID)
    async with pool.acquire() as conn:
        await conn.execute(
            f'''
            UPDATE {table}
            SET reminder_sent_at = NOW(),
                updated_at = NOW()
            WHERE {col_id} = $1
            ''',
            booking_id,
        )


async def get_polygon_bookings_without_confirmation(now_value: datetime) -> list[dict]:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'''
            SELECT *
            FROM {table}
            WHERE status = 'booked'
              AND tg_id <> 0
              AND reminder_sent_at IS NOT NULL
              AND no_confirm_notice_sent_at IS NULL
              AND (({col_date}::timestamp + {col_time}) AT TIME ZONE 'Europe/Moscow') <= $1 + INTERVAL '5 minutes'
              AND (({col_date}::timestamp + {col_time}) AT TIME ZONE 'Europe/Moscow') > $1
            ORDER BY {col_date} ASC, {col_time} ASC, {col_slot} ASC
            ''',
            now_value,
        )
    return [_polygon_aliases(dict(row)) for row in rows]


async def mark_polygon_no_confirmation(booking_id: int) -> dict | None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_id = _quote_ident(POLYGON_COL_ID)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f'''
            UPDATE {table}
            SET status = 'no_confirm',
                no_confirm_notice_sent_at = NOW(),
                updated_at = NOW()
            WHERE {col_id} = $1
              AND status = 'booked'
            RETURNING *
            ''',
            booking_id,
        )
    return _polygon_aliases(dict(row)) if row else None


async def get_confirmed_polygon_bookings_for_link(now_value: datetime) -> list[dict]:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_date = _quote_ident(POLYGON_COL_DATE)
    col_time = _quote_ident(POLYGON_COL_TIME)
    col_slot = _quote_ident(POLYGON_COL_SLOT)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'''
            SELECT *
            FROM {table}
            WHERE status = 'confirmed'
              AND tg_id <> 0
              AND link_sent_at IS NULL
              AND (({col_date}::timestamp + {col_time}) AT TIME ZONE 'Europe/Moscow') <= $1 + INTERVAL '5 minutes'
              AND (({col_date}::timestamp + {col_time}) AT TIME ZONE 'Europe/Moscow') > $1 - INTERVAL '1 minutes'
            ORDER BY {col_date} ASC, {col_time} ASC, {col_slot} ASC
            ''',
            now_value,
        )
    return [_polygon_aliases(dict(row)) for row in rows]


async def mark_polygon_link_sent(booking_id: int) -> None:
    await ensure_polygon_schema()
    table = _quote_ident(POLYGON_TABLE)
    col_id = _quote_ident(POLYGON_COL_ID)
    async with pool.acquire() as conn:
        await conn.execute(
            f'''
            UPDATE {table}
            SET link_sent_at = NOW(),
                updated_at = NOW()
            WHERE {col_id} = $1
            ''',
            booking_id,
        )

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
            WHERE status <> 'СѓРґР°Р»РµРЅ'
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
              AND status = 'РѕС‚Р»РѕР¶РµРЅ'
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
            WHERE status = 'РѕС‚Р»РѕР¶РµРЅ'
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
    return await update_push_status(push_id, "РѕС‚РјРµРЅРµРЅ")


async def delete_push(push_id: int) -> dict | None:
    return await update_push_status(push_id, "СѓРґР°Р»РµРЅ")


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


async def replace_cashlist(
    *,
    original_filename: str,
    file_data: bytes,
    source_chat_id: int,
    source_message_id: int,
    uploaded_by_tg_id: int | None,
    rows: list[dict],
) -> dict:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        async with conn.transaction():
            version = await conn.fetchval("SELECT COALESCE(MAX(version), 0) + 1 FROM cashlist_versions")
            created_at = await conn.fetchval("SELECT NOW()")
            stored_name = f"cashlist {created_at:%Y-%m-%d %H-%M-%S} v{version} Active"
            await conn.execute(
                """
                UPDATE cashlist_versions
                SET status = 'unactive',
                    updated_at = NOW()
                WHERE status = 'Active'
                """
            )
            version_row = await conn.fetchrow(
                """
                INSERT INTO cashlist_versions (
                    stored_name,
                    original_filename,
                    file_data,
                    version,
                    status,
                    source_chat_id,
                    source_message_id,
                    uploaded_by_tg_id
                )
                VALUES ($1, $2, $3, $4, 'Active', $5, $6, $7)
                RETURNING *
                """,
                stored_name,
                original_filename,
                file_data,
                version,
                source_chat_id,
                source_message_id,
                uploaded_by_tg_id,
            )
            version_id = int(version_row["id"])
            loaded_count = 0
            for item in rows:
                tag_id = await _upsert_title(conn, "tag_list", "tag_id", item.get("tag"))
                geo_id = await _upsert_geo(conn, item.get("geo"), item.get("currency"))
                manager_id = await _upsert_title(conn, "manager_list", "manager_id", item.get("manager"))
                for username in item.get("contact_usernames", []):
                    await conn.execute(
                        """
                        INSERT INTO cash_contacts (tg_username, role)
                        VALUES ($1, 'casher')
                        ON CONFLICT (tg_username) DO UPDATE SET
                            role = 'casher',
                            updated_at = NOW()
                        """,
                        username,
                    )
                    await conn.execute(
                        """
                        UPDATE users
                        SET role = 'casher',
                            access_level = 2,
                            updated_at = NOW()
                        WHERE tg_username ILIKE $1
                        """,
                        username,
                    )
                cash_row = await conn.fetchrow(
                    """
                    INSERT INTO cash_list (
                        version_id,
                        number,
                        title,
                        tag_id,
                        manager_id,
                        fg,
                        geo_id,
                        contacts,
                        start_date,
                        currency,
                        account_number,
                        extra_names,
                        combo,
                        source_row
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
                    RETURNING cash_id
                    """,
                    version_id,
                    item["number"],
                    item["title"],
                    tag_id,
                    manager_id,
                    item["fg"],
                    geo_id,
                    item.get("contacts"),
                    item.get("start_date"),
                    item.get("currency"),
                    item.get("account_number"),
                    item.get("extra_names"),
                    item["combo"],
                    item["source_row"],
                )
                cash_id = int(cash_row["cash_id"])
                aliases = item.get("aliases", [])
                await conn.executemany(
                    """
                    INSERT INTO cash_name_aliases (cash_id, alias, normalized_alias)
                    VALUES ($1, $2, $3)
                    ON CONFLICT (cash_id, normalized_alias) DO NOTHING
                    """,
                    [(cash_id, alias, _normalize_cash_alias(alias)) for alias in aliases],
                )
                loaded_count += 1
    result = dict(version_row)
    result["loaded_count"] = loaded_count
    return result


async def _upsert_title(conn: asyncpg.Connection, table: str, id_column: str, title: str | None) -> int | None:
    if not title:
        return None
    row = await conn.fetchrow(
        f"""
        INSERT INTO {table} (title)
        VALUES ($1)
        ON CONFLICT (title) DO UPDATE SET updated_at = NOW()
        RETURNING {id_column}
        """,
        title,
    )
    return int(row[id_column])


async def _upsert_geo(conn: asyncpg.Connection, title: str | None, currency: str | None) -> int | None:
    if not title:
        return None
    geo_currency = currency or title
    row = await conn.fetchrow(
        """
        INSERT INTO geo_list (title, currency)
        VALUES ($1, $2)
        ON CONFLICT (title) DO UPDATE SET
            currency = EXCLUDED.currency,
            updated_at = NOW()
        RETURNING geo_id
        """,
        title,
        geo_currency,
    )
    return int(row["geo_id"])


def _normalize_cash_alias(value: str) -> str:
    return "".join(str(value).lower().split())


async def delete_cashlist_versions(mode: str) -> int:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    if mode not in {"all", "old", "actual"}:
        raise ValueError("Unknown cashlist delete mode")
    async with pool.acquire() as conn:
        if mode == "old":
            result = await conn.execute("DELETE FROM cashlist_versions WHERE status <> 'Active'")
        elif mode == "actual":
            result = await conn.execute("DELETE FROM cashlist_versions WHERE status = 'Active'")
        else:
            deleted = await conn.fetchval("SELECT COUNT(*) FROM cashlist_versions")
            await conn.execute(
                """
                TRUNCATE TABLE
                    cash_name_aliases,
                    cash_list,
                    cash_contacts,
                    manager_list,
                    geo_list,
                    tag_list,
                    cashlist_versions
                RESTART IDENTITY CASCADE
                """
            )
            return int(deleted)
    return int(result.split()[-1])


async def clear_database() -> None:
    if pool is None:
        raise RuntimeError("Database pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute(
            """
            TRUNCATE TABLE
                cash_name_aliases,
                cash_list,
                cash_contacts,
                manager_list,
                geo_list,
                tag_list,
                cashlist_versions,
                push_deliveries,
                pushes,
                custom_command_access,
                users,
                groups
            RESTART IDENTITY CASCADE
            """
        )
