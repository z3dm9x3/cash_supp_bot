import asyncio
import contextlib
from datetime import datetime, timedelta, timezone

from aiogram import Bot, Dispatcher, Router
from aiogram.filters import Command, CommandObject
from aiogram.types import CallbackQuery, ChatMemberUpdated, InlineKeyboardButton, InlineKeyboardMarkup, Message

from config import BOT_TOKEN, OWNER_ID
from database import (
    add_or_update_group,
    GroupType,
    cancel_push,
    close_db,
    connect_db,
    create_or_update_user,
    create_push,
    deactivate_group,
    delete_push,
    get_active_groups,
    get_active_groups_by_type,
    get_command_group,
    get_due_pushes,
    get_group_by_chat_id,
    get_push_target_groups,
    get_latest_pending_push_for_source,
    get_push_by_id,
    get_user_by_id,
    get_user_by_mel_id,
    get_user_by_tg_id,
    get_user_by_username,
    hard_delete_push,
    init_db,
    list_active_commands,
    list_push_deliveries,
    list_pushes,
    list_users,
    record_push_deliveries,
    schedule_push,
    update_push_status,
    update_group_type,
    user_has_custom_access,
)

router = Router()
MSK = timezone(timedelta(hours=3))
PUSH_WORKER_TASK: asyncio.Task | None = None
PENDING_NEWS_PUSHES: dict[tuple[int, int], int] = {}
NEWS_FLOW_MESSAGES: dict[int, dict] = {}
NEWS_TIMEOUT_TASKS: dict[tuple[int, int], asyncio.Task] = {}

STATUS_WAITING_TIME = "ожидает времени"
STATUS_PENDING = "отложен"
STATUS_SENT_NOW = "отправлен сразу"
STATUS_SENT_SCHEDULED = "отправлен отложено"
STATUS_CANCELED = "отменен"
STATUS_DELETED = "удален"
STATUS_FAILED = "не доставлен"


ROLE_LEVELS = {
    "blocked": -1,
    "user": 1,
    "support": 3,
    "operator": 3,
    "custom": 1,
    "admin": 9,
}

COMMAND_ALIASES = {
    "/p": "/push",
    "/u": "/user",
    "/ulist": "/user_list",
    "/g": "/groups",
    "/glist": "/groups",
    "/group_list": "/groups",
    "/gtype": "/group_type",
    "/renews": "/restart_news",
}

SYSTEM_COMMANDS = {
    "/user",
    "/user_list",
    "/groups",
    "/group_type",
    "/dev",
    "/dev_admin",
    "/dev_support",
    "/dev_user",
    "/dev_ban",
    "/dev_unban",
    "/dev_iam",
}

NEWS_COMMANDS = {
    "/push",
    "/push_now",
    "/push_list",
    "/push_cancel",
    "/push_delete",
    "/restart_news",
}

PUBLIC_COMMANDS = {"/help", "/h"}


def canonical_command_name(command_name: str) -> str:
    return COMMAND_ALIASES.get(command_name, command_name)


def is_news_role(role: str | None) -> bool:
    return role == GroupType.NEWS.value


def is_operator_role(role: str | None) -> bool:
    return role in {GroupType.OPERATOR.value, GroupType.SUPPORT.value}


def is_kassa_role(role: str | None) -> bool:
    return role == GroupType.KASSA.value


COMMAND_DISPLAY = {
    "/help": [],
    "/h": [],
    "/user": ["/u"],
    "/user_list": ["/ulist"],
    "/groups": ["/g", "/glist", "/group_list"],
    "/group_type": ["/gtype"],
    "/push": ["/p"],
    "/push_now": [],
    "/push_list": [],
    "/push_cancel": [],
    "/push_delete": [],
    "/restart_news": ["/renews"],
    "/dev": [],
    "/dev_admin": [],
    "/dev_support": [],
    "/dev_user": [],
    "/dev_ban": [],
    "/dev_unban": [],
    "/dev_iam": [],
}


def display_command_line(command_name: str) -> str:
    aliases = COMMAND_DISPLAY.get(command_name, [])
    if aliases:
        return f"{command_name}, {', '.join(aliases)}"
    return command_name


def commands_for_chat_context(chat_context: str) -> set[str]:
    if chat_context == "private":
        return set(COMMAND_DISPLAY)
    if chat_context == GroupType.LOGS.value:
        return set(COMMAND_DISPLAY)
    if chat_context == GroupType.KASSA.value:
        return {"/dev", "/dev_admin", "/dev_support", "/dev_user", "/dev_ban", "/dev_unban", "/dev_iam"}
    if chat_context == GroupType.NEWS.value:
        return PUBLIC_COMMANDS | NEWS_COMMANDS
    if chat_context in {
        GroupType.INCOME.value,
        GroupType.COORDINATOR.value,
        GroupType.OPERATOR.value,
    }:
        return PUBLIC_COMMANDS
    return set()


async def get_chat_role(message: Message) -> str | None:
    if message.chat.type == "private":
        return "private"
    group = await get_group_by_chat_id(message.chat.id)
    if not group:
        return None
    role = group.get("role")
    if not role:
        return None
    role_value = str(role).upper()
    if role_value == GroupType.SUPPORT.value:
        return GroupType.OPERATOR.value
    return role_value


async def is_private_or_logs(message: Message) -> bool:
    if message.chat.type == "private":
        return True
    return await get_chat_role(message) == GroupType.LOGS.value


def normalize_username(username: str) -> str:
    value = username.strip()
    if value.startswith("@"):
        value = value[1:]
    return value


def parse_group_type(value: str) -> GroupType | None:
    if value.strip().lower() == "none":
        return None
    try:
        return GroupType(value.strip().upper())
    except ValueError:
        return None


def format_group_type_list() -> str:
    return ", ".join([item.value for item in GroupType] + ["none"])


def is_service_command(command_name: str) -> bool:
    return canonical_command_name(command_name) in SYSTEM_COMMANDS or canonical_command_name(command_name) in {"/help", "/h"}


async def resolve_user_by_query(query: str) -> dict | None:
    value = query.strip()
    if not value:
        return None

    if value.startswith("SUPP-"):
        suffix = value[5:]
        if suffix.isdigit():
            return await get_user_by_id(int(suffix))

    if value.startswith("@") or value.isidentifier():
        return await get_user_by_username(normalize_username(value))

    if value.isdigit():
        user = await get_user_by_tg_id(int(value))
        if user:
            return user
        return await get_user_by_mel_id(value)

    return None


async def upsert_seen_user(message: Message) -> dict | None:
    if not message.from_user:
        return None

    tg_id = message.from_user.id
    username = message.from_user.username

    existing = await get_user_by_tg_id(tg_id)
    if existing is None:
        role = "admin" if tg_id == OWNER_ID else "user"
        access_level = ROLE_LEVELS[role]
    else:
        role = existing["role"]
        access_level = existing["access_level"]
        if tg_id == OWNER_ID:
            role = "admin"
            access_level = 9

    return await create_or_update_user(
        tg_id=tg_id,
        tg_username=username,
        role=role,
        access_level=access_level,
    )


async def get_or_create_message_user(message: Message) -> dict | None:
    user = await upsert_seen_user(message)
    if user and message.from_user and message.from_user.id == OWNER_ID:
        return user
    return user


async def load_current_user(message: Message) -> dict | None:
    if not message.from_user:
        return None
    user = await get_user_by_tg_id(message.from_user.id)
    if user is None:
        user = await upsert_seen_user(message)
    if user and message.from_user.id == OWNER_ID:
        if user["role"] != "admin" or user["access_level"] != 9:
            user = await create_or_update_user(
                tg_id=message.from_user.id,
                tg_username=message.from_user.username,
                role="admin",
                access_level=9,
            )
    return user


async def has_min_access(message: Message, min_level: int) -> bool:
    user = await load_current_user(message)
    if not user:
        return False
    return int(user["access_level"]) >= min_level


def text_preview(text: str) -> str:
    clean = " ".join(text.split())
    return clean if len(clean) <= 50 else clean[:47] + "..."


def format_push_dt(value: datetime | None) -> str:
    if value is None:
        return "без даты"
    local_value = value.astimezone(MSK)
    if local_value.year == datetime.now(MSK).year:
        return local_value.strftime("%d.%m %H:%M")
    return local_value.strftime("%d.%m.%Y %H:%M")


def parse_push_schedule(args: str | None) -> datetime | None:
    now = datetime.now(MSK)
    args = (args or "").strip()
    if not args:
        minute_slot = ((now.minute // 15) + 1) * 15
        candidate = now.replace(second=0, microsecond=0)
        if minute_slot >= 60:
            candidate = candidate + timedelta(hours=1)
            candidate = candidate.replace(minute=0)
        else:
            candidate = candidate.replace(minute=minute_slot)
        if (candidate - now) < timedelta(minutes=5):
            candidate += timedelta(minutes=15)
        return candidate

    tokens = args.split()
    date_token = None
    time_token = None
    for token in tokens:
        if ":" in token:
            time_token = token
        elif "." in token:
            date_token = token

    if len(tokens) == 1:
        if ":" in tokens[0]:
            time_token = tokens[0]
        elif "." in tokens[0]:
            date_token = tokens[0]
    elif len(tokens) >= 2:
        if ":" in tokens[0] and "." in tokens[1]:
            time_token, date_token = tokens[0], tokens[1]
        elif "." in tokens[0] and ":" in tokens[1]:
            date_token, time_token = tokens[0], tokens[1]

    if date_token is None and time_token is None:
        return None

    hour = 12
    minute = 0
    year = now.year
    month = now.month
    day = now.day

    if time_token:
        try:
            hour, minute = map(int, time_token.split(":", 1))
        except ValueError:
            return None

    if date_token:
        parts = date_token.split(".")
        try:
            if len(parts) == 2:
                day, month = int(parts[0]), int(parts[1])
            elif len(parts) == 3:
                day, month, year = int(parts[0]), int(parts[1]), int(parts[2])
            else:
                return None
        except ValueError:
            return None

    try:
        scheduled = datetime(year, month, day, hour, minute, tzinfo=MSK)
    except ValueError:
        return None

    return scheduled if scheduled > now else None


def parse_news_schedule(value: str) -> datetime | None:
    now = datetime.now(MSK)
    text = " ".join(value.strip().lower().split())
    if not text:
        return None

    if text in {"отмена", "назад", "стоп"}:
        return None

    if text in {"0", "сейчас"}:
        return now

    if text.isdigit():
        return now + timedelta(minutes=int(text))

    named_times = {
        "завтра": (1, 13, 0),
        "утром": (1, 13, 0),
        "днем": (0, 15, 0),
        "днём": (0, 15, 0),
        "вечером": (0, 19, 0),
    }
    if text in named_times:
        day_offset, hour, minute = named_times[text]
        scheduled = (now + timedelta(days=day_offset)).replace(
            hour=hour,
            minute=minute,
            second=0,
            microsecond=0,
        )
        if scheduled <= now:
            scheduled += timedelta(days=1)
        return scheduled

    tokens = text.split()
    if len(tokens) > 2:
        return None

    time_token = next((token for token in tokens if ":" in token), None)
    date_token = next((token for token in tokens if "." in token), None)
    if time_token is None and date_token is None:
        return None

    hour = 13 if date_token and time_token is None else now.hour
    minute = 0 if date_token and time_token is None else now.minute
    day = now.day
    month = now.month
    year = now.year

    if time_token:
        try:
            hour, minute = map(int, time_token.split(":", 1))
        except ValueError:
            return None

    if date_token:
        parts = date_token.split(".")
        try:
            if len(parts) == 2:
                day, month = int(parts[0]), int(parts[1])
            elif len(parts) == 3:
                day, month = int(parts[0]), int(parts[1])
                year_part = int(parts[2])
                year = 2000 + year_part if year_part < 100 else year_part
            else:
                return None
        except ValueError:
            return None

    try:
        scheduled = datetime(year, month, day, hour, minute, tzinfo=MSK)
    except ValueError:
        return None

    if time_token and date_token is None and scheduled <= now:
        scheduled += timedelta(days=1)
    if date_token and scheduled <= now:
        if len(date_token.split(".")) == 2:
            try:
                scheduled = scheduled.replace(year=scheduled.year + 1)
            except ValueError:
                return None
        else:
            return None
    return scheduled if scheduled >= now else None


def is_cancel_text(value: str) -> bool:
    return value.strip().lower() in {"отмена", "назад", "стоп"}


def push_action_keyboard(push_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="Отправить сейчас", callback_data=f"push_now:{push_id}"),
                InlineKeyboardButton(text="Отменить", callback_data=f"push_cancel:{push_id}"),
            ]
        ]
    )


def push_success_keyboard(push_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Успешно", callback_data=f"push_info:{push_id}")]
        ]
    )


def push_failed_keyboard(push_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Детали", callback_data=f"push_info:{push_id}")]
        ]
    )


def push_cancel_only_keyboard(push_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Отменить", callback_data=f"push_cancel:{push_id}")]
        ]
    )


def describe_news_schedule(scheduled_at: datetime, raw_value: str) -> str:
    value = raw_value.strip()
    if value.isdigit():
        return f"через {int(value)} минут"
    if scheduled_at <= datetime.now(MSK):
        return "сейчас"
    return f"в {format_push_dt(scheduled_at)}"


async def news_flow_timeout(bot: Bot, chat_id: int, tg_id: int, push_id: int) -> None:
    try:
        await asyncio.sleep(15 * 60)
        pending_key = (chat_id, tg_id)
        if PENDING_NEWS_PUSHES.get(pending_key) != push_id:
            return
        PENDING_NEWS_PUSHES.pop(pending_key, None)
        NEWS_TIMEOUT_TASKS.pop(pending_key, None)
        await delete_tracked_news_message(bot, push_id, "prompt_message_id")
        await hard_delete_push(push_id)
        clear_news_flow(push_id)
        await send_log(bot, f"Группа новостей: сообщение {push_id} окончательно удалено по таймеру ожидания.", channel="News")
    except asyncio.CancelledError:
        raise


def render_push_line(push: dict) -> str:
    status_map = {
        "отложен": "Отложен",
        "отправлен сразу": "Отправлен сразу",
        "отправлен отложено": "Отправлен отложено",
        "отменен": "Отменен",
        "удален": "Удален",
        "не доставлен": "Не доставлен",
    }
    return (
        f"{push['id']} | {format_push_dt(push['scheduled_at'])} | "
        f"{status_map.get(push['status'], push['status'])} | {push['text_preview']}"
    )


async def send_text_to_active_groups(bot: Bot, text: str) -> dict:
    groups = await get_push_target_groups()
    sent = 0
    failed = 0
    delivered_groups = []
    if not groups:
        return {"total": 0, "sent": 0, "failed": 0, "groups": []}
    for group in groups:
        try:
            await bot.send_message(chat_id=group["chat_id"], text=text)
            sent += 1
            delivered_groups.append(group)
        except Exception:
            failed += 1
        await asyncio.sleep(1.1)
    return {"total": len(groups), "sent": sent, "failed": failed, "groups": delivered_groups}


async def send_log(bot: Bot, text: str, channel: str = "System") -> None:
    groups = await get_active_groups_by_type(GroupType.LOGS)
    for group in groups:
        with contextlib.suppress(Exception):
            await bot.send_message(chat_id=group["chat_id"], text=f"[{channel}] {text}")


async def delete_bot_message(bot: Bot, chat_id: int | None, message_id: int | None) -> None:
    if chat_id is None or message_id is None:
        return
    with contextlib.suppress(Exception):
        await bot.delete_message(chat_id=chat_id, message_id=message_id)


def track_news_message(push_id: int, key: str, message: Message | None) -> None:
    if message is None:
        return
    state = NEWS_FLOW_MESSAGES.setdefault(push_id, {})
    state["chat_id"] = message.chat.id
    state[key] = message.message_id


async def delete_tracked_news_message(bot: Bot, push_id: int, key: str) -> None:
    state = NEWS_FLOW_MESSAGES.get(push_id, {})
    await delete_bot_message(bot, state.get("chat_id"), state.get(key))
    state.pop(key, None)


def clear_news_timeout(pending_key: tuple[int, int]) -> None:
    task = NEWS_TIMEOUT_TASKS.pop(pending_key, None)
    if task and not task.done():
        task.cancel()


def clear_news_flow(push_id: int) -> None:
    NEWS_FLOW_MESSAGES.pop(push_id, None)


async def publish_push(bot: Bot, push: dict, sent_status: str = STATUS_SENT_SCHEDULED) -> dict:
    try:
        result = await send_text_to_active_groups(bot, push["text"])
    except Exception:
        await update_push_status(
            push["id"],
            STATUS_FAILED,
            published_at=datetime.now(timezone.utc),
            error_text="Что-то пошло не так",
        )
        return {"total": 0, "sent": 0, "failed": 0, "groups": [], "error": "unknown"}

    if result["total"] == 0:
        await update_push_status(
            push["id"],
            STATUS_FAILED,
            published_at=datetime.now(timezone.utc),
            error_text="Нет доступных групп",
        )
    elif result["sent"] > 0:
        await record_push_deliveries(push["id"], result["groups"])
        await update_push_status(
            push["id"],
            sent_status,
            published_at=datetime.now(timezone.utc),
            error_text=None,
        )
    else:
        await update_push_status(
            push["id"],
            STATUS_FAILED,
            published_at=datetime.now(timezone.utc),
            error_text="Что-то пошло не так",
        )
    return result


async def finish_news_push(bot: Bot, push: dict, result: dict) -> None:
    await delete_tracked_news_message(bot, push["id"], "scheduled_message_id")
    current = await get_push_by_id(push["id"])
    if not current:
        state = NEWS_FLOW_MESSAGES.get(push["id"], {})
        sent = await bot.send_message(
            chat_id=state.get("chat_id"),
            text=f"Сообщение {push['id']} не было отправлено",
            reply_markup=push_failed_keyboard(push["id"]),
        )
        track_news_message(push["id"], "final_message_id", sent)
        return

    state = NEWS_FLOW_MESSAGES.get(push["id"], {})
    chat_id = state.get("chat_id") or push["source_chat_id"]
    if current["status"] in {STATUS_SENT_NOW, STATUS_SENT_SCHEDULED}:
        sent = await bot.send_message(
            chat_id=chat_id,
            text=f"Сообщение {push['id']} успешно отправлено",
            reply_markup=push_success_keyboard(push["id"]),
        )
    else:
        sent = await bot.send_message(
            chat_id=chat_id,
            text=f"Сообщение {push['id']} не было отправлено",
            reply_markup=push_failed_keyboard(push["id"]),
        )
    track_news_message(push["id"], "final_message_id", sent)


async def fail_news_push_from_button(
    bot: Bot,
    push_id: int,
    chat_id: int | None,
    reason: str,
) -> None:
    await delete_tracked_news_message(bot, push_id, "scheduled_message_id")
    state = NEWS_FLOW_MESSAGES.setdefault(push_id, {})
    state["error_text"] = reason
    state["status"] = STATUS_FAILED
    target_chat_id = chat_id or state.get("chat_id")
    if target_chat_id is None:
        return
    sent = await bot.send_message(
        chat_id=target_chat_id,
        text=f"Сообщение {push_id} не было отправлено",
        reply_markup=push_failed_keyboard(push_id),
    )
    track_news_message(push_id, "final_message_id", sent)


async def push_worker(bot: Bot) -> None:
    while True:
        try:
            due_pushes = await get_due_pushes(datetime.now(timezone.utc))
            for push in due_pushes:
                current = await get_push_by_id(push["id"])
                if not current or current["status"] != STATUS_PENDING:
                    continue
                result = await publish_push(bot, current)
                await finish_news_push(bot, current, result)
                await send_log(
                    bot,
                    f"Группа новостей: сообщение {current['id']} статус создано, "
                    f"время отправки {format_push_dt(current['scheduled_at'])}, метод schedule.",
                    channel="News",
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        await asyncio.sleep(45)


async def deny_if_not_allowed(message: Message, command_name: str, allow_support_dev: bool = False) -> bool:
    allowed = await can_run_command(message, command_name, require_admin_private=(message.chat.type == "private"))
    if not allowed:
        await reply_command_denied(message)
    return not allowed


async def build_available_commands_text(message: Message, user: dict) -> str:
    group = await get_group_by_chat_id(message.chat.id) if message.chat.type != "private" else None
    chat_context = get_chat_context(message, group)
    commands = await list_active_commands()
    lines = ["Доступные команды:"]
    allowed = commands_for_chat_context(chat_context)
    for command in commands:
        canonical = canonical_command_name(command["command"])
        if canonical not in allowed:
            continue
        if canonical.startswith("/dev") and chat_context not in {"private", GroupType.LOGS.value, GroupType.KASSA.value}:
            continue
        group = await get_command_group(command["group_code"])
        if not group:
            continue
        if user["role"] == "custom":
            if await user_has_custom_access(user["id"], canonical):
                lines.append(f"{display_command_line(canonical)} - {command['title']}")
            continue
        if int(user["access_level"]) >= int(group["access_level"]):
            lines.append(f"{display_command_line(canonical)} - {command['title']}")
    return "\n".join(lines)


def normalize_user_role(value: str) -> str | None:
    role = value.strip().lower()
    return role if role in ROLE_LEVELS else None


def format_user_line(user: dict) -> str:
    username = f"@{user['tg_username']}" if user["tg_username"] else "-"
    mel_id = user["mel_id"] or "-"
    return (
        f"{user['id']} | tg:{user['tg_id']} | {username} | "
        f"mel:{mel_id} | {user['role']} | lvl:{user['access_level']}"
    )


def get_chat_context(message: Message, group: dict | None = None) -> str:
    if message.chat.type == "private":
        return "private"
    if group and group.get("role"):
        role = str(group["role"]).upper()
        if role == GroupType.SUPPORT.value:
            role = GroupType.OPERATOR.value
        if role in {GroupType.INCOME.value, GroupType.COORDINATOR.value, GroupType.OPERATOR.value, GroupType.LOGS.value, GroupType.NEWS.value}:
            return role
    return message.chat.type.upper()


def command_allowed_in_chat(chat_context: str, command_name: str) -> bool:
    command_name = canonical_command_name(command_name)
    if chat_context == "private":
        return True
    if chat_context == GroupType.LOGS.value:
        return True
    if chat_context == GroupType.KASSA.value:
        return command_name.startswith("/dev")
    if chat_context == GroupType.NEWS.value:
        return command_name in PUBLIC_COMMANDS | NEWS_COMMANDS
    if chat_context in {
        GroupType.INCOME.value,
        GroupType.COORDINATOR.value,
        GroupType.OPERATOR.value,
    }:
        return command_name in PUBLIC_COMMANDS
    return False


async def can_run_command(message: Message, command_name: str, require_admin_private: bool = True) -> bool:
    current = await load_current_user(message)
    if not current:
        return False

    group = await get_group_by_chat_id(message.chat.id) if message.chat.type != "private" else None
    chat_context = get_chat_context(message, group)
    if message.chat.type == "private":
        if require_admin_private and int(current["access_level"]) < 9:
            return False
    elif not command_allowed_in_chat(chat_context, command_name):
        return False

    command_name = canonical_command_name(command_name)
    if command_name in PUBLIC_COMMANDS:
        return True

    if chat_context == GroupType.KASSA.value:
        return command_name.startswith("/dev")

    if message.chat.type != "private" and chat_context == GroupType.LOGS.value:
        return True

    if current["role"] == "custom":
        return await user_has_custom_access(current["id"], command_name)

    group = await get_command_group(command_name)
    if not group:
        return True
    return int(current["access_level"]) >= int(group["access_level"])


async def reply_command_denied(message: Message) -> None:
    await message.answer("Команда недоступна в этом чате.")


@router.my_chat_member()
async def on_my_chat_member(event: ChatMemberUpdated) -> None:
    chat = event.chat
    if chat.type not in {"group", "supergroup"}:
        return
    status = event.new_chat_member.status
    title = chat.title or str(chat.id)
    if status in {"member", "administrator"}:
        await add_or_update_group(chat_id=chat.id, title=title)
    elif status in {"left", "kicked"}:
        await deactivate_group(chat.id)


@router.message(Command("start"))
async def cmd_start(message: Message) -> None:
    user = await upsert_seen_user(message)
    if message.chat.type != "private":
        return
    if user and user["role"] == "blocked":
        await message.answer("Вы заблокированы.")
        return
    await message.answer(
        "Push-бот запущен.\n\n"
        "Используй /help для списка доступных команд."
    )


@router.message(Command("help"))
async def cmd_help(message: Message) -> None:
    if not await can_run_command(message, "/help", require_admin_private=True):
        await reply_command_denied(message)
        return
    user = await load_current_user(message)
    if not user:
        return
    await message.answer(await build_available_commands_text(message, user))


@router.message(Command("h"))
async def cmd_help_short(message: Message) -> None:
    if not await can_run_command(message, "/h", require_admin_private=True):
        await reply_command_denied(message)
        return
    user = await load_current_user(message)
    if not user:
        return
    group = await get_group_by_chat_id(message.chat.id) if message.chat.type != "private" else None
    chat_context = get_chat_context(message, group)
    allowed = commands_for_chat_context(chat_context)
    lines = ["Сокращения:"]
    for canonical, aliases in COMMAND_DISPLAY.items():
        if canonical not in allowed or not aliases:
            continue
        if user["access_level"] < 9 and message.chat.type == "private":
            continue
        if canonical == "/dev":
            continue
        if canonical == "/restart_news" and chat_context != GroupType.NEWS.value:
            continue
        lines.append(f"{canonical}, {', '.join(aliases)}")
    await message.answer("\n".join(lines))


@router.message(Command("dev"))
async def cmd_dev(message: Message) -> None:
    if not await can_run_command(message, "/dev", require_admin_private=True):
        await reply_command_denied(message)
        return
    await message.answer(
        "\n".join(
            [
                "DEV-команды:",
                "/dev_admin",
                "/dev_support",
                "/dev_user",
                "/dev_ban",
                "/dev_unban",
                "/dev_iam",
            ]
        )
    )


async def _handle_user_command(message: Message, command: CommandObject) -> None:
    if await deny_if_not_allowed(message, "/user"):
        return
    if not await is_private_or_logs(message):
        return
    current = await load_current_user(message)
    if not current:
        return

    args = (command.args or "").split()
    if not args:
        await message.answer(await build_available_commands_text(current))
        return

    if len(args) != 2:
        await message.answer("Используй /user type ID.")
        return

    if int(current["access_level"]) < 3:
        return

    role = normalize_user_role(args[0])
    if role is None:
        await message.answer("Неизвестный type. Доступно: blocked, user, support, custom, admin.")
        return

    target = await resolve_user_by_query(args[1])
    if not target:
        await message.answer("Пользователь не найден.")
        return

    updated = await create_or_update_user(
        tg_id=target["tg_id"],
        tg_username=target["tg_username"],
        role=role,
        access_level=ROLE_LEVELS[role],
    )
    await message.answer(f"{updated['id']} -> {role}.")


@router.message(Command("user"))
async def cmd_user(message: Message, command: CommandObject) -> None:
    await _handle_user_command(message, command)


@router.message(Command("u"))
async def cmd_user_short(message: Message, command: CommandObject) -> None:
    await _handle_user_command(message, command)


async def _handle_user_list(message: Message, command: CommandObject) -> None:
    if not await can_run_command(message, "/user_list", require_admin_private=True):
        await reply_command_denied(message)
        return
    if not await is_private_or_logs(message):
        return

    args = (command.args or "").split()
    if len(args) > 1:
        await message.answer("Используй /user_list, /user_list type или /user_list untype.")
        return

    role = None
    exclude_role = None
    if args:
        raw_filter = args[0].strip().lower()
        if raw_filter.startswith("un") and len(raw_filter) > 2:
            exclude_role = normalize_user_role(raw_filter[2:])
            if exclude_role is None:
                await message.answer("Неизвестный type.")
                return
        else:
            role = normalize_user_role(raw_filter)
            if role is None:
                await message.answer("Неизвестный type.")
                return

    users = await list_users(role=role, exclude_role=exclude_role)
    if not users:
        await message.answer("Пользователей нет.")
        return
    await message.answer("\n".join(["Пользователи:"] + [format_user_line(user) for user in users]))


@router.message(Command("user_list"))
@router.message(Command("ulist"))
async def cmd_user_list(message: Message, command: CommandObject) -> None:
    await _handle_user_list(message, command)


async def _send_group_list(message: Message) -> None:
    groups = await get_active_groups()
    if not groups:
        await message.answer("???????? ????? ???? ???.")
        return
    title_width = max(len("????????"), *(len(str(g["title"])) for g in groups))
    id_width = max(len("ID"), *(len(str(g["chat_id"])) for g in groups))
    type_width = max(len("???"), *(len(str(g["role"] or "none")) for g in groups))
    lines = [
        "{} | {} | {}".format("????????".ljust(title_width), "ID".ljust(id_width), "???".ljust(type_width)),
        "{}-+-{}-+-{}".format("-" * title_width, "-" * id_width, "-" * type_width),
    ]
    lines.extend(
        "{} | {} | {}".format(str(g["title"]).ljust(title_width), str(g["chat_id"]).ljust(id_width), str(g["role"] or "none").ljust(type_width))
        for g in groups
    )
    await message.answer("\n".join(lines))

@router.message(Command("groups"))
async def cmd_groups(message: Message) -> None:
    if await deny_if_not_allowed(message, "/groups"):
        return
    if not await is_private_or_logs(message):
        return
    await _send_group_list(message)


@router.message(Command("group_list"))
@router.message(Command("glist"))
@router.message(Command("g"))
async def cmd_group_list_short(message: Message) -> None:
    if not await can_run_command(message, "/groups", require_admin_private=False):
        await reply_command_denied(message)
        return
    if not await is_private_or_logs(message):
        return
    await _send_group_list(message)


async def _handle_group_type(message: Message, command: CommandObject) -> None:
    if not command.args:
        await message.answer("Используй /group_type ID type.")
        return

    parts = command.args.split()
    if len(parts) != 2:
        await message.answer("Используй /group_type ID type.")
        return

    chat_id_raw, type_raw = parts
    try:
        chat_id = int(chat_id_raw)
    except ValueError:
        await message.answer("ID должен быть числом.")
        return

    group_type = parse_group_type(type_raw)
    if group_type is None and type_raw.strip().lower() != "none":
        await message.answer(f"Неизвестный type. Доступно: {format_group_type_list()}")
        return

    updated = await update_group_type(chat_id, group_type)
    if not updated:
        await message.answer("Группа с таким ID не найдена.")
        return

    value = group_type.value if group_type else "none"
    await message.answer(f"Группа {chat_id} теперь типа {value}.")


@router.message(Command("group_type"))
async def cmd_group_type(message: Message, command: CommandObject) -> None:
    if await deny_if_not_allowed(message, "/group_type"):
        return
    if not await is_private_or_logs(message):
        return
    await _handle_group_type(message, command)


@router.message(Command("gtype"))
async def cmd_group_type_short(message: Message, command: CommandObject) -> None:
    if not await can_run_command(message, "/group_type", require_admin_private=False):
        await reply_command_denied(message)
        return
    if not await is_private_or_logs(message):
        return
    await _handle_group_type(message, command)


@router.message(Command("push"))
async def cmd_push(message: Message, command: CommandObject) -> None:
    if await deny_if_not_allowed(message, "/push"):
        return
    if not await is_private_or_logs(message):
        return
    if not message.reply_to_message or not message.reply_to_message.text:
        await message.answer("Команду /push нужно отправить ответом на текстовое сообщение.")
        return
    scheduled_at = parse_push_schedule(command.args)
    if command.args and scheduled_at is None:
        await message.answer("Не удалось разобрать дату или время.")
        return
    source = message.reply_to_message
    push = await create_push(
        scheduled_at=scheduled_at,
        status="отложен",
        author_user_id=(await load_current_user(message))["id"],
        source_chat_id=source.chat.id,
        source_message_id=source.message_id,
        text=source.text,
        text_preview=text_preview(source.text),
    )
    await message.answer(f"Сообщение {push['id']} будет отправлено {format_push_dt(push['scheduled_at'])}.")


@router.message(Command("p"))
async def cmd_push_short(message: Message, command: CommandObject) -> None:
    if not await has_min_access(message, 3):
        return
    if not await is_private_or_logs(message):
        return
    await cmd_push(message, command)


@router.message(Command("push_now"))
async def cmd_push_now(message: Message, command: CommandObject) -> None:
    if await deny_if_not_allowed(message, "/push_now"):
        return
    if not await is_private_or_logs(message):
        return

    if command.args:
        try:
            push_id = int(command.args.strip())
        except ValueError:
            await message.answer("ID должен быть числом.")
            return
        push = await get_push_by_id(push_id)
        if not push:
            await message.answer("Push не найден.")
            return
        if push["status"] == "удален":
            await message.answer("Push удалён.")
            return
        if push["status"] == "отменен":
            await message.answer("Push отменён.")
            return
        await send_text_to_active_groups(message.bot, push["text"])
        await update_push_status(
            push_id,
            "отправлен сразу",
            published_at=datetime.now(timezone.utc),
            error_text=None,
        )
        await message.answer(f"{push_id} отправлен.")
        return

    if not message.reply_to_message or not message.reply_to_message.text:
        await message.answer("Команду /push_now нужно отправить ответом на текстовое сообщение.")
        return
    source = message.reply_to_message
    user = await load_current_user(message)
    push = await create_push(
        scheduled_at=None,
        status="отправлен сразу",
        author_user_id=user["id"],
        source_chat_id=source.chat.id,
        source_message_id=source.message_id,
        text=source.text,
        text_preview=text_preview(source.text),
    )
    await send_text_to_active_groups(message.bot, source.text)
    await update_push_status(
        push["id"],
        "отправлен сразу",
        published_at=datetime.now(timezone.utc),
        error_text=None,
    )
    await message.answer(f"Сообщение {push['id']} отправлено.")


@router.message(Command("push_list"))
async def cmd_push_list(message: Message) -> None:
    if await deny_if_not_allowed(message, "/push_list"):
        return
    if not await is_private_or_logs(message):
        return
    pushes = await list_pushes()
    if not pushes:
        await message.answer("Очередь пуста.")
        return
    await message.answer("\n".join(render_push_line(push) for push in pushes))


@router.message(Command("push_cancel"))
async def cmd_push_cancel(message: Message, command: CommandObject) -> None:
    if await deny_if_not_allowed(message, "/push_cancel"):
        return
    if not await is_private_or_logs(message):
        return
    if command.args:
        try:
            push_id = int(command.args.strip())
        except ValueError:
            await message.answer("ID должен быть числом.")
            return
        push = await get_push_by_id(push_id)
        if not push or push["status"] == "удален":
            await message.answer("Push не найден.")
            return
        await cancel_push(push_id)
        await message.answer(f"{push_id} отменён.")
        return
    if not message.reply_to_message:
        await message.answer("Используй /push_cancel ID или ответь этой командой на исходное сообщение.")
        return
    push = await get_latest_pending_push_for_source(
        source_chat_id=message.reply_to_message.chat.id,
        source_message_id=message.reply_to_message.message_id,
    )
    if not push:
        await message.answer("Для этого сообщения нет отложенных push.")
        return
    await cancel_push(push["id"])
    await message.answer(f"{push['id']} отменён.")


@router.message(Command("push_delete"))
async def cmd_push_delete(message: Message, command: CommandObject) -> None:
    if await deny_if_not_allowed(message, "/push_delete"):
        return
    if not await is_private_or_logs(message):
        return
    if not command.args:
        await message.answer("Используй /push_delete ID.")
        return
    try:
        push_id = int(command.args.strip())
    except ValueError:
        await message.answer("ID должен быть числом.")
        return
    push = await get_push_by_id(push_id)
    if not push:
        await message.answer("Push не найден.")
        return
    await delete_push(push_id)
    await message.answer(f"{push_id} помечён как удалён.")


@router.message(Command("dev_admin"))
async def cmd_dev_admin(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_admin", "admin", 9)


@router.message(Command("dev_support"))
async def cmd_dev_support(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_support", "support", 2)


@router.message(Command("dev_user"))
async def cmd_dev_user(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_user", "user", 1)


@router.message(Command("dev_ban"))
async def cmd_dev_ban(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_ban", "blocked", -1)


@router.message(Command("dev_unban"))
async def cmd_dev_unban(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_unban", "user", 1)


@router.message(Command("dev_iam"))
async def cmd_dev_iam(message: Message, command: CommandObject) -> None:
    if await deny_if_not_allowed(message, "/dev_iam"):
        return
    if not await is_private_or_logs(message):
        return
    if not command.args:
        await message.answer("Используй /dev_iam ID.")
        return
    target = await resolve_user_by_query(command.args)
    if not target:
        await message.answer("Пользователь не найден.")
        return
    current = await load_current_user(message)
    if not current:
        return
    await create_or_update_user(
        tg_id=current["tg_id"],
        tg_username=message.from_user.username if message.from_user else None,
        role=target["role"],
        access_level=target["access_level"],
    )
    await message.answer(f"Теперь у тебя роль {target['role']} и access_level {target['access_level']}.")


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("push_now:")))
async def cb_push_now(callback: CallbackQuery) -> None:
    push_id = int(callback.data.split(":", 1)[1])
    push = await get_push_by_id(push_id)
    if not push:
        await fail_news_push_from_button(
            callback.bot,
            push_id,
            callback.message.chat.id if callback.message else None,
            "Ошибка БД",
        )
        await callback.answer("Сообщение не было отправлено.", show_alert=True)
        return
    if push["status"] == STATUS_DELETED:
        await fail_news_push_from_button(
            callback.bot,
            push_id,
            callback.message.chat.id if callback.message else push["source_chat_id"],
            push["error_text"] or "Ошибка БД",
        )
        await callback.answer("Сообщение не было отправлено.", show_alert=True)
        return
    if push["status"] in {STATUS_SENT_NOW, STATUS_SENT_SCHEDULED}:
        await callback.answer("Уже отправлено.", show_alert=True)
        return

    await delete_tracked_news_message(callback.bot, push_id, "scheduled_message_id")
    result = await publish_push(callback.bot, push, sent_status=STATUS_SENT_NOW)
    await finish_news_push(callback.bot, push, result)
    await send_log(callback.bot, f"Группа новостей: сообщение {push_id} статус отправлено, метод news-button.", channel="News")
    await callback.answer("Отправлено." if result.get("sent", 0) > 0 else "Сообщение не было отправлено.")


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("push_cancel:")))
async def cb_push_cancel(callback: CallbackQuery) -> None:
    push_id = int(callback.data.split(":", 1)[1])
    push = await get_push_by_id(push_id)
    if not push:
        await fail_news_push_from_button(
            callback.bot,
            push_id,
            callback.message.chat.id if callback.message else None,
            "Ошибка БД",
        )
        await callback.answer("Сообщение не было отправлено.", show_alert=True)
        return
    if push["status"] in {STATUS_SENT_NOW, STATUS_SENT_SCHEDULED}:
        await callback.answer("Сообщение уже отправлено.", show_alert=True)
        return
    if push["status"] == STATUS_DELETED:
        await fail_news_push_from_button(
            callback.bot,
            push_id,
            callback.message.chat.id if callback.message else push["source_chat_id"],
            push["error_text"] or "Ошибка БД",
        )
        await callback.answer("Сообщение не было отправлено.", show_alert=True)
        return

    if push["status"] == STATUS_WAITING_TIME:
        author = await get_user_by_id(push["author_user_id"])
        if author:
            pending_key = (push["source_chat_id"], author["tg_id"])
            PENDING_NEWS_PUSHES.pop(pending_key, None)
            clear_news_timeout(pending_key)
        await delete_tracked_news_message(callback.bot, push_id, "prompt_message_id")
        await hard_delete_push(push_id)
        clear_news_flow(push_id)
        await send_log(callback.bot, f"Группа новостей: сообщение {push_id} статус отменено, метод отмена кнопкой.", channel="News")
        await callback.answer("Отменено.")
        return

    await update_push_status(
        push_id,
        STATUS_DELETED,
        error_text="Отменена юзером",
    )
    await delete_tracked_news_message(callback.bot, push_id, "scheduled_message_id")
    state = NEWS_FLOW_MESSAGES.get(push_id, {})
    sent = await callback.bot.send_message(
        chat_id=state.get("chat_id") or push["source_chat_id"],
        text=f"Сообщение {push_id} не было отправлено",
        reply_markup=push_failed_keyboard(push_id),
    )
    track_news_message(push_id, "final_message_id", sent)
    await send_log(callback.bot, f"Группа новостей: сообщение {push_id} статус отменено, метод отмена кнопкой.", channel="News")
    await callback.answer("Отменено.")


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("push_info:")))
async def cb_push_info(callback: CallbackQuery) -> None:
    push_id = int(callback.data.split(":", 1)[1])
    push = await get_push_by_id(push_id)
    if not push:
        state = NEWS_FLOW_MESSAGES.get(push_id, {})
        text = "\n".join(
            [
                f"{push_id}",
                "Статус: не было отправлено",
                f"Причина: {state.get('error_text') or 'Ошибка БД'}",
                "Группы: -",
            ]
        )
        await callback.answer(text[:190], show_alert=True)
        return
    deliveries = await list_push_deliveries(push_id)
    group_names = ", ".join(delivery["title"] for delivery in deliveries) or "-"
    text = "\n".join(
        [
            f"{push['id']}",
            f"Создано: {format_push_dt(push['created_at'])}",
            f"Отправлено: {format_push_dt(push['published_at'])}",
            f"Статус: {push['status']}",
            f"Причина: {push['error_text'] or '-'}",
            f"Группы: {group_names}",
        ]
    )
    await callback.answer(text[:190], show_alert=True)


async def _dev_set_role(
    message: Message,
    command: CommandObject,
    command_name: str,
    role: str,
    access_level: int,
) -> None:
    if await deny_if_not_allowed(message, command_name):
        return
    if message.chat.type != "private":
        return
    if not command.args:
        await message.answer(f"Используй {command_name} ID.")
        return
    target = await resolve_user_by_query(command.args)
    if not target:
        await message.answer("Пользователь не найден.")
        return
    await create_or_update_user(
        tg_id=target["tg_id"],
        tg_username=target["tg_username"],
        role=role,
        access_level=access_level,
    )
    await message.answer(f"SUPP-{target['id']} -> {role}.")


async def _load_news_author(message: Message) -> dict | None:
    if not message.from_user:
        return None
    user = await get_user_by_tg_id(message.from_user.id)
    if user is None and message.from_user.id == OWNER_ID:
        user = await create_or_update_user(
            tg_id=message.from_user.id,
            tg_username=message.from_user.username,
            role="admin",
            access_level=9,
        )
    return user


async def _handle_news_schedule_reply(message: Message, user: dict, push_id: int) -> None:
    text = message.text or ""
    pending_key = (message.chat.id, user["tg_id"])

    if is_cancel_text(text):
        await hard_delete_push(push_id)
        PENDING_NEWS_PUSHES.pop(pending_key, None)
        clear_news_timeout(pending_key)
        await delete_tracked_news_message(message.bot, push_id, "prompt_message_id")
        await delete_bot_message(message.bot, message.chat.id, message.message_id)
        clear_news_flow(push_id)
        await send_log(message.bot, f"Группа новостей: сообщение {push_id} статус отменено, метод отмена текстом.", channel="News")
        return

    scheduled_at = parse_news_schedule(text)
    if scheduled_at is None:
        invalid_message = await message.answer("Не удалось разобрать время.")
        await asyncio.sleep(5)
        await delete_bot_message(message.bot, invalid_message.chat.id, invalid_message.message_id)
        return

    PENDING_NEWS_PUSHES.pop(pending_key, None)
    clear_news_timeout(pending_key)
    await delete_tracked_news_message(message.bot, push_id, "prompt_message_id")
    await delete_bot_message(message.bot, message.chat.id, message.message_id)
    if scheduled_at <= datetime.now(MSK):
        push = await schedule_push(push_id, scheduled_at, STATUS_SENT_NOW)
        if not push:
            failed = await message.answer(
                f"Сообщение {push_id} не было отправлено",
                reply_markup=push_failed_keyboard(push_id),
            )
            track_news_message(push_id, "final_message_id", failed)
            await send_log(message.bot, f"Группа новостей: сообщение {push_id} статус не отправлено, причина ошибка БД, метод news.", channel="News")
            return
        result = await publish_push(message.bot, push, sent_status=STATUS_SENT_NOW)
        await finish_news_push(message.bot, push, result)
        await send_log(message.bot, f"Группа новостей: сообщение {push_id} статус отправлено, метод news.", channel="News")
        return

    push = await schedule_push(push_id, scheduled_at, STATUS_PENDING)
    if not push:
        failed = await message.answer(
            f"Сообщение {push_id} не было отправлено",
            reply_markup=push_failed_keyboard(push_id),
        )
        track_news_message(push_id, "final_message_id", failed)
        await send_log(message.bot, f"Группа новостей: сообщение {push_id} статус не отправлено, причина ошибка БД, метод news.", channel="News")
        return
    sent = await message.answer(
        f"Сообщение {push_id} будет отправлено {describe_news_schedule(scheduled_at, text)}.",
        reply_markup=push_action_keyboard(push_id),
    )
    track_news_message(push_id, "scheduled_message_id", sent)
    await send_log(
        message.bot,
        f"Группа новостей: сообщение {push_id} статус создано, время отправки {format_push_dt(scheduled_at)}, метод news.",
        channel="News",
    )


@router.message(Command("restart_news"))
@router.message(Command("renews"))
async def cmd_restart_news(message: Message) -> None:
    if message.chat.type not in {"group", "supergroup"}:
        return
    group = await get_group_by_chat_id(message.chat.id)
    if not group or group["role"] != GroupType.NEWS.value:
        return
    user = await _load_news_author(message)
    if not user or int(user["access_level"]) < 3:
        return

    reset_push_ids = []
    for pending_key, push_id in list(PENDING_NEWS_PUSHES.items()):
        if pending_key[0] != message.chat.id:
            continue
        PENDING_NEWS_PUSHES.pop(pending_key, None)
        clear_news_timeout(pending_key)
        await delete_tracked_news_message(message.bot, push_id, "prompt_message_id")
        reset_push_ids.append(str(push_id))

    await send_log(
        message.bot,
        f"Группа новостей: флоу сброшен пользователем {user['tg_id']}. "
        f"Затронутые сообщения: {', '.join(reset_push_ids) or '-'}",
        channel="News",
    )


@router.message()
async def on_news_group_message(message: Message) -> None:
    if message.chat.type == "private":
        user = await load_current_user(message)
        if user and user["role"] == "blocked" and message.text:
            await message.answer("Вы заблокированы.")
        return

    if message.chat.type not in {"group", "supergroup"}:
        return
    if not message.text or message.text.startswith("/"):
        return

    group = await get_group_by_chat_id(message.chat.id)
    if not group or not group["is_active"] or group["role"] != GroupType.NEWS.value:
        return

    user = await _load_news_author(message)
    if not user or int(user["access_level"]) < 3:
        return

    pending_key = (message.chat.id, user["tg_id"])
    pending_push_id = PENDING_NEWS_PUSHES.get(pending_key)
    if pending_push_id is not None:
        await _handle_news_schedule_reply(message, user, pending_push_id)
        return

    push = await create_push(
        scheduled_at=None,
        status=STATUS_WAITING_TIME,
        author_user_id=user["id"],
        source_chat_id=message.chat.id,
        source_message_id=message.message_id,
        text=message.text,
        text_preview=text_preview(message.text),
    )
    PENDING_NEWS_PUSHES[pending_key] = push["id"]
    prompt = await message.answer(
        "Сообщение создано. Когда отправить?",
        reply_markup=push_cancel_only_keyboard(push["id"]),
    )
    track_news_message(push["id"], "prompt_message_id", prompt)
    clear_news_timeout(pending_key)
    NEWS_TIMEOUT_TASKS[pending_key] = asyncio.create_task(
        news_flow_timeout(message.bot, message.chat.id, user["tg_id"], push["id"])
    )
    await send_log(
        message.bot,
        f"Push {push['id']} создан пользователем {user['tg_id']} в NEWS-группе {message.chat.id}.",
    )


async def main() -> None:
    global PUSH_WORKER_TASK
    await connect_db()
    await init_db()
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)
    try:
        PUSH_WORKER_TASK = asyncio.create_task(push_worker(bot))
        await dp.start_polling(bot)
    finally:
        if PUSH_WORKER_TASK is not None:
            PUSH_WORKER_TASK.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await PUSH_WORKER_TASK
        await close_db()


if __name__ == "__main__":
    asyncio.run(main())
