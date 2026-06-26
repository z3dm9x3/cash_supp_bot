import asyncio
import contextlib
import io
import re
import zipfile
from datetime import date, datetime, time, timedelta, timezone
from xml.sax.saxutils import escape as xml_escape

from aiogram import Bot, Dispatcher, Router
from aiogram.filters import Command, CommandObject
from aiogram.types import (
    CallbackQuery,
    BufferedInputFile,
    ChatMemberUpdated,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
)

from config import (
    BOT_TOKEN,
    OWNER_ID,
    POLYGON_CHECK_DUPLICATE_TG,
)
from database import (
    add_or_update_group,
    GroupType,
    cancel_polygon_booking_for_user,
    cancel_push,
    close_db,
    connect_db,
    create_polygon_booking,
    create_or_update_user,
    create_push,
    deactivate_group,
    delete_push,
    find_active_polygon_booking,
    find_active_polygon_booking_for_user,
    find_cash_by_name,
    get_confirmed_polygon_bookings_for_link,
    get_active_groups,
    get_active_groups_by_type,
    get_command_group,
    get_due_pushes,
    get_group_by_chat_id,
    get_polygon_booking,
    get_polygon_bookings_for_reminder,
    get_polygon_bookings_without_confirmation,
    get_polygon_day_state,
    get_polygon_taken_counts,
    get_push_target_groups,
    get_latest_pending_push_for_source,
    get_push_by_id,
    get_user_by_id,
    get_user_by_mel_id,
    get_user_by_tg_id,
    get_user_by_username,
    hard_delete_push,
    ensure_polygon_schema,
    init_db,
    count_polygon_bookings_by_cashbox,
    list_active_commands,
    list_polygon_bookings,
    list_push_deliveries,
    list_pushes,
    mark_polygon_link_sent,
    mark_polygon_no_confirmation,
    mark_polygon_reminder_sent,
    list_users,
    record_push_deliveries,
    replace_cashlist,
    schedule_push,
    update_polygon_booking_status,
    update_push_status,
    update_group_type,
    upsert_polygon_booking_from_sheet,
    user_has_custom_access,
    ban_polygon_username,
    delete_cashlist_versions,
    is_polygon_username_banned,
    unban_polygon_username,
    clear_polygon_bookings,
    approve_polygon_registration_request,
    cancel_approved_polygon_registration_request,
    create_polygon_registration_request,
    find_manager_by_name,
    get_cash_by_contact_username,
    get_cash_contact_by_username,
    get_manager_contact_by_username,
    get_polygon_registration_request,
    update_polygon_registration_request_status,
)
import sheets_client

router = Router()
MSK = timezone(timedelta(hours=3))
PUSH_WORKER_TASK: asyncio.Task | None = None
POLYGON_WORKER_TASK: asyncio.Task | None = None
SHEETS_SYNC_WORKER_TASK: asyncio.Task | None = None
PENDING_NEWS_PUSHES: dict[tuple[int, int], int] = {}
NEWS_FLOW_MESSAGES: dict[int, dict] = {}
NEWS_TIMEOUT_TASKS: dict[tuple[int, int], asyncio.Task] = {}
POLYGON_FLOWS: dict[int, dict] = {}
POLYGON_REGISTRATION_FLOWS: dict[int, dict] = {}
POLYGON_USERNAME_OVERRIDES: dict[int, str] = {}
PENDING_CASHLIST_UPLOADS: dict[tuple[int, int], dict] = {}
SHEETS_SYNC_QUEUE: asyncio.Queue[dict] = asyncio.Queue()

POLYGON_BUTTON_TEXT = "Записаться на полигон"
POLYGON_CANCEL_BUTTON_TEXT = "Отменить запись"
POLYGON_MIN_ACCESS = 2
POLYGON_LINK = "s.ru"
POLYGON_HOURS = range(11, 19)
POLYGON_DATE_START_MONTH = 6
POLYGON_DATE_START_DAY = 24
POLYGON_REPEAT_STATUSES = {"confirmed", "canceled", "no_confirm", "ran_zero"}
POLYGON_BLOCKING_STATUSES = {"booked", "repeat_request", "in_work"}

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
    "casher": 2,
    "manager": 3,
    "support": 4,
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
    "/polyban": "/polygon",
    "/polyunban": "/polygon",
}

SYSTEM_COMMANDS = {
    "/user",
    "/user_list",
    "/groups",
    "/group_type",
    "/dev",
    "/dev_admin",
    "/dev_support",
    "/dev_manager",
    "/dev_casher",
    "/dev_user",
    "/dev_ban",
    "/dev_unban",
    "/dev_iam",
    "/admin1138",
    "/dev_poly",
    "/dev_db_cash",
    "/polygon_sync",
    "/polysync",
    "/sync_sheets",
    "/polygon",
    "/polyban",
    "/polyunban",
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
    "/dev_manager": [],
    "/dev_casher": [],
    "/dev_user": [],
    "/dev_ban": [],
    "/dev_unban": [],
    "/dev_iam": [],
    "/admin1138": [],
    "/dev_poly": [],
    "/dev_db_cash": [],
    "/polygon_sync": ["/polysync"],
    "/polysync": [],
    "/hpoly": [],
    "/sync_sheets": [],
    "/polygon": ["/polyban", "/polyunban"],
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
    if chat_context == GroupType.POLYGON_LOGS.value:
        return PUBLIC_COMMANDS | {"/polygon"}
    if chat_context == GroupType.DB.value:
        return set(COMMAND_DISPLAY)
    if chat_context == GroupType.KASSA.value:
        return {"/dev", "/dev_admin", "/dev_support", "/dev_manager", "/dev_casher", "/dev_user", "/dev_ban", "/dev_unban", "/dev_iam", "/dev_poly"}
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
    return await get_chat_role(message) in {GroupType.LOGS.value, GroupType.POLYGON_LOGS.value, GroupType.DB.value}


def normalize_username(username: str) -> str:
    value = username.strip()
    if value.startswith("@"):
        value = value[1:]
    return value


def normalize_polygon_username(value: str) -> str:
    return f"@{normalize_username(value).lower()}"


def is_valid_polygon_username(value: str) -> bool:
    return re.fullmatch(r"@?[A-Za-z0-9_]{5,32}", value.strip()) is not None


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


def main_menu_keyboard(user: dict | None) -> ReplyKeyboardMarkup | None:
    if not user or int(user["access_level"]) < POLYGON_MIN_ACCESS:
        return None
    return polygon_reply_keyboard(POLYGON_BUTTON_TEXT)


def polygon_reply_keyboard(button_text: str) -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text=button_text)]],
        resize_keyboard=True,
        is_persistent=True,
    )


async def polygon_main_menu_keyboard(user: dict | None) -> ReplyKeyboardMarkup | None:
    if not user or int(user["access_level"]) < POLYGON_MIN_ACCESS:
        return None
    active = await find_active_polygon_booking_for_user(int(user["tg_id"]))
    return polygon_reply_keyboard(POLYGON_CANCEL_BUTTON_TEXT if active else POLYGON_BUTTON_TEXT)


def polygon_cancel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="Отмена", callback_data="poly:cancel")]]
    )


def polygon_date_keyboard(start_date: date) -> InlineKeyboardMarkup:
    buttons = [
        InlineKeyboardButton(
            text=(start_date + timedelta(days=offset)).strftime("%d.%m"),
            callback_data=f"poly:date:{(start_date + timedelta(days=offset)).isoformat()}",
        )
        for offset in range(3)
    ]
    return InlineKeyboardMarkup(
        inline_keyboard=[buttons, [InlineKeyboardButton(text="Отмена", callback_data="poly:cancel")]]
    )


def polygon_time_keyboard(day: date, available_times: list[time]) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text=item.strftime("%H:%M"), callback_data=f"poly:time:{day.isoformat()}:{item.strftime('%H:%M')}")]
        for item in available_times
    ]
    rows.append([InlineKeyboardButton(text="Отмена", callback_data="poly:cancel")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def polygon_booking_row_number(selected_date: date, slot: int) -> int:
    start_date = date(selected_date.year, POLYGON_DATE_START_MONTH, POLYGON_DATE_START_DAY)
    days_from_start = (selected_date - start_date).days
    return 1 + (days_from_start * 17) + slot


def polygon_confirm_keyboard(booking_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="Подтверждаю", callback_data=f"poly:confirm:{booking_id}"),
                InlineKeyboardButton(text="Отмена", callback_data=f"poly:cancel_booking:{booking_id}"),
            ]
        ]
    )


def polygon_active_cancel_keyboard(booking: dict) -> InlineKeyboardMarkup:
    booking_id = int(booking["ID записи"])
    label = f"{format_polygon_date(booking['Дата'])} {format_polygon_time(booking['Время'])}"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=label, callback_data=f"poly:cancel_active:{booking_id}")],
            [InlineKeyboardButton(text="Вернуться", callback_data="poly:cancel_return")],
        ]
    )


def cashlist_confirm_keyboard(message_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="Да", callback_data=f"cashlist:yes:{message_id}"),
                InlineKeyboardButton(text="Нет", callback_data=f"cashlist:no:{message_id}"),
            ]
        ]
    )


def is_cashlist_filename(filename: str | None) -> bool:
    if not filename:
        return False
    value = filename.lower()
    return "cashlist" in value and value.endswith(".xlsx")


def normalize_header(value: object) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower()).replace("ё", "е")


def cell_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def cell_int(value: object, field_name: str, row_number: int) -> int:
    text = cell_text(value).replace(" ", "")
    if text.endswith(".0"):
        text = text[:-2]
    try:
        return int(text)
    except ValueError as exc:
        raise ValueError(f"Строка {row_number}: поле {field_name} должно быть числом.") from exc


def normalize_cash_alias(value: str) -> str:
    return "".join(value.lower().split())


def split_cash_aliases(title: str, extra_names: str) -> list[str]:
    values = [title]
    if extra_names:
        values.extend(part.strip() for part in re.split(r"[,;\n]+", extra_names) if part.strip())
    result = []
    seen = set()
    for value in values:
        variants = [value]
        compact = re.sub(r"\s+", "", value)
        if compact and compact != value:
            variants.append(compact)
        for variant in variants:
            key = normalize_cash_alias(variant)
            if key and key not in seen:
                seen.add(key)
                result.append(variant)
    return result


def extract_contact_usernames(value: str) -> list[str]:
    usernames = []
    seen = set()
    for match in re.findall(r"@([A-Za-z0-9_]{5,32})", value or ""):
        username = match.lower()
        if username not in seen:
            seen.add(username)
            usernames.append(username)
    return usernames


def parse_cashlist_xlsx(file_data: bytes) -> list[dict]:
    try:
        from openpyxl import load_workbook
    except ImportError as exc:
        raise RuntimeError("openpyxl is required for cashlist import") from exc

    workbook = load_workbook(io.BytesIO(file_data), read_only=True, data_only=True)
    sheet = workbook.active
    rows_iter = sheet.iter_rows(values_only=True)
    headers = next(rows_iter, None)
    if not headers:
        raise ValueError("В файле нет шапки.")
    header_map = {normalize_header(value): index for index, value in enumerate(headers)}
    required = {
        "номер": "Номер",
        "название": "Название",
        "метка": "Метка",
        "менеджер": "Менеджер",
        "фг": "ФГ",
        "гео": "Гео",
        "контакты": "Контакты",
        "дата начала": "Дата начала",
        "номер счета": "Номер Счета",
        "доп. названия": "доп. названия",
    }
    missing = [title for key, title in required.items() if key not in header_map]
    if missing:
        raise ValueError("Нет колонок: " + ", ".join(missing))

    parsed_rows = []
    for source_row, row in enumerate(rows_iter, start=2):
        if not any(cell_text(value) for value in row):
            continue

        def by_key(key: str) -> object:
            index = header_map[key]
            return row[index] if index < len(row) else None

        number = cell_int(by_key("номер"), "Номер", source_row)
        title = cell_text(by_key("название"))
        if not title:
            raise ValueError(f"Строка {source_row}: поле Название пустое.")
        fg = cell_int(by_key("фг"), "ФГ", source_row)
        geo = cell_text(by_key("гео"))
        contacts = cell_text(by_key("контакты"))
        extra_names = cell_text(by_key("доп. названия"))
        combo = f"{number} {title} ФГ {fg}"
        parsed_rows.append(
            {
                "number": number,
                "title": title,
                "tag": cell_text(by_key("метка")),
                "manager": cell_text(by_key("менеджер")),
                "fg": fg,
                "geo": geo,
                "contacts": contacts,
                "contact_usernames": extract_contact_usernames(contacts),
                "start_date": cell_text(by_key("дата начала")),
                "currency": geo,
                "account_number": cell_text(by_key("номер счета")),
                "extra_names": extra_names,
                "combo": combo,
                "aliases": split_cash_aliases(title, extra_names),
                "source_row": source_row,
            }
        )
    if not parsed_rows:
        raise ValueError("В файле нет строк касс.")
    return parsed_rows


def format_polygon_date(day: date) -> str:
    return day.strftime("%d.%m.%Y")


def format_polygon_time(value: time) -> str:
    return value.strftime("%H:%M")


def polygon_start_at(booking: dict) -> datetime:
    return datetime.combine(booking["Дата"], booking["Время"], tzinfo=MSK)


def polygon_available_times(counts: dict[time, int]) -> list[time]:
    return [time(hour, 0) for hour in POLYGON_HOURS if counts.get(time(hour, 0), 0) < 2]


def polygon_candidate_dates() -> list[date]:
    today = datetime.now(MSK).date()
    start_date = date(today.year, POLYGON_DATE_START_MONTH, POLYGON_DATE_START_DAY)
    first_date = max(today, start_date)
    return [first_date + timedelta(days=offset) for offset in range(3)]


def polygon_available_times_for_date(day: date, counts: dict[time, int]) -> list[time]:
    available = polygon_available_times(counts)
    today = datetime.now(MSK).date()
    if day != today:
        return available
    now = datetime.now(MSK)
    return [item for item in available if item.hour > now.hour]


def polygon_current_request_text(flow: dict) -> str:
    step = flow.get("step")
    if step == "time":
        return "Выберете время записи"
    if step == "username":
        return "Уточните @username кассира"
    return "Укажите название кассы"


async def polygon_available_dates_for_identity(polygon_username: str | None, tg_id: int | None) -> list[date]:
    available_dates: list[date] = []
    for candidate in polygon_candidate_dates():
        state = await get_polygon_day_state(candidate, polygon_username, tg_id)
        if state["blocking_count"] > 0:
            continue
        counts = await get_polygon_taken_counts(candidate)
        if polygon_available_times_for_date(candidate, counts):
            available_dates.append(candidate)
    return available_dates


async def polygon_status_for_identity(day: date, polygon_username: str | None, tg_id: int | None) -> str:
    state = await get_polygon_day_state(day, polygon_username, tg_id)
    return "repeat_request" if state["repeat_count"] > 0 else "booked"


def polygon_date_keyboard_for_dates(dates: list[date]) -> InlineKeyboardMarkup:
    buttons = [
        InlineKeyboardButton(
            text=item.strftime("%d.%m"),
            callback_data=f"poly:date:{item.isoformat()}",
        )
        for item in dates
    ]
    return InlineKeyboardMarkup(
        inline_keyboard=[buttons, [InlineKeyboardButton(text="Отмена", callback_data="poly:cancel")]]
    )


def polygon_type_for_count(count: int) -> str:
    if count == 0:
        return "Обучение"
    if count < 5:
        return "Новый"
    return "Старый"


async def enrich_polygon_booking_for_sheets(booking: dict) -> dict:
    enriched = dict(booking)
    cash_info = await find_cash_by_name(str(booking.get("Название кассы") or ""))
    history_count = await count_polygon_bookings_by_cashbox(str(booking.get("Название кассы") or ""))
    enriched["polygon_type"] = polygon_type_for_count(max(history_count - 1, 0))
    if booking.get("ID Р·Р°РїРёСЃРё"):
        override_username = POLYGON_USERNAME_OVERRIDES.get(int(booking["ID Р·Р°РїРёСЃРё"]))
        if override_username:
            enriched["Username TG"] = override_username
        elif booking.get("polygon_username"):
            enriched["Username TG"] = booking["polygon_username"]
        elif booking.get("tg_username"):
            enriched["Username TG"] = normalize_polygon_username(str(booking["tg_username"]))
    if cash_info:
        enriched["Номер кассы"] = cash_info.get("number")
        enriched["manager"] = cash_info.get("manager")
        enriched["Название кассы"] = cash_info.get("title") or enriched.get("Название кассы")
    return enriched


def xml_cell(value: object) -> str:
    if value is None:
        return "<c/>"
    return f'<c t="inlineStr"><is><t>{xml_escape(str(value))}</t></is></c>'


def build_polygon_xlsx(rows: list[dict]) -> bytes:
    headers = ["Дата", "", "Номер кассы", "Название кассы", "Тип", "Сумма", "Username TG", "Статус", "Фактическое время", "Имя менеджера", "Доп комментарии", "Ticket ID", "Created At"]
    table_rows = [headers]
    for row in rows:
        table_rows.append(
            [
                format_polygon_date(row["Дата"]),
                format_polygon_time(row["Время"]),
                row.get("Номер кассы") or row.get("cash_number") or "",
                row["Название кассы"],
                row.get("polygon_type") or "",
                row.get("Сумма") or "",
                row.get("Username TG") or row.get("polygon_username") or row.get("tg_username") or "",
                row["status"],
                row.get("Фактическое время") or "",
                row.get("manager") or "",
                row.get("Доп комментарии") or "",
                row["ID записи"],
                row.get("created_at") or "",
            ]
        )

    sheet_rows = []
    for index, table_row in enumerate(table_rows, start=1):
        sheet_rows.append(f'<row r="{index}">{"".join(xml_cell(value) for value in table_row)}</row>')

    content_types = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
<Default Extension="xml" ContentType="application/xml"/>
<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
</Types>"""
    rels = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>"""
    workbook = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
<sheets><sheet name="Полигон" sheetId="1" r:id="rId1"/></sheets>
</workbook>"""
    workbook_rels = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>"""
    worksheet = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
<sheetData>{''.join(sheet_rows)}</sheetData>
</worksheet>"""

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", content_types)
        archive.writestr("_rels/.rels", rels)
        archive.writestr("xl/workbook.xml", workbook)
        archive.writestr("xl/_rels/workbook.xml.rels", workbook_rels)
        archive.writestr("xl/worksheets/sheet1.xml", worksheet)
    return buffer.getvalue()


def render_polygon_table_messages(rows: list[dict]) -> list[str]:
    if not rows:
        return ["Полигон: записей пока нет."]

    table = [
        ["ID", "Дата", "Время", "Слот", "Касса", "Статус", "TG ID"],
        *[
            [
                row["ID записи"],
                format_polygon_date(row["Дата"]),
                format_polygon_time(row["Время"]),
                row["Слот"],
                row["Название кассы"],
                row["status"],
                row["tg_id"],
            ]
            for row in rows
        ],
    ]
    widths = [max(len(str(row[index])) for row in table) for index in range(len(table[0]))]
    lines = []
    for row_index, row in enumerate(table):
        line = " | ".join(str(value).ljust(widths[index]) for index, value in enumerate(row))
        lines.append(line)
        if row_index == 0:
            lines.append("-+-".join("-" * width for width in widths))

    messages: list[str] = []
    current = "Полигон:\n"
    for line in lines:
        candidate = f"{current}{line}\n"
        if len(candidate) > 3900 and current.strip() != "Полигон:":
            messages.append(current.rstrip())
            current = "Полигон продолжение:\n"
        current += f"{line}\n"
    if current.strip():
        messages.append(current.rstrip())
    return messages


def polygon_help_text() -> str:
    return "\n".join(
        [
            "Полигон:",
            "1. В личке нажми кнопку «Записаться на полигон».",
            "2. Укажи название кассы.",
            "3. Выбери дату и время.",
            "4. Запись попадет в PostgreSQL, затем заполнит существующий слот в Google Sheets.",
            "",
            "Что нужно для Google Sheets:",
            "- `GOOGLE_SHEETS_ENABLED=true`",
            "- `GOOGLE_SHEET_ID=16vDdujCyaMlkIxrYJABbRGYHyrEQ3ds3wZVed1GTYhg`",
            "- `GOOGLE_SHEETS_CREDENTIALS=API`",
            "- расшарить таблицу на email service account с правом редактирования",
            "",
            "Синхронизация:",
            "- `/sync_sheets` — полная сверка PostgreSQL и Google Sheets",
            "- если Google API недоступен, бот продолжит работать, а синхронизация повторится",
        ]
    )


async def enqueue_sheets_sync(booking_id: int, action: str = "sync", attempts: int = 0) -> None:
    if not sheets_client.is_enabled():
        return
    await SHEETS_SYNC_QUEUE.put({"booking_id": booking_id, "action": action, "attempts": attempts})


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
        await send_standard_log(bot, "News Update", f"Сообщение {push_id}", "окончательно удалено по таймеру ожидания.")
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


async def send_polygon_log(bot: Bot, text: str, reply_markup: InlineKeyboardMarkup | None = None) -> None:
    groups = await get_active_groups_by_type(GroupType.POLYGON_LOGS)
    for group in groups:
        with contextlib.suppress(Exception):
            await bot.send_message(chat_id=group["chat_id"], text=text, reply_markup=reply_markup)


async def send_standard_log(bot: Bot, event_type: str, actor: str, action: str) -> None:
    await send_log(bot, f"{actor} {action}", channel=event_type)


def polygon_user_label_from_username(username: str | None) -> str:
    if not username:
        return "@unknown"
    return normalize_polygon_username(username)


def polygon_user_label_from_booking(booking: dict) -> str:
    return polygon_user_label_from_username(booking.get("polygon_username") or booking.get("tg_username"))


def clear_polygon_user_flows(user_id: int) -> None:
    POLYGON_FLOWS.pop(user_id, None)
    POLYGON_REGISTRATION_FLOWS.pop(user_id, None)


def polygon_registration_status_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="Я кассир", callback_data="preg:role:casher"),
                InlineKeyboardButton(text="Я Менеджер", callback_data="preg:role:manager"),
            ]
        ]
    )


def polygon_registration_decision_keyboard(request_id: int, request_type: str | None = None) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="Принять", callback_data=f"preg:approve:{request_id}"),
                InlineKeyboardButton(text="Отклонить", callback_data=f"preg:reject:{request_id}"),
            ]
        ]
    )


def polygon_registration_cancel_keyboard(request_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="Отмена", callback_data=f"preg:cancel:{request_id}")]]
    )


async def sheets_sync_worker(bot: Bot) -> None:
    while True:
        task = await SHEETS_SYNC_QUEUE.get()
        try:
            booking = await get_polygon_booking(int(task["booking_id"]))
            if booking:
                result = await sheets_client.sync_ticket(await enrich_polygon_booking_for_sheets(booking))
                await send_standard_log(bot, "DB Update", f"Ticket {booking['ID записи']}", f"синхронизация {result}.")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            attempts = int(task.get("attempts", 0)) + 1
            await send_standard_log(
                bot,
                "DB Update",
                f"Ticket {task.get('booking_id')}",
                f"ошибка синхронизации: {type(exc).__name__}: {exc}",
            )
            if attempts < 3:
                await asyncio.sleep(60)
                await enqueue_sheets_sync(int(task["booking_id"]), action=task.get("action", "sync"), attempts=attempts)
        finally:
            SHEETS_SYNC_QUEUE.task_done()


async def sync_polygon_table_from_db(bot: Bot) -> None:
    if not sheets_client.is_enabled():
        return
    try:
        rows = [await enrich_polygon_booking_for_sheets(row) for row in await list_polygon_bookings()]
        result = await sheets_client.full_sync(rows)
        await send_standard_log(bot, "DB Update", "Google Sheets", f"full sync {result}.")
    except Exception as exc:
        await send_standard_log(bot, "DB Update", "Google Sheets", f"full sync error: {type(exc).__name__}: {exc}")


async def import_sheet_bookings_to_db() -> int:
    imported = 0
    for item in await sheets_client.read_sheet_bookings():
        row = await upsert_polygon_booking_from_sheet(
            day=item["Дата"],
            booked_time=item["Время"],
            slot=int(item["Слот"]),
            cashbox_name=item["Название кассы"],
            status=item.get("status", "booked"),
        )
        if row:
            imported += 1
    return imported





async def start_polygon_flow(message: Message, user: dict) -> None:
    if message.chat.type != "private":
        return
    flow_key = message.from_user.id if message.from_user else user["tg_id"]
    existing_flow = POLYGON_FLOWS.pop(flow_key, None)
    if existing_flow:
        with contextlib.suppress(Exception):
            await message.answer('\u041d\u0430\u0447\u0438\u043d\u0430\u044e \u0437\u0430\u043f\u0438\u0441\u044c \u0437\u0430\u043d\u043e\u0432\u043e.')
    existing_booking = await find_active_polygon_booking_for_user(int(user["tg_id"]))
    if existing_booking:
        await message.answer(
            "У вас уже есть активная запись.",
            reply_markup=polygon_active_cancel_keyboard(existing_booking),
        )
        return
    if user.get("role") == "casher" and user.get("tg_username"):
        cash_info = await get_cash_by_contact_username(str(user["tg_username"]))
        polygon_username = normalize_polygon_username(str(user["tg_username"]))
        if await is_polygon_username_banned(polygon_username):
            await message.answer("Запись на Полигон недоступна")
            return
        flow = {
            "step": "date",
            "cashbox_name": cash_info["title"] if cash_info else polygon_username,
            "identity_tg_id": message.from_user.id if message.from_user else user["tg_id"],
            "polygon_username": polygon_username,
        }
        POLYGON_FLOWS[flow_key] = flow
        await send_polygon_date_choice(message, user, flow)
        return
    POLYGON_FLOWS[flow_key] = {"step": "cashbox"}
    await message.answer('\u0423\u043a\u0430\u0436\u0438\u0442\u0435 \u043d\u0430\u0437\u0432\u0430\u043d\u0438\u0435 \u043a\u0430\u0441\u0441\u044b.', reply_markup=polygon_cancel_keyboard())


async def send_polygon_date_choice(message: Message, user: dict, flow: dict) -> None:
    flow_key = message.from_user.id if message.from_user else user["tg_id"]
    available_dates = await polygon_available_dates_for_identity(
        flow.get("polygon_username"),
        flow.get("identity_tg_id"),
    )
    if not available_dates:
        POLYGON_FLOWS.pop(flow_key, None)
        await message.answer('\u041d\u0430 \u0431\u043b\u0438\u0436\u0430\u0439\u0448\u0438\u0435 \u0434\u043d\u0438 \u0441\u0432\u043e\u0431\u043e\u0434\u043d\u044b\u0445 \u0441\u043b\u043e\u0442\u043e\u0432 \u043d\u0435\u0442.')
        return
    flow["step"] = "date"
    await message.answer(
        '\u0412\u044b\u0431\u0435\u0440\u0438\u0442\u0435 \u0434\u0430\u0442\u0443.',
        reply_markup=polygon_date_keyboard_for_dates(available_dates),
    )


async def handle_polygon_cashbox_name(message: Message, user: dict) -> bool:
    flow_key = message.from_user.id if message.from_user else user["tg_id"]
    flow = POLYGON_FLOWS.get(flow_key)
    if not flow or flow.get("step") != "cashbox":
        return False
    cashbox_name = (message.text or "").strip()
    if not cashbox_name:
        await message.answer('\u0423\u043a\u0430\u0436\u0438\u0442\u0435 \u043d\u0430\u0437\u0432\u0430\u043d\u0438\u0435 \u043a\u0430\u0441\u0441\u044b \u0442\u0435\u043a\u0441\u0442\u043e\u043c.', reply_markup=polygon_cancel_keyboard())
        return True
    cash_info = await find_cash_by_name(cashbox_name)
    stored_cashbox_name = cash_info["title"] if cash_info and cash_info.get("title") else cashbox_name
    existing = await find_active_polygon_booking(
        stored_cashbox_name,
        tg_id=message.from_user.id if message.from_user else None,
        check_tg=POLYGON_CHECK_DUPLICATE_TG,
    )
    if existing:
        await message.answer(
            '\u0412\u044b \u0443\u0436\u0435 \u0437\u0430\u043f\u0438\u0441\u0430\u043d\u044b \u043d\u0430 \u043f\u043e\u043b\u0438\u0433\u043e\u043d' + f" {format_polygon_date(existing['\u0414\u0430\u0442\u0430'])} {format_polygon_time(existing['\u0412\u0440\u0435\u043c\u044f'])}."
        )
        POLYGON_FLOWS.pop(flow_key, None)
        return True
    flow["cashbox_name"] = stored_cashbox_name
    if user.get("role") != "casher":
        flow["step"] = "username"
        await message.answer("Уточните @username агента", reply_markup=polygon_cancel_keyboard())
        return True
    flow["identity_tg_id"] = message.from_user.id if message.from_user else user["tg_id"]
    if user.get("tg_username"):
        flow["polygon_username"] = normalize_polygon_username(str(user["tg_username"]))
    await send_polygon_date_choice(message, user, flow)
    return True

async def handle_polygon_username(message: Message, user: dict) -> bool:
    flow_key = message.from_user.id if message.from_user else user["tg_id"]
    flow = POLYGON_FLOWS.get(flow_key)
    if not flow or flow.get("step") != "username":
        return False
    raw_username = (message.text or "").strip()
    if not raw_username or not is_valid_polygon_username(raw_username):
        await message.answer("Уточните @username агента")
        return True
    flow["polygon_username"] = normalize_polygon_username(raw_username)
    flow["identity_tg_id"] = None
    if await is_polygon_username_banned(flow["polygon_username"]):
        POLYGON_FLOWS.pop(flow_key, None)
        await message.answer("Запись на Полигон недоступна")
        return True
    await send_polygon_date_choice(message, user, flow)
    return True



async def polygon_worker(bot: Bot) -> None:
    while True:
        try:
            now = datetime.now(timezone.utc)
            for booking in await get_polygon_bookings_for_reminder(now):
                start_at = polygon_start_at(booking)
                await bot.send_message(
                    chat_id=booking["tg_id"],
                    text='\u041d\u0430\u043f\u043e\u043c\u0438\u043d\u0430\u044e, \u0432\u044b \u0437\u0430\u043f\u0438\u0441\u0430\u043d\u044b \u043d\u0430 \u043f\u043e\u043b\u0438\u0433\u043e\u043d \u0441\u0435\u0433\u043e\u0434\u043d\u044f \u0432' + f" {format_polygon_date(start_at.date())} {format_polygon_time(start_at.time())}. " + '\u041f\u043e\u0434\u0442\u0432\u0435\u0440\u0434\u0438\u0442\u0435 \u0437\u0430\u043f\u0438\u0441\u044c',
                    reply_markup=polygon_confirm_keyboard(booking['ID \u0437\u0430\u043f\u0438\u0441\u0438']),
                )
                await mark_polygon_reminder_sent(booking['ID \u0437\u0430\u043f\u0438\u0441\u0438'])

            for booking in await get_polygon_bookings_without_confirmation(now):
                updated = await mark_polygon_no_confirmation(booking['ID \u0437\u0430\u043f\u0438\u0441\u0438'])
                if not updated:
                    continue
                await bot.send_message(
                    chat_id=booking["tg_id"],
                    text='\u0412\u044b \u043d\u0435 \u043f\u043e\u0434\u0442\u0432\u0435\u0440\u0434\u0438\u043b\u0438 \u0432\u0430\u0448\u0443 \u0437\u0430\u043f\u0438\u0441\u044c, \u043f\u0435\u0440\u0435\u0437\u0430\u043f\u0438\u0448\u0438\u0442\u0435\u0441\u044c \u043f\u043e\u0432\u0442\u043e\u0440\u043d\u043e \u043d\u0430 \u0434\u0440\u0443\u0433\u043e\u0439 \u0441\u043b\u043e\u0442 \u0432 \u0441\u043b\u0443\u0447\u0430\u0435 \u043d\u0435\u043e\u0431\u0445\u043e\u0434\u0438\u043c\u043e\u0441\u0442\u0438',
                )
                await enqueue_sheets_sync(updated['ID \u0437\u0430\u043f\u0438\u0441\u0438'], action="update")

            for booking in await get_confirmed_polygon_bookings_for_link(now):
                username = polygon_user_label_from_booking(booking)
                await bot.send_message(chat_id=booking["tg_id"], text=f"{username}, ваш Полигон:\n{POLYGON_LINK}")
                await mark_polygon_link_sent(booking['ID \u0437\u0430\u043f\u0438\u0441\u0438'])
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        await asyncio.sleep(30)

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
        if canonical.startswith("/dev") and chat_context not in {"private", GroupType.LOGS.value, GroupType.DB.value, GroupType.KASSA.value}:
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
        if role in {
            GroupType.INCOME.value,
            GroupType.COORDINATOR.value,
            GroupType.OPERATOR.value,
            GroupType.LOGS.value,
            GroupType.POLYGON_LOGS.value,
            GroupType.DB.value,
            GroupType.NEWS.value,
        }:
            return role
    return message.chat.type.upper()


def command_allowed_in_chat(chat_context: str, command_name: str) -> bool:
    command_name = canonical_command_name(command_name)
    if chat_context == "private":
        return True
    if chat_context == GroupType.LOGS.value:
        return True
    if chat_context == GroupType.POLYGON_LOGS.value:
        return command_name in PUBLIC_COMMANDS | {"/polygon"}
    if chat_context == GroupType.DB.value:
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

    if message.chat.type != "private" and chat_context in {GroupType.LOGS.value, GroupType.DB.value}:
        return True
    if message.chat.type != "private" and chat_context == GroupType.POLYGON_LOGS.value:
        return command_name == "/polygon"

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
    if not message.from_user or not message.from_user.username:
        await message.answer("Добро пожаловать в сервис записи на Полигон. Для регистрации нужен Telegram @username.")
        return
    username = normalize_username(message.from_user.username)
    cash_contact = await get_cash_contact_by_username(username)
    if cash_contact:
        clear_polygon_user_flows(message.from_user.id)
        user = await create_or_update_user(
            tg_id=message.from_user.id,
            tg_username=username,
            role="casher",
            access_level=ROLE_LEVELS["casher"],
        )
        await send_standard_log(message.bot, "Polygon Update", polygon_user_label_from_username(username), "получил доступ Casher по базе контактов.")
        await message.answer(
            "Полигон доступен",
            reply_markup=await polygon_main_menu_keyboard(user),
        )
        return
    manager_contact = await get_manager_contact_by_username(username)
    if manager_contact:
        clear_polygon_user_flows(message.from_user.id)
        user = await create_or_update_user(
            tg_id=message.from_user.id,
            tg_username=username,
            role="manager",
            access_level=ROLE_LEVELS["manager"],
        )
        await send_standard_log(message.bot, "Polygon Update", polygon_user_label_from_username(username), "получил доступ Manager по базе контактов.")
        await message.answer(
            "Полигон доступен",
            reply_markup=await polygon_main_menu_keyboard(user),
        )
        return
    clear_polygon_user_flows(message.from_user.id)
    POLYGON_REGISTRATION_FLOWS[message.from_user.id] = {"step": "status"}
    await send_standard_log(message.bot, "Polygon Request", polygon_user_label_from_username(username), "начал регистрацию на Полигон.")
    await message.answer(
        "Добро пожаловать в сервис записи на Полигон. Уточните ваш статус",
        reply_markup=polygon_registration_status_keyboard(),
    )


@router.message(Command("help"))
async def cmd_help(message: Message, command: CommandObject) -> None:
    if not await can_run_command(message, "/help", require_admin_private=True):
        await reply_command_denied(message)
        return
    user = await load_current_user(message)
    if not user:
        return
    if (command.args or "").strip().lower() == "polygon":
        await message.answer(polygon_help_text())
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


@router.message(Command("hpoly"))
async def cmd_help_polygon(message: Message) -> None:
    if not await can_run_command(message, "/hpoly", require_admin_private=True):
        await reply_command_denied(message)
        return
    await message.answer(polygon_help_text())


async def handle_polygon_registration_message(message: Message, user: dict) -> bool:
    if not message.from_user or not message.text:
        return False
    flow = POLYGON_REGISTRATION_FLOWS.get(message.from_user.id)
    if not flow:
        return False
    await message.answer(
        "Уточните ваш статус",
        reply_markup=polygon_registration_status_keyboard(),
    )
    return True


async def is_polygon_registered_user(user: dict) -> bool:
    username = normalize_username(str(user.get("tg_username") or ""))
    if not username:
        return False
    if user.get("role") in {"casher", "manager"}:
        return True
    return bool(
        await get_cash_contact_by_username(username)
        or await get_manager_contact_by_username(username)
    )


async def prompt_polygon_registration(message: Message) -> None:
    if not message.from_user:
        return
    clear_polygon_user_flows(message.from_user.id)
    POLYGON_REGISTRATION_FLOWS[message.from_user.id] = {"step": "status"}
    await message.answer(
        "Добро пожаловать в сервис записи на Полигон. Уточните ваш статус",
        reply_markup=polygon_registration_status_keyboard(),
    )


@router.callback_query(lambda callback: callback.data in {"preg:role:casher", "preg:role:manager"})
async def cb_polygon_registration_role(callback: CallbackQuery) -> None:
    if not callback.from_user:
        await callback.answer()
        return
    username = normalize_username(callback.from_user.username or "")
    if not username:
        await callback.answer("Для регистрации нужен Telegram @username.", show_alert=True)
        return

    selected_role = "casher" if callback.data == "preg:role:casher" else "manager"
    role_label = "Casher" if selected_role == "casher" else "Manager"
    user_label = polygon_user_label_from_username(username)
    clear_polygon_user_flows(callback.from_user.id)

    existing_contact = (
        await get_cash_contact_by_username(username)
        if selected_role == "casher"
        else await get_manager_contact_by_username(username)
    )
    if existing_contact:
        user = await create_or_update_user(
            tg_id=callback.from_user.id,
            tg_username=username,
            role=selected_role,
            access_level=ROLE_LEVELS[selected_role],
        )
        await send_standard_log(callback.bot, "Polygon Update", user_label, f"получил доступ {role_label} по базе контактов.")
        if callback.message:
            with contextlib.suppress(Exception):
                await callback.message.edit_text("Полигон доступен")
            await callback.message.answer(
                "Полигон доступен",
                reply_markup=await polygon_main_menu_keyboard(user),
            )
        await callback.answer("Полигон доступен.")
        return

    request = await create_polygon_registration_request(
        tg_id=callback.from_user.id,
        tg_username=username,
        request_type=selected_role,
        source_text=role_label,
    )
    request_id = int(request["id"])
    text = f"[Запрос] {user_label} запрашивает статус {role_label}"
    await send_polygon_log(
        callback.bot,
        text,
        reply_markup=polygon_registration_decision_keyboard(request_id, selected_role),
    )
    await send_standard_log(callback.bot, "Polygon Request", user_label, f"запрашивает статус {role_label}.")
    if callback.message:
        await callback.message.edit_text("Заявка отправлена на рассмотрение.")
    await callback.answer("Заявка отправлена.")


async def polygon_registration_moderator_allowed(callback: CallbackQuery) -> bool:
    if not callback.from_user:
        return False
    user = await get_user_by_tg_id(callback.from_user.id)
    return bool(user and int(user["access_level"]) >= 3)


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("preg:approve:")))
async def cb_polygon_registration_approve(callback: CallbackQuery) -> None:
    if not await polygon_registration_moderator_allowed(callback):
        await callback.answer("Недостаточно прав.", show_alert=True)
        return
    request_id = int(callback.data.rsplit(":", 1)[1])
    request = await approve_polygon_registration_request(request_id, callback.from_user.id if callback.from_user else None)
    if not request:
        await callback.answer("Заявка уже обработана.", show_alert=True)
        return
    await sync_polygon_table_from_db(callback.bot)
    if callback.message:
        await callback.message.edit_text(
            (callback.message.text or "") + "\n\nПринято.",
            reply_markup=polygon_registration_cancel_keyboard(request_id),
        )
    user_label = polygon_user_label_from_username(request.get("tg_username"))
    role_label = "Casher" if request.get("request_type") == "casher" else "Manager"
    await send_standard_log(callback.bot, "Polygon Update", user_label, f"одобрен доступ {role_label}.")
    user = await get_user_by_tg_id(int(request["tg_id"]))
    with contextlib.suppress(Exception):
        await callback.bot.send_message(
            chat_id=request["tg_id"],
            text="Полигон доступен",
            reply_markup=await polygon_main_menu_keyboard(user),
        )
    await callback.answer("Принято.")


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("preg:add:")))
async def cb_polygon_registration_add(callback: CallbackQuery) -> None:
    if not await polygon_registration_moderator_allowed(callback):
        await callback.answer("Недостаточно прав.", show_alert=True)
        return
    try:
        _, _, request_id_raw, request_type = callback.data.split(":", 3)
        request_id = int(request_id_raw)
    except ValueError:
        await callback.answer("Заявка не найдена.", show_alert=True)
        return
    request = await approve_polygon_registration_request(request_id, callback.from_user.id if callback.from_user else None)
    if not request:
        await callback.answer("Заявка уже обработана.", show_alert=True)
        return
    await sync_polygon_table_from_db(callback.bot)
    if callback.message:
        label = "кассу" if request_type == "casher" else "менеджера"
        await callback.message.edit_text(
            (callback.message.text or "") + f"\n\nДобавлено: {label}.",
            reply_markup=polygon_registration_cancel_keyboard(request_id),
        )
    user_label = polygon_user_label_from_username(request.get("tg_username"))
    role_label = "Casher" if request.get("request_type") == "casher" else "Manager"
    await send_standard_log(callback.bot, "Polygon Update", user_label, f"одобрен доступ {role_label}.")
    user = await get_user_by_tg_id(int(request["tg_id"]))
    with contextlib.suppress(Exception):
        await callback.bot.send_message(
            chat_id=request["tg_id"],
            text="Полигон доступен",
            reply_markup=await polygon_main_menu_keyboard(user),
        )
    await callback.answer("Добавлено.")


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("preg:reject:")))
async def cb_polygon_registration_reject(callback: CallbackQuery) -> None:
    if not await polygon_registration_moderator_allowed(callback):
        await callback.answer("Недостаточно прав.", show_alert=True)
        return
    request_id = int(callback.data.rsplit(":", 1)[1])
    request = await update_polygon_registration_request_status(request_id, "rejected", callback.from_user.id if callback.from_user else None)
    if not request or request["status"] != "rejected":
        await callback.answer("Заявка уже обработана.", show_alert=True)
        return
    if callback.message:
        await callback.message.edit_text((callback.message.text or "") + "\n\nОтклонено.")
    await send_standard_log(
        callback.bot,
        "Polygon Update",
        polygon_user_label_from_username(request.get("tg_username")),
        "заявка на доступ отклонена.",
    )
    with contextlib.suppress(Exception):
        await callback.bot.send_message(chat_id=request["tg_id"], text="Ваша заявка на доступ к Полигону отклонена.")
    await callback.answer("Отклонено.")


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("preg:cancel:")))
async def cb_polygon_registration_cancel_approved(callback: CallbackQuery) -> None:
    if not await polygon_registration_moderator_allowed(callback):
        await callback.answer("Недостаточно прав.", show_alert=True)
        return
    request_id = int(callback.data.rsplit(":", 1)[1])
    request = await cancel_approved_polygon_registration_request(request_id, callback.from_user.id if callback.from_user else None)
    if not request:
        await callback.answer("Отмена уже недоступна.", show_alert=True)
        return
    await sync_polygon_table_from_db(callback.bot)
    if callback.message:
        await callback.message.edit_text((callback.message.text or "") + "\n\nПринятие отменено.")
    await send_standard_log(
        callback.bot,
        "Polygon Update",
        polygon_user_label_from_username(request.get("tg_username")),
        "принятие заявки отменено.",
    )
    with contextlib.suppress(Exception):
        await callback.bot.send_message(chat_id=request["tg_id"], text="Принятие вашей заявки на Полигон отменено.")
    await callback.answer("Отменено.")


@router.message(Command("admin1138"))
async def cmd_admin1138(message: Message, command: CommandObject) -> None:
    if message.chat.type != "private":
        return
    if not message.from_user:
        return
    target_tg_id = message.from_user.id
    target_username = message.from_user.username
    target_existing = await get_user_by_tg_id(target_tg_id)
    if command.args:
        raw_target = command.args.strip()
        if not raw_target.isdigit():
            await message.answer("Используй /admin1138 или /admin1138 ID.")
            return
        target_tg_id = int(raw_target)
        target_username = None
        target_existing = await get_user_by_tg_id(target_tg_id)
        if target_existing:
            target_username = target_existing.get("tg_username")
    updated = await create_or_update_user(
        tg_id=target_tg_id,
        tg_username=target_username,
        role="admin",
        access_level=9,
    )
    if target_tg_id == message.from_user.id:
        await message.answer("Теперь у тебя роль admin и access_level 9.")
    else:
        await message.answer(f"Пользователь {updated['id']} теперь admin и access_level 9.")


async def _handle_polygon_ban_command(message: Message, raw_username: str | None, action: str) -> None:
    current = await load_current_user(message)
    if not current or int(current["access_level"]) < ROLE_LEVELS["support"]:
        await reply_command_denied(message)
        return
    if not await is_private_or_logs(message):
        return
    username = normalize_polygon_username(raw_username or "")
    if username == "@":
        await message.answer("Используй /polygon ban @username или /polygon unban @username.")
        return
    if action == "ban":
        await ban_polygon_username(username, current["tg_id"])
        await message.answer(f"{username} заблокирован для записи на Полигон.")
        return
    removed = await unban_polygon_username(username)
    if removed:
        await message.answer(f"{username} снова может записываться на Полигон.")
    else:
        await message.answer(f"{username} не был заблокирован.")


@router.message(Command("polygon"))
async def cmd_polygon(message: Message, command: CommandObject) -> None:
    args = (command.args or "").strip().split(maxsplit=1)
    if len(args) != 2 or args[0].lower() not in {"ban", "unban"}:
        await message.answer("Используй /polygon ban @username или /polygon unban @username.")
        return
    await _handle_polygon_ban_command(message, args[1], args[0].lower())


@router.message(Command("polyban"))
async def cmd_polyban(message: Message, command: CommandObject) -> None:
    await _handle_polygon_ban_command(message, command.args, "ban")


@router.message(Command("polyunban"))
async def cmd_polyunban(message: Message, command: CommandObject) -> None:
    await _handle_polygon_ban_command(message, command.args, "unban")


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
                "/dev_manager",
                "/dev_casher",
                "/dev_user",
                "/dev_ban",
                "/dev_unban",
                "/dev_iam",
                "/dev_poly tab",
                "/dev_db_cash delete old",
                "/dev_db_cash delete",
                "/dev_db_cash delete actual",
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
        await message.answer(await build_available_commands_text(message, current))
        return

    if len(args) != 2:
        await message.answer("Используй /user type ID.")
        return

    if int(current["access_level"]) < 3:
        return

    role = normalize_user_role(args[0])
    if role is None:
        await message.answer("Неизвестный type. Доступно: blocked, user, casher, manager, support, custom, admin.")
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
        await message.answer("Группы пока нет.")
        return
    title_width = max(len("Название"), *(len(str(g["title"])) for g in groups))
    id_width = max(len("ID"), *(len(str(g["chat_id"])) for g in groups))
    type_width = max(len("Тип"), *(len(str(g["role"] or "none")) for g in groups))
    lines = [
        "{} | {} | {}".format("Название".ljust(title_width), "ID".ljust(id_width), "Тип".ljust(type_width)),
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


@router.message(lambda message: bool(message.text and message.text.split()[:2] == ["/dev_poly", "tab"]))
async def cmd_dev_poly_tab(message: Message) -> None:
    if await deny_if_not_allowed(message, "/dev_poly"):
        return
    if not await is_private_or_logs(message):
        return
    parts = (message.text or "").strip().split()
    if len(parts) >= 3 and parts[2] == "csv":
        rows = await list_polygon_bookings()
        lines = ["Дата,Время,Номер кассы,Название кассы,Тип,Сумма,Username TG,Статус,Фактическое время,Имя менеджера,Доп комментарии,Ticket ID,Created At"]
        for row in rows:
            lines.append(
                ",".join(
                    [
                        format_polygon_date(row["Дата"]),
                        format_polygon_time(row["Время"]),
                        str(row.get("Номер кассы") or row.get("cash_number") or ""),
                        str(row["Название кассы"]),
                        str(row.get("polygon_type") or ""),
                        str(row.get("Сумма") or ""),
                        str(row.get("Username TG") or row.get("polygon_username") or row.get("tg_username") or ""),
                        str(row["status"]),
                        str(row.get("Фактическое время") or ""),
                        str(row.get("manager") or ""),
                        str(row.get("Доп комментарии") or ""),
                        str(row["ID записи"]),
                        str(row.get("created_at") or ""),
                    ]
                )
            )
        document = BufferedInputFile("\n".join(lines).encode("utf-8"), filename="polygon.csv")
        await message.answer_document(document=document)
        return
    if len(parts) >= 3 and parts[2] == "clear":
        await clear_polygon_bookings()
        if sheets_client.is_enabled():
            try:
                await sheets_client.clear_polygon_sheet()
                await send_standard_log(message.bot, "DB Update", "Polygon", "БД и Google Sheets очищены.")
                await message.answer("Таблица Google Sheets и БД очищены, слоты свободны.")
            except Exception as exc:
                await send_standard_log(
                    message.bot,
                    "DB Update",
                    "Polygon",
                    f"БД очищена, Google Sheets не очищен: {type(exc).__name__}: {exc}",
                )
                await message.answer("БД очищена, но Google Sheets недоступен. Ошибка записана в Logs.")
        else:
            await message.answer("БД очищена, Google Sheets выключен или не настроен.")
        return
    rows = await list_polygon_bookings()
    file_bytes = build_polygon_xlsx(rows)
    document = BufferedInputFile(file_bytes, filename="polygon.xlsx")
    await message.answer_document(document=document)


@router.message(Command("sync_sheets"))
@router.message(Command("polygon_sync"))
@router.message(Command("polysync"))
async def cmd_sync_sheets(message: Message) -> None:
    if await deny_if_not_allowed(message, "/sync_sheets"):
        return
    if not await is_private_or_logs(message):
        return
    if not sheets_client.is_enabled():
        await message.answer("Google Sheets выключен или не настроен.")
        return
    await message.answer("Сверяю PostgreSQL и Google Sheets...")
    try:
        imported = await import_sheet_bookings_to_db()
        rows = [await enrich_polygon_booking_for_sheets(row) for row in await list_polygon_bookings()]
        result = await sheets_client.full_sync(rows)
    except Exception as exc:
        await send_log(
            message.bot,
            f"Google Sheets full sync error: {type(exc).__name__}: {exc}",
            channel="Sheets",
        )
        await message.answer("Google Sheets недоступен. Данные остались в PostgreSQL, ошибка записана в LOGS.")
        return
    await send_log(
        message.bot,
        f"Google Sheets full sync: imported={imported}, created={result['created']}, updated={result['updated']}, skipped={result['skipped']}.",
        channel="Sheets",
    )
    await message.answer(
        f"Готово. Из таблицы в БД: {imported}. Обновлено в таблице: {result['updated']}. Пропущено: {result['skipped']}."
    )


@router.message(Command("dev_db_cash"))
async def cmd_dev_db_cash(message: Message, command: CommandObject) -> None:
    if await deny_if_not_allowed(message, "/dev_db_cash"):
        return
    if not await is_private_or_logs(message):
        return
    args = (command.args or "").strip().lower().split()
    if args == ["delete", "old"]:
        deleted = await delete_cashlist_versions("old")
        await message.answer(f"Неактивные cashlist удалены: {deleted}.")
        return
    if args == ["delete", "actual"]:
        deleted = await delete_cashlist_versions("actual")
        await message.answer(f"Актуальный cashlist удалён: {deleted}.")
        return
    if args == ["delete"]:
        deleted = await delete_cashlist_versions("all")
        await message.answer(f"Все cashlist удалены: {deleted}.")
        return
    await message.answer("Используй /dev_db_cash delete old, /dev_db_cash delete или /dev_db_cash delete actual.")


@router.message(Command("dev_admin"))
async def cmd_dev_admin(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_admin", "admin", 9)


@router.message(Command("dev_support"))
async def cmd_dev_support(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_support", "support", 4)


@router.message(Command("dev_manager"))
async def cmd_dev_manager(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_manager", "manager", 3)


@router.message(Command("dev_casher"))
async def cmd_dev_casher(message: Message, command: CommandObject) -> None:
    await _dev_set_role(message, command, "/dev_casher", "casher", 2)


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





@router.callback_query(lambda callback: callback.data == "poly:cancel")
async def cb_polygon_cancel(callback: CallbackQuery) -> None:
    if callback.from_user:
        POLYGON_FLOWS.pop(callback.from_user.id, None)
    if callback.message:
        with contextlib.suppress(Exception):
            await callback.message.delete()
    await callback.answer('\u0417\u0430\u043f\u0438\u0441\u044c \u043e\u0442\u043c\u0435\u043d\u0435\u043d\u0430.')


async def show_active_polygon_cancel_options(message: Message, user: dict) -> None:
    booking = await find_active_polygon_booking_for_user(int(user["tg_id"]))
    if not booking:
        await message.answer(
            "Активной записи нет.",
            reply_markup=polygon_reply_keyboard(POLYGON_BUTTON_TEXT),
        )
        return
    await message.answer(
        "Выберите запись для отмены.",
        reply_markup=polygon_active_cancel_keyboard(booking),
    )


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("poly:cancel_active:")))
async def cb_polygon_cancel_active(callback: CallbackQuery) -> None:
    if not callback.from_user:
        await callback.answer()
        return
    booking_id = int(callback.data.rsplit(":", 1)[1])
    updated = await cancel_polygon_booking_for_user(booking_id, callback.from_user.id)
    if not updated:
        await callback.answer('\u0417\u0430\u043f\u0438\u0441\u044c \u0443\u0436\u0435 \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u043d\u0430.', show_alert=True)
        return
    if callback.message:
        with contextlib.suppress(Exception):
            await callback.message.edit_text("Запись отменена.")
    await enqueue_sheets_sync(updated['ID \u0437\u0430\u043f\u0438\u0441\u0438'], action="update")
    await send_standard_log(
        callback.bot,
        "Polygon Update",
        polygon_user_label_from_booking(updated),
        f"отменяет запись на Полигон {format_polygon_date(updated['Дата'])} {format_polygon_time(updated['Время'])}, {updated['Название кассы']}.",
    )
    await callback.bot.send_message(
        chat_id=callback.from_user.id,
        text="Запись отменена.",
        reply_markup=polygon_reply_keyboard(POLYGON_BUTTON_TEXT),
    )
    await callback.answer("Отменено.")


@router.callback_query(lambda callback: callback.data == "poly:cancel_return")
async def cb_polygon_cancel_return(callback: CallbackQuery) -> None:
    if callback.message:
        with contextlib.suppress(Exception):
            await callback.message.edit_text("Запись остается активной.")
    await callback.answer("Запись сохранена.")


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("poly:date:")))
async def cb_polygon_date(callback: CallbackQuery) -> None:
    if not callback.from_user or not callback.message:
        await callback.answer()
        return
    user = await get_user_by_tg_id(callback.from_user.id)
    if not user or int(user["access_level"]) < POLYGON_MIN_ACCESS:
        await callback.answer('\u0417\u0430\u043f\u0438\u0441\u044c \u043d\u0430 \u041f\u043e\u043b\u0438\u0433\u043e\u043d \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u043d\u0430', show_alert=True)
        return
    flow = POLYGON_FLOWS.get(callback.from_user.id)
    if not flow or not flow.get("cashbox_name"):
        await callback.answer('\u041d\u0430\u0447\u043d\u0438\u0442\u0435 \u0437\u0430\u043f\u0438\u0441\u044c \u0437\u0430\u043d\u043e\u0432\u043e.', show_alert=True)
        return
    try:
        selected_date = date.fromisoformat(callback.data.rsplit(":", 1)[1])
    except ValueError:
        await callback.answer('\u0414\u0430\u0442\u0430 \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u043d\u0430.', show_alert=True)
        return
    counts = await get_polygon_taken_counts(selected_date)
    available_times = polygon_available_times_for_date(selected_date, counts)
    with contextlib.suppress(Exception):
        await callback.message.delete()
    if not available_times:
        await callback.bot.send_message(
            callback.message.chat.id,
            '\u041d\u0430 \u044d\u0442\u0443 \u0434\u0430\u0442\u0443 \u0441\u0432\u043e\u0431\u043e\u0434\u043d\u044b\u0445 \u0441\u043b\u043e\u0442\u043e\u0432 \u043d\u0435\u0442.',
            reply_markup=polygon_cancel_keyboard(),
        )
        await callback.answer()
        return
    flow["date"] = selected_date
    flow["step"] = "time"
    await callback.bot.send_message(
        chat_id=callback.message.chat.id,
        text='\u0412\u044b\u0431\u0435\u0440\u0438\u0442\u0435 \u0432\u0440\u0435\u043c\u044f \u043d\u0430' + f" {format_polygon_date(selected_date)}.",
        reply_markup=polygon_time_keyboard(selected_date, available_times),
    )
    await callback.answer()


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("poly:time:")))
async def cb_polygon_time(callback: CallbackQuery) -> None:
    if not callback.from_user or not callback.message:
        await callback.answer()
        return
    user = await get_user_by_tg_id(callback.from_user.id)
    if not user or int(user["access_level"]) < POLYGON_MIN_ACCESS:
        await callback.answer('\u0417\u0430\u043f\u0438\u0441\u044c \u043d\u0430 \u041f\u043e\u043b\u0438\u0433\u043e\u043d \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u043d\u0430', show_alert=True)
        return
    flow = POLYGON_FLOWS.get(callback.from_user.id)
    if not flow or not flow.get("cashbox_name") or not flow.get("date"):
        await callback.answer('\u041d\u0430\u0447\u043d\u0438\u0442\u0435 \u0437\u0430\u043f\u0438\u0441\u044c \u0437\u0430\u043d\u043e\u0432\u043e.', show_alert=True)
        return
    try:
        _, _, raw_date, raw_time = callback.data.split(":", 3)
        selected_date = date.fromisoformat(raw_date)
        selected_time = datetime.strptime(raw_time, "%H:%M").time()
    except ValueError:
        await callback.answer('\u0421\u043b\u043e\u0442 \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u0435\u043d.', show_alert=True)
        return

    counts = await get_polygon_taken_counts(selected_date)
    available_times = polygon_available_times_for_date(selected_date, counts)
    if selected_time not in available_times:
        await callback.message.edit_text(
            '\u042d\u0442\u043e\u0442 \u0441\u043b\u043e\u0442 \u0443\u0436\u0435 \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u0435\u043d. \u0412\u044b\u0431\u0435\u0440\u0438\u0442\u0435 \u0434\u0440\u0443\u0433\u043e\u0435 \u0432\u0440\u0435\u043c\u044f.',
            reply_markup=polygon_time_keyboard(selected_date, available_times),
        )
        await callback.answer('\u0421\u043b\u043e\u0442 \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u0435\u043d.', show_alert=True)
        return

    status = await polygon_status_for_identity(
        selected_date,
        flow.get("polygon_username"),
        flow.get("identity_tg_id"),
    )
    booking = await create_polygon_booking(
        day=selected_date,
        booked_time=selected_time,
        cashbox_name=flow["cashbox_name"],
        tg_id=callback.from_user.id,
        polygon_username=flow.get("polygon_username"),
        status=status,
    )
    if booking is None:
        counts = await get_polygon_taken_counts(selected_date)
        available_times = polygon_available_times_for_date(selected_date, counts)
        await callback.message.edit_text(
            '\u042d\u0442\u043e\u0442 \u0441\u043b\u043e\u0442 \u0443\u0436\u0435 \u0437\u0430\u043d\u044f\u0442. \u0412\u044b\u0431\u0435\u0440\u0438\u0442\u0435 \u0434\u0440\u0443\u0433\u043e\u0435 \u0432\u0440\u0435\u043c\u044f.',
            reply_markup=polygon_time_keyboard(selected_date, available_times),
        )
        await callback.answer('\u0421\u043b\u043e\u0442 \u0437\u0430\u043d\u044f\u0442.', show_alert=True)
        return

    POLYGON_FLOWS.pop(callback.from_user.id, None)
    with contextlib.suppress(Exception):
        await callback.message.delete()
    await send_standard_log(
        callback.bot,
        "Polygon Request",
        polygon_user_label_from_booking(booking),
        f"запрашивает запись на Полигон на {format_polygon_date(selected_date)} {format_polygon_time(selected_time)}, касса {flow['cashbox_name']}.",
    )
    await callback.bot.send_message(
        chat_id=callback.message.chat.id,
        text='\u0412\u044b \u0437\u0430\u043f\u0438\u0441\u0430\u043d\u044b \u043d\u0430 \u041f\u043e\u043b\u0438\u0433\u043e\u043d' + f" {format_polygon_date(selected_date)} {format_polygon_time(selected_time)}.",
        reply_markup=polygon_reply_keyboard(POLYGON_CANCEL_BUTTON_TEXT),
    )
    await enqueue_sheets_sync(booking['ID \u0437\u0430\u043f\u0438\u0441\u0438'], action="sync")
    await callback.answer()


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("poly:confirm:")))
async def cb_polygon_confirm(callback: CallbackQuery) -> None:
    if not callback.from_user:
        await callback.answer()
        return
    booking_id = int(callback.data.rsplit(":", 1)[1])
    booking = await get_polygon_booking(booking_id)
    if not booking or booking["tg_id"] != callback.from_user.id or booking["status"] not in {"booked", "repeat_request"}:
        await callback.answer('\u0417\u0430\u043f\u0438\u0441\u044c \u0443\u0436\u0435 \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u043d\u0430.', show_alert=True)
        return
    updated = await update_polygon_booking_status(booking_id, "confirmed")
    if callback.message:
        with contextlib.suppress(Exception):
            await callback.message.edit_text('\u0412\u0430\u0448\u0430 \u0437\u0430\u043f\u0438\u0441\u044c \u043f\u043e\u0434\u0442\u0432\u0435\u0440\u0436\u0434\u0435\u043d\u0430')
    if updated:
        await enqueue_sheets_sync(updated['ID \u0437\u0430\u043f\u0438\u0441\u0438'], action="update")
        await send_standard_log(
            callback.bot,
            "Polygon Update",
            polygon_user_label_from_booking(updated),
            f"подтвердил запись на Полигон {format_polygon_date(updated['Дата'])} {format_polygon_time(updated['Время'])}, {updated['Название кассы']}.",
        )
    await callback.answer('\u041f\u043e\u0434\u0442\u0432\u0435\u0440\u0436\u0434\u0435\u043d\u043e.')


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("poly:cancel_booking:")))
async def cb_polygon_cancel_booking(callback: CallbackQuery) -> None:
    if not callback.from_user:
        await callback.answer()
        return
    booking_id = int(callback.data.rsplit(":", 1)[1])
    updated = await cancel_polygon_booking_for_user(booking_id, callback.from_user.id)
    if not updated:
        await callback.answer('\u0417\u0430\u043f\u0438\u0441\u044c \u0443\u0436\u0435 \u043d\u0435\u0434\u043e\u0441\u0442\u0443\u043f\u043d\u0430.', show_alert=True)
        return
    if callback.message:
        with contextlib.suppress(Exception):
            await callback.message.edit_text('\u0412\u0430\u0448\u0430 \u0437\u0430\u043f\u0438\u0441\u044c \u043e\u0442\u043c\u0435\u043d\u0435\u043d\u0430, \u043f\u0435\u0440\u0435\u0437\u0430\u043f\u0438\u0448\u0438\u0442\u0435\u0441\u044c \u043f\u043e\u0432\u0442\u043e\u0440\u043d\u043e \u043d\u0430 \u0434\u0440\u0443\u0433\u043e\u0439 \u0441\u043b\u043e\u0442 \u0432 \u0441\u043b\u0443\u0447\u0430\u0435 \u043d\u0435\u043e\u0431\u0445\u043e\u0434\u0438\u043c\u043e\u0441\u0442\u0438')
    await enqueue_sheets_sync(updated['ID \u0437\u0430\u043f\u0438\u0441\u0438'], action="update")
    await send_standard_log(
        callback.bot,
        "Polygon Update",
        polygon_user_label_from_booking(updated),
        f"отменяет запись на Полигон {format_polygon_date(updated['Дата'])} {format_polygon_time(updated['Время'])}, {updated['Название кассы']}.",
    )
    await callback.bot.send_message(
        chat_id=callback.from_user.id,
        text="Запись отменена.",
        reply_markup=polygon_reply_keyboard(POLYGON_BUTTON_TEXT),
    )
    await callback.answer('\u041e\u0442\u043c\u0435\u043d\u0435\u043d\u043e.')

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
        await send_standard_log(message.bot, "News Update", f"Сообщение {push_id}", "статус отменено, метод отмена текстом.")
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
            await send_standard_log(message.bot, "News Update", f"Сообщение {push_id}", "статус не отправлено, причина ошибка БД, метод news.")
            return
        result = await publish_push(message.bot, push, sent_status=STATUS_SENT_NOW)
        await finish_news_push(message.bot, push, result)
        await send_standard_log(message.bot, "News Update", f"Сообщение {push_id}", "статус отправлено, метод news.")
        return

    push = await schedule_push(push_id, scheduled_at, STATUS_PENDING)
    if not push:
        failed = await message.answer(
            f"Сообщение {push_id} не было отправлено",
            reply_markup=push_failed_keyboard(push_id),
        )
        track_news_message(push_id, "final_message_id", failed)
        await send_standard_log(message.bot, "News Update", f"Сообщение {push_id}", "статус не отправлено, причина ошибка БД, метод news.")
        return
    sent = await message.answer(
        f"Сообщение {push_id} будет отправлено {describe_news_schedule(scheduled_at, text)}.",
        reply_markup=push_action_keyboard(push_id),
    )
    track_news_message(push_id, "scheduled_message_id", sent)
    await send_standard_log(
        message.bot,
        "News Update",
        f"Сообщение {push_id}",
        f"статус создано, время отправки {format_push_dt(scheduled_at)}, метод news.",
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


@router.callback_query(lambda callback: bool(callback.data and callback.data.startswith("cashlist:")))
async def cb_cashlist_confirm(callback: CallbackQuery) -> None:
    if not callback.message or not callback.data:
        await callback.answer()
        return
    parts = callback.data.split(":")
    if len(parts) != 3:
        await callback.answer()
        return
    action, message_id_raw = parts[1], parts[2]
    try:
        source_message_id = int(message_id_raw)
    except ValueError:
        await callback.answer()
        return

    group = await get_group_by_chat_id(callback.message.chat.id)
    if not group or not group["is_active"] or group["role"] != GroupType.DB.value:
        await callback.answer("Доступно только в группе DB.", show_alert=True)
        return

    key = (callback.message.chat.id, source_message_id)
    pending = PENDING_CASHLIST_UPLOADS.pop(key, None)
    if not pending:
        await callback.answer("Файл уже обработан или устарел.", show_alert=True)
        return

    if action == "no":
        with contextlib.suppress(Exception):
            await callback.message.edit_text("Обновление базы кассиров отменено.")
        await callback.answer("Отменено.")
        return

    if action != "yes":
        await callback.answer()
        return

    with contextlib.suppress(Exception):
        await callback.message.edit_text("Обновляю базу данных кассиров...")
    try:
        rows = parse_cashlist_xlsx(pending["file_data"])
        version = await replace_cashlist(
            original_filename=pending["filename"],
            file_data=pending["file_data"],
            source_chat_id=callback.message.chat.id,
            source_message_id=source_message_id,
            uploaded_by_tg_id=callback.from_user.id if callback.from_user else None,
            rows=rows,
        )
    except Exception as exc:
        with contextlib.suppress(Exception):
            await callback.message.edit_text(f"Не удалось обновить cashlist: {exc}")
        await callback.answer("Ошибка.", show_alert=True)
        return

    with contextlib.suppress(Exception):
        await callback.message.edit_text(
            "\n".join(
                [
                    "База данных кассиров обновлена.",
                    f"Версия: {version['version']}",
                    f"Статус: {version['status']}",
                    f"Касс: {version['loaded_count']}",
                ]
            )
        )
    await callback.answer("Готово.")


@router.message(lambda message: message.document is not None)
async def on_cashlist_document(message: Message) -> None:
    if message.chat.type not in {"group", "supergroup"}:
        return
    group = await get_group_by_chat_id(message.chat.id)
    if not group or not group["is_active"] or group["role"] != GroupType.DB.value:
        return
    document = message.document
    if not document or not is_cashlist_filename(document.file_name):
        return
    buffer = io.BytesIO()
    await message.bot.download(document, destination=buffer)
    PENDING_CASHLIST_UPLOADS[(message.chat.id, message.message_id)] = {
        "filename": document.file_name or "cashlist.xlsx",
        "file_data": buffer.getvalue(),
    }
    await message.answer(
        "Обновить базу данных кассиров?",
        reply_markup=cashlist_confirm_keyboard(message.message_id),
    )


@router.message(lambda message: message.chat.type == "private")
async def on_private_message(message: Message) -> None:
    user = await load_current_user(message)
    if user and user["role"] == "blocked" and message.text:
        await message.answer("Р’С‹ Р·Р°Р±Р»РѕРєРёСЂРѕРІР°РЅС‹.")
        return
    if not user or not message.text:
        return
    if message.text == POLYGON_BUTTON_TEXT:
        if not await is_polygon_registered_user(user):
            await prompt_polygon_registration(message)
            return
        if int(user["access_level"]) < POLYGON_MIN_ACCESS:
            await message.answer('Запись на Полигон недоступна')
            return
        await start_polygon_flow(message, user)
        return
    if message.text == POLYGON_CANCEL_BUTTON_TEXT:
        if not await is_polygon_registered_user(user):
            await prompt_polygon_registration(message)
            return
        await show_active_polygon_cancel_options(message, user)
        return
    if await handle_polygon_registration_message(message, user):
        return
    if not await is_polygon_registered_user(user):
        await prompt_polygon_registration(message)
        return
    if await handle_polygon_username(message, user):
        return
    if await handle_polygon_cashbox_name(message, user):
        return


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
    global PUSH_WORKER_TASK, POLYGON_WORKER_TASK, SHEETS_SYNC_WORKER_TASK
    await connect_db()
    await init_db()
    await ensure_polygon_schema()
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)
    try:
        PUSH_WORKER_TASK = asyncio.create_task(push_worker(bot))
        POLYGON_WORKER_TASK = asyncio.create_task(polygon_worker(bot))
        if sheets_client.is_enabled():
            SHEETS_SYNC_WORKER_TASK = asyncio.create_task(sheets_sync_worker(bot))
        print('\u0411\u043e\u0442 \u0443\u0441\u043f\u0435\u0448\u043d\u043e \u0437\u0430\u043f\u0443\u0449\u0435\u043d')
        await dp.start_polling(bot)
    finally:
        if PUSH_WORKER_TASK is not None:
            PUSH_WORKER_TASK.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await PUSH_WORKER_TASK
        if POLYGON_WORKER_TASK is not None:
            POLYGON_WORKER_TASK.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await POLYGON_WORKER_TASK
        if SHEETS_SYNC_WORKER_TASK is not None:
            SHEETS_SYNC_WORKER_TASK.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await SHEETS_SYNC_WORKER_TASK
        await close_db()


if __name__ == "__main__":
    asyncio.run(main())
