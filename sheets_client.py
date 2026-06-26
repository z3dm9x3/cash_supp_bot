import asyncio
import json
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from config import GOOGLE_SHEET_ID, GOOGLE_SHEET_MAIN_TAB, GOOGLE_SHEETS_CREDENTIALS, GOOGLE_SHEETS_ENABLED

BLOCK_SIZE = 17
SLOTS_PER_DAY = 16
SLOT_START_HOUR = 11
START_MONTH = 6
START_DAY = 24
SYNC_DAYS_AHEAD = 14
WRITE_START_COL = "C"
WRITE_END_COL = "M"
STATUS_OPTIONS = ['Запрос', 'В работе', 'Готов', 'Отменен', 'Прогнал 0', 'Повторный запрос']

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

WEEKDAY_NAMES = [
    "Понедельник",
    "Вторник",
    "Среда",
    "Четверг",
    "Пятница",
    "Суббота",
    "Воскресенье",
]
MONTH_NAMES = [
    "",
    "Января",
    "Февраля",
    "Марта",
    "Апреля",
    "Мая",
    "Июня",
    "Июля",
    "Августа",
    "Сентября",
    "Октября",
    "Ноября",
    "Декабря",
]


def is_enabled() -> bool:
    return bool(GOOGLE_SHEETS_ENABLED and GOOGLE_SHEET_ID and GOOGLE_SHEETS_CREDENTIALS)


def _year_start() -> date:
    return date(datetime.now().year, START_MONTH, START_DAY)


def _default_calendar_end() -> date:
    today = datetime.now().date()
    start = _year_start()
    return max(today, start) + timedelta(days=SYNC_DAYS_AHEAD)


def _format_time(value: Any) -> str:
    if isinstance(value, datetime):
        return value.strftime("%H:%M")
    if isinstance(value, time):
        return value.strftime("%H:%M")
    return "" if value is None else str(value)


def _format_datetime(value: Any) -> str:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return "" if value is None else str(value)


def _parse_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value or "").strip()
    for fmt in ("%d.%m.%Y", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            pass
    return None


def _parse_time(value: Any) -> time | None:
    if isinstance(value, datetime):
        return value.time()
    if isinstance(value, time):
        return value
    text = str(value or "").strip()
    for fmt in ("%H:%M", "%H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).time()
        except ValueError:
            pass
    return None


def _ticket_id(ticket: dict) -> str:
    return str(ticket.get("Ticket ID") or ticket.get("ID записи") or ticket.get("id") or "")


def _display_status(status: Any) -> str:
    return {
        "booked": 'Запрос',
        "repeat_request": 'Повторный запрос',
        "in_work": 'В работе',
        "confirmed": 'Готов',
        "canceled": 'Отменен',
        "no_confirm": 'Отменен',
        "ran_zero": 'Прогнал 0',
    }.get(str(status or ""), str(status or "") or 'Запрос')


def _status_code(status: Any) -> str:
    return {
        'Запрос': "booked",
        'Повторный запрос': "repeat_request",
        'В работе': "in_work",
        'Готов': "confirmed",
        "готов": "confirmed",
        'Отменен': "canceled",
        'Отменён': "canceled",
        'Прогнал 0': "ran_zero",
    }.get(str(status or "").strip(), "booked")

def _russian_full_date(value: date) -> str:
    return f"{WEEKDAY_NAMES[value.weekday()]}, {value.day:02d} {MONTH_NAMES[value.month]} {value.strftime('%y')}"


def _russian_short_date(value: date) -> str:
    return f"{value.day:02d} {MONTH_NAMES[value.month]}"


def _credentials():
    from google.oauth2 import service_account

    credentials = GOOGLE_SHEETS_CREDENTIALS.strip()
    if credentials.startswith("{"):
        return service_account.Credentials.from_service_account_info(json.loads(credentials), scopes=SCOPES)
    path = Path(credentials).expanduser()
    if not path.is_absolute():
        path = Path(__file__).resolve().parent / path
    if path.is_dir():
        candidates = sorted(path.glob("*.json"))
        if not candidates:
            raise FileNotFoundError(f"No JSON credentials found in {path}")
        path = candidates[0]
    return service_account.Credentials.from_service_account_file(str(path), scopes=SCOPES)


def _build_service():
    from googleapiclient.discovery import build

    return build("sheets", "v4", credentials=_credentials(), cache_discovery=False)


def _quote_tab(title: str) -> str:
    return "'" + title.replace("'", "''") + "'"


def _all_rows(sheet) -> list[list[str]]:
    return sheet.values().get(
        spreadsheetId=GOOGLE_SHEET_ID,
        range=f"{_quote_tab(GOOGLE_SHEET_MAIN_TAB)}!A:M",
    ).execute().get("values", [])


def _sheet_metadata(sheet):
    spreadsheet = sheet.get(spreadsheetId=GOOGLE_SHEET_ID).execute()
    for item in spreadsheet.get("sheets", []):
        props = item["properties"]
        if props["title"] == GOOGLE_SHEET_MAIN_TAB:
            return props
    sheets = spreadsheet.get("sheets", [])
    if len(sheets) == 1:
        first_props = sheets[0]["properties"]
        sheet.batchUpdate(
            spreadsheetId=GOOGLE_SHEET_ID,
            body={
                "requests": [
                    {
                        "updateSheetProperties": {
                            "properties": {
                                "sheetId": first_props["sheetId"],
                                "title": GOOGLE_SHEET_MAIN_TAB,
                            },
                            "fields": "title",
                        }
                    }
                ]
            },
        ).execute()
    else:
        sheet.batchUpdate(
            spreadsheetId=GOOGLE_SHEET_ID,
            body={"requests": [{"addSheet": {"properties": {"title": GOOGLE_SHEET_MAIN_TAB}}}]},
        ).execute()
    spreadsheet = sheet.get(spreadsheetId=GOOGLE_SHEET_ID).execute()
    for item in spreadsheet.get("sheets", []):
        props = item["properties"]
        if props["title"] == GOOGLE_SHEET_MAIN_TAB:
            return props
    raise RuntimeError("Google Sheet tab not found")


def _batch_update(sheet, requests: list[dict[str, Any]], chunk_size: int = 500) -> None:
    for start in range(0, len(requests), chunk_size):
        chunk = requests[start:start + chunk_size]
        if not chunk:
            continue
        sheet.batchUpdate(
            spreadsheetId=GOOGLE_SHEET_ID,
            body={"requests": chunk},
        ).execute()


def _reset_tab(sheet, sheet_props: dict) -> None:
    sheet_id = sheet_props["sheetId"]
    row_count = int(sheet_props.get("gridProperties", {}).get("rowCount") or 1000)
    sheet.values().clear(
        spreadsheetId=GOOGLE_SHEET_ID,
        range=f"{_quote_tab(GOOGLE_SHEET_MAIN_TAB)}!A:M",
        body={},
    ).execute()
    _batch_update(
        sheet,
        [
            {
                "unmergeCells": {
                    "range": {
                        "sheetId": sheet_id,
                        "startRowIndex": 0,
                        "endRowIndex": row_count,
                        "startColumnIndex": 0,
                        "endColumnIndex": 13,
                    }
                }
            },
            {
                "repeatCell": {
                    "range": {
                        "sheetId": sheet_id,
                        "startRowIndex": 0,
                        "endRowIndex": row_count,
                        "startColumnIndex": 0,
                        "endColumnIndex": 13,
                    },
                    "cell": {},
                    "fields": "userEnteredFormat,dataValidation",
                }
            },
        ],
    )


def _slot_time(slot: int) -> time:
    return time(hour=SLOT_START_HOUR + ((slot - 1) // 2), minute=0)


def _ticket_slot(ticket: dict) -> int:
    value = ticket.get("Слот") or ticket.get("РЎР»РѕС‚")
    if value is not None and str(value).strip():
        try:
            return max(1, min(SLOTS_PER_DAY, int(value)))
        except ValueError:
            pass
    booked_time = _parse_time(ticket.get("Время") or ticket.get("Р’СЂРµРјСЏ"))
    if booked_time is None:
        return 1
    return max(1, min(SLOTS_PER_DAY, (booked_time.hour - SLOT_START_HOUR) * 2 + 1))


def _ticket_row(ticket: dict, existing: list[str] | None = None) -> list[object]:
    row = list(existing or [])
    while len(row) < 13:
        row.append("")
    row[2] = ticket.get("Номер кассы") or ticket.get("РќРѕРјРµСЂ РєР°СЃСЃС‹") or ticket.get("cash_number") or ""
    row[3] = ticket.get("Название кассы") or ticket.get("РќР°Р·РІР°РЅРёРµ РєР°СЃСЃС‹") or ""
    row[4] = ticket.get("Тип") or ticket.get("РўРёРї") or ticket.get("polygon_type") or ""
    row[5] = ticket.get("Сумма") or ticket.get("РЎСѓРјРјР°") or ""
    row[6] = ticket.get("Username TG") or ""
    row[7] = ticket.get("Статус") or ticket.get("РЎС‚Р°С‚СѓСЃ") or _display_status(ticket.get("status"))
    row[8] = ticket.get("Фактическое время") or ticket.get("Р¤Р°РєС‚РёС‡РµСЃРєРѕРµ РІСЂРµРјСЏ") or ""
    row[9] = ticket.get("Имя менеджера") or ticket.get("РРјСЏ РјРµРЅРµРґР¶РµСЂР°") or ticket.get("manager") or ""
    row[10] = ticket.get("Доп комментарии") or ticket.get("Р”РѕРї РєРѕРјРјРµРЅС‚Р°СЂРёРё") or ""
    row[11] = _ticket_id(ticket)
    row[12] = _format_datetime(ticket.get("created_at"))
    return row[2:13]


def _day_index(ticket_date: date) -> int:
    return (ticket_date - _year_start()).days


def target_row_number(ticket_date: date, slot: int) -> int:
    return (_day_index(ticket_date) * BLOCK_SIZE) + slot + 1


def _block_start_row(ticket_date: date) -> int:
    return (_day_index(ticket_date) * BLOCK_SIZE) + 1


def _rgb(red: int, green: int, blue: int) -> dict[str, float]:
    return {"red": red / 255.0, "green": green / 255.0, "blue": blue / 255.0}


def _border(style: str) -> dict[str, Any]:
    return {"style": style, "color": _rgb(170, 170, 170)}


def _slot_borders(slot: int) -> dict[str, Any]:
    is_first_row = slot % 2 == 1
    return {
        "top": _border("SOLID_MEDIUM" if is_first_row else "SOLID"),
        "bottom": _border("SOLID" if is_first_row else "SOLID_MEDIUM"),
        "left": _border("SOLID_MEDIUM"),
        "right": _border("SOLID_MEDIUM"),
    }


def _repeat_cell(user_format: dict[str, Any], start_row: int, end_row: int, start_col: int, end_col: int) -> dict[str, Any]:
    return {
        "repeatCell": {
            "range": {
                "sheetId": _ACTIVE_SHEET_ID,
                "startRowIndex": start_row,
                "endRowIndex": end_row,
                "startColumnIndex": start_col,
                "endColumnIndex": end_col,
            },
            "cell": {"userEnteredFormat": user_format},
            "fields": "userEnteredFormat(backgroundColor,textFormat,horizontalAlignment,verticalAlignment,borders)",
        }
    }


_ACTIVE_SHEET_ID = 0


def _block_format_requests(sheet_id: int, block_index: int, block_date: date) -> list[dict[str, Any]]:
    global _ACTIVE_SHEET_ID
    _ACTIVE_SHEET_ID = sheet_id
    start_row = block_index * BLOCK_SIZE
    requests: list[dict[str, Any]] = []

    requests.append(
        {
            "unmergeCells": {
                "range": {
                    "sheetId": sheet_id,
                    "startRowIndex": start_row,
                    "endRowIndex": start_row + 1,
                    "startColumnIndex": 0,
                    "endColumnIndex": 11,
                }
            }
        }
    )
    requests.append(
        {
            "mergeCells": {
                "range": {
                    "sheetId": sheet_id,
                    "startRowIndex": start_row,
                    "endRowIndex": start_row + 1,
                    "startColumnIndex": 0,
                    "endColumnIndex": 11,
                },
                "mergeType": "MERGE_ALL",
            }
        }
    )
    requests.append(
        {
            "updateCells": {
                "range": {
                    "sheetId": sheet_id,
                    "startRowIndex": start_row,
                    "endRowIndex": start_row + 1,
                    "startColumnIndex": 0,
                    "endColumnIndex": 1,
                },
                "rows": [
                    {
                        "values": [
                            {
                                "userEnteredValue": {"stringValue": _russian_full_date(block_date)},
                                "userEnteredFormat": {
                                    "backgroundColor": _rgb(255, 245, 204),
                                    "horizontalAlignment": "CENTER",
                                    "verticalAlignment": "MIDDLE",
                                    "textFormat": {"bold": True},
                                    "borders": {
                                        "top": _border("SOLID_THICK"),
                                        "bottom": _border("SOLID_THICK"),
                                        "left": _border("SOLID_THICK"),
                                        "right": _border("SOLID_THICK"),
                                    },
                                },
                            }
                        ]
                    }
                ],
                "fields": "userEnteredValue,userEnteredFormat(backgroundColor,textFormat,horizontalAlignment,verticalAlignment,borders)",
            }
        }
    )

    for slot in range(1, SLOTS_PER_DAY + 1):
        row_index = start_row + slot
        fill = _rgb(255, 255, 255) if ((slot - 1) // 2) % 2 == 0 else _rgb(233, 245, 250)
        requests.append(
            {
                "updateCells": {
                    "range": {
                        "sheetId": sheet_id,
                        "startRowIndex": row_index,
                        "endRowIndex": row_index + 1,
                        "startColumnIndex": 0,
                        "endColumnIndex": 2,
                    },
                    "rows": [
                        {
                            "values": [
                                {
                                    "userEnteredValue": {"stringValue": _russian_short_date(block_date)},
                                    "userEnteredFormat": {
                                        "backgroundColor": fill,
                                        "borders": _slot_borders(slot),
                                    },
                                },
                                {
                                    "userEnteredValue": {"stringValue": _format_time(_slot_time(slot))},
                                    "userEnteredFormat": {
                                        "backgroundColor": fill,
                                        "borders": _slot_borders(slot),
                                    },
                                },
                            ]
                        }
                    ],
                    "fields": "userEnteredValue,userEnteredFormat(backgroundColor,borders)",
                }
            }
        )
        requests.append(
            _repeat_cell(
                {
                    "backgroundColor": fill,
                    "borders": _slot_borders(slot),
                },
                row_index,
                row_index + 1,
                2,
                9,
            )
        )
        requests.append(
            {
                "repeatCell": {
                    "range": {
                        "sheetId": sheet_id,
                        "startRowIndex": row_index,
                        "endRowIndex": row_index + 1,
                        "startColumnIndex": 3,
                        "endColumnIndex": 4,
                    },
                    "cell": {"userEnteredFormat": {"horizontalAlignment": "CENTER", "verticalAlignment": "MIDDLE"}},
                    "fields": "userEnteredFormat(horizontalAlignment,verticalAlignment)",
                }
            }
        )
        requests.append(
            _repeat_cell(
                {
                    "backgroundColor": fill,
                    "borders": _slot_borders(slot),
                },
                row_index,
                row_index + 1,
                9,
                11,
            )
        )
        requests.append(
            _repeat_cell(
                {
                    "backgroundColor": fill,
                    "borders": _slot_borders(slot),
                },
                row_index,
                row_index + 1,
                11,
                13,
            )
        )

    requests.append(
        {
            "setDataValidation": {
                "range": {
                    "sheetId": sheet_id,
                    "startRowIndex": start_row + 1,
                    "endRowIndex": start_row + BLOCK_SIZE,
                    "startColumnIndex": 7,
                    "endColumnIndex": 8,
                },
                "rule": {
                    "condition": {
                        "type": "ONE_OF_LIST",
                        "values": [{"userEnteredValue": item} for item in STATUS_OPTIONS],
                    },
                    "showCustomUi": True,
                    "strict": False,
                },
            }
        }
    )
    return requests


def _style_requests(sheet_id: int, blocks_count: int) -> list[dict[str, Any]]:
    requests: list[dict[str, Any]] = []
    for block_index in range(blocks_count):
        requests.extend(_block_format_requests(sheet_id, block_index, _year_start() + timedelta(days=block_index)))
    return requests



def _conditional_status_format_requests(sheet_id: int, rows_count: int, existing_rules_count: int) -> list[dict[str, Any]]:
    requests: list[dict[str, Any]] = []
    for index in range(existing_rules_count - 1, -1, -1):
        requests.append({"deleteConditionalFormatRule": {"sheetId": sheet_id, "index": index}})
    status_range = {
        "sheetId": sheet_id,
        "startRowIndex": 1,
        "endRowIndex": max(rows_count, 2),
        "startColumnIndex": 7,
        "endColumnIndex": 8,
    }
    for status in reversed(STATUS_OPTIONS):
        cell_format = _status_format(status)
        if not cell_format:
            continue
        requests.append(
            {
                "addConditionalFormatRule": {
                    "rule": {
                        "ranges": [status_range],
                        "booleanRule": {
                            "condition": {
                                "type": "TEXT_EQ",
                                "values": [{"userEnteredValue": status}],
                            },
                            "format": cell_format,
                        },
                    },
                    "index": 0,
                }
            }
        )
    return requests


def _ensure_rows_for_date(sheet, rows: list[list[str]], ticket_date: date) -> list[list[str]]:
    required_blocks = _day_index(ticket_date) + 1
    existing_blocks = (len(rows) + BLOCK_SIZE - 1) // BLOCK_SIZE
    if existing_blocks >= required_blocks:
        return rows
    values: list[list[object]] = []
    for block_index in range(existing_blocks, required_blocks):
        block_date = _year_start() + timedelta(days=block_index)
        values.append([_russian_full_date(block_date)])
        for slot in range(1, SLOTS_PER_DAY + 1):
            values.append([_russian_short_date(block_date), _format_time(_slot_time(slot))])
    sheet.values().append(
        spreadsheetId=GOOGLE_SHEET_ID,
        range=f"{_quote_tab(GOOGLE_SHEET_MAIN_TAB)}!A:M",
        valueInputOption="USER_ENTERED",
        insertDataOption="INSERT_ROWS",
        body={"values": values},
    ).execute()
    return _all_rows(sheet)


def _apply_sheet_style(sheet, sheet_id: int, rows: list[list[str]]) -> None:
    blocks_count = (len(rows) + BLOCK_SIZE - 1) // BLOCK_SIZE
    if blocks_count <= 0:
        return
    spreadsheet = sheet.get(spreadsheetId=GOOGLE_SHEET_ID).execute()
    existing_rules_count = 0
    for item in spreadsheet.get("sheets", []):
        if item.get("properties", {}).get("sheetId") == sheet_id:
            existing_rules_count = len(item.get("conditionalFormats", []))
            break
    requests = _style_requests(sheet_id, blocks_count)
    requests.extend(_conditional_status_format_requests(sheet_id, len(rows), existing_rules_count))
    _batch_update(sheet, requests)


def _find_row_by_ticket_id(rows: list[list[str]], ticket_id: str) -> int | None:
    for row_number, row in enumerate(rows, start=1):
        if len(row) > 11 and str(row[11]) == ticket_id:
            return row_number
    return None


def _write_row(sheet, row_number: int, ticket: dict, existing_row: list[str] | None = None) -> None:
    sheet.values().update(
        spreadsheetId=GOOGLE_SHEET_ID,
        range=f"{_quote_tab(GOOGLE_SHEET_MAIN_TAB)}!{WRITE_START_COL}{row_number}:{WRITE_END_COL}{row_number}",
        valueInputOption="USER_ENTERED",
        body={"values": [_ticket_row(ticket, existing_row)]},
    ).execute()
    _apply_value_styles(sheet, row_number, ticket)


def _status_format(status_value: str) -> dict[str, Any]:
    mapping = {
        'Запрос': {"backgroundColor": _rgb(218, 236, 255), "textFormat": {"foregroundColor": _rgb(22, 92, 180)}},
        'В работе': {"backgroundColor": _rgb(235, 226, 255), "textFormat": {"foregroundColor": _rgb(107, 55, 170)}},
        'Повторный запрос': {"backgroundColor": _rgb(218, 236, 255), "textFormat": {"foregroundColor": _rgb(107, 55, 170)}},
        'Готов': {"backgroundColor": _rgb(225, 246, 225), "textFormat": {"foregroundColor": _rgb(35, 120, 55)}},
        'Отменен': {"backgroundColor": _rgb(252, 226, 226), "textFormat": {"foregroundColor": _rgb(175, 48, 48)}},
        'Прогнал 0': {"backgroundColor": _rgb(238, 238, 238), "textFormat": {"foregroundColor": _rgb(50, 50, 50)}},
    }
    return mapping.get(status_value, {})

def _type_format(type_value: str) -> dict[str, Any]:
    mapping = {
        "Обучение": {"textFormat": {"foregroundColor": _rgb(64, 161, 43), "bold": True}},
        "Новый": {"textFormat": {"foregroundColor": _rgb(77, 169, 227), "bold": True}},
        "Старый": {"textFormat": {"foregroundColor": _rgb(40, 92, 196), "bold": True}},
    }
    return mapping.get(type_value, {})


def _apply_value_styles(sheet, row_number: int, ticket: dict) -> None:
    ticket_type = str(ticket.get("Тип") or ticket.get("РўРёРї") or ticket.get("polygon_type") or "")
    ticket_status = str(ticket.get("Статус") or ticket.get("РЎС‚Р°С‚СѓСЃ") or _display_status(ticket.get("status")))
    requests: list[dict[str, Any]] = []
    type_format = _type_format(ticket_type)
    if type_format:
        requests.append(
            {
                "repeatCell": {
                    "range": {
                        "sheetId": _ACTIVE_SHEET_ID,
                        "startRowIndex": row_number - 1,
                        "endRowIndex": row_number,
                        "startColumnIndex": 4,
                        "endColumnIndex": 5,
                    },
                    "cell": {"userEnteredFormat": type_format},
                    "fields": "userEnteredFormat(textFormat)",
                }
            }
        )
    status_format = _status_format(ticket_status)
    if status_format:
        requests.append(
            {
                "repeatCell": {
                    "range": {
                        "sheetId": _ACTIVE_SHEET_ID,
                        "startRowIndex": row_number - 1,
                        "endRowIndex": row_number,
                        "startColumnIndex": 7,
                        "endColumnIndex": 8,
                    },
                    "cell": {"userEnteredFormat": status_format},
                    "fields": "userEnteredFormat(backgroundColor,textFormat)",
                }
            }
        )
    if requests:
        sheet.batchUpdate(spreadsheetId=GOOGLE_SHEET_ID, body={"requests": requests}).execute()


def _find_target_row(rows: list[list[str]], ticket: dict) -> int | None:
    ticket_id = _ticket_id(ticket)
    row_number = _find_row_by_ticket_id(rows, ticket_id)
    if row_number is not None:
        return row_number
    ticket_date = _parse_date(ticket.get("Дата") or ticket.get("Р”Р°С‚Р°"))
    if ticket_date is None:
        return None
    return target_row_number(ticket_date, _ticket_slot(ticket))


def _sync_ticket_sync(ticket: dict) -> str:
    if not is_enabled():
        return "disabled"
    sheet = _build_service().spreadsheets()
    sheet_props = _sheet_metadata(sheet)
    rows = _all_rows(sheet)
    ticket_date = _parse_date(ticket.get("Дата") or ticket.get("Р”Р°С‚Р°"))
    if ticket_date is None:
        return "slot_not_found"
    rows = _ensure_rows_for_date(sheet, rows, max(ticket_date, _default_calendar_end()))
    _apply_sheet_style(sheet, sheet_props["sheetId"], rows)
    row_number = _find_target_row(rows, ticket)
    if row_number is None:
        return "slot_not_found"
    existing_row = rows[row_number - 1] if row_number - 1 < len(rows) else []
    _write_row(sheet, row_number, ticket, existing_row)
    return "updated"


def _read_sheet_bookings_sync() -> list[dict]:
    if not is_enabled():
        return []
    sheet = _build_service().spreadsheets()
    _sheet_metadata(sheet)
    rows = _all_rows(sheet)
    bookings: list[dict] = []
    blocks_count = len(rows) // BLOCK_SIZE
    for block_index in range(blocks_count):
        block_date = _year_start() + timedelta(days=block_index)
        block_start = block_index * BLOCK_SIZE
        for slot in range(1, SLOTS_PER_DAY + 1):
            row_index = block_start + slot
            if row_index >= len(rows):
                continue
            row = rows[row_index]
            cashbox_name = str(row[3] if len(row) > 3 else "").strip()
            if not cashbox_name:
                continue
            bookings.append(
                {
                    "Дата": block_date,
                    "Время": _parse_time(row[1] if len(row) > 1 else None) or _slot_time(slot),
                    "Слот": slot,
                    "Название кассы": cashbox_name,
                    "status": _status_code(row[7] if len(row) > 7 else None),
                }
            )
    return bookings


def _full_sync_sync(tickets: list[dict]) -> dict[str, int]:
    if not is_enabled():
        return {"created": 0, "updated": 0, "skipped": len(tickets)}
    sheet = _build_service().spreadsheets()
    sheet_props = _sheet_metadata(sheet)
    rows = _all_rows(sheet)
    latest_date: date | None = _default_calendar_end()
    for ticket in tickets:
        ticket_date = _parse_date(ticket.get("Дата") or ticket.get("Р”Р°С‚Р°"))
        if ticket_date and (latest_date is None or ticket_date > latest_date):
            latest_date = ticket_date
    rows = _ensure_rows_for_date(sheet, rows, latest_date)
    _apply_sheet_style(sheet, sheet_props["sheetId"], rows)
    updated = 0
    skipped = 0
    for ticket in tickets:
        row_number = _find_target_row(rows, ticket)
        if row_number is None:
            skipped += 1
            continue
        existing_row = rows[row_number - 1] if row_number - 1 < len(rows) else []
        _write_row(sheet, row_number, ticket, existing_row)
        updated += 1
    return {"created": 0, "updated": updated, "skipped": skipped}


def _clear_polygon_sheet_sync() -> dict[str, int]:
    if not is_enabled():
        return {"created": 0, "updated": 0, "skipped": 0}
    sheet = _build_service().spreadsheets()
    sheet_props = _sheet_metadata(sheet)
    _reset_tab(sheet, sheet_props)
    rows = _ensure_rows_for_date(sheet, [], _default_calendar_end())
    _apply_sheet_style(sheet, sheet_props["sheetId"], rows)
    return {"created": 0, "updated": 0, "skipped": 0}


async def append_ticket(ticket: dict) -> None:
    await asyncio.to_thread(_sync_ticket_sync, ticket)


async def update_ticket(ticket: dict) -> bool:
    return (await asyncio.to_thread(_sync_ticket_sync, ticket)) == "updated"


async def get_ticket(ticket_id: int | str) -> list[str] | None:
    if not is_enabled():
        return None
    sheet = _build_service().spreadsheets()
    _sheet_metadata(sheet)
    rows = _all_rows(sheet)
    row_number = _find_row_by_ticket_id(rows, str(ticket_id))
    return rows[row_number - 1] if row_number else None


async def sync_ticket(ticket: dict) -> str:
    return await asyncio.to_thread(_sync_ticket_sync, ticket)


async def full_sync(tickets: list[dict]) -> dict[str, int]:
    return await asyncio.to_thread(_full_sync_sync, tickets)


async def clear_polygon_sheet() -> dict[str, int]:
    return await asyncio.to_thread(_clear_polygon_sheet_sync)


async def read_sheet_bookings() -> list[dict]:
    return await asyncio.to_thread(_read_sheet_bookings_sync)
