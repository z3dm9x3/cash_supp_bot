import asyncio

from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter

from database import deactivate_group, get_active_groups


async def broadcast_copied_message(
    bot: Bot,
    from_chat_id: int,
    message_id: int,
    groups: list[dict] | None = None,
) -> dict:
    if groups is None:
        groups = await get_active_groups()

    sent_titles: list[str] = []
    failed_titles: list[str] = []

    for group in groups:
        chat_id = group["chat_id"]
        title = group["title"]

        try:
            await bot.copy_message(
                chat_id=chat_id,
                from_chat_id=from_chat_id,
                message_id=message_id,
            )
            sent_titles.append(title)
            await asyncio.sleep(1.1)

        except TelegramRetryAfter as exc:
            await asyncio.sleep(exc.retry_after + 1)

            try:
                await bot.copy_message(
                    chat_id=chat_id,
                    from_chat_id=from_chat_id,
                    message_id=message_id,
                )
                sent_titles.append(title)
                await asyncio.sleep(1.1)
            except Exception:
                failed_titles.append(title)

        except (TelegramForbiddenError, TelegramBadRequest):
            failed_titles.append(title)
            await deactivate_group(chat_id)

        except Exception:
            failed_titles.append(title)

    return {
        "total": len(groups),
        "sent": len(sent_titles),
        "failed": len(failed_titles),
        "failed_titles": failed_titles,
    }