import asyncio

from aiogram import Bot, Dispatcher, Router
from aiogram.filters import Command, CommandObject
from aiogram.types import ChatMemberUpdated, Message

from broadcaster import broadcast_copied_message
from config import BOT_TOKEN, OWNER_ID
from database import (
    add_or_update_group,
    close_db,
    connect_db,
    create_or_update_user,
    deactivate_group,
    find_active_groups_by_title,
    get_active_groups,
    init_db,
)

router = Router()


def is_owner(message: Message) -> bool:
    return bool(message.from_user and message.from_user.id == OWNER_ID)


async def deny_if_not_owner(message: Message) -> bool:
    if is_owner(message):
        return False

    if message.chat.type == "private":
        await message.answer("Нет доступа.")

    return True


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
    if message.from_user:
        await create_or_update_user(
            tg_id=message.from_user.id,
            tg_username=message.from_user.username,
        )

    if await deny_if_not_owner(message):
        return

    if message.chat.type != "private":
        return

    await message.answer(
        "Push-бот запущен.\n\n"
        "Отправь сообщение, затем ответь на него командой /push.\n\n"
        "/groups — список групп\n"
        "/push — отправить во все группы\n"
        "/push название группы — отправить только в выбранную группу"
    )


@router.message(Command("groups"))
async def cmd_groups(message: Message) -> None:
    if await deny_if_not_owner(message):
        return

    if message.chat.type != "private":
        return

    groups = await get_active_groups()

    if not groups:
        await message.answer("Активных групп пока нет.")
        return

    lines = ["Активные группы:"]
    for group in groups:
        lines.append(f"- {group['title']}")

    await message.answer("\n".join(lines))


@router.message(Command("push"))
async def cmd_push(message: Message, command: CommandObject) -> None:
    if await deny_if_not_owner(message):
        return

    if message.chat.type != "private":
        return

    if not message.reply_to_message:
        await message.answer("Команду /push нужно отправить ответом на сообщение.")
        return

    target_name = command.args.strip() if command.args else None

    if target_name:
        groups = await find_active_groups_by_title(target_name)

        if not groups:
            await message.answer(f"Группа не найдена: {target_name}")
            return

        if len(groups) > 1:
            lines = ["Найдено несколько групп, уточни название:"]
            for group in groups:
                lines.append(f"- {group['title']}")
            await message.answer("\n".join(lines))
            return
    else:
        groups = await get_active_groups()

    result = await broadcast_copied_message(
        bot=message.bot,
        from_chat_id=message.reply_to_message.chat.id,
        message_id=message.reply_to_message.message_id,
        groups=groups,
    )

    answer = f"Сообщение отправлено ({result['sent']})"

    if result["failed_titles"]:
        answer += "\nНе получилось отправить:\n"
        answer += "\n".join(result["failed_titles"])

    await message.answer(answer)


async def main() -> None:
    print("Bot started")
    await connect_db()
    await init_db()

    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)

    try:
        await dp.start_polling(bot)
    finally:
        await close_db()


if __name__ == "__main__":
    asyncio.run(main())
