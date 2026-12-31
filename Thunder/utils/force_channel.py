"""Blocking force-subscribe: a user must join the configured channel first.

Answers with a join button and a re-check callback when membership is missing.
"""


from pyrogram import Client
from pyrogram.enums import ChatMemberStatus
from pyrogram.errors import UserNotParticipant
from pyrogram.types import Chat, InlineKeyboardButton, InlineKeyboardMarkup, Message

from Thunder.utils.bot_utils import escape_markdown
from Thunder.utils.flood_wait import FLOOD_WAIT_ERRORS, with_flood_retry
from Thunder.utils.logger import logger
from Thunder.utils.messages import MSG_COMMUNITY_CHANNEL
from Thunder.utils.ttl_cache import TTLCache
from Thunder.vars import Var

_force_link = None
_force_title = None
_member_cache: TTLCache[tuple[int, int], bool] = TTLCache(300, 4096)

async def get_force_info(bot: Client):
    global _force_link, _force_title

    if not Var.FORCE_CHANNEL_ID:
        return None, None

    if _force_link is not None and _force_title is not None:
        return _force_link, _force_title

    channel_id = Var.FORCE_CHANNEL_ID
    try:
        chat = await with_flood_retry(lambda: bot.get_chat(channel_id))
        if isinstance(chat, Chat):
            _force_link = chat.invite_link or (f"https://t.me/{chat.username}" if chat.username else None)
            _force_title = chat.title or "Channel"
        return _force_link, _force_title
    except Exception as e:
        logger.error(f"Force channel error: {e}", exc_info=True)
        return None, None

async def _reply_join_prompt(client: Client, message: Message) -> None:
    try:
        link, title = await get_force_info(client)
        if link and title:
            buttons = [[InlineKeyboardButton("Join Channel", url=link)]]
            user = message.from_user
            if user is not None:
                buttons.append([
                    InlineKeyboardButton(
                        "Try Again",
                        callback_data=f"force_join_retry:{user.id}"
                    )
                ])
            await with_flood_retry(lambda: message.reply_text(
                MSG_COMMUNITY_CHANNEL.format(channel_title=escape_markdown(title)),
                reply_to_message_id=message.id,
                reply_markup=InlineKeyboardMarkup(buttons),
            ))
        else:
            await with_flood_retry(lambda: message.reply_text(
                "You must join the required channel to receive streaming links.",
                reply_to_message_id=message.id
            ))
    except Exception as reply_error:
        logger.error(f"Failed to send force-channel prompt: {reply_error}", exc_info=True)


async def force_channel_check(
    client: Client,
    message: Message,
    *,
    reply_on_failure: bool = True
):
    if not Var.FORCE_CHANNEL_ID:
        return True

    if message.from_user is None:
        return True

    channel_id = Var.FORCE_CHANNEL_ID
    user_id = message.from_user.id
    if _member_cache.get((channel_id, user_id), False):
        return True

    try:
        member = await with_flood_retry(
            lambda: client.get_chat_member(channel_id, user_id),
            attempts=2,
        )
        if member is None:
            logger.error(
                f"Failed to get chat member for {user_id} in force channel {channel_id}."
            )
            return False

        status = getattr(member, "status", None)
        allowed = status in (
            ChatMemberStatus.OWNER,
            ChatMemberStatus.ADMINISTRATOR,
            ChatMemberStatus.MEMBER,
        ) or (
            status == ChatMemberStatus.RESTRICTED
            and getattr(member, "is_member", False)
        )
        if allowed:
            _member_cache.set((channel_id, user_id), True)
            return True

        if reply_on_failure:
            await _reply_join_prompt(client, message)
        return False
    except UserNotParticipant:
        if reply_on_failure:
            await _reply_join_prompt(client, message)
        return False
    except FLOOD_WAIT_ERRORS as e:
        logger.warning(f"Force channel check rate-limited for {user_id}: {e}")
        if reply_on_failure:
            try:
                await with_flood_retry(lambda: message.reply_text(
                    "Unable to verify channel membership right now due to rate limits. Please try again shortly.",
                    reply_to_message_id=message.id
                ))
            except Exception as reply_error:
                logger.error(f"Failed to send force-channel error reply: {reply_error}", exc_info=True)
        return False
    except Exception as e:
        logger.error(f"Error checking force channel: {e}", exc_info=True)
        if reply_on_failure:
            try:
                await with_flood_retry(lambda: message.reply_text(
                    "An unexpected error occurred while checking channel membership. Please try again.",
                    reply_to_message_id=message.id
                ))
            except Exception as reply_error:
                logger.error(f"Failed to send force-channel error reply: {reply_error}", exc_info=True)
        return False
