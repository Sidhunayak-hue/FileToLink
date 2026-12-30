""""Inline keyboard handlers: help, about, broadcast cancel and panel close.

Callback data is the only trusted input here, since the message it arrives on
was sent by the bot.
"""


from pyrogram import Client, filters
from pyrogram.enums import ButtonStyle
from pyrogram.errors import MessageDeleteForbidden, MessageNotModified
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from Thunder.bot import StreamBot
from Thunder.utils.broadcast import broadcast_ids
from Thunder.utils.decorators import owner_only
from Thunder.utils.flood_wait import with_flood_retry
from Thunder.utils.force_channel import get_force_info
from Thunder.utils.logger import logger
from Thunder.utils.messages import (
    MSG_ABOUT,
    MSG_BROADCAST_CANCEL,
    MSG_BUTTON_ABOUT,
    MSG_BUTTON_CLOSE,
    MSG_BUTTON_GET_HELP,
    MSG_BUTTON_GITHUB,
    MSG_BUTTON_JOIN_CHANNEL,
    MSG_ERROR_BROADCAST_INSTRUCTION,
    MSG_ERROR_BROADCAST_RESTART,
    MSG_ERROR_CALLBACK_UNSUPPORTED,
    MSG_HELP,
)
from Thunder.vars import Var


def _message(callback_query: CallbackQuery) -> Message:
    """An inline-mode callback carries no message to edit or delete."""
    message = callback_query.message
    if message is None:
        raise ValueError("Callback query has no message")
    return message


async def _answer_error(callback_query: CallbackQuery) -> None:
    """Best-effort error alert when a callback fails."""
    try:
        await with_flood_retry(
            lambda: callback_query.answer("An error occurred. Please try again.", show_alert=True)
        )
    except Exception as e:
        logger.error(f"Error sending callback error alert: {e}", exc_info=True)


async def get_force_channel_button(client: Client):
    link, title = await get_force_info(client)
    if link:
        return [InlineKeyboardButton(
            MSG_BUTTON_JOIN_CHANNEL.format(channel_title=title),
            url=link
        )]
    return None


@StreamBot.on_callback_query(filters.regex(r"^force_join_retry:\d+$"))
async def force_join_retry_callback(client: Client, callback_query: CallbackQuery):
    """Recheck membership and process the original PM media after the user joins."""
    try:
        data = callback_query.data or ""
        if isinstance(data, bytes):
            data = data.decode("utf-8", errors="replace")
        try:
            requested_user_id = int(data.split(":", 1)[1])
        except (IndexError, ValueError):
            await callback_query.answer("This button is invalid. Please send the media again.", show_alert=True)
            return

        if not callback_query.from_user or callback_query.from_user.id != requested_user_id:
            await callback_query.answer("This button belongs to another user.", show_alert=True)
            return

        prompt_message = _message(callback_query)
        original_message = prompt_message.reply_to_message
        if (
            original_message is None
            or not original_message.media
            or not original_message.from_user
            or original_message.from_user.id != requested_user_id
        ):
            await callback_query.answer(
                "I couldn't find your original media. Please send it again.",
                show_alert=True
            )
            return

        from Thunder.utils.force_channel import force_channel_check
        if not await force_channel_check(client, original_message, reply_on_failure=False):
            await callback_query.answer(
                "You haven't joined the channel yet. Join it, then tap Try Again.",
                show_alert=True
            )
            return

        await callback_query.answer("Membership verified. Preparing your links…")

        # Import locally to avoid a plugin import cycle during startup.
        from Thunder.bot.plugins.stream import process_single, validate_request_common
        from Thunder.utils.bot_utils import log_newusr
        from Thunder.utils.messages import MSG_PROCESSING_FILE
        from Thunder.utils.rate_limiter import handle_rate_limited_request

        async def _retry_media_handler(bot: Client, message: Message, **handler_kwargs):
            shortener_val = await validate_request_common(bot, message)
            if shortener_val is None:
                return

            if message.from_user is not None:
                await log_newusr(bot, message.from_user.id, message.from_user.first_name or "")
            status_msg = await with_flood_retry(
                lambda: message.reply_text(MSG_PROCESSING_FILE, quote=True)
            )
            await process_single(
                bot,
                message,
                message,
                status_msg,
                shortener_val,
                notification_msg=handler_kwargs.get("notification_msg")
            )

        await handle_rate_limited_request(client, original_message, _retry_media_handler)
    except Exception as e:
        logger.error(f"Error in force join retry callback: {e}", exc_info=True)
        await _answer_error(callback_query)

@StreamBot.on_callback_query(filters.regex(r"^help_command$"))
async def help_callback(client: Client, callback_query: CallbackQuery):
    try:
        message = _message(callback_query)
        await with_flood_retry(lambda: callback_query.answer())
        help_text = MSG_HELP.format(max_files=Var.MAX_BATCH_FILES)
        buttons = [[InlineKeyboardButton(MSG_BUTTON_ABOUT, callback_data="about_command", style=ButtonStyle.PRIMARY)]]
        force_button = await get_force_channel_button(client)
        if force_button:
            buttons.append(force_button)
        buttons.append([InlineKeyboardButton(MSG_BUTTON_CLOSE, callback_data="close_panel", style=ButtonStyle.DANGER)])
        markup = InlineKeyboardMarkup(buttons)

        if message.photo:
            # Telegram photo captions are limited to 1,024 characters, while
            # the full help guide is longer. Send it as a regular text message.
            await with_flood_retry(lambda: message.reply_text(
                text=help_text,
                reply_markup=markup,
                disable_web_page_preview=True
            ))
            try:
                await with_flood_retry(lambda: message.delete())
            except Exception as e:
                logger.debug(f"Could not remove the welcome photo after opening help: {e}")
        else:
            await with_flood_retry(lambda: message.edit_text(
                text=help_text,
                reply_markup=markup,
                disable_web_page_preview=True
            ))
    except MessageNotModified:
        pass
    except Exception as e:
        logger.error(f"Error in help callback: {e}", exc_info=True)
        await _answer_error(callback_query)

@StreamBot.on_callback_query(filters.regex(r"^about_command$"))
async def about_callback(client: Client, callback_query: CallbackQuery):
    try:
        message = _message(callback_query)
        await with_flood_retry(lambda: callback_query.answer())
        buttons = [
            [InlineKeyboardButton(MSG_BUTTON_GET_HELP, callback_data="help_command", style=ButtonStyle.SUCCESS)],
            [InlineKeyboardButton(MSG_BUTTON_CLOSE, callback_data="close_panel", style=ButtonStyle.DANGER)]
        ]
        if message.photo:
            await with_flood_retry(lambda: message.edit_caption(
                caption=MSG_ABOUT,
                reply_markup=InlineKeyboardMarkup(buttons)
            ))
        else:
            await with_flood_retry(lambda: message.edit_text(
                text=MSG_ABOUT,
                reply_markup=InlineKeyboardMarkup(buttons),
                disable_web_page_preview=True
            ))
    except MessageNotModified:
        pass
    except Exception as e:
        logger.error(f"Error in about callback: {e}", exc_info=True)
        await _answer_error(callback_query)

@StreamBot.on_callback_query(filters.regex(r"^restart_broadcast$"))
async def restart_broadcast_callback(client: Client, callback_query: CallbackQuery):
    if not await owner_only(client, callback_query):
        return
    try:
        message = _message(callback_query)
        await with_flood_retry(lambda: callback_query.answer(MSG_ERROR_BROADCAST_RESTART, show_alert=True))
        buttons = [
            [
                InlineKeyboardButton(MSG_BUTTON_GET_HELP, callback_data="help_command", style=ButtonStyle.SUCCESS),
                InlineKeyboardButton(MSG_BUTTON_CLOSE, callback_data="close_panel")
            ]
        ]
        await with_flood_retry(lambda: message.edit_text(
            MSG_ERROR_BROADCAST_INSTRUCTION,
            reply_markup=InlineKeyboardMarkup(buttons),
            disable_web_page_preview=True
        ))
    except MessageNotModified:
        pass
    except Exception as e:
        logger.error(f"Error in restart broadcast callback: {e}", exc_info=True)
        await _answer_error(callback_query)

@StreamBot.on_callback_query(filters.regex(r"^close_panel$"))
async def close_panel_callback(client: Client, callback_query: CallbackQuery):
    try:
        await with_flood_retry(lambda: callback_query.answer())
        message = _message(callback_query)
        try:
            await with_flood_retry(lambda: message.delete())
        except MessageDeleteForbidden:
            logger.debug(f"Failed to delete callback query message due to permissions. Message ID: {message.id}")
        except Exception as e:
            logger.error(f"Error deleting callback query message: {e}", exc_info=True)

        if message.reply_to_message:
            try:
                reply_msg = message.reply_to_message
                await with_flood_retry(lambda: reply_msg.delete())
            except MessageDeleteForbidden:
                logger.debug(f"Failed to delete replied message due to permissions. Message ID: {reply_msg.id}")
            except Exception as e:
                logger.error(f"Error deleting replied message: {e}", exc_info=True)
    except Exception as e:
        logger.error(f"General error in close panel callback: {e}", exc_info=True)

@StreamBot.on_callback_query(filters.regex(r"^cancel_"))
async def cancel_broadcast(client: Client, callback_query: CallbackQuery):
    try:
        data = callback_query.data
        if not isinstance(data, str) or "_" not in data:
            raise ValueError(f"Unexpected callback data: {data!r}")
        broadcast_id = data.split("_", 1)[1]
        if broadcast_id in broadcast_ids:
            message = _message(callback_query)
            broadcast_ids[broadcast_id]["cancelled"] = True
            await with_flood_retry(lambda: message.edit_text(
                MSG_BROADCAST_CANCEL.format(broadcast_id=broadcast_id)
            ))
        else:
            await with_flood_retry(lambda: callback_query.answer(
                MSG_BROADCAST_CANCEL.format(broadcast_id=broadcast_id),
                show_alert=True
            ))
    except Exception as e:
        logger.error(f"Error in cancel broadcast callback: {e}", exc_info=True)
        await _answer_error(callback_query)

@StreamBot.on_callback_query()
async def fallback_callback(client: Client, callback_query: CallbackQuery):
    try:
        await with_flood_retry(lambda: callback_query.answer(MSG_ERROR_CALLBACK_UNSUPPORTED, show_alert=True))
    except Exception as e:
        logger.error(f"Error in fallback callback: {e}", exc_info=True)
