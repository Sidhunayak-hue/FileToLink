"""Link generation: /link in groups, and media sent to the bot in private.

Forwards media to the storage channel, records the canonical file entry, and
replies with the direct download and streaming links.
"""

import asyncio
import html
import secrets
from functools import partial
from typing import Any

from pyrogram import Client, enums, filters
from pyrogram.errors import (
    InputUserDeactivated,
    MessageDeleteForbidden,
    MessageIdInvalid,
    MessageNotModified,
    UserIsBlocked,
)
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

from Thunder.bot import StreamBot
from Thunder.utils.bot_utils import (
    escape_markdown,
    gen_canonical_links,
    gen_links,
    is_admin,
    log_newusr,
    notify_own,
    reply_user_err,
    run_in_background,
    send_to_storage,
)
from Thunder.utils.canonical_files import get_or_create_canonical_file
from Thunder.utils.database import db
from Thunder.utils.decorators import check_banned, get_shortener_status, require_token
from Thunder.utils.file_properties import fetch_messages, get_media, get_uniqid
from Thunder.utils.flood_wait import Deadline, with_flood_retry
from Thunder.utils.force_channel import force_channel_check
from Thunder.utils.logger import logger
from Thunder.utils.messages import (
    MSG_BATCH_LINKS_READY,
    MSG_BUTTON_DOWNLOAD,
    MSG_BUTTON_START_CHAT,
    MSG_BUTTON_STREAM_NOW,
    MSG_CRITICAL_ERROR,
    MSG_DM_BATCH_PREFIX,
    MSG_DM_SINGLE_PREFIX,
    MSG_ERROR_DM_FAILED,
    MSG_ERROR_INVALID_NUMBER,
    MSG_ERROR_NO_FILE,
    MSG_ERROR_NOT_ADMIN,
    MSG_ERROR_NUMBER_RANGE,
    MSG_ERROR_PROCESSING_MEDIA,
    MSG_ERROR_REPLY_FILE,
    MSG_ERROR_START_BOT,
    MSG_LINKS,
    MSG_NEW_FILE_REQUEST,
    MSG_PROCESSING_BATCH,
    MSG_PROCESSING_FILE,
    MSG_PROCESSING_REQUEST,
    MSG_PROCESSING_RESULT,
)
from Thunder.utils.rate_limiter import handle_rate_limited_request
from Thunder.vars import Var

BATCH_SIZE = 10
LINK_CHUNK_SIZE = 20
BATCH_UPDATE_INTERVAL = 5
MESSAGE_DELAY = 0.5


UPLOAD_ATTEMPTS = 4


async def fwd_media(m_msg: Message) -> Message | None:
    try:
        return await send_to_storage(
            lambda: m_msg.copy(chat_id=Var.BIN_CHANNEL), attempts=UPLOAD_ATTEMPTS
        )
    except Exception as e:
        if "MEDIA_CAPTION_TOO_LONG" in str(e):
            logger.debug(f"MEDIA_CAPTION_TOO_LONG error, retrying without caption: {e}")
            try:
                return await send_to_storage(
                    lambda: m_msg.copy(chat_id=Var.BIN_CHANNEL, caption=""), attempts=UPLOAD_ATTEMPTS
                )
            except Exception as retry_error:
                logger.error(f"Error fwd_media captionless retry: {retry_error}", exc_info=True)
                return None
        logger.error(f"Error fwd_media copy: {e}", exc_info=True)
        return None


def _links_text(links: dict[str, Any]) -> str:
    return MSG_LINKS.format(
        file_name=escape_markdown(str(links["media_name"]), code=True, html=False),
        file_size=escape_markdown(str(links["media_size"]), code=True, html=False),
        download_link=escape_markdown(str(links["online_link"]), code=True, html=False),
        stream_link=escape_markdown(str(links["stream_link"]), code=True, html=False),
    )


def get_link_buttons(links):
    return InlineKeyboardMarkup([[
        InlineKeyboardButton(MSG_BUTTON_STREAM_NOW, url=links['stream_link']),
        InlineKeyboardButton(MSG_BUTTON_DOWNLOAD, url=links['online_link'])
    ]])

async def _store_and_link(source: Message, shortener: bool) -> tuple[dict[str, str], Message | None, int] | None:
    """Store the file, or reuse its stored copy, and build its links.

    Returns (links, new stored message if any, storage message ID), or None when it cannot be stored.
    """
    record, stored_msg, reused = await get_or_create_canonical_file(source, fwd_media)
    if reused and stored_msg:
        await safe_delete_message(stored_msg)
        stored_msg = None
    if record:
        links = await gen_canonical_links(
            file_name=record["file_name"],
            file_size=int(record.get("file_size", 0) or 0),
            public_hash=record["public_hash"],
            shortener=shortener
        )
        return links, stored_msg, int(record["canonical_message_id"])
    if not stored_msg or not get_uniqid(stored_msg):
        return None
    return await gen_links(stored_msg, shortener=shortener), stored_msg, stored_msg.id


async def validate_request_common(
    client: Client,
    message: Message,
    *,
    check_force_channel: bool = False
) -> bool | None:
    if not await check_banned(client, message):
        return None
    if check_force_channel and not await force_channel_check(client, message):
        return None
    if not await require_token(client, message):
        return None
    return await get_shortener_status(client, message)


async def send_channel_links(
    links: dict[str, Any],
    source_info: str,
    source_id: int,
    *,
    target_msg: Message | None = None,
    reply_to_message_id: int | None = None
):
    """Log a generated link; a logging failure must not invalidate the user's link."""
    text = MSG_NEW_FILE_REQUEST.format(
        source_info=escape_markdown(source_info),
        id_=source_id,
        online_link=links['online_link'],
        stream_link=links['stream_link']
    )
    try:
        if target_msg:
            await send_to_storage(lambda: target_msg.reply_text(
                text, disable_web_page_preview=True, reply_to_message_id=target_msg.id
            ))
        else:
            await send_to_storage(lambda: StreamBot.send_message(
                chat_id=Var.BIN_CHANNEL,
                text=text,
                disable_web_page_preview=True,
                reply_to_message_id=reply_to_message_id
            ))
    except Exception as e:
        logger.error(f"Could not log links for source {source_id}: {e}", exc_info=True)



async def safe_edit_message(message: Message, text: str, **kwargs):
    try:
        return await with_flood_retry(lambda: message.edit_text(text, **kwargs))
    except MessageNotModified:
        pass
    except MessageDeleteForbidden:
        logger.debug(f"Failed to edit message {message.id} due to permissions.")
    except Exception as e:
        logger.error(f"Error editing message {message.id}: {e}", exc_info=True)


async def safe_delete_message(message: Message):
    try:
        await with_flood_retry(lambda: message.delete())
    except MessageDeleteForbidden:
        logger.debug(f"Failed to delete message {message.id} due to permissions.")
    except Exception as e:
        logger.error(f"Error deleting message {message.id}: {e}", exc_info=True)


async def send_dm_links(bot: Client, user_id: int, links: dict[str, Any], chat_title: str):
    try:
        dm_text = MSG_DM_SINGLE_PREFIX.format(
            chat_title=escape_markdown(chat_title, html=False)
        ) + "\n" + _links_text(links)
        await with_flood_retry(lambda: bot.send_message(
            chat_id=user_id,
            text=dm_text,
            disable_web_page_preview=True,
            parse_mode=enums.ParseMode.MARKDOWN,
            reply_markup=get_link_buttons(links)
        ))
    except Exception as e:
        logger.error(f"Error sending DM to user {user_id}: {e}", exc_info=True)


async def send_link(msg: Message, links: dict[str, Any]):
    await with_flood_retry(lambda: msg.reply_text(
        _links_text(links),
        reply_to_message_id=msg.id,
        parse_mode=enums.ParseMode.MARKDOWN,
        disable_web_page_preview=True,
        reply_markup=get_link_buttons(links)
    ))


@StreamBot.on_message(filters.command("link") & ~filters.private)
async def link_handler(bot: Client, msg: Message, **kwargs):
    async def _actual_link_handler(client: Client, message: Message, **handler_kwargs):
        chat = message.chat
        if chat is None or chat.id is None:
            logger.error(f"Message {message.id} has no chat ID. Ignoring.")
            return
        chat_id = chat.id
        shortener_val = await validate_request_common(client, message)
        if shortener_val is None:
            return
        if message.from_user and not await db.is_user_exist(message.from_user.id):
            me = client.me
            if me is None or not me.username:
                logger.error("Bot username unavailable; cannot build start link.")
                return
            invite_link = f"https://t.me/{me.username}?start=start"
            await with_flood_retry(lambda: message.reply_text(
                MSG_ERROR_START_BOT.format(invite_link=invite_link),
                disable_web_page_preview=True,
                parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(MSG_BUTTON_START_CHAT, url=invite_link)]]),
                reply_to_message_id=message.id
            ))
            return

        if (chat.type in [enums.ChatType.GROUP, enums.ChatType.SUPERGROUP]
                and not await is_admin(client, chat_id)):
            await reply_user_err(message, MSG_ERROR_NOT_ADMIN)
            return

        if not message.reply_to_message or not get_uniqid(message.reply_to_message):
            await reply_user_err(
                message,
                MSG_ERROR_REPLY_FILE if not message.reply_to_message else MSG_ERROR_NO_FILE)
            return

        notification_msg = handler_kwargs.get('notification_msg')

        parts = (message.text or "").split()
        num_files = 1
        if len(parts) > 1:
            try:
                num_files = int(parts[1])
                if not 1 <= num_files <= Var.MAX_BATCH_FILES:
                    await reply_user_err(
                        message,
                        MSG_ERROR_NUMBER_RANGE.format(max_files=Var.MAX_BATCH_FILES))
                    return
            except ValueError:
                await reply_user_err(message, MSG_ERROR_INVALID_NUMBER)
                return

        status_msg = await with_flood_retry(
            lambda: message.reply_text(MSG_PROCESSING_REQUEST, reply_to_message_id=message.id)
        )
        shortener_val = handler_kwargs.get('shortener', shortener_val)
        if num_files == 1:
            await process_single(
                client,
                message,
                message.reply_to_message,
                status_msg,
                shortener_val,
                notification_msg=notification_msg,
            )
        else:
            await process_batch(
                client,
                message,
                message.reply_to_message.id,
                num_files,
                status_msg,
                shortener_val,
                notification_msg=notification_msg,
            )

    await handle_rate_limited_request(bot, msg, _actual_link_handler, **kwargs)


@StreamBot.on_message(
    filters.private &
    filters.incoming &
    (filters.document | filters.video | filters.photo | filters.audio |
     filters.voice | filters.animation | filters.video_note),
    group=4
)
async def private_receive_handler(bot: Client, msg: Message, **kwargs):
    async def _actual_private_receive_handler(client: Client, message: Message, **handler_kwargs):
        if not message.from_user:
            return

        # Force-subscription is required specifically before private media
        # is processed into streaming/download links. Group /link handling
        # and other bot commands keep their existing access flow.
        shortener_val = await validate_request_common(
            client, message, check_force_channel=True
        )
        if shortener_val is None:
            return

        notification_msg = handler_kwargs.get('notification_msg')

        await log_newusr(client, message.from_user.id, message.from_user.first_name or "")
        status_msg = await with_flood_retry(
            lambda: message.reply_text(MSG_PROCESSING_FILE, reply_to_message_id=message.id)
        )
        await process_single(client, message, message, status_msg, shortener_val, notification_msg=notification_msg)

    await handle_rate_limited_request(bot, msg, _actual_private_receive_handler, **kwargs)


@StreamBot.on_message(
    filters.channel &
    filters.incoming &
    (filters.document | filters.video | filters.audio) &
    ~filters.chat(Var.BIN_CHANNEL),
    group=-1
)
async def channel_receive_handler(bot: Client, msg: Message):
    async def _actual_channel_receive_handler(client: Client, message: Message, **handler_kwargs):
        if not Var.CHANNEL:
            return
        chat = message.chat
        if chat is None or chat.id is None:
            logger.error(f"Message {message.id} has no chat ID. Ignoring.")
            return
        chat_id = chat.id
        notification_msg = handler_kwargs.get('notification_msg')

        is_banned_statically = hasattr(Var, 'BANNED_CHANNELS') and chat_id in Var.BANNED_CHANNELS
        is_banned_dynamically = await db.is_channel_banned(chat_id) is not None

        if is_banned_statically or is_banned_dynamically:
            try:
                await with_flood_retry(lambda: client.leave_chat(chat_id))
            except Exception as e:
                logger.error(f"Error leaving banned channel {chat_id}: {e}")
            return
        if not await is_admin(client, chat_id):
            logger.debug(
                f"Bot is not admin in channel {chat_id} "
                f"({chat.title or 'Unknown'}). Ignoring message.")
            return

        try:
            shortener_val = await get_shortener_status(client, message)
            canonical_record, stored_msg, reused_existing = await get_or_create_canonical_file(message, fwd_media)
            if reused_existing and canonical_record is None and stored_msg is None:
                logger.warning(
                    f"Deferring channel link generation for {message.id}: "
                    "canonical record could not be confirmed"
                )
                return
            if reused_existing and stored_msg:
                await safe_delete_message(stored_msg)
                stored_msg = None
            if canonical_record:
                links = await gen_canonical_links(
                    file_name=canonical_record["file_name"],
                    file_size=int(canonical_record.get("file_size", 0) or 0),
                    public_hash=canonical_record["public_hash"],
                    shortener=shortener_val
                )
                reply_to_message_id = int(canonical_record["canonical_message_id"])
            else:
                if not stored_msg:
                    if not get_uniqid(message):
                        if notification_msg:
                            await safe_edit_message(notification_msg, MSG_ERROR_PROCESSING_MEDIA)
                        return
                    stored_msg = await fwd_media(message)
                    if not stored_msg:
                        logger.error(
                            f"Failed to forward media from channel {chat_id}. Ignoring.")
                        return
                links = await gen_links(stored_msg, shortener=shortener_val)
                reply_to_message_id = stored_msg.id
            source_info = chat.title or "Unknown Channel"
            # When we reused an existing canonical BIN copy, stored_msg is intentionally
            # None so send_channel_links falls back to StreamBot.send_message(...,
            # reply_to_message_id=...) and keeps the log threaded to the canonical message.

            if notification_msg:
                try:
                    await with_flood_retry(lambda: notification_msg.edit_text(
                        MSG_NEW_FILE_REQUEST.format(
                            source_info=source_info,
                            id_=chat_id,
                            online_link=links['online_link'],
                            stream_link=links['stream_link']
                        ),
                        disable_web_page_preview=True
                    ))
                except Exception as e:
                    logger.error(f"Error editing notification message with links: {e}", exc_info=True)
                    run_in_background(send_channel_links(
                        links,
                        source_info,
                        chat_id,
                        target_msg=stored_msg,
                        reply_to_message_id=reply_to_message_id
                    ))
            else:
                run_in_background(send_channel_links(
                    links,
                    source_info,
                    chat_id,
                    target_msg=stored_msg,
                    reply_to_message_id=reply_to_message_id
                ))

            try:
                await with_flood_retry(lambda: message.edit_reply_markup(reply_markup=get_link_buttons(links)))
            except (MessageNotModified, MessageDeleteForbidden, MessageIdInvalid):
                logger.debug(
                    f"Failed to edit reply markup for message {message.id} "
                    "due to not modified, permissions or invalid ID. Sending new link instead."
                )
                await send_link(message, links)
            except Exception as e:
                logger.error(f"Error editing reply markup for message {message.id}: {e}", exc_info=True)
                await send_link(message, links)
        except Exception as e:
            logger.error(f"Error in _actual_channel_receive_handler for message {message.id}: {e}", exc_info=True)

    rl_user_id = None
    if msg.sender_chat and msg.sender_chat.id:
        rl_user_id = msg.sender_chat.id
    elif msg.from_user:
        rl_user_id = msg.from_user.id

    if rl_user_id is None:
        logger.debug(
            f"No identifiable user/channel for rate limiting for message {msg.id}. "
            "Skipping rate limit check and processing directly."
        )
        await _actual_channel_receive_handler(bot, msg)
        return

    await handle_rate_limited_request(bot, msg, _actual_channel_receive_handler, rl_user_id=rl_user_id)


def _request_source(msg: Message) -> tuple[str, int] | None:
    """Return the original requester identity for storage-channel attribution."""
    user, chat = msg.from_user, msg.chat
    if user:
        name = user.full_name or (f"@{user.username}" if user.username else "Unknown User")
        return name, user.id
    if chat is not None and chat.type == enums.ChatType.CHANNEL and chat.id is not None:
        return chat.title or "Unknown Channel", chat.id
    return None


async def _deliver_links(
    bot: Client,
    msg: Message,
    links: dict[str, Any],
    notification_msg: Message | None,
    *,
    send_dm: bool = True,
) -> None:
    """Deliver links to the requester, editing the queue notice when possible."""
    if not notification_msg or not await safe_edit_message(
        notification_msg,
        _links_text(links),
        parse_mode=enums.ParseMode.MARKDOWN,
        disable_web_page_preview=True,
        reply_markup=get_link_buttons(links)
    ):
        await send_link(msg, links)
    chat = msg.chat
    if send_dm and chat is not None and chat.type != enums.ChatType.PRIVATE and msg.from_user:
        await send_dm_links(bot, msg.from_user.id, links, chat.title or "the chat")


async def process_single(
    bot: Client,
    msg: Message,
    file_msg: Message,
    status_msg: Message | None,
    shortener_val: bool,
    original_request_msg: Message | None = None,
    notification_msg: Message | None = None,
    *,
    deliver: bool = True,
):
    """Store one file and return its links; batches collect links without sending per-file replies."""
    try:
        if msg.chat is None:
            logger.error(f"Message {msg.id} has no chat. Skipping.")
            if status_msg:
                await safe_delete_message(status_msg)
            return None
        stored = await _store_and_link(file_msg, shortener_val)
        if stored is None:
            logger.error(f"Could not store the media of message {file_msg.id}. Skipping.")
            if status_msg:
                await safe_edit_message(status_msg, MSG_ERROR_PROCESSING_MEDIA)
            return None
        links, stored_msg, bin_message_id = stored
        if deliver and (notification_msg or not original_request_msg):
            await _deliver_links(
                bot, msg, links, notification_msg, send_dm=not original_request_msg
            )
        source = _request_source(original_request_msg or msg)
        if source:
            run_in_background(send_channel_links(
                links, *source, target_msg=stored_msg, reply_to_message_id=bin_message_id
            ))
        if status_msg:
            await safe_delete_message(status_msg)
        return links
    except (UserIsBlocked, InputUserDeactivated) as e:
        logger.debug(f"Links for message {file_msg.id} not delivered: {type(e).__name__}")
        if status_msg:
            await safe_delete_message(status_msg)
        return None
    except Exception as e:
        error_id = secrets.token_hex(6)
        logger.error(
            f"Error processing single file for message {file_msg.id} (error_id={error_id}): {e}",
            exc_info=True,
        )
        if status_msg:
            await safe_edit_message(status_msg, MSG_ERROR_PROCESSING_MEDIA)
        await notify_own(bot, MSG_CRITICAL_ERROR.format(error=type(e).__name__, error_id=error_id))
        return None


def _utf16_len(value: str) -> int:
    """Telegram message lengths are measured in UTF-16 code units."""
    return len(value.encode("utf-16-le")) // 2


def _fit_batch_dm_prefix(chat_title: str, urls: list[str], limit: int = 4096) -> str:
    full_prefix = MSG_DM_BATCH_PREFIX.format(chat_title=html.escape(chat_title)) + "\n"
    header = MSG_BATCH_LINKS_READY.format(count=1)
    max_entry = max(
        (_utf16_len(f"{header}\n\n<code>{html.escape(url)}</code>") for url in urls),
        default=_utf16_len(header),
    )
    budget = limit - max_entry
    if _utf16_len(full_prefix) <= budget:
        return full_prefix
    empty_prefix = MSG_DM_BATCH_PREFIX.format(chat_title="") + "\n"
    best = empty_prefix if _utf16_len(empty_prefix) <= budget else ""
    lo, hi = 0, len(chat_title)
    while lo <= hi:
        mid = (lo + hi) // 2
        title = f"{chat_title[:mid]}..." if mid < len(chat_title) else chat_title
        candidate = MSG_DM_BATCH_PREFIX.format(chat_title=html.escape(title)) + "\n"
        if _utf16_len(candidate) <= budget:
            best = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    return best


def _render_batch_link_chunk(chunk: list[str]) -> str:
    escaped = "\n".join(html.escape(item) for item in chunk)
    return MSG_BATCH_LINKS_READY.format(count=len(chunk)) + f"\n\n<code>{escaped}</code>"


def _chunk_batch_links(urls: list[str], prefix: str = "", limit: int = 4096) -> list[list[str]]:
    chunks: list[list[str]] = []
    current: list[str] = []
    for url in urls:
        candidate = [*current, url]
        header = MSG_BATCH_LINKS_READY.format(count=len(candidate))
        escaped = "\n".join(html.escape(item) for item in candidate)
        rendered = f"{prefix}{header}\n\n<code>{escaped}</code>"
        if current and (
            len(candidate) > LINK_CHUNK_SIZE or _utf16_len(rendered) > limit
        ):
            chunks.append(current)
            current = [url]
        else:
            current = candidate
    if current:
        chunks.append(current)
    return chunks


async def process_batch(
    bot: Client,
    msg: Message,
    start_id: int,
    count: int,
    status_msg: Message,
    shortener_val: bool,
    notification_msg: Message | None = None
):
    chat = msg.chat
    if chat is None or chat.id is None:
        logger.error(f"Message {msg.id} has no chat ID. Skipping.")
        if status_msg:
            await safe_delete_message(status_msg)
        return
    chat_id = chat.id
    processed = 0
    failed = 0
    links_list: list[str] = []
    total_batches = (count + BATCH_SIZE - 1) // BATCH_SIZE
    for batch_start in range(0, count, BATCH_SIZE):
        batch_size = min(BATCH_SIZE, count - batch_start)
        batch_ids = list(range(start_id + batch_start, start_id + batch_start + batch_size))
        await safe_edit_message(
            status_msg,
            MSG_PROCESSING_BATCH.format(
                batch_number=(batch_start // BATCH_SIZE) + 1,
                total_batches=total_batches,
                file_count=batch_size,
            ),
        )
        try:
            fetch_deadline = Deadline(getattr(Var, "OPERATION_SETUP_DEADLINE", 360))
            messages = await with_flood_retry(
                partial(fetch_messages, bot, chat_id, batch_ids, deadline=fetch_deadline),
                deadline=fetch_deadline,
            )
            missing = max(0, len(batch_ids) - len(messages))
            failed += missing
        except Exception as e:
            logger.error(f"Error getting messages in batch: {e}", exc_info=True)
            messages = []
            failed += len(batch_ids)
        for m in messages:
            if get_media(m):
                links = await process_single(bot, msg, m, None, shortener_val, deliver=False)
                if links:
                    links_list.append(links['online_link'])
                    processed += 1
                else:
                    failed += 1
            else:
                failed += 1
    send_dm = chat.type != enums.ChatType.PRIVATE and msg.from_user is not None
    dm_prefix = (
        _fit_batch_dm_prefix(chat.title or "the chat", links_list)
        if send_dm
        else ""
    )
    chunks = _chunk_batch_links(links_list, prefix=dm_prefix)
    dm_failed_notified = False
    for index, chunk in enumerate(chunks):
        escaped_chunk = "\n".join(html.escape(item) for item in chunk)
        chunk_text = MSG_BATCH_LINKS_READY.format(count=len(chunk)) + f"\n\n<code>{escaped_chunk}</code>"
        await with_flood_retry(partial(
            msg.reply_text,
            chunk_text,
            disable_web_page_preview=True,
            parse_mode=enums.ParseMode.HTML,
        ))
        if send_dm and msg.from_user:
            user_id = msg.from_user.id
            try:
                await with_flood_retry(partial(
                    bot.send_message,
                    chat_id=user_id,
                    text=dm_prefix + chunk_text,
                    disable_web_page_preview=True,
                    parse_mode=enums.ParseMode.HTML,
                ))
            except Exception as e:
                logger.error(f"Error sending DM in batch: {e}", exc_info=True)
                if not dm_failed_notified:
                    dm_failed_notified = True
                    await reply_user_err(msg, MSG_ERROR_DM_FAILED)
        if index + 1 < len(chunks):
            await asyncio.sleep(MESSAGE_DELAY)
    await safe_edit_message(
        status_msg,
        MSG_PROCESSING_RESULT.format(
            processed=processed,
            total=count,
            failed=failed
        ),
    )
    if notification_msg:
        await safe_delete_message(notification_msg)
