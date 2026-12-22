"""
Telegram Signal Notification Module.

Sends NSE F&O signals to Telegram.
Uses python-telegram-bot library with AIORateLimiter for rate limiting.
Implements retry handling and exponential backoff for 429 errors.
"""

import asyncio
import structlog
from typing import Optional, Dict

from config import settings

structlog = structlog.get_logger(__name__)

# Global rate limiter
_rate_limiter: Optional["TelegramRateLimiter"] = None


class TelegramRateLimiter:
    """Rate limiter for Telegram Bot API requests."""

    def __init__(self, max_rate: int = 1, group_max_rate: int = 20,
                 group_seconds: int = 60):
        """Initialize rate limiter.

        Args:
            max_rate: Maximum messages per second (default 1 for private chats)
            group_max_rate: Maximum messages per group per group_seconds
            group_seconds: Time window in seconds for group rate limit
        """
        self.max_rate = max_rate
        self.group_max_rate = group_max_rate
        self.group_seconds = group_seconds
        self._message_count: Dict[str, int] = {}
        self._last_reset: Dict[str, float] = {}
        self._last_message_at: Dict[str, float] = {}

    async def wait_if_needed(self, chat_id: str):
        """Wait if rate limit would be exceeded.

        Args:
            chat_id: Telegram chat ID
        """
        now = asyncio.get_running_loop().time()
        last_sent = self._last_message_at.get(chat_id)
        min_spacing = 1.0 / max(self.max_rate, 1)
        if last_sent is not None and now - last_sent < min_spacing:
            await asyncio.sleep(min_spacing - (now - last_sent))
            now = asyncio.get_running_loop().time()
        self._last_message_at[chat_id] = now

        # Initialize/reset the group window before its counter can be consulted.
        if chat_id not in self._last_reset:
            self._last_reset[chat_id] = now
            self._message_count[chat_id] = 0
        elif now - self._last_reset[chat_id] >= self.group_seconds:
            self._message_count[chat_id] = 0
            self._last_reset[chat_id] = now

        # Check group rate limit
        if chat_id in self._message_count:
            if self._message_count[chat_id] >= self.group_max_rate:
                # Calculate wait time
                wait_time = self.group_seconds - (now - self._last_reset[chat_id])
                if wait_time > 0:
                    structlog.info(
                        "Rate limit wait",
                        chat_id=chat_id,
                        wait_time=wait_time,
                    )
                    await asyncio.sleep(wait_time)
                    self._message_count[chat_id] = 0
                    self._last_reset[chat_id] = asyncio.get_running_loop().time()

        # Increment counter
        self._message_count[chat_id] = self._message_count.get(chat_id, 0) + 1


# Initialize global rate limiter
def get_rate_limiter() -> TelegramRateLimiter:
    """Get or create the global rate limiter instance."""
    global _rate_limiter
    if _rate_limiter is None:
        _rate_limiter = TelegramRateLimiter(
            max_rate=1,  # Private chat: 1 msg/s
            group_max_rate=20,  # Group: 20 msg/min
            group_seconds=60,
        )
    return _rate_limiter


async def send_telegram_signal(message: str):
    """Send a signal message to Telegram chat.

    Args:
        message: Formatted Telegram message string
    """
    from telegram import Bot
    from telegram.error import TelegramError, RetryAfter

    bot_token = settings.telegram_bot_token
    chat_id = settings.telegram_chat_id

    if not bot_token or not chat_id:
        structlog.warning(
            "Telegram credentials not configured, skipping signal send",
            token_configured=bool(bot_token),
            chat_id_configured=bool(chat_id),
        )
        return False

    try:
        # Initialize/shutdown Bot explicitly; standalone Bot requires this lifecycle.
        bot = Bot(token=bot_token)
        await bot.initialize()
        try:
            limiter = get_rate_limiter()
            await limiter.wait_if_needed(chat_id)
            return await _send_with_retry(bot, chat_id, message)
        finally:
            await bot.shutdown()

    except Exception as e:
        structlog.error(
            "Failed to send Telegram signal",
            error=str(e),
            chat_id=chat_id,
        )
        return False


async def _send_with_retry(
    bot, chat_id: str, message: str,
    max_retries: int = 5
):
    """Send message with exponential backoff retry handling.

    Args:
        bot: Telegram Bot instance
        chat_id: Target chat ID
        message: Message text
        max_retries: Maximum retry attempts
    """
    from asyncio import sleep as async_sleep
    from telegram.error import TelegramError, RetryAfter

    for attempt in range(max_retries):
        try:
            await bot.send_message(chat_id=chat_id, text=message)
            return True  # Success

        except RetryAfter as e:
            # Telegram-specific rate limit error
            retry_after = e.retry_after or 30
            if hasattr(retry_after, "total_seconds"):
                retry_after = retry_after.total_seconds()
            structlog.warning(
                "Telegram rate limit hit, retrying",
                attempt=attempt + 1,
                retry_after=retry_after,
            )
            await async_sleep(retry_after)

        except TelegramError as e:
            # Other Telegram errors
            if attempt < max_retries - 1:
                # Exponential backoff
                backoff = 2 ** attempt
                structlog.warning(
                    "Telegram error, retrying",
                    attempt=attempt + 1,
                    error=str(e),
                    backoff=backoff,
                )
                await async_sleep(backoff)
            else:
                structlog.error(
                    "Telegram send failed after max retries",
                    error=str(e),
                    attempt=max_retries,
                )

        except Exception as e:
            # Unexpected error
            if attempt < max_retries - 1:
                backoff = 2 ** attempt
                structlog.warning(
                    "Unexpected error, retrying",
                    attempt=attempt + 1,
                    error=str(e),
                    backoff=backoff,
                )
                await async_sleep(backoff)
            else:
                structlog.error(
                    "Telegram send failed after max retries (unexpected error)",
                    error=str(e),
                    attempt=max_retries,
                )

    return False
