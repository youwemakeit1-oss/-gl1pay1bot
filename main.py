import asyncio
import logging
import os
from datetime import datetime, timedelta, timezone

import aiosqlite
from telegram import Update
from telegram.error import (
    Forbidden,
    NetworkError,
    RetryAfter,
    TelegramError,
    TimedOut,
)
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("glpay_bot")

BOT_TOKEN = os.getenv("BOT_TOKEN")
DB_PATH = os.getenv("DB_PATH", "/data/glpay.db")

WELCOME_TEXT = (
    "Welcome to GL Pay! 👋\n\n"
    "Thank you for connecting with us.\n\n"
    "We are delighted to have you here. Stay connected for useful information, "
    "updates and interesting insights.\n\n"
    "We appreciate your presence. Enjoy your time with GL Pay! 💙"
)

FIVE_MIN_TEXT = (
    "Hello! Are you still online? 😊\n\n"
    "Nice having you here!\n\n"
    "Stay tuned for more information, updates and insights. "
    "We are glad to have you with us. 💙"
)

RECURRING_TEXT = (
    "Hello again! 👋\n\n"
    "We are glad to have you here.\n\n"
    "Stay tuned for more information, updates and insights from GL Pay. "
    "Thank you for staying connected! 💙"
)

HELP_TEXT = (
    "Available commands:\n\n"
    "/start - Register and start the welcome and scheduled messages.\n"
    "/stop - Stop all scheduled messages for your account.\n"
    "/resume - Resume scheduled messages without sending the welcome message again.\n"
    "/help - Show this help message."
)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def to_iso(dt: datetime) -> str:
    return dt.isoformat()


def from_iso(value: str) -> datetime:
    return datetime.fromisoformat(value)


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------

async def db_execute(query: str, params: tuple = ()) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("PRAGMA busy_timeout=5000")
        await db.execute(query, params)
        await db.commit()


async def db_fetchone(query: str, params: tuple = ()) -> aiosqlite.Row | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        await db.execute("PRAGMA busy_timeout=5000")
        async with db.execute(query, params) as cursor:
            return await cursor.fetchone()


async def db_fetchall(query: str, params: tuple = ()) -> list[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        await db.execute("PRAGMA busy_timeout=5000")
        async with db.execute(query, params) as cursor:
            return await cursor.fetchall()


async def init_db() -> None:
    db_dir = os.path.dirname(DB_PATH)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("PRAGMA journal_mode=WAL")
        await db.execute("PRAGMA busy_timeout=5000")
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                first_name TEXT,
                registered_at TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1,
                welcome_sent INTEGER NOT NULL DEFAULT 0,
                followup_sent INTEGER NOT NULL DEFAULT 0,
                next_message_at TEXT,
                last_recurring_at TEXT
            )
            """
        )
        await db.commit()

    logger.info("Database initialized at %s", DB_PATH)


async def get_user(user_id: int) -> aiosqlite.Row | None:
    return await db_fetchone("SELECT * FROM users WHERE user_id = ?", (user_id,))


async def create_user(
    user_id: int,
    username: str | None,
    first_name: str | None,
    now: datetime,
) -> None:
    await db_execute(
        """
        INSERT INTO users
            (user_id, username, first_name, registered_at, is_active, welcome_sent, followup_sent)
        VALUES (?, ?, ?, ?, 1, 0, 0)
        """,
        (user_id, username, first_name, to_iso(now)),
    )


async def update_user_profile(
    user_id: int,
    username: str | None,
    first_name: str | None,
) -> None:
    await db_execute(
        "UPDATE users SET username = ?, first_name = ? WHERE user_id = ?",
        (username, first_name, user_id),
    )


# ---------------------------------------------------------------------------
# Job queue helpers
# ---------------------------------------------------------------------------

def has_job(job_queue, *names: str) -> bool:
    return any(bool(job_queue.get_jobs_by_name(name)) for name in names)


def cancel_job(job_queue, *names: str) -> None:
    for name in names:
        for job in job_queue.get_jobs_by_name(name):
            job.schedule_removal()


def cancel_user_jobs(job_queue, user_id: int) -> None:
    cancel_job(
        job_queue,
        f"followup_{user_id}",
        f"recurring_{user_id}",
        f"retry_welcome_{user_id}",
        f"retry_followup_{user_id}",
    )


def schedule_retry(
    job_queue,
    name: str,
    callback,
    when: datetime,
    data: int,
) -> None:
    cancel_job(job_queue, name)
    job_queue.run_once(callback, when=when, data=data, name=name)


def schedule_followup(job_queue, user_id: int, when: datetime) -> None:
    cancel_job(job_queue, f"followup_{user_id}", f"retry_followup_{user_id}")
    job_queue.run_once(
        followup_callback,
        when=when,
        data=user_id,
        name=f"followup_{user_id}",
    )


def schedule_recurring(job_queue, user_id: int, first_run: datetime) -> None:
    cancel_job(job_queue, f"recurring_{user_id}")
    job_queue.run_repeating(
        recurring_callback,
        interval=timedelta(hours=2),
        first=first_run,
        data=user_id,
        name=f"recurring_{user_id}",
    )


# ---------------------------------------------------------------------------
# Safe Telegram sending
# ---------------------------------------------------------------------------

async def safe_send(bot, chat_id: int, text: str) -> bool:
    """
    Returns True on success, False on a non-fatal failure.
    Raises Forbidden if the user blocked the bot.
    """
    for attempt in range(3):
        try:
            await bot.send_message(chat_id=chat_id, text=text)
            return True
        except Forbidden:
            raise
        except RetryAfter as exc:
            wait = exc.retry_after
            if isinstance(wait, timedelta):
                wait = wait.total_seconds()
            logger.warning(
                "Rate limited sending to %s; sleeping %s seconds",
                chat_id,
                wait,
            )
            await asyncio.sleep(float(wait) + 1)
        except (TimedOut, NetworkError) as exc:
            logger.warning(
                "Transient Telegram error sending to %s (attempt %s/3): %s",
                chat_id,
                attempt + 1,
                exc,
            )
            await asyncio.sleep(2 ** attempt)
        except TelegramError as exc:
            logger.error("Telegram error sending to %s: %s", chat_id, exc)
            return False

    return False


# ---------------------------------------------------------------------------
# Deactivation / recovery
# ---------------------------------------------------------------------------

async def deactivate_user(user_id: int, job_queue) -> None:
    await db_execute(
        "UPDATE users SET is_active = 0, next_message_at = NULL WHERE user_id = ?",
        (user_id,),
    )
    cancel_user_jobs(job_queue, user_id)
    logger.info("Deactivated user %s and cancelled scheduled jobs", user_id)


async def send_welcome(bot, job_queue, user_id: int) -> bool:
    try:
        success = await safe_send(bot, user_id, WELCOME_TEXT)
    except Forbidden:
        await deactivate_user(user_id, job_queue)
        return False

    if not success:
        logger.warning("Welcome message failed for %s; scheduling retry", user_id)
        schedule_retry(
            job_queue,
            f"retry_welcome_{user_id}",
            retry_welcome_callback,
            utcnow() + timedelta(seconds=60),
            user_id,
        )
        return False

    now = utcnow()
    await db_execute(
        """
        UPDATE users
        SET welcome_sent = 1,
            is_active = 1,
            next_message_at = ?
        WHERE user_id = ?
        """,
        (to_iso(now + timedelta(minutes=5)), user_id),
    )
    schedule_followup(job_queue, user_id, when=now + timedelta(minutes=5))
    logger.info("Welcome message sent to %s", user_id)
    return True


async def process_followup(bot, job_queue, user_id: int) -> None:
    row = await get_user(user_id)
    if not row or not row["is_active"] or row["followup_sent"] == 1:
        return

    try:
        success = await safe_send(bot, user_id, FIVE_MIN_TEXT)
    except Forbidden:
        await deactivate_user(user_id, job_queue)
        return

    if not success:
        logger.warning("Follow-up failed for %s; scheduling retry", user_id)
        schedule_retry(
            job_queue,
            f"retry_followup_{user_id}",
            retry_followup_callback,
            utcnow() + timedelta(minutes=5),
            user_id,
        )
        return

    now = utcnow()
    await db_execute(
        """
        UPDATE users
        SET followup_sent = 1,
            next_message_at = ?
        WHERE user_id = ?
        """,
        (to_iso(now + timedelta(hours=2)), user_id),
    )
    schedule_recurring(job_queue, user_id, first_run=now + timedelta(hours=2))
    logger.info("Five-minute follow-up sent to %s", user_id)


async def process_recurring(
    bot,
    job_queue,
    user_id: int,
    reschedule_repeating: bool = False,
) -> None:
    row = await get_user(user_id)
    if not row or not row["is_active"]:
        return

    now = utcnow()

    if row["last_recurring_at"]:
        last = from_iso(row["last_recurring_at"])
        if now - last < timedelta(seconds=60):
            logger.info("Skipping duplicate recurring message for %s", user_id)
            return

    try:
        success = await safe_send(bot, user_id, RECURRING_TEXT)
    except Forbidden:
        await deactivate_user(user_id, job_queue)
        return

    if not success:
        logger.warning(
            "Recurring message failed for %s; next interval will retry",
            user_id,
        )
        return

    now = utcnow()
    await db_execute(
        """
        UPDATE users
        SET next_message_at = ?,
            last_recurring_at = ?
        WHERE user_id = ?
        """,
        (to_iso(now + timedelta(hours=2)), to_iso(now), user_id),
    )
    logger.info("Recurring message sent to %s", user_id)

    if reschedule_repeating:
        schedule_recurring(job_queue, user_id, first_run=now + timedelta(hours=2))


async def schedule_existing_user(bot, job_queue, row) -> None:
    user_id = row["user_id"]
    now = utcnow()

    if row["followup_sent"] == 0:
        due = from_iso(row["next_message_at"]) if row["next_message_at"] else now
        if due <= now:
            await process_followup(bot, job_queue, user_id)
        else:
            schedule_followup(job_queue, user_id, when=due)
    else:
        due = (
            from_iso(row["next_message_at"])
            if row["next_message_at"]
            else now + timedelta(hours=2)
        )
        if due <= now:
            await process_recurring(
                bot,
                job_queue,
                user_id,
                reschedule_repeating=True,
            )
        else:
            schedule_recurring(job_queue, user_id, first_run=due)


async def ensure_user_schedule(bot, job_queue, row) -> None:
    user_id = row["user_id"]
    if row["followup_sent"] == 0:
        if not has_job(
            job_queue,
            f"followup_{user_id}",
            f"retry_followup_{user_id}",
        ):
            await schedule_existing_user(bot, job_queue, row)
    else:
        if not has_job(job_queue, f"recurring_{user_id}"):
            await schedule_existing_user(bot, job_queue, row)


async def reactivate_user(bot, job_queue, user_id: int) -> None:
    await db_execute(
        "UPDATE users SET is_active = 1 WHERE user_id = ?",
        (user_id,),
    )
    row = await get_user(user_id)
    if not row:
        return

    if row["welcome_sent"] == 0:
        await send_welcome(bot, job_queue, user_id)
    else:
        await ensure_user_schedule(bot, job_queue, row)


# ---------------------------------------------------------------------------
# Job callbacks
# ---------------------------------------------------------------------------

async def followup_callback(context: ContextTypes.DEFAULT_TYPE) -> None:
    await process_followup(
        context.bot,
        context.job_queue,
        context.job.data,
    )


async def recurring_callback(context: ContextTypes.DEFAULT_TYPE) -> None:
    await process_recurring(
        context.bot,
        context.job_queue,
        context.job.data,
        reschedule_repeating=False,
    )


async def retry_welcome_callback(context: ContextTypes.DEFAULT_TYPE) -> None:
    await send_welcome(
        context.bot,
        context.job_queue,
        context.job.data,
    )


async def retry_followup_callback(context: ContextTypes.DEFAULT_TYPE) -> None:
    await process_followup(
        context.bot,
        context.job_queue,
        context.job.data,
    )


# ---------------------------------------------------------------------------
# Command handlers
# ---------------------------------------------------------------------------

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not user:
        return

    user_id = user.id
    now = utcnow()
    row = await get_user(user_id)

    if row is None:
        await create_user(user_id, user.username, user.first_name, now)
        sent = await send_welcome(context.bot, context.job_queue, user_id)
        if not sent:
            await update.message.reply_text(
                "Welcome! I could not send the welcome message right now, "
                "but I will retry automatically."
            )
        return

    await update_user_profile(user_id, user.username, user.first_name)

    if row["welcome_sent"] == 0:
        sent = await send_welcome(context.bot, context.job_queue, user_id)
        if not sent:
            await update.message.reply_text(
                "I could not send the welcome message right now, "
                "but I will retry automatically."
            )
        return

    if row["is_active"] == 0:
        await reactivate_user(context.bot, context.job_queue, user_id)
        await update.message.reply_text(
            "Welcome back! Your scheduled messages are active again. "
            "Send /stop to pause them."
        )
        return

    await ensure_user_schedule(context.bot, context.job_queue, row)
    await update.message.reply_text(
        "You are already connected. Your scheduled messages are active. "
        "Send /help for commands."
    )


async def stop(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not user:
        return

    user_id = user.id
    cancel_user_jobs(context.job_queue, user_id)
    await db_execute(
        "UPDATE users SET is_active = 0, next_message_at = NULL WHERE user_id = ?",
        (user_id,),
    )
    await update.message.reply_text(
        "All scheduled messages have been stopped. "
        "Send /resume to start them again."
    )


async def resume(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not user:
        return

    user_id = user.id
    row = await get_user(user_id)

    if not row:
        await update.message.reply_text(
            "Please send /start first to register."
        )
        return

    if row["is_active"] == 1:
        await ensure_user_schedule(context.bot, context.job_queue, row)
        await update.message.reply_text(
            "Your scheduled messages are already active."
        )
        return

    await reactivate_user(context.bot, context.job_queue, user_id)
    await update.message.reply_text(
        "Scheduled messages have been resumed."
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(HELP_TEXT)


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error("Exception while handling update: %s", context.error)

    if isinstance(context.error, Forbidden) and isinstance(update, Update):
        user = update.effective_user
        if user:
            await deactivate_user(user.id, context.job_queue)


# ---------------------------------------------------------------------------
# Startup recovery
# ---------------------------------------------------------------------------

async def post_init(application: Application) -> None:
    try:
        await application.bot.set_my_commands(
            [
                ("start", "Register and start messages"),
                ("stop", "Stop scheduled messages"),
                ("resume", "Resume scheduled messages"),
                ("help", "Show help"),
            ]
        )
    except TelegramError as exc:
        logger.warning("Could not set bot commands: %s", exc)

    logger.info("Recovering pending schedules for active users...")
    rows = await db_fetchall("SELECT * FROM users WHERE is_active = 1")

    for row in rows:
        user_id = row["user_id"]
        try:
            if row["welcome_sent"] == 0:
                await send_welcome(
                    application.bot,
                    application.job_queue,
                    user_id,
                )
            else:
                await schedule_existing_user(
                    application.bot,
                    application.job_queue,
                    row,
                )
        except Exception:
            logger.exception("Error recovering schedule for user %s", user_id)

    logger.info("Recovery complete for %s active users", len(rows))


def main() -> None:
    token = BOT_TOKEN
    if not token:
        logger.error(
            "BOT_TOKEN environment variable is not set. "
            "Add it in Railway Variables."
        )
        raise SystemExit(1)

    try:
        asyncio.run(init_db())
    except Exception:
        logger.exception("Database initialization failed")
        raise SystemExit(1)

    application = (
        ApplicationBuilder()
        .token(token)
        .post_init(post_init)
        .build()
    )

    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("stop", stop))
    application.add_handler(CommandHandler("resume", resume))
    application.add_handler(CommandHandler("help", help_command))
    application.add_error_handler(error_handler)

    logger.info("Starting GL Pay bot with long polling...")
    application.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
