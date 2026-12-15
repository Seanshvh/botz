import asyncio
import logging
import os
import re
import random
import traceback
from datetime import datetime, timedelta
from pathlib import Path

import aiosqlite
from dotenv import load_dotenv

from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    Message, CallbackQuery,
    InlineKeyboardMarkup, InlineKeyboardButton,
)
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter, TelegramAPIError

# ==================== CONFIG ====================
load_dotenv()
BOT_TOKEN = os.getenv("BOT_TOKEN")
NOTIFY_BOT_TOKEN = os.getenv("NOTIFY_BOT_TOKEN") or BOT_TOKEN
ADMIN_IDS = [int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()]

DATA_DIR = Path(os.environ.get("DATA_DIR", "/app/data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "bot.db"

LOGIN_RE = re.compile(r"^[a-zA-Z0-9_]{3,20}$")
PAGE_SIZE = 8

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# ==================== NOTIFY BOT GLOBALS ====================
_main_bot: Bot | None = None
_notify_bot: Bot | None = None
_notify_bot_username: str | None = None


def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


async def send_client_notification(chat_id: int, text: str) -> bool:
    """
    Уведомление КЛИЕНТУ.

    Отправляется через notify-бота БЕЗ инлайн-кнопок (это чисто канал уведомлений).
    Если клиент ещё не нажал /start у notify-бота — fallback на основного бота
    с полным клиентским меню.
    """
    if _notify_bot is not None and _notify_bot is not _main_bot:
        try:
            await _notify_bot.send_message(chat_id, text)  # без reply_markup!
            return True
        except TelegramForbiddenError:
            logging.info(f"Клиент {chat_id} не запускал notify-бота, fallback на основной.")
        except TelegramRetryAfter as e:
            logging.warning(f"Лимит notify-бота! Ждём {e.retry_after} сек.")
            await asyncio.sleep(e.retry_after)
            try:
                await _notify_bot.send_message(chat_id, text)
                return True
            except Exception as e2:
                logging.warning(f"Повтор notify-бота не удался для {chat_id}: {e2}")
        except Exception as e:
            logging.warning(f"Ошибка notify-бота для {chat_id}: {e}")

    # Fallback — основной бот (с меню клиента, т.к. тут клиент точно активен)
    if _main_bot is not None:
        try:
            user = await get_user(chat_id)
            markup = client_menu_kb(user) if user else None
            await _main_bot.send_message(chat_id, text, reply_markup=markup)
            return True
        except TelegramForbiddenError:
            logging.warning(f"Клиент {chat_id} заблокировал и основного бота.")
        except TelegramRetryAfter as e:
            logging.warning(f"Лимит основного бота! Ждём {e.retry_after} сек.")
            await asyncio.sleep(e.retry_after)
            try:
                user = await get_user(chat_id)
                await _main_bot.send_message(chat_id, text, reply_markup=client_menu_kb(user) if user else None)
                return True
            except Exception as e2:
                logging.warning(f"Повтор основного бота не удался для {chat_id}: {e2}")
        except Exception as e:
            logging.warning(f"Ошибка основного бота для {chat_id}: {e}")

    return False


async def send_admin_notification(chat_id: int, text: str) -> bool:
    """
    Уведомление АДМИНУ. Всегда через основного бота — у админов там
    админ-панель и все кнопки работают.
    """
    if _main_bot is None:
        return False
    try:
        await _main_bot.send_message(chat_id, text)
        return True
    except TelegramForbiddenError:
        logging.warning(f"Админ {chat_id} заблокировал бота.")
    except TelegramRetryAfter as e:
        await asyncio.sleep(e.retry_after)
        try:
            await _main_bot.send_message(chat_id, text)
            return True
        except Exception:
            pass
    except Exception as e:
        logging.error(f"Admin notify failed for {chat_id}: {e}")
    return False


# ==================== DATABASE ====================
async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                tg_id      INTEGER PRIMARY KEY,
                username   TEXT,
                full_name  TEXT,
                login      TEXT UNIQUE,
                crystals   INTEGER NOT NULL DEFAULT 0,
                is_trading INTEGER NOT NULL DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS wallets (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                network    TEXT NOT NULL,
                address    TEXT NOT NULL,
                added_by   INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS withdrawals (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                tg_id        INTEGER NOT NULL,
                login        TEXT NOT NULL,
                network      TEXT NOT NULL,
                wallet       TEXT NOT NULL,
                amount       INTEGER NOT NULL,
                status       TEXT NOT NULL DEFAULT 'pending',
                created_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                processed_at TIMESTAMP
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS trades (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                tg_id      INTEGER NOT NULL,
                coin       TEXT NOT NULL,
                direction  TEXT NOT NULL,
                profit     REAL NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.commit()

        async with db.execute("PRAGMA table_info(users)") as cur:
            cols = {row[1] for row in await cur.fetchall()}
        if "login" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN login TEXT")
        if "crystals" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN crystals INTEGER NOT NULL DEFAULT 0")
        if "is_trading" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN is_trading INTEGER NOT NULL DEFAULT 0")
        await db.commit()


async def get_user(tg_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM users WHERE tg_id = ?", (tg_id,)) as cur:
            row = await cur.fetchone()
            return dict(row) if row else None


async def get_user_by_login(login: str):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT tg_id FROM users WHERE login = ?", (login,)) as cur:
            row = await cur.fetchone()
            return row[0] if row else None


async def upsert_user(tg_id: int, username, full_name, login: str | None = None):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            INSERT INTO users (tg_id, username, full_name, login)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(tg_id) DO UPDATE SET
                username  = excluded.username,
                full_name = excluded.full_name,
                login     = COALESCE(users.login, excluded.login)
        """, (tg_id, username, full_name, login))
        await db.commit()


async def set_trading_status(tg_id: int, status: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET is_trading = ? WHERE tg_id = ?", (status, tg_id))
        await db.commit()


async def add_crystals(tg_id: int, amount: float):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET crystals = crystals + ? WHERE tg_id = ?", (int(round(amount)), tg_id))
        await db.commit()


async def get_stats():
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM users WHERE login IS NOT NULL") as cur:
            total = (await cur.fetchone())[0]
        async with db.execute("SELECT COALESCE(SUM(crystals), 0) FROM users") as cur:
            total_crystals = (await cur.fetchone())[0]
    return {"total": total, "total_crystals": total_crystals}


async def get_all_registered_ids() -> list[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT tg_id FROM users WHERE login IS NOT NULL AND crystals > 0") as cur:
            return [r[0] for r in await cur.fetchall()]


async def get_active_traders():
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT tg_id, login, crystals FROM users WHERE crystals > 0 AND is_trading = 1 AND login IS NOT NULL") as cur:
            return [dict(r) for r in await cur.fetchall()]


async def get_clients_page(page: int):
    offset = page * PAGE_SIZE
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """SELECT tg_id, login, crystals FROM users
               WHERE login IS NOT NULL ORDER BY created_at DESC LIMIT ? OFFSET ?""",
            (PAGE_SIZE, offset),
        ) as cur:
            rows = [dict(r) for r in await cur.fetchall()]
        async with db.execute("SELECT COUNT(*) FROM users WHERE login IS NOT NULL") as cur:
            total = (await cur.fetchone())[0]
    return rows, total


async def add_wallet(network: str, address: str, admin_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT INTO wallets (network, address, added_by) VALUES (?, ?, ?)", (network, address, admin_id))
        await db.commit()


async def get_wallets():
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM wallets ORDER BY network, id") as cur:
            return [dict(r) for r in await cur.fetchall()]


async def delete_wallet(wallet_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM wallets WHERE id = ?", (wallet_id,))
        await db.commit()


async def get_networks() -> list[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT DISTINCT network FROM wallets ORDER BY network") as cur:
            return [r[0] for r in await cur.fetchall()]


async def create_withdrawal(tg_id, login, network, wallet, amount) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO withdrawals (tg_id, login, network, wallet, amount) VALUES (?, ?, ?, ?, ?)",
            (tg_id, login, network, wallet, amount),
        )
        await db.commit()
        return cur.lastrowid


async def get_withdrawal(wid: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM withdrawals WHERE id = ?", (wid,)) as cur:
            row = await cur.fetchone()
            return dict(row) if row else None


async def get_pending_withdrawals():
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM withdrawals WHERE status = 'pending' ORDER BY id DESC") as cur:
            return [dict(r) for r in await cur.fetchall()]


async def finish_withdrawal(wid: int, status: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE withdrawals SET status = ?, processed_at = CURRENT_TIMESTAMP WHERE id = ?", (status, wid))
        await db.commit()


async def save_trade(tg_id: int, coin: str, direction: str, profit: float):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT INTO trades (tg_id, coin, direction, profit) VALUES (?, ?, ?, ?)", (tg_id, coin, direction, profit))
        await db.commit()


async def get_user_trades(tg_id: int, limit=5):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM trades WHERE tg_id = ? ORDER BY id DESC LIMIT ?", (tg_id, limit)) as cur:
            return [dict(r) for r in await cur.fetchall()]


async def get_user_real_stats(tg_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM trades WHERE tg_id = ?", (tg_id,)) as cur:
            total_trades = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM trades WHERE tg_id = ? AND profit > 0", (tg_id,)) as cur:
            successful = (await cur.fetchone())[0]
        async with db.execute("SELECT COALESCE(SUM(profit), 0) FROM trades WHERE tg_id = ?", (tg_id,)) as cur:
            total_profit = (await cur.fetchone())[0]
    return total_trades, successful, total_profit


# ==================== ГЕНЕРАТОР СДЕЛОК ====================
def generate_trades_data(balance: int):
    num_trades = random.randint(2, 4)
    trades = []
    total_profit = 0.0

    coins = ["BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT"]
    directions = ["Long 🟢", "Short 🔴"]

    for i in range(1, num_trades + 1):
        if random.random() < 0.75:
            percent = random.uniform(0.005, 0.02)
        else:
            percent = random.uniform(-0.015, -0.002)

        profit = round(balance * percent, 2)
        total_profit += profit

        coin = random.choice(coins)
        direction = random.choice(directions)
        trades.append({"coin": coin, "direction": direction, "profit": profit})

    return trades, round(total_profit, 2)


# ==================== KEYBOARDS ====================
def client_menu_kb(user=None) -> InlineKeyboardMarkup:
    buttons = [
        [
            InlineKeyboardButton(text="👤 Профиль", callback_data="client:profile"),
            InlineKeyboardButton(text="📈 Статистика", callback_data="client:stats"),
        ],
        [
            InlineKeyboardButton(text="📊 Терминал", callback_data="client:chart"),
            InlineKeyboardButton(text="💬 Поддержка", callback_data="client:support")
        ],
        [
            InlineKeyboardButton(text="💵 Пополнение", callback_data="client:deposit"),
            InlineKeyboardButton(text="📤 Вывод",      callback_data="client:withdraw"),
        ]
    ]

    if user and user['crystals'] > 0:
        if user['is_trading']:
            buttons.insert(0, [InlineKeyboardButton(text="🛑 ОСТАНОВИТЬ ТОРГОВЛЮ", callback_data="client:stop_trading")])
        else:
            buttons.insert(0, [InlineKeyboardButton(text="🚀 ЗАПУСТИТЬ ТОРГОВЛЮ", callback_data="client:start_trading")])

    if _notify_bot_username:
        buttons.append([InlineKeyboardButton(
            text="🔔 Подключить уведомления",
            url=f"https://t.me/{_notify_bot_username}"
        )])

    return InlineKeyboardMarkup(inline_keyboard=buttons)


def admin_menu_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="📊 Статистика", callback_data="admin:stats"),
            InlineKeyboardButton(text="👥 Клиенты",    callback_data="admin:users:0"),
        ],
        [
            InlineKeyboardButton(text="💼 Кошельки",   callback_data="admin:wallets"),
            InlineKeyboardButton(text="📤 Заявки",     callback_data="admin:withdrawals"),
        ],
        [
            InlineKeyboardButton(text="📢 Рассылка", callback_data="admin:broadcast"),
        ]
    ])


def back_to_admin_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin:menu")]
    ])


def back_to_client_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ В главное меню", callback_data="client:menu")]
    ])


def cancel_client_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Вернуться в меню", callback_data="client:menu")]
    ])


def cancel_admin_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Вернуться в админ-меню", callback_data="admin:menu")]
    ])


def clients_page_kb(rows, page, total) -> InlineKeyboardMarkup:
    buttons = []
    for r in rows:
        buttons.append([InlineKeyboardButton(
            text=f"{r['login']}  —  $ {r['crystals']}",
            callback_data=f"admin:user:{r['tg_id']}",
        )])
    total_pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"admin:users:{page-1}"))
    if page + 1 < total_pages:
        nav.append(InlineKeyboardButton(text="➡️", callback_data=f"admin:users:{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin:menu")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def client_card_kb(tg_id: int, is_trading: int) -> InlineKeyboardMarkup:
    toggle_text = "🛑 Выключить торговлю" if is_trading else "🚀 Включить торговлю"
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="💵 Начислить $", callback_data=f"admin:credit:{tg_id}")],
        [InlineKeyboardButton(text=toggle_text, callback_data=f"admin:toggle_trading:{tg_id}")],
        [InlineKeyboardButton(text="⬅️ К клиентам", callback_data="admin:users:0")],
        [InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin:menu")]
    ])


def networks_kb(networks: list[str]) -> InlineKeyboardMarkup:
    buttons = [[InlineKeyboardButton(text=n, callback_data=f"wd:net:{n}")] for n in networks]
    buttons.append([InlineKeyboardButton(text="⬅️ В главное меню", callback_data="client:menu")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def admin_wallets_kb(wallets: list[dict]) -> InlineKeyboardMarkup:
    buttons = []
    for w in wallets:
        buttons.append([InlineKeyboardButton(
            text=f"❌ {w['network']}: {w['address'][:18]}…",
            callback_data=f"admin:wallet:del:{w['id']}",
        )])
    buttons.append([InlineKeyboardButton(text="➕ Добавить кошелек", callback_data="admin:wallet:add")])
    buttons.append([InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin:menu")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def admin_withdrawals_kb(items: list[dict]) -> InlineKeyboardMarkup:
    buttons = []
    for w in items:
        buttons.append([InlineKeyboardButton(
            text=f"#{w['id']} {w['login']} — ${w['amount']} ({w['network']})",
            callback_data=f"admin:wd:{w['id']}",
        )])
    buttons.append([InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin:menu")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def withdrawal_review_kb(wid: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Принять",   callback_data=f"wd:accept:{wid}"),
            InlineKeyboardButton(text="❌ Отклонить", callback_data=f"wd:reject:{wid}"),
        ],
        [InlineKeyboardButton(text="⬅️ К заявкам", callback_data="admin:withdrawals")],
        [InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin:menu")]
    ])


# ==================== FSM ====================
class Registration(StatesGroup):
    waiting_login = State()


class CreditCrystals(StatesGroup):
    waiting_amount = State()
    waiting_notification = State()
    confirm = State()


class Broadcast(StatesGroup):
    waiting_message = State()
    confirm = State()


class AddWallet(StatesGroup):
    waiting_network = State()
    waiting_address = State()


class Withdraw(StatesGroup):
    waiting_network = State()
    waiting_wallet  = State()
    waiting_amount  = State()
    confirm         = State()


# ==================== ROUTERS ====================
common_router = Router()
admin_router = Router()
admin_router.message.filter(F.from_user.id.in_(ADMIN_IDS))
admin_router.callback_query.filter(F.from_user.id.in_(ADMIN_IDS))
client_router = Router()


# ==================== РЕГИСТРАЦИЯ ====================
@common_router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    user = await get_user(message.from_user.id)
    if user is None or not user.get("login"):
        await state.set_state(Registration.waiting_login)
        await message.answer(
            f"👋 Привет, <b>{message.from_user.first_name}</b>!\n\n"
            "Придумай себе <b>логин</b> в боте.\n"
            "Требования: 3–20 символов, латиница, цифры и <code>_</code>.\n"
            "Пример: <code>ivan_2024</code>"
        )
        return

    await upsert_user(message.from_user.id, message.from_user.username, message.from_user.full_name)
    await state.clear()
    await message.answer(
        f"👋 С возвращением, <b>{user['login']}</b>!\n"
        f"💵 Баланс: <b>${user['crystals']}</b>\n\nВыбери действие:",
        reply_markup=client_menu_kb(user),
    )
    if is_admin(message.from_user.id):
        await message.answer("🔑 Ты админ. Открой /admin")


@common_router.message(Registration.waiting_login)
async def reg_set_login(message: Message, state: FSMContext):
    login = (message.text or "").strip()
    if not LOGIN_RE.match(login):
        await message.answer("❌ Логин должен быть 3–20 символов: латиница, цифры, <code>_</code>.\nПопробуй ещё раз:")
        return
    if await get_user_by_login(login):
        await message.answer("❌ Такой логин уже занят. Придумай другой:")
        return

    await upsert_user(message.from_user.id, message.from_user.username, message.from_user.full_name, login=login)
    await state.clear()

    user = await get_user(message.from_user.id)
    await message.answer(f"✅ Готово! Твой логин: <code>{login}</code>\n💵 Баланс: <b>$0</b>\n\nМеню:", reply_markup=client_menu_kb(user))

    admin_text = (
        f"🆕 <b>Новый клиент!</b>\n\n"
        f"👤 Имя: {message.from_user.full_name}\n"
        f"🔑 Логин: <code>{login}</code>\n"
        f"🆔 ID: <code>{message.from_user.id}</code>"
    )
    for admin_id in ADMIN_IDS:
        await send_admin_notification(admin_id, admin_text)


# ==================== КЛИЕНТ ====================
@client_router.callback_query(F.data == "client:profile")
async def show_profile(call: CallbackQuery):
    user = await get_user(call.from_user.id)
    text = f"👤 <b>Профиль</b>\n\nЛогин: <code>{user['login']}</code>\n💵 Баланс: <b>${user['crystals']}</b>\nID: <code>{user['tg_id']}</code>"
    await call.message.edit_text(text, reply_markup=back_to_client_kb())


@client_router.callback_query(F.data == "client:start_trading")
async def start_trading(call: CallbackQuery):
    user = await get_user(call.from_user.id)
    if user["crystals"] <= 0:
        await call.answer("❌ Сначала пополните баланс!", show_alert=True)
        return

    await set_trading_status(user["tg_id"], 1)
    user = await get_user(call.from_user.id)

    text = (
        f"🚀 <b>Торговый бот успешно запущен!</b>\n\n"
        f"Депозит <b>${user['crystals']}</b> передан в управление ИИ.\n"
        f"Бот начал сканировать рынок и искать точки входа для скальпинга.\n\n"
        f"⏳ <b>Первый отчет придет в начале следующего часа.</b>\n"
        f"Прибыль будет моментально добавляться к вашему балансу."
    )
    await call.message.edit_text(text, reply_markup=back_to_client_kb())


@client_router.callback_query(F.data == "client:stop_trading")
async def stop_trading(call: CallbackQuery):
    user = await get_user(call.from_user.id)
    await set_trading_status(user["tg_id"], 0)
    user = await get_user(call.from_user.id)

    text = (
        f"🛑 <b>Торговый бот остановлен.</b>\n\n"
        f"Бот закрыл все открытые позиции и больше не будет торговать.\n"
        f"Ваш текущий баланс (<b>${user['crystals']}</b>) сохранен. Вы можете вывести его или запустить торговлю снова."
    )
    await call.message.edit_text(text, reply_markup=back_to_client_kb())


@client_router.callback_query(F.data == "client:stats")
async def show_client_stats(call: CallbackQuery):
    user = await get_user(call.from_user.id)
    trades = await get_user_trades(user['tg_id'], limit=7)

    if not trades:
        text = "📈 <b>История торговли</b>\n\nБот еще не совершил ни одной сделки. Запустите торговлю и ожидайте первый отчет."
        await call.message.edit_text(text, reply_markup=back_to_client_kb())
        return

    text = "📈 <b>Последние сделки бота:</b>\n\n"
    total = 0
    for t in trades:
        sign = "+" if t['profit'] >= 0 else ""
        icon = "🟢" if t['profit'] >= 0 else "🔴"
        text += f"{icon} {t['coin']} | {t['direction']}: <b>{sign}${t['profit']}</b>\n"
        total += t['profit']

    text += f"\n💰 <b>Результат сессий: {total:+.2f}$</b>"
    text += f"\n💵 <b>Текущий баланс:</b> <b>${user['crystals']}</b>"

    await call.message.edit_text(text, reply_markup=back_to_client_kb())


@client_router.callback_query(F.data == "client:chart")
async def show_client_chart(call: CallbackQuery):
    user = await get_user(call.from_user.id)
    if not user or user["crystals"] <= 0:
        await call.answer("❌ Пополните баланс, чтобы увидеть терминал!", show_alert=True)
        return

    total_trades, successful_trades, total_profit = await get_user_real_stats(user['tg_id'])

    if total_trades == 0:
        win_rate = 0
        failed_trades = 0
        progress_bar = "⬜️" * 10
    else:
        win_rate = int((successful_trades / total_trades) * 100)
        failed_trades = total_trades - successful_trades
        filled_bars = int(win_rate / 10)
        empty_bars = 10 - filled_bars
        progress_bar = "🟩" * filled_bars + "⬜️" * empty_bars

    sign = "+" if total_profit >= 0 else ""

    text = (
        f"📊 <b>Торговый терминал</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"👤 Аккаунт: <code>{user['login']}</code>\n"
        f"💵 Баланс: <b>${user['crystals']}</b>\n"
        f"⚙️ Статус: {'🟢 Активен' if user['is_trading'] else '🔴 Остановлен'}\n\n"
        f"📈 <b>Статистика ИИ-бота:</b>\n"
        f"🟢 Профитность: <b>{win_rate}%</b>\n"
        f"{progress_bar}\n\n"
        f"📊 Всего сделок: <b>{total_trades}</b>\n"
        f"✅ Успешных: <b>{successful_trades}</b>\n"
        f"❌ Убыточных: <b>{failed_trades}</b>\n"
        f"💰 Общий профит: <b>{sign}${round(total_profit, 2)}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<i>* Данные обновляются в реальном времени</i>"
    )

    await call.message.edit_text(text, reply_markup=back_to_client_kb())


@client_router.callback_query(F.data == "client:support")
async def show_support(call: CallbackQuery):
    await call.message.edit_text("💬 <b>Поддержка</b>\n\nНапиши нам: @tradingbot2027", reply_markup=back_to_client_kb())


@client_router.callback_query(F.data == "client:menu")
async def back_to_client_menu(call: CallbackQuery, state: FSMContext):
    await state.clear()
    user = await get_user(call.from_user.id)
    await call.message.edit_text("Выбери действие:", reply_markup=client_menu_kb(user))


@client_router.callback_query(F.data == "client:deposit")
async def show_deposit(call: CallbackQuery):
    wallets = await get_wallets()
    if not wallets:
        await call.message.edit_text("💵 <b>Пополнение</b>\n\nПока реквизиты не настроены. Загляни позже.", reply_markup=back_to_client_kb())
        return

    by_net: dict[str, list[str]] = {}
    for w in wallets:
        by_net.setdefault(w["network"], []).append(w["address"])

    lines = ["💵 <b>Пополнение</b>\n", "Переведи средства на один из кошельков ниже и напиши админу @tradingbot2027 с хешем транзакции:\n"]
    for net, addrs in by_net.items():
        lines.append(f"\n<b>{net}</b>")
        for a in addrs:
            lines.append(f"<code>{a}</code>")

    await call.message.edit_text("\n".join(lines), reply_markup=back_to_client_kb(), disable_web_page_preview=True)


@client_router.callback_query(F.data == "client:withdraw")
async def withdraw_start(call: CallbackQuery, state: FSMContext):
    user = await get_user(call.from_user.id)
    if not user or user["crystals"] <= 0:
        await call.answer("❌ Нечего выводить — баланс $0", show_alert=True)
        return

    networks = await get_networks()
    if not networks:
        await call.answer("Вывод временно недоступен", show_alert=True)
        return

    await state.set_state(Withdraw.waiting_network)
    await call.message.edit_text(f"📤 <b>Вывод</b>\n\nБаланс: <b>${user['crystals']}</b>\n\nВыбери сеть:", reply_markup=networks_kb(networks))


@client_router.callback_query(F.data.startswith("wd:net:"), Withdraw.waiting_network)
async def withdraw_set_network(call: CallbackQuery, state: FSMContext):
    network = call.data.split(":", 2)[2]
    await state.update_data(network=network)
    await state.set_state(Withdraw.waiting_wallet)
    await call.message.edit_text(
        f"📤 <b>Вывод</b>\nСеть: <b>{network}</b>\n\nВведи <b>адрес своего кошелька</b>:",
        reply_markup=cancel_client_kb()
    )


@client_router.message(Withdraw.waiting_wallet)
async def withdraw_set_wallet(message: Message, state: FSMContext):
    wallet = (message.text or "").strip()
    if len(wallet) < 10 or len(wallet) > 200:
        await message.answer("❌ Похоже на неправильный адрес. Попробуй снова:", reply_markup=cancel_client_kb())
        return

    data = await state.get_data()
    user = await get_user(message.from_user.id)
    await state.update_data(wallet=wallet)
    await state.set_state(Withdraw.waiting_amount)
    await message.answer(
        f"📤 <b>Вывод</b>\nСеть: <b>{data['network']}</b>\nКошелёк: <code>{wallet}</code>\n\nСколько $ вывести? (доступно: <b>${user['crystals']}</b>)",
        reply_markup=cancel_client_kb()
    )


@client_router.message(Withdraw.waiting_amount)
async def withdraw_set_amount(message: Message, state: FSMContext):
    try:
        amount = int((message.text or "").strip())
    except ValueError:
        await message.answer("❌ Нужно целое число. Попробуй снова:", reply_markup=cancel_client_kb())
        return

    user = await get_user(message.from_user.id)
    if amount <= 0 or amount > user["crystals"]:
        await message.answer(f"❌ Неверная сумма. У тебя: ${user['crystals']}", reply_markup=cancel_client_kb())
        return

    data = await state.get_data()
    await state.update_data(amount=amount)
    await state.set_state(Withdraw.confirm)
    await message.answer(
        f"Проверь заявку:\n\n🌐 Сеть: <b>{data['network']}</b>\n👛 Кошелёк: <code>{data['wallet']}</code>\n💵 Сумма: <b>${amount}</b>\n\nОтправить админу?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="✅ Отправить", callback_data="wd:submit")],
            [InlineKeyboardButton(text="⬅️ В главное меню", callback_data="client:menu")],
        ]),
    )


@client_router.callback_query(F.data == "wd:submit", Withdraw.confirm)
async def withdraw_submit(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    await state.clear()

    user = await get_user(call.from_user.id)
    wid = await create_withdrawal(user["tg_id"], user["login"], data["network"], data["wallet"], data["amount"])

    text = (
        f"📤 <b>Новая заявка на вывод #{wid}</b>\n\n"
        f"👤 Клиент: <code>{user['login']}</code>\n"
        f"🌐 Сеть: <b>{data['network']}</b>\n"
        f"👛 Кошелёк: <code>{data['wallet']}</code>\n"
        f"💵 Сумма: <b>${data['amount']}</b>"
    )
    for admin_id in ADMIN_IDS:
        await send_admin_notification(admin_id, text)

    await call.message.edit_text(f"✅ Заявка #{wid} отправлена админу.", reply_markup=client_menu_kb(user))


# ==================== АДМИН ====================
@admin_router.message(Command("admin"))
async def admin_panel(message: Message):
    await message.answer("🛠 <b>Админ-панель</b>", reply_markup=admin_menu_kb())


@admin_router.message(Command("test_trade"))
async def test_trade_report(message: Message):
    await message.answer("🧪 Тестируем генерацию отчетов...")
    users = await get_active_traders()
    if not users:
        await message.answer("❌ Нет активных клиентов с включенной торговлей (is_trading = 1).")
        return

    for u in users:
        bal = u['crystals']
        trades_data, total_profit = generate_trades_data(bal)

        trades_text = ""
        for t in trades_data:
            await save_trade(u['tg_id'], t['coin'], t['direction'], t['profit'])
            sign = "+" if t['profit'] >= 0 else ""
            icon = "🟢" if t['profit'] >= 0 else "🔴"
            trades_text += f"{icon} {t['coin']} | {t['direction']}: <b>{sign}${t['profit']}</b>\n"

        await add_crystals(u['tg_id'], total_profit)
        updated_user = await get_user(u['tg_id'])

        sign = "+" if total_profit >= 0 else ""
        text = (
            f"🧪 <b>ТЕСТОВЫЙ ОТЧЕТ (Ручной)</b>\n\n"
            f"📊 <b>Сделки:</b>\n{trades_text}\n"
            f"💰 <b>Результат: {sign}${total_profit}</b>\n\n"
            f"💵 <b>Новый баланс:</b> <b>${updated_user['crystals']}</b>"
        )
        ok = await send_client_notification(u['tg_id'], text)
        if ok:
            await message.answer(f"✅ Отчет отправлен клиенту {u['login']}")
        else:
            await message.answer(f"❌ Не удалось отправить {u['login']}")

    await message.answer("Тест завершен.")


@admin_router.callback_query(F.data == "admin:menu")
async def admin_menu_cb(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await call.message.edit_text("🛠 <b>Админ-панель</b>", reply_markup=admin_menu_kb())


@admin_router.callback_query(F.data == "admin:stats")
async def admin_stats(call: CallbackQuery):
    stats = await get_stats()
    await call.message.edit_text(f"📊 <b>Статистика</b>\n\n👥 Клиентов: <b>{stats['total']}</b>\n💵 Общий баланс: <b>${stats['total_crystals']}</b>", reply_markup=back_to_admin_kb())


@admin_router.callback_query(F.data.startswith("admin:users:"))
async def admin_users(call: CallbackQuery):
    page = int(call.data.split(":")[2])
    rows, total = await get_clients_page(page)
    if not rows:
        await call.message.edit_text("Пока нет зарегистрированных клиентов.", reply_markup=back_to_admin_kb())
        return
    await call.message.edit_text(f"👥 <b>Клиенты</b> ({total})\n\nВыбери клиента:", reply_markup=clients_page_kb(rows, page, total))


def _client_card_text(user) -> str:
    trading_status = "🟢 Активна" if user['is_trading'] else "🔴 Остановлена"
    return (
        f"👤 <b>Карточка клиента</b>\n\n"
        f"Логин: <code>{user['login']}</code>\n"
        f"Имя: {user['full_name']}\n"
        f"ID: <code>{user['tg_id']}</code>\n"
        f"💵 Баланс: <b>${user['crystals']}</b>\n"
        f"📈 Торговля: {trading_status}"
    )


@admin_router.callback_query(F.data.startswith("admin:user:"))
async def admin_user_card(call: CallbackQuery):
    tg_id = int(call.data.split(":")[2])
    user = await get_user(tg_id)
    if not user:
        await call.answer("Клиент не найден", show_alert=True)
        return
    await call.message.edit_text(
        _client_card_text(user),
        reply_markup=client_card_kb(tg_id, user['is_trading'])
    )


@admin_router.callback_query(F.data.startswith("admin:toggle_trading:"))
async def admin_toggle_trading(call: CallbackQuery):
    tg_id = int(call.data.split(":")[2])
    user = await get_user(tg_id)
    if not user:
        await call.answer("Клиент не найден", show_alert=True)
        return

    new_status = 0 if user["is_trading"] else 1
    await set_trading_status(tg_id, new_status)
    user = await get_user(tg_id)

    await call.message.edit_text(
        _client_card_text(user),
        reply_markup=client_card_kb(tg_id, user['is_trading'])
    )
    await call.answer("🛑 Торговля выключена" if new_status == 0 else "🚀 Торговля включена")

    if new_status == 0:
        client_text = (
            "🛑 <b>Торговля остановлена администратором.</b>\n\n"
            "Бот больше не будет совершать сделки на вашем аккаунте.\n"
            f"Ваш текущий баланс: <b>${user['crystals']}</b>\n\n"
            "Для возобновления торговли свяжитесь с поддержкой: @tradingbot2027"
        )
    else:
        client_text = (
            "🚀 <b>Торговля возобновлена администратором.</b>\n\n"
            f"Бот снова сканирует рынок и ищет точки входа.\n"
            f"Ваш текущий баланс: <b>${user['crystals']}</b>"
        )
    await send_client_notification(tg_id, client_text)


@admin_router.callback_query(F.data.startswith("admin:credit:"))
async def credit_start(call: CallbackQuery, state: FSMContext):
    tg_id = int(call.data.split(":")[2])
    user = await get_user(tg_id)
    await state.update_data(target_tg_id=tg_id, target_login=user["login"])
    await state.set_state(CreditCrystals.waiting_amount)
    await call.message.edit_text(
        f"💵 <b>Начисление средств</b>\nКлиент: <code>{user['login']}</code>\n\nСколько начислить? Введи <b>целое число</b>.\nМожно отрицательное.",
        reply_markup=cancel_admin_kb()
    )


@admin_router.message(CreditCrystals.waiting_amount)
async def credit_amount(message: Message, state: FSMContext):
    try:
        amount = int((message.text or "").strip())
        if amount == 0: raise ValueError
    except ValueError:
        await message.answer("❌ Нужно целое число (не 0). Попробуй снова:", reply_markup=cancel_admin_kb())
        return

    await state.update_data(amount=amount)
    await state.set_state(CreditCrystals.waiting_notification)
    await message.answer(f"✍️ Введи текст уведомления для клиента.\nСумма: <b>${amount:+d}</b>", reply_markup=cancel_admin_kb())


@admin_router.message(CreditCrystals.waiting_notification)
async def credit_notification(message: Message, state: FSMContext):
    notification = (message.text or "").strip()
    if not notification:
        await message.answer("❌ Пустое сообщение. Введи текст:", reply_markup=cancel_admin_kb())
        return

    data = await state.get_data()
    await state.update_data(notification=notification)
    await state.set_state(CreditCrystals.confirm)
    await message.answer(
        f"Проверь:\n\n👤 Клиент: <code>{data['target_login']}</code>\n💵 Сумма: <b>${data['amount']:+d}</b>\n📝 Уведомление:\n{notification}\n\nПодтвердить?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="✅ Начислить", callback_data="credit:go")],
            [InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin:menu")],
        ]),
    )


@admin_router.callback_query(F.data == "credit:go", CreditCrystals.confirm)
async def credit_go(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    await state.clear()

    tg_id = data["target_tg_id"]
    amount = data["amount"]
    notification = data["notification"]

    await add_crystals(tg_id, amount)
    user = await get_user(tg_id)

    delivered = await send_client_notification(
        tg_id,
        f"💵 <b>Изменение баланса</b>\n\nСумма: <b>${amount:+d}</b>\nТекущий баланс: <b>${user['crystals']}</b>\n\n{notification}"
    )

    await call.message.edit_text(
        f"✅ Готово.\n\n👤 Клиент: <code>{data['target_login']}</code>\n💵 Сумма: <b>${amount:+d}</b>\n💰 Новый баланс: <b>${user['crystals']}</b>\n📩 Уведомление: {'доставлено ✅' if delivered else 'не доставлено ❌'}",
        reply_markup=back_to_admin_kb(),
    )


@admin_router.callback_query(F.data == "admin:broadcast")
async def broadcast_start(call: CallbackQuery, state: FSMContext):
    await state.set_state(Broadcast.waiting_message)
    await call.message.edit_text(
        "📢 Отправь сообщение (текст) для рассылки.\nРассылка уйдет ТОЛЬКО клиентам с балансом > $0.",
        reply_markup=cancel_admin_kb()
    )


@admin_router.message(Broadcast.waiting_message)
async def broadcast_preview(message: Message, state: FSMContext):
    await state.update_data(text=message.text or message.caption or "")
    await state.set_state(Broadcast.confirm)
    await message.answer(
        f"✅ Отправить это сообщение всем активным клиентам?\n\nТекст:\n{message.text or message.caption}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="✅ Отправить", callback_data="broadcast:go")],
            [InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin:menu")],
        ]),
    )


@admin_router.callback_query(F.data == "broadcast:go", Broadcast.confirm)
async def broadcast_go(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    await state.clear()
    await call.message.edit_text("📤 Рассылка запущена…")

    users = await get_all_registered_ids()
    ok = fail = 0
    base_text = data.get("text", "")

    for uid in users:
        user = await get_user(uid)
        if not user: continue
        personal_text = f"{base_text}\n\n💰 <b>Ваш актуальный баланс:</b> <b>${user['crystals']}</b>"
        if await send_client_notification(uid, personal_text):
            ok += 1
        else:
            fail += 1
        await asyncio.sleep(0.05)

    await call.message.answer(f"📢 Готово.\n✅ Доставлено: <b>{ok}</b>\n❌ Ошибок: <b>{fail}</b>", reply_markup=back_to_admin_kb())


@admin_router.callback_query(F.data == "admin:wallets")
async def admin_wallets(call: CallbackQuery):
    wallets = await get_wallets()
    if not wallets:
        await call.message.edit_text("💼 <b>Кошельки</b>\n\nПока пусто. Добавь первый:", reply_markup=admin_wallets_kb([]))
        return
    await call.message.edit_text(f"💼 <b>Кошельки</b> ({len(wallets)})\n\nТап по кошельку — удалить.", reply_markup=admin_wallets_kb(wallets))


@admin_router.callback_query(F.data == "admin:wallet:add")
async def wallet_add_start(call: CallbackQuery, state: FSMContext):
    await state.set_state(AddWallet.waiting_network)
    await call.message.edit_text("🌐 Введи название сети/валюты (например: <code>BTC</code>, <code>USDT (TRC20)</code>):", reply_markup=cancel_admin_kb())


@admin_router.message(AddWallet.waiting_network)
async def wallet_add_network(message: Message, state: FSMContext):
    network = (message.text or "").strip()
    if not network or len(network) > 40:
        await message.answer("❌ Название сети 1–40 символов:", reply_markup=cancel_admin_kb())
        return
    await state.update_data(network=network)
    await state.set_state(AddWallet.waiting_address)
    await message.answer("👛 Теперь введи адрес кошелька:", reply_markup=cancel_admin_kb())


@admin_router.message(AddWallet.waiting_address)
async def wallet_add_address(message: Message, state: FSMContext):
    address = (message.text or "").strip()
    if not (10 <= len(address) <= 200):
        await message.answer("❌ Странный адрес. Попробуй снова:", reply_markup=cancel_admin_kb())
        return
    data = await state.get_data()
    await state.clear()
    await add_wallet(data["network"], address, message.from_user.id)
    await message.answer(f"✅ Добавлено:\n<b>{data['network']}</b>\n<code>{address}</code>", reply_markup=back_to_admin_kb())


@admin_router.callback_query(F.data.startswith("admin:wallet:del:"))
async def wallet_delete(call: CallbackQuery):
    wid = int(call.data.split(":")[3])
    await delete_wallet(wid)
    wallets = await get_wallets()
    await call.message.edit_text("🗑 Удалено.\n\n💼 <b>Кошельки</b>:", reply_markup=admin_wallets_kb(wallets))


@admin_router.callback_query(F.data == "admin:withdrawals")
async def admin_withdrawals(call: CallbackQuery):
    items = await get_pending_withdrawals()
    if not items:
        await call.message.edit_text("📤 <b>Заявки на вывод</b>\n\nНет активных заявок.", reply_markup=back_to_admin_kb())
        return
    await call.message.edit_text(f"📤 <b>Заявки на вывод</b> ({len(items)})\n\nВыбери заявку:", reply_markup=admin_withdrawals_kb(items))


@admin_router.callback_query(F.data.startswith("admin:wd:"))
async def admin_withdrawal_view(call: CallbackQuery):
    wid = int(call.data.split(":")[2])
    w = await get_withdrawal(wid)
    if not w:
        await call.answer("Заявка не найдена", show_alert=True)
        return
    text = (
        f"📤 <b>Заявка #{w['id']}</b>\n\n👤 Клиент: <code>{w['login']}</code>\n"
        f"🌐 Сеть: <b>{w['network']}</b>\n👛 Кошелёк: <code>{w['wallet']}</code>\n"
        f"💵 Сумма: <b>${w['amount']}</b>\n📅 Создано: {w['created_at']}\n📊 Статус: <b>{w['status']}</b>"
    )
    await call.message.edit_text(text, reply_markup=withdrawal_review_kb(wid))


@admin_router.callback_query(F.data.startswith("wd:accept:"))
async def withdrawal_accept(call: CallbackQuery):
    wid = int(call.data.split(":")[2])
    w = await get_withdrawal(wid)
    if not w or w["status"] != "pending":
        await call.answer("Заявка уже обработана", show_alert=True)
        return

    user = await get_user(w["tg_id"])
    if not user or user["crystals"] < w["amount"]:
        await call.answer("❌ У клиента не хватает средств", show_alert=True)
        return

    await add_crystals(w["tg_id"], -w["amount"])
    await finish_withdrawal(wid, "accepted")

    await send_client_notification(
        w["tg_id"],
        f"✅ <b>Заявка #{wid} принята</b>\n\n💵 Списано: <b>${w['amount']}</b>\n👛 Кошелёк: <code>{w['wallet']}</code>"
    )

    await call.message.edit_text(f"✅ Заявка #{wid} принята, средства списаны.", reply_markup=back_to_admin_kb())


@admin_router.callback_query(F.data.startswith("wd:reject:"))
async def withdrawal_reject(call: CallbackQuery):
    wid = int(call.data.split(":")[2])
    w = await get_withdrawal(wid)
    if not w or w["status"] != "pending":
        await call.answer("Заявка уже обработана", show_alert=True)
        return

    await finish_withdrawal(wid, "rejected")
    await send_client_notification(
        w["tg_id"],
        f"❌ <b>Заявка #{wid} отклонена</b>\n\n💵 Сумма не списана: <b>${w['amount']}</b>\nСвяжись с поддержкой: @tradingbot2027"
    )

    await call.message.edit_text(f"❌ Заявка #{wid} отклонена.", reply_markup=back_to_admin_kb())


# ==================== ФОНОВЫЙ ЦИКЛ ТОРГОВЛИ ====================
async def hourly_trading_loop():
    logging.info("Фоновый цикл торговли запущен.")
    await asyncio.sleep(10)

    while True:
        try:
            now = datetime.now()
            next_hour = (now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1))
            sleep_seconds = (next_hour - now).total_seconds()

            logging.info(f"Следующий отчет по торговле будет отправлен через {sleep_seconds:.0f} секунд (в {next_hour.strftime('%H:%M')}).")
            await asyncio.sleep(sleep_seconds)

            logging.info("Начинаем генерацию сделок...")
            users = await get_active_traders()

            for u in users:
                try:
                    bal = u['crystals']
                    trades_data, total_profit = generate_trades_data(bal)

                    trades_text = ""
                    for t in trades_data:
                        await save_trade(u['tg_id'], t['coin'], t['direction'], t['profit'])
                        sign = "+" if t['profit'] >= 0 else ""
                        icon = "🟢" if t['profit'] >= 0 else "🔴"
                        trades_text += f"{icon} {t['coin']} | {t['direction']}: <b>{sign}${t['profit']}</b>\n"

                    await add_crystals(u['tg_id'], total_profit)
                    updated_user = await get_user(u['tg_id'])

                    now_time = datetime.now().strftime("%H:%M")
                    sign = "+" if total_profit >= 0 else ""

                    text = (
                        f"⏰ <b>Отчет по торговле ({now_time})</b>\n\n"
                        f"Бот завершил сессию скальпинга на фьючерсах.\n\n"
                        f"📊 <b>Сделки за этот час:</b>\n"
                        f"{trades_text}\n"
                        f"💰 <b>Результат: {sign}${total_profit}</b>\n\n"
                        f"💵 <b>Ваш новый баланс:</b> <b>${updated_user['crystals']}</b>\n"
                        f"<i>(Средства уже добавлены в ваш профиль)</i>"
                    )

                    await send_client_notification(u['tg_id'], text)
                    await asyncio.sleep(0.2)

                except Exception as e:
                    logging.error(f"Ошибка при отправке отчета клиенту {u['tg_id']}: {e}")

            logging.info(f"Отчеты по торговле успешно разосланы {len(users)} клиентам.")

        except Exception as e:
            logging.error(f"КРИТИЧЕСКАЯ ОШИБКА В ЦИКЛЕ ТОРГОВЛИ:\n{traceback.format_exc()}")
            await asyncio.sleep(60)


# ==================== LAUNCH ====================
async def main():
    global _main_bot, _notify_bot, _notify_bot_username

    await init_db()

    bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    _main_bot = bot

    notify_bot = bot
    notify_dp = None

    # ===== Инициализация отдельного notify-бота =====
    if NOTIFY_BOT_TOKEN and NOTIFY_BOT_TOKEN != BOT_TOKEN:
        try:
            notify_bot = Bot(token=NOTIFY_BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
            me = await notify_bot.get_me()
            _notify_bot = notify_bot
            _notify_bot_username = me.username
            logging.info(f"🔔 Notification bot: @{me.username}")
            logging.info(f"⚠️  Не забудьте нажать /start у @{me.username}, иначе уведомления пойдут через основного бота!")

            notify_dp = Dispatcher(storage=MemoryStorage())

            @notify_dp.message(CommandStart())
            async def _notify_start(message: Message):
                await message.answer(
                    "✅ <b>Уведомления подключены!</b>\n\n"
                    "Теперь вы будете получать отчеты о торговле и другие уведомления здесь.\n\n"
                    "🔔 Этот бот — только канал уведомлений. "
                    "Для управления аккаунтом откройте основного бота."
                )

            @notify_dp.message()
            async def _notify_other(message: Message):
                await message.answer(
                    "🔔 Этот бот присылает только уведомления.\n"
                    "Для управления аккаунтом откройте основного бота."
                )
        except Exception as e:
            logging.error(f"Не удалось инициализировать notify-бота: {e}")
            _notify_bot = None
            _notify_bot_username = None
            notify_bot = bot
            notify_dp = None

    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(common_router)
    dp.include_router(admin_router)
    dp.include_router(client_router)

    asyncio.create_task(hourly_trading_loop())

    await bot.delete_webhook(drop_pending_updates=True)

    polling_tasks = [asyncio.create_task(dp.start_polling(bot))]

    if notify_dp is not None:
        await notify_bot.delete_webhook(drop_pending_updates=True)
        polling_tasks.append(asyncio.create_task(notify_dp.start_polling(notify_bot, handle_signals=False)))

    print("Бот запущен ✅")
    logging.info(f"Админы: {ADMIN_IDS}")
    if _notify_bot_username:
        logging.info(f"Notify-бот активен: @{_notify_bot_username}")

    await asyncio.gather(*polling_tasks)


if __name__ == "__main__":
    asyncio.run(main())