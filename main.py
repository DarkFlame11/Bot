import os
import re
import math
import time
import asyncio
import logging
import html
import random
import datetime
import unicodedata
import uuid
import asyncpg

from aiohttp import web

from aiogram import BaseMiddleware, Bot, Dispatcher, F, types
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.enums import ChatAction
from aiogram.types import FSInputFile, InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardMarkup, KeyboardButton, LabeledPrice, PreCheckoutQuery, BotCommand, BotCommandScopeChat, InlineQueryResultCachedAudio, InlineQueryResultsButton, MenuButtonWebApp, WebAppInfo
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession

# Mini App (плеер). Если файла webapp_api.py нет рядом с main.py — бот работает как раньше, без плеера.
try:
    from webapp_api import register_webapp
except ImportError as _webapp_err:
    register_webapp = None
    logging.info(f"Mini App не подключён ({_webapp_err})")

# --- НАСТРОЙКИ ---
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

BOT_TOKEN = os.environ.get("BOT_TOKEN")
if not BOT_TOKEN:
    raise ValueError("CRITICAL: Переменная BOT_TOKEN не задана!")

ADMIN_ID = int(os.environ.get("ADMIN_ID", "0"))

def get_channel_id() -> int:
    try:
        return int(os.environ.get("CHANNEL_ID", "0").strip())
    except (ValueError, TypeError):
        return 0

DATABASE_URL = os.environ.get("DATABASE_URL", "")
if not DATABASE_URL:
    raise ValueError("CRITICAL: Переменная DATABASE_URL не задана!")
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

# Внутренний адрес Railway (*.railway.internal) работает без SSL; внешний (proxy.rlwy.net) и прочие — с SSL
USE_SSL = (
    ("railway" in DATABASE_URL and ".railway.internal" not in DATABASE_URL)
    or os.environ.get("DB_SSL", "").lower() == "true"
)

session = AiohttpSession(timeout=60)
bot = Bot(token=BOT_TOKEN, session=session)
dp = Dispatcher(storage=MemoryStorage())

db_pool = None

# --- БАЗА ДАННЫХ ---
async def init_db_pool():
    global db_pool
    kwargs = dict(min_size=2, max_size=10, command_timeout=10, statement_cache_size=0, timeout=10)
    if USE_SSL:
        kwargs["ssl"] = "require"
    try:
        db_pool = await asyncpg.create_pool(DATABASE_URL, **kwargs)
        async with db_pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        logging.info("✅ DB pool создан и проверен")
    except Exception as e:
        logging.error(f"❌ Ошибка БД: {e}")
        raise

async def get_db():
    return db_pool

MENU_VER = int(os.environ.get("MENU_VER", "2"))   # версия главного меню; увеличь, когда меняешь кнопки

async def register_user(user: types.User):
    """Возвращает версию меню, которую видит пользователь (None — если не удалось узнать)."""
    try:
        async with db_pool.acquire() as conn:
            return await conn.fetchval("""
                INSERT INTO users (user_id, username, first_name, last_name, menu_ver)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (user_id) DO UPDATE SET
                    username = EXCLUDED.username,
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    last_seen = CURRENT_TIMESTAMP,
                    is_active = TRUE
                RETURNING menu_ver
            """, user.id, user.username, user.first_name, user.last_name, MENU_VER)
    except Exception as e:
        logging.error(f"Ошибка регистрации пользователя: {e}")
        return None

# --- ЯЗЫКИ (RU / EN) ---
# Язык берётся из выбора пользователя (users.lang). Если не выбирал — по языку Telegram.
LANGS = ("ru", "en")
# Страны, где русский обычно понимают, остаются на русском. Остальным — английский.
_RU_LIKE = {"ru", "uk", "be", "kk", "ky", "hy", "uz", "tg", "az", "ka", "ro", "mo", "tk"}
USER_LANG: dict[int, str] = {}

def _auto_lang(code) -> str:
    code = (code or "").lower().split("-")[0]
    if not code or code in _RU_LIKE:
        return "ru"
    return "en"

def lang_of(user) -> str:
    """Язык без обращения к базе: из кеша или по языку Telegram."""
    return USER_LANG.get(user.id) or _auto_lang(getattr(user, "language_code", None))

def L(uid) -> str:
    return USER_LANG.get(uid, "ru")

async def get_lang(user) -> str:
    cached = USER_LANG.get(user.id)
    if cached:
        return cached
    lang = None
    try:
        async with db_pool.acquire() as conn:
            lang = await conn.fetchval("SELECT lang FROM users WHERE user_id=$1", user.id)
    except Exception as e:
        logging.warning(f"Не удалось прочитать язык пользователя: {e}")
    if lang not in LANGS:
        lang = _auto_lang(getattr(user, "language_code", None))
    if len(USER_LANG) > 50000:
        USER_LANG.clear()
    USER_LANG[user.id] = lang
    return lang

async def set_user_lang(uid: int, lang: str):
    USER_LANG[uid] = lang
    async with db_pool.acquire() as conn:
        await conn.execute("UPDATE users SET lang=$2 WHERE user_id=$1", uid, lang)

STR = {
"ru": {
    "err": "❌ Ошибка",
    # reply-меню
    "b_search": "🔍 Поиск", "b_random": "🎲 Случайный", "b_top": "🔥 Топ", "b_new": "🆕 Новое",
    "b_fav": "❤️ Избранное", "b_pl": "📋 Список Плейлистов", "b_donate": "💝 Донат", "b_lang": "🌐 Язык",
    "b_hist": "🕘 Недавнее", "b_foryou": "✨ Для тебя", "b_bass": "🔊 Бас", "b_profile": "👤 Профиль",
    "prof_since": "с нами с {d}", "prof_plays": "🎧 Прослушано: <b>{n}</b>",
    "prof_favs": "❤️ Избранное: <b>{f}</b>\n📋 Плейлисты: <b>{p}</b>",
    "prof_top": "🎤 Любимый исполнитель: <b>{a}</b> · {c}",
    "prof_empty": "Пока нет прослушиваний — включи любой трек 🎧",
    "streak_line": "🔥 <b>{n}</b> {d} подряд", "streak_zero": "🔥 Серия не начата — включи трек сегодня",
    "streak_best": "🏆 Рекорд: <b>{b}</b>", "streak_warn": "⏳ Включи трек сегодня, чтобы не потерять серию",
    "rem_msg": "🔥 Твоя серия — <b>{n} {d}</b>, и она скоро погаснет!\n\nВключи любой трек до конца дня, чтобы сохранить её.",
    "rem_btn_play": "🎲 Включить случайный", "rem_btn_off": "🔕 Не напоминать",
    "rem_off_done": "🔕 Напоминания выключены. Включить обратно можно в профиле.",
    "b_winners": "🏆 Победители", "win_title": "🏆 <b>Победители голосований</b> · {tab}", "win_none": "Пока нет победителей в этой вкладке.",
    "win_t_week": "Неделя", "win_t_day": "День", "win_t_bass": "Бас", "win_t_artist": "Артисты",
    "rem_toggle_on": "🔔 Напоминать о серии: вкл", "rem_toggle_off": "🔕 Напоминать о серии: выкл",
    "rem_on_toast": "🔔 Напоминания включены", "rem_off_toast": "🔕 Напоминания выключены",
    "hist_head": "🕘 <b>Недавно слушал</b>", "hist_none": "🕘 Пока пусто — включи любой трек, и он появится здесь.",
    "foryou_head": "✨ <b>Для тебя</b>\n<i>Подборка по твоим прослушиваниям и избранному</i>",
    "foryou_cold": "💡 Послушай несколько треков и добавь любимые в ❤️ — подборка станет точнее. Пока показываю популярное.",
    "foryou_none": "😕 Пока нечего предложить — ты уже слушал всё, что есть.", "foryou_more": "🔄 Другие",
    "bass_head": "🔊 <b>Бас</b> · {mode}", "bass_none": "🔊 Раздел «Бас» пока пуст — скоро здесь появятся треки.",
    "bass_top": "🔥 Топ", "bass_new": "🆕 Новое", "bass_rnd": "🎲 Случайный бас",
    "placeholder": "🔍 Название трека или исполнитель…",
    "b_promo": "📣 Продвижение трека",
    "promo_intro": "📣 <b>Продвижение трека</b>\n\nПришли свой трек, и после проверки я опубликую его в канале с пометкой «Реклама».\nСтоимость: <b>{p} ⭐️</b> — оплата только после одобрения заявки.\n\nПришли аудиофайл. Отмена: /cancel",
    "promo_not_audio": "Пришли именно аудиофайл или /cancel",
    "promo_caption_q": "✍️ Добавь короткую подпись к посту (до 300 символов) или пришли «-», чтобы без подписи.",
    "promo_long": "⚠️ Слишком длинно, максимум 300 символов. Пришли короче или «-».",
    "promo_sent": "✅ Заявка отправлена. Как только её проверят, я напишу тебе.",
    "promo_exists": "⏳ Твоя заявка уже на проверке. Я напишу, когда будет решение.",
    "promo_approved": "✅ Заявка одобрена! Оплати <b>{p} ⭐️</b>, и пост выйдет в канале.",
    "promo_rejected": "❌ К сожалению, заявка на продвижение отклонена.",
    "promo_inv_title": "Продвижение трека", "promo_inv_desc": "Пост с твоим треком в канале с пометкой «Реклама»", "promo_inv_label": "Продвижение",
    "promo_done": "🎉 Оплата получена, пост опубликован в канале!",
    "promo_paid_wait": "✅ Оплата получена. Пост будет опубликован в ближайшее время.",
    "btn_var_bass": "🔊 Бас-версия", "btn_var_norm": "🎵 Обычная версия",
    "menu_updated": "✨ В боте новое: «🏆 Победители» голосований, «👤 Профиль» с серией 🔥 и раздел «🔊 Бас» 🎧",
    # подписка
    "gate_text": "🔒 Доступ к боту только для подписчиков канала <b>{title}</b>.\n\nПодпишись и нажми «Я подписался» — и сразу продолжим.",
    "gate_title": "наш канал", "gate_open": "📢 Открыть канал", "gate_done": "✅ Я подписался",
    "sub_ok_alert": "✅ Подписка подтверждена!",
    "sub_ok_msg": "✅ Подписка подтверждена. Жми /start, чтобы начать пользоваться ботом.",
    "sub_fail": "❌ Подписка не найдена. Подпишись на канал и нажми кнопку ещё раз.",
    "throttle_cb": "⏳ Слишком часто! Подожди немного.",
    "throttle_msg": "⏳ Слишком часто! Подожди пару секунд.",
    # старт
    "friend": "друг",
    "greetings": [
        "👋 Привет, <b>{name}</b>!",
        "🎶 Рад тебя видеть, <b>{name}</b>!",
        "🎧 Здравствуй, <b>{name}</b>! Самое время для музыки.",
        "🔥 О, <b>{name}</b>! Давай найдём что-нибудь крутое.",
        "✨ Привет, <b>{name}</b>! Что послушаем сегодня?",
        "🎵 <b>{name}</b>, добро пожаловать! Музыка уже ждёт.",
    ],
    "tips": [
        "Пиши запрос и по-русски, и латиницей — найдётся и так, и так.",
        "Под каждым треком есть «🎵 Похожие треки» — подборка по исполнителю.",
        "Нажми «➕ В плейлист» под любым треком, чтобы сохранить его в свою подборку.",
        "В избранном есть кнопка «🎲 Случайный из избранного» — для настроения.",
        "В топе можно переключать период: неделя, месяц или всё время.",
        "Хватит и части названия — искать можно по обрывку слова.",
        "В 🆕 Новом лежат самые свежие добавления — загляни, чтобы не пропустить новинки.",
    ],
    "tip_prefix": "💡 <i>Совет: {tip}</i>",
    "help": (
        "🎧 <b>Музыкальный бот</b>\n"
        "Слушай треки из канала прямо в чате.\n\n"
        "━━━━━━━━━━━━━━\n"
        "🎵 <b>Музыка</b>\n"
        "🔍 <b>Поиск</b> — название или исполнитель, по-русски или латиницей\n"
        "🎲 <b>Случайный</b> — удиви меня\n"
        "🔥 <b>Топ</b> — что слушают: неделя, месяц, всё время\n"
        "🆕 <b>Новое</b> — свежие добавления\n\n"
        "✨ <b>Для тебя</b> — подборка по твоему вкусу\n"
        "🔊 <b>Бас</b> — отдельный раздел тяжёлых треков\n\n"
        "👤 <b>Профиль</b> — твоя статистика, плейлисты (до {max_pl}), недавнее, язык и донат\n"
        "❤️ <b>Избранное</b> — любимые треки\n"
        "━━━━━━━━━━━━━━\n\n"
        "Просто напиши запрос в чат — и я найду трек 👇"
    ),
    # язык
    "lang_choose": "🌐 Выбери язык / Choose your language",
    "lang_set": "✅ Язык: Русский",
    # заявки
    "req_closed": "❌ Сбор заявок уже закрыт. Следи за каналом — будет новый пост.",
    "req_prompt": "📝 Напиши <b>одним сообщением</b> исполнителя и название трека, который хочешь следующим.\n\nНапример: <code>Eminem — Mockingbird</code>\n\nОтменить — /cancel",
    "req_empty": "❌ Пусто. Напиши название трека или /cancel",
    "req_lost": "❌ Сессия потеряна. Попробуй снова через пост в канале.",
    "req_closed2": "❌ Сбор заявок уже закрыт.",
    "req_ok": "✅ Заявка принята, спасибо!",
    "req_full": "❌ Лимит заявок в этой сессии исчерпан. Жди следующего поста.",
    "req_user_limit": "❌ Ты уже отправил {n} {word} в этой сессии — это максимум.",
    "req_word_one": "заявку", "req_word_many": "заявки",
    # случайный / поиск
    "rnd_db_empty": "📭 В базе пока нет треков", "rnd_no_match": "📭 Подходящих треков нет", "rnd_none": "❌ Нет треков",
    "search_prompt": "🔍 <b>Поиск</b>\n\nНапиши название трека или имя исполнителя.\nРаботает и по-русски, и латиницей.",
    "nothing_found": "😕 По запросу <b>«{q}»</b> ничего не нашлось.\n\nПопробуй другое написание, часть названия или только имя исполнителя.",
    "sugg_head": "😕 По запросу <b>«{q}»</b> точного совпадения нет.\n\n💡 Возможно, вы имели в виду:",
    "missed_found": "🎉 Ты искал <b>«{q}»</b> — этот трек появился!",
    "search_head": "🔍 <b>«{q}»</b> · найдено {total} · стр. {page}/{pages}",
    "search_pick": "🎧 Выберите песню:",
    "tap_listen": "👇🏼 Нажми на номер, чтобы послушать",
    "nav_back": "◀️ Назад", "nav_next": "Вперёд ▶️",
    "page_of": "Страница {p} из {n}", "page_short": "Стр. {p} из {n}",
    "nf_alert": "❌ Ничего не найдено", "nopage": "❌ Страница не найдена",
    # избранное
    "fav_empty": "❤️ <b>Избранное пусто</b>\n\nНайди трек через 🔍 Поиск или 🎲 Случайный и нажми «❤️ В избранное» — он появится здесь.",
    "fav_head": "❤️ <b>Избранное</b> · {total} тр. · стр. {page}/{pages}",
    "fav_foot": "🎧 Выберите песню",
    "fav_foot_m": "✏️ Нажмите на трек, чтобы убрать его из избранного",
    "manage_on": "✏️ Убрать треки", "manage_off": "✅ Готово",
    "fav_random": "🎲 Случайный из избранного",
    "fav_empty_alert": "❌ Избранное пусто",
    "fav_added": "❤️ Добавлено в избранное", "fav_removed": "💔 Убрано из избранного",
    # плейлисты
    "pl_empty": "📋 <b>«{name}»</b> пока пуст\n\nОткрой любой трек и нажми «➕ В плейлист», чтобы добавить его сюда.",
    "pl_head": "📋 <b>«{name}»</b> · {total} тр. · стр. {page}/{pages}",
    "pl_foot": "🎧 Выберите песню",
    "pl_foot_m": "✏️ Нажмите на трек, чтобы убрать его из плейлиста",
    "pl_random": "🎲 Случайный из плейлиста",
    "pls_new": "➕ Создать плейлист ({c}/{m})", "pls_limit": "⛔ Лимит: {m} плейлистов",
    "pls_head": "📋 <b>Твои плейлисты</b> · {c}/{m}\n\nНажми на плейлист, чтобы открыть, или 🗑, чтобы удалить.",
    "pls_none": "📋 <b>Плейлистов пока нет</b>\n\nСоздай первый — и добавляй в него любимые треки.",
    "pl_ask_name": "✏️ Как назвать плейлист? Напиши название (до 50 символов)",
    "pl_bad_name": "❌ Название должно быть от 1 до 50 символов. Попробуй ещё раз",
    "pl_max": "❌ Максимум {m} плейлистов. Удали один перед созданием нового.",
    "pl_created": "✅ Плейлист <b>«{name}»</b> создан!",
    "pl_deleted": "🗑 Плейлист удалён", "pl_first": "Сначала создай плейлист",
    "pl_which": "📋 <b>В какой плейлист добавить?</b>",
    "pl_added": "✅ Добавлено в плейлист", "pl_removed": "🗑 Убрано из плейлиста",
    "pl_empty_alert": "❌ Плейлист пуст",
    # трек
    "not_found": "❌ Трек не найден",
    "btn_unfav": "💔 Убрать", "btn_fav": "❤️ В избранное", "btn_addpl": "➕ В плейлист", "btn_similar": "🎵 Похожие треки",
    "no_similar": "Похожих треков нет", "similar_head": "🎵 <b>Похожие на «{t}»</b>",
    # топ
    "top_title": "🔥 <b>Топ треков</b> · {p}",
    "top_week_btn": "📅 Неделя", "top_month_btn": "🗓 Месяц", "top_all_btn": "🏆 Всё время",
    "top_week_ttl": "за 7 дней", "top_month_ttl": "за 30 дней", "top_all_ttl": "за всё время",
    "top_total": "📊 Всего прослушиваний {p}: <b>{n}</b>",
    "top_note": "Статистика по неделям только начала копиться — пока показан топ за всё время.",
    "top_none": "📭 За этот период прослушиваний пока нет — послушай пару треков, и они появятся здесь.",
    "refresh": "🔄 Обновить", "refreshed": "🔄 Обновлено", "nochange": "Пока без изменений — новых прослушиваний нет",
    "new_none": "📭 Новых треков пока нет", "new_head": "🆕 <b>Новинки</b>",
    # отмена / донат
    "cancelled": "❌ Отменено", "nothing_cancel": "Нечего отменять",
    "don_start": "💝 <b>Поддержать бота</b>\n\nСпасибо, что хочешь помочь! 🙏\nВведи сумму в Telegram Stars ⭐️ (от {a} до {b}).\n\nДля отмены: /cancel",
    "don_nan": "❌ Введи целое число звёзд, например: <code>50</code>",
    "don_range": "❌ Сумма должна быть от {a} до {b} ⭐️",
    "don_title": "Поддержка бота", "don_desc": "Донат {n} ⭐️ на развитие бота", "don_label": "Донат {n} ⭐️",
    "don_fail": "❌ Не удалось создать счёт. Попробуй позже.",
    "don_thanks": "💖 <b>Спасибо за поддержку!</b>\n\nТы задонатил <b>{n} ⭐️</b>. Это очень помогает!",
    # голосование
    "v_closed": "❌ Голосование уже закрыто", "v_same": "Ты уже голосовал за этот трек",
    "v_already": "Ты уже проголосовал в этом голосовании", "v_ok": "✅ Голос за «{name}» засчитан!", "v_track": "трек",
    # inline
    "inl_sub": "🔒 Только для подписчиков — открыть бота", "inl_more": "🎧 Больше музыки в боте",
    "inl_none": "😕 Ничего не нашлось — открыть бота",
},
"en": {
    "err": "❌ Error",
    "b_search": "🔍 Search", "b_random": "🎲 Random", "b_top": "🔥 Top", "b_new": "🆕 New",
    "b_fav": "❤️ Favorites", "b_pl": "📋 Playlists", "b_donate": "💝 Donate", "b_lang": "🌐 Language",
    "b_hist": "🕘 Recent", "b_foryou": "✨ For you", "b_bass": "🔊 Bass", "b_profile": "👤 Profile",
    "prof_since": "with us since {d}", "prof_plays": "🎧 Played: <b>{n}</b>",
    "prof_favs": "❤️ Favorites: <b>{f}</b>\n📋 Playlists: <b>{p}</b>",
    "prof_top": "🎤 Favorite artist: <b>{a}</b> · {c}",
    "prof_empty": "No plays yet — start any track 🎧",
    "streak_line": "🔥 <b>{n}</b> {d} in a row", "streak_zero": "🔥 No streak yet — play a track today",
    "streak_best": "🏆 Best: <b>{b}</b>", "streak_warn": "⏳ Play a track today to keep your streak",
    "rem_msg": "🔥 Your streak is <b>{n} {d}</b> and it's about to go out!\n\nPlay any track before the day ends to keep it.",
    "rem_btn_play": "🎲 Play a random one", "rem_btn_off": "🔕 Stop reminders",
    "rem_off_done": "🔕 Reminders are off. You can turn them back on in your profile.",
    "b_winners": "🏆 Winners", "win_title": "🏆 <b>Vote winners</b> · {tab}", "win_none": "No winners in this tab yet.",
    "win_t_week": "Week", "win_t_day": "Day", "win_t_bass": "Bass", "win_t_artist": "Artists",
    "rem_toggle_on": "🔔 Streak reminders: on", "rem_toggle_off": "🔕 Streak reminders: off",
    "rem_on_toast": "🔔 Reminders on", "rem_off_toast": "🔕 Reminders off",
    "hist_head": "🕘 <b>Recently played</b>", "hist_none": "🕘 Nothing yet — play any track and it will show up here.",
    "foryou_head": "✨ <b>For you</b>\n<i>Picked from your listening and favorites</i>",
    "foryou_cold": "💡 Listen to a few tracks and add favorites with ❤️ — picks get more accurate. Showing popular tracks for now.",
    "foryou_none": "😕 Nothing to suggest yet — you've already played everything.", "foryou_more": "🔄 Others",
    "bass_head": "🔊 <b>Bass</b> · {mode}", "bass_none": "🔊 The Bass section is empty for now — tracks are coming soon.",
    "bass_top": "🔥 Top", "bass_new": "🆕 New", "bass_rnd": "🎲 Random bass",
    "placeholder": "🔍 Track title or artist…",
    "b_promo": "📣 Promote a track",
    "promo_intro": "📣 <b>Track promotion</b>\n\nSend your track and, after a quick review, I'll publish it in the channel marked “Ad”.\nPrice: <b>{p} ⭐️</b> — you pay only after your request is approved.\n\nSend an audio file. Cancel: /cancel",
    "promo_not_audio": "Please send an audio file or /cancel",
    "promo_caption_q": "✍️ Add a short caption for the post (up to 300 characters) or send “-” for none.",
    "promo_long": "⚠️ Too long, 300 characters max. Send a shorter one or “-”.",
    "promo_sent": "✅ Request sent. I'll message you once it's reviewed.",
    "promo_exists": "⏳ Your request is already being reviewed. I'll message you when there's a decision.",
    "promo_approved": "✅ Request approved! Pay <b>{p} ⭐️</b> and the post goes live in the channel.",
    "promo_rejected": "❌ Sorry, your promotion request was declined.",
    "promo_inv_title": "Track promotion", "promo_inv_desc": "A post with your track in the channel marked “Ad”", "promo_inv_label": "Promotion",
    "promo_done": "🎉 Payment received, the post is live in the channel!",
    "promo_paid_wait": "✅ Payment received. The post will be published shortly.",
    "btn_var_bass": "🔊 Bass version", "btn_var_norm": "🎵 Regular version",
    "menu_updated": "✨ New in the bot: “🏆 Winners” of the votes, “👤 Profile” with a streak 🔥 and a “🔊 Bass” section 🎧",
    "gate_text": "🔒 The bot is only for subscribers of the channel <b>{title}</b>.\n\nSubscribe and tap “I subscribed” — and we'll continue right away.",
    "gate_title": "our channel", "gate_open": "📢 Open channel", "gate_done": "✅ I subscribed",
    "sub_ok_alert": "✅ Subscription confirmed!",
    "sub_ok_msg": "✅ Subscription confirmed. Press /start to begin using the bot.",
    "sub_fail": "❌ Subscription not found. Subscribe to the channel and tap the button again.",
    "throttle_cb": "⏳ Too fast! Please wait a moment.",
    "throttle_msg": "⏳ Too fast! Please wait a couple of seconds.",
    "friend": "friend",
    "greetings": [
        "👋 Hi, <b>{name}</b>!",
        "🎶 Great to see you, <b>{name}</b>!",
        "🎧 Hello, <b>{name}</b>! Perfect time for some music.",
        "🔥 Hey <b>{name}</b>! Let's find something cool.",
        "✨ Hi, <b>{name}</b>! What shall we listen to today?",
        "🎵 <b>{name}</b>, welcome! The music is already waiting.",
    ],
    "tips": [
        "Search works with Cyrillic and Latin letters — type it either way.",
        "Under every track there's “🎵 Similar tracks” — a selection by the same artist.",
        "Tap “➕ Add to playlist” under any track to save it to your own collection.",
        "Favorites has a “🎲 Random from favorites” button — for when you're in the mood.",
        "In Top you can switch the period: week, month or all time.",
        "Part of a title is enough — you can search by a fragment of a word.",
        "🆕 New has the latest additions — check it so you don't miss new tracks.",
    ],
    "tip_prefix": "💡 <i>Tip: {tip}</i>",
    "help": (
        "🎧 <b>Music bot</b>\n"
        "Listen to the channel's tracks right in the chat.\n\n"
        "━━━━━━━━━━━━━━\n"
        "🎵 <b>Music</b>\n"
        "🔍 <b>Search</b> — title or artist, in Cyrillic or Latin letters\n"
        "🎲 <b>Random</b> — surprise me\n"
        "🔥 <b>Top</b> — what people listen to: week, month, all time\n"
        "🆕 <b>New</b> — latest additions\n\n"
        "✨ <b>For you</b> — picks based on your taste\n"
        "🔊 <b>Bass</b> — a separate section of heavy tracks\n\n"
        "👤 <b>Profile</b> — your stats, playlists (up to {max_pl}), recent, language and donate\n"
        "❤️ <b>Favorites</b> — your favorite tracks\n"
        "━━━━━━━━━━━━━━\n\n"
        "Just type a query in the chat and I'll find the track 👇"
    ),
    "lang_choose": "🌐 Выбери язык / Choose your language",
    "lang_set": "✅ Language: English",
    "req_closed": "❌ Requests are closed. Watch the channel — a new post will come.",
    "req_prompt": "📝 Write the artist and the title of the track you want next <b>in one message</b>.\n\nFor example: <code>Eminem — Mockingbird</code>\n\nCancel — /cancel",
    "req_empty": "❌ Empty. Write a track title or /cancel",
    "req_lost": "❌ Session lost. Try again via the channel post.",
    "req_closed2": "❌ Requests are already closed.",
    "req_ok": "✅ Request received, thank you!",
    "req_full": "❌ The request limit for this session is reached. Wait for the next post.",
    "req_user_limit": "❌ You've already sent {n} request(s) in this session — that's the maximum.",
    "req_word_one": "request", "req_word_many": "requests",
    "rnd_db_empty": "📭 No tracks in the database yet", "rnd_no_match": "📭 No matching tracks", "rnd_none": "❌ No tracks",
    "search_prompt": "🔍 <b>Search</b>\n\nType a track title or an artist name.\nWorks with Cyrillic and Latin letters.",
    "nothing_found": "😕 Nothing found for <b>“{q}”</b>.\n\nTry a different spelling, part of the title or just the artist name.",
    "sugg_head": "😕 No exact match for <b>“{q}”</b>.\n\n💡 Did you mean:",
    "missed_found": "🎉 You were looking for <b>“{q}”</b> — this track has just been added!",
    "search_head": "🔍 <b>“{q}”</b> · found {total} · page {page}/{pages}",
    "search_pick": "🎧 Pick a song:",
    "tap_listen": "👇🏼 Tap a number to listen",
    "nav_back": "◀️ Back", "nav_next": "Next ▶️",
    "page_of": "Page {p} of {n}", "page_short": "Page {p} of {n}",
    "nf_alert": "❌ Nothing found", "nopage": "❌ Page not found",
    "fav_empty": "❤️ <b>Favorites is empty</b>\n\nFind a track via 🔍 Search or 🎲 Random and tap “❤️ Add to favorites” — it will appear here.",
    "fav_head": "❤️ <b>Favorites</b> · {total} tracks · page {page}/{pages}",
    "fav_foot": "🎧 Pick a song",
    "fav_foot_m": "✏️ Tap a track to remove it from favorites",
    "manage_on": "✏️ Remove tracks", "manage_off": "✅ Done",
    "fav_random": "🎲 Random from favorites",
    "fav_empty_alert": "❌ Favorites is empty",
    "fav_added": "❤️ Added to favorites", "fav_removed": "💔 Removed from favorites",
    "pl_empty": "📋 <b>“{name}”</b> is empty\n\nOpen any track and tap “➕ Add to playlist” to add it here.",
    "pl_head": "📋 <b>“{name}”</b> · {total} tracks · page {page}/{pages}",
    "pl_foot": "🎧 Pick a song",
    "pl_foot_m": "✏️ Tap a track to remove it from the playlist",
    "pl_random": "🎲 Random from playlist",
    "pls_new": "➕ Create playlist ({c}/{m})", "pls_limit": "⛔ Limit: {m} playlists",
    "pls_head": "📋 <b>Your playlists</b> · {c}/{m}\n\nTap a playlist to open it, or 🗑 to delete it.",
    "pls_none": "📋 <b>No playlists yet</b>\n\nCreate your first one and add your favorite tracks.",
    "pl_ask_name": "✏️ What should the playlist be called? Type a name (up to 50 characters)",
    "pl_bad_name": "❌ The name must be 1–50 characters. Try again",
    "pl_max": "❌ Maximum {m} playlists. Delete one before creating a new one.",
    "pl_created": "✅ Playlist <b>“{name}”</b> created!",
    "pl_deleted": "🗑 Playlist deleted", "pl_first": "Create a playlist first",
    "pl_which": "📋 <b>Which playlist to add to?</b>",
    "pl_added": "✅ Added to playlist", "pl_removed": "🗑 Removed from playlist",
    "pl_empty_alert": "❌ Playlist is empty",
    "not_found": "❌ Track not found",
    "btn_unfav": "💔 Remove", "btn_fav": "❤️ Add to favorites", "btn_addpl": "➕ Add to playlist", "btn_similar": "🎵 Similar tracks",
    "no_similar": "No similar tracks", "similar_head": "🎵 <b>Similar to “{t}”</b>",
    "top_title": "🔥 <b>Top tracks</b> · {p}",
    "top_week_btn": "📅 Week", "top_month_btn": "🗓 Month", "top_all_btn": "🏆 All time",
    "top_week_ttl": "last 7 days", "top_month_ttl": "last 30 days", "top_all_ttl": "all time",
    "top_total": "📊 Total plays, {p}: <b>{n}</b>",
    "top_note": "Weekly stats have only just started — showing the all-time top for now.",
    "top_none": "📭 No plays for this period yet — listen to a few tracks and they'll show up here.",
    "refresh": "🔄 Refresh", "refreshed": "🔄 Updated", "nochange": "No changes yet — no new plays",
    "new_none": "📭 No new tracks yet", "new_head": "🆕 <b>New releases</b>",
    "cancelled": "❌ Cancelled", "nothing_cancel": "Nothing to cancel",
    "don_start": "💝 <b>Support the bot</b>\n\nThanks for wanting to help! 🙏\nEnter an amount in Telegram Stars ⭐️ ({a} to {b}).\n\nTo cancel: /cancel",
    "don_nan": "❌ Enter a whole number of stars, e.g. <code>50</code>",
    "don_range": "❌ The amount must be from {a} to {b} ⭐️",
    "don_title": "Support the bot", "don_desc": "Donation of {n} ⭐️ for the bot's development", "don_label": "Donation {n} ⭐️",
    "don_fail": "❌ Couldn't create the invoice. Try again later.",
    "don_thanks": "💖 <b>Thank you for your support!</b>\n\nYou donated <b>{n} ⭐️</b>. It helps a lot!",
    "v_closed": "❌ Voting is already closed", "v_same": "You've already voted for this track",
    "v_already": "You've already voted in this poll", "v_ok": "✅ Your vote for “{name}” is counted!", "v_track": "track",
    "inl_sub": "🔒 Subscribers only — open the bot", "inl_more": "🎧 More music in the bot",
    "inl_none": "😕 Nothing found — open the bot",
},
}

def tr(uid, key, **kw):
    """Текст на языке пользователя. uid — id пользователя или код языка ('ru'/'en')."""
    lang = uid if uid in LANGS else L(uid)
    val = STR[lang].get(key)
    if val is None:
        val = STR["ru"][key]
    return val.format(**kw) if kw else val

def btn_all(key) -> set:
    """Подписи кнопки на всех языках — чтобы обработчик ловил любую."""
    return {STR[l][key] for l in LANGS}

class RegisterUserMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        user = None
        if isinstance(event, types.Message) and event.from_user:
            user = event.from_user
        elif isinstance(event, types.CallbackQuery) and event.from_user:
            user = event.from_user
        ver = None
        if user and not user.is_bot:
            ver = await register_user(user)
            await get_lang(user)
        result = await handler(event, data)
        return result

# --- ГЕЙТ ПОДПИСКИ НА КАНАЛ ---
SUB_CACHE: dict[int, tuple[bool, float]] = {}
# Положительный результат не кешируем: после выхода из канала доступ
# должен закрываться при следующем действии пользователя.
SUB_CACHE_TTL_OK = 0.0
SUB_CACHE_TTL_FAIL = 30.0
CHANNEL_INFO_CACHE: dict = {"url": None, "title": None, "fetched_at": 0.0}
CHANNEL_INFO_TTL = 3600.0
SUB_GATE_BYPASS_CALLBACKS = {"check_sub"}

async def get_channel_info() -> tuple[str | None, str | None]:
    """Возвращает (url, title) канала. Кеширует на час."""
    now = asyncio.get_event_loop().time()
    if (CHANNEL_INFO_CACHE["url"] or CHANNEL_INFO_CACHE["title"]) and \
            now - CHANNEL_INFO_CACHE["fetched_at"] < CHANNEL_INFO_TTL:
        return CHANNEL_INFO_CACHE["url"], CHANNEL_INFO_CACHE["title"]
    cid = get_channel_id()
    if not cid:
        return None, None
    url = None
    title = None
    try:
        chat = await bot.get_chat(cid)
        title = chat.title or None
        if chat.username:
            url = f"https://t.me/{chat.username}"
        else:
            url = chat.invite_link
            if not url:
                try:
                    url = await bot.export_chat_invite_link(cid)
                except Exception as e:
                    logging.warning(f"Не удалось создать invite-ссылку канала: {e}")
    except Exception as e:
        logging.warning(f"Не удалось получить инфо канала: {e}")
    CHANNEL_INFO_CACHE["url"] = url
    CHANNEL_INFO_CACHE["title"] = title
    CHANNEL_INFO_CACHE["fetched_at"] = now
    return url, title

async def is_subscribed(user_id: int) -> bool:
    """Проверка подписки на CHANNEL_ID без кеша успешного результата."""
    if user_id == ADMIN_ID:
        return True
    cid = get_channel_id()
    if not cid:
        logging.error("Проверка подписки невозможна: CHANNEL_ID не задан или некорректен")
        return False
    now = asyncio.get_event_loop().time()
    cached = SUB_CACHE.get(user_id)
    if cached:
        ok, ts = cached
        ttl = SUB_CACHE_TTL_OK if ok else SUB_CACHE_TTL_FAIL
        if ttl > 0 and now - ts < ttl:
            return ok
    try:
        member = await bot.get_chat_member(cid, user_id)
        status = getattr(member, "status", None)
        if status in ("creator", "administrator", "member"):
            ok = True
        elif status == "restricted":
            ok = bool(getattr(member, "is_member", False))
        else:
            ok = False
    except Exception as e:
        logging.warning(f"Не удалось проверить подписку user={user_id}: {e}")
        # Не пропускаем пользователя при недоступном/неверно настроенном канале.
        # Иначе проверка подписки фактически отключается.
        return False
    if ok:
        SUB_CACHE.pop(user_id, None)
    else:
        SUB_CACHE[user_id] = (ok, now)
    return ok

def _build_sub_gate_kb(channel_url: str | None, lang: str = "ru") -> InlineKeyboardMarkup:
    rows = []
    if channel_url:
        rows.append([InlineKeyboardButton(text=tr(lang, "gate_open"), url=channel_url)])
    rows.append([InlineKeyboardButton(text=tr(lang, "gate_done"), callback_data="check_sub")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

async def send_sub_gate(event):
    url, title = await get_channel_info()
    ev_user = getattr(event, "from_user", None)
    lang = await get_lang(ev_user) if ev_user else "ru"
    title_html = html.escape(title) if title else tr(lang, "gate_title")
    text = tr(lang, "gate_text", title=title_html)
    kb = _build_sub_gate_kb(url, lang)
    if isinstance(event, types.CallbackQuery):
        try:
            await event.answer()
        except Exception:
            pass
        msg = event.message
        if msg:
            try:
                await msg.answer(text, parse_mode="HTML", reply_markup=kb)
                return
            except Exception:
                pass
    if isinstance(event, types.Message):
        try:
            await event.answer(text, parse_mode="HTML", reply_markup=kb)
        except Exception as e:
            logging.warning(f"Не удалось отправить sub-gate: {e}")

class SubscriptionMiddleware(BaseMiddleware):
    """Пускает в личку с ботом только подписчиков канала.
    Админа, ботов, а также апдейты из групп/каналов/обсуждалок пропускает без проверки."""
    async def __call__(self, handler, event, data):
        user = getattr(event, 'from_user', None)
        if not user or user.is_bot or user.id == ADMIN_ID:
            return await handler(event, data)
        # Определяем чат события
        chat = None
        if isinstance(event, types.Message):
            chat = event.chat
        elif isinstance(event, types.CallbackQuery) and event.message:
            chat = event.message.chat
        # Гейтим только личку с ботом — комментарии в обсуждалке и события каналов пропускаем
        if chat is not None and chat.type != "private":
            return await handler(event, data)
        # Кнопка "Я подписался" должна доходить до своего обработчика
        if isinstance(event, types.CallbackQuery) and event.data in SUB_GATE_BYPASS_CALLBACKS:
            return await handler(event, data)
        # PreCheckoutQuery и прочие апдейты без явного chat — не гейтим
        if chat is None and not isinstance(event, types.Message):
            return await handler(event, data)
        if await is_subscribed(user.id):
            return await handler(event, data)
        await send_sub_gate(event)
        return None

CHANNEL_MEMBER_STATUSES = {"creator", "administrator", "member", "restricted"}

@dp.my_chat_member()
async def bot_chat_status(update: types.ChatMemberUpdated):
    """Telegram сам сообщает, когда человек блокирует бота или разблокирует его — обновляем is_active сразу."""
    try:
        if update.chat.type != "private":
            return
        st = getattr(update.new_chat_member, "status", "")
        if st in ("kicked", "left"):
            val = False
        elif st == "member":
            val = True
        else:
            return
        async with db_pool.acquire() as conn:
            await conn.execute("UPDATE users SET is_active=$2 WHERE user_id=$1", update.chat.id, val)
    except Exception as e:
        logging.warning(f"bot_chat_status: {e}")

@dp.chat_member()
async def channel_member_update(update: types.ChatMemberUpdated):
    """Блокирует пользователя в канале, если он вышел из него."""
    channel_id = get_channel_id()
    if not channel_id or update.chat.id != channel_id:
        return

    old_status = getattr(update.old_chat_member, "status", "")
    new_status = getattr(update.new_chat_member, "status", "")
    user = update.new_chat_member.user
    was_member = (
        old_status in CHANNEL_MEMBER_STATUSES
        or (
            old_status == "restricted"
            and bool(getattr(update.old_chat_member, "is_member", False))
        )
    )
    left_channel = new_status in {"left", "kicked"}

    if not was_member or not left_channel or user.id == ADMIN_ID:
        return

    SUB_CACHE.pop(user.id, None)
    try:
        await bot.ban_chat_member(chat_id=channel_id, user_id=user.id)
        logging.info(
            "Пользователь %s автоматически заблокирован после выхода из канала %s",
            user.id,
            channel_id,
        )
    except Exception as e:
        logging.error(
            "Не удалось автоматически заблокировать user=%s в channel=%s: %s",
            user.id,
            channel_id,
            e,
        )

class ThrottleMiddleware(BaseMiddleware):
    """Антиспам: ограничивает частоту действий пользователя.
    По умолчанию: не больше RATE_LIMIT_HITS событий за RATE_LIMIT_WINDOW секунд."""
    RATE_LIMIT_HITS = 8
    RATE_LIMIT_WINDOW = 5.0
    WARN_COOLDOWN = 15.0

    def __init__(self):
        self._hits: dict[int, list[float]] = {}
        self._last_warn: dict[int, float] = {}

    async def __call__(self, handler, event, data):
        user = getattr(event, 'from_user', None)
        if not user or user.is_bot or user.id == ADMIN_ID:
            return await handler(event, data)
        now = asyncio.get_event_loop().time()
        hits = self._hits.setdefault(user.id, [])
        cutoff = now - self.RATE_LIMIT_WINDOW
        hits[:] = [t for t in hits if t > cutoff]
        hits.append(now)
        if len(hits) > self.RATE_LIMIT_HITS:
            last_warn = self._last_warn.get(user.id, 0)
            if now - last_warn > self.WARN_COOLDOWN:
                self._last_warn[user.id] = now
                try:
                    if isinstance(event, types.CallbackQuery):
                        await event.answer(tr(lang_of(user), "throttle_cb"), show_alert=False)
                    elif isinstance(event, types.Message):
                        await event.answer(tr(lang_of(user), "throttle_msg"))
                except Exception:
                    pass
            return None
        return await handler(event, data)

async def init_db():
    pool = await get_db()
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS tracks (
                id SERIAL PRIMARY KEY,
                title TEXT NOT NULL,
                artist TEXT,
                file_id TEXT UNIQUE NOT NULL,
                plays INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS favorites (
                user_id BIGINT NOT NULL,
                track_id INTEGER NOT NULL,
                added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY(user_id, track_id),
                FOREIGN KEY(track_id) REFERENCES tracks(id) ON DELETE CASCADE
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS playlists (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                name TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS playlist_tracks (
                playlist_id INTEGER NOT NULL,
                track_id INTEGER NOT NULL,
                added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY(playlist_id, track_id),
                FOREIGN KEY(playlist_id) REFERENCES playlists(id) ON DELETE CASCADE,
                FOREIGN KEY(track_id) REFERENCES tracks(id) ON DELETE CASCADE
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vote_sessions (
                id SERIAL PRIMARY KEY,
                vote_type TEXT NOT NULL,
                period TEXT NOT NULL,
                channel_message_id BIGINT,
                channel_chat_id BIGINT,
                status TEXT DEFAULT 'active',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(vote_type, period)
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vote_candidates (
                session_id INTEGER NOT NULL,
                track_id INTEGER NOT NULL,
                PRIMARY KEY(session_id, track_id),
                FOREIGN KEY(session_id) REFERENCES vote_sessions(id) ON DELETE CASCADE,
                FOREIGN KEY(track_id) REFERENCES tracks(id) ON DELETE CASCADE
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS votes (
                id SERIAL PRIMARY KEY,
                session_id INTEGER NOT NULL,
                track_id INTEGER NOT NULL,
                user_id BIGINT NOT NULL,
                voted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(session_id, user_id),
                FOREIGN KEY(session_id) REFERENCES vote_sessions(id) ON DELETE CASCADE,
                FOREIGN KEY(track_id) REFERENCES tracks(id) ON DELETE CASCADE
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                first_name TEXT,
                last_name TEXT,
                is_active BOOLEAN DEFAULT TRUE,
                joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS lang TEXT")
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS menu_ver INTEGER DEFAULT 0")
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS streak_remind BOOLEAN DEFAULT TRUE")
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS streak_reminded_on DATE")
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS request_sessions (
                id SERIAL PRIMARY KEY,
                channel_chat_id BIGINT,
                channel_message_id BIGINT,
                discussion_chat_id BIGINT,
                discussion_thread_id BIGINT,
                title TEXT,
                status TEXT DEFAULT 'active',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS track_requests (
                id SERIAL PRIMARY KEY,
                session_id INTEGER NOT NULL,
                user_id BIGINT,
                username TEXT,
                full_name TEXT,
                text TEXT NOT NULL,
                discussion_message_id BIGINT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(session_id) REFERENCES request_sessions(id) ON DELETE CASCADE
            )
        """)
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_req_sessions_active "
            "ON request_sessions (status, created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_req_sessions_thread "
            "ON request_sessions (discussion_chat_id, discussion_thread_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_track_requests_session "
            "ON track_requests (session_id, created_at DESC)"
        )
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS bot_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS star_orders (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                username TEXT,
                full_name TEXT,
                amount_stars INTEGER NOT NULL,
                price_total NUMERIC(12,2) NOT NULL,
                status TEXT DEFAULT 'pending',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_star_orders_status "
            "ON star_orders (status, created_at DESC)"
        )
        await conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tracks_title_trgm ON tracks USING GIN (title gin_trgm_ops)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tracks_artist_trgm ON tracks USING GIN (artist gin_trgm_ops)"
        )
        # Столбец для быстрого поиска (нужен PostgreSQL 12+). Если не получилось, поиск работает и без него.
        global HAY_SQL
        try:
            await conn.execute(
                f"ALTER TABLE tracks ADD COLUMN IF NOT EXISTS search_text text GENERATED ALWAYS AS ({_HAY_EXPR}) STORED"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_tracks_search_trgm ON tracks USING GIN (search_text gin_trgm_ops)"
            )
            HAY_SQL = "search_text"
            logging.info("✅ Быстрый поиск: столбец search_text")
        except Exception as e:
            HAY_SQL = _HAY_EXPR
            logging.warning(f"Быстрый поиск недоступен, считаем на лету: {e}")
        await conn.execute("ALTER TABLE tracks ADD COLUMN IF NOT EXISTS is_bass BOOLEAN DEFAULT FALSE")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_tracks_bass ON tracks (id) WHERE is_bass")
        await conn.execute(
            "ALTER TABLE vote_sessions ADD COLUMN IF NOT EXISTS closes_at TIMESTAMP"
        )
        await conn.execute("ALTER TABLE vote_sessions ADD COLUMN IF NOT EXISTS closed_at TIMESTAMP")
        await conn.execute(
            "ALTER TABLE tracks ADD COLUMN IF NOT EXISTS created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tracks_plays ON tracks (plays DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tracks_created_at ON tracks (created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tracks_artist ON tracks (artist)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_favorites_user ON favorites (user_id, added_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_playlist_tracks_pl ON playlist_tracks (playlist_id, added_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_votes_session ON votes (session_id, user_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_vote_sessions_active ON vote_sessions (status, vote_type, created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_users_active ON users (is_active) WHERE is_active = TRUE"
        )
        # Журнал прослушиваний: нужен для топа за неделю/месяц (tracks.plays хранит только сумму за всё время)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS track_plays (
                id BIGSERIAL PRIMARY KEY,
                track_id INTEGER NOT NULL,
                user_id BIGINT,
                played_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(track_id) REFERENCES tracks(id) ON DELETE CASCADE
            )
        """)
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_track_plays_time ON track_plays (played_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_track_plays_track ON track_plays (track_id, played_at DESC)"
        )
        # Поисковые запросы, по которым ничего не нашлось (команда /missed для админа)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS missed_searches (
                id BIGSERIAL PRIMARY KEY,
                query TEXT NOT NULL,
                user_id BIGINT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await conn.execute("ALTER TABLE missed_searches ADD COLUMN IF NOT EXISTS suggested BOOLEAN DEFAULT FALSE")
        await conn.execute("ALTER TABLE missed_searches ADD COLUMN IF NOT EXISTS notified BOOLEAN DEFAULT FALSE")
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_missed_searches_time ON missed_searches (created_at DESC)"
        )
        logging.info("✅ База данных инициализирована")

# --- СОСТОЯНИЯ ---
class PlaylistForm(StatesGroup):
    waiting_name = State()

class BroadcastForm(StatesGroup):
    waiting_text = State()

class PromoForm(StatesGroup):
    waiting_audio = State()
    waiting_caption = State()

class DonateForm(StatesGroup):
    waiting_amount = State()

class RequestForm(StatesGroup):
    waiting_text = State()

class BuyStarsForm(StatesGroup):
    waiting_amount = State()

class ReqDraftForm(StatesGroup):
    waiting_text = State()

class MgReplaceForm(StatesGroup):
    waiting_audio = State()

class MissedLinkForm(StatesGroup):
    waiting_query = State()

class VoteDraftForm(StatesGroup):
    waiting_query = State()
    waiting_hours = State()

BOT_USERNAME = ""

# --- КОНСТАНТЫ ---
PAGE_SIZE = 10
FAV_PAGE_SIZE = 5
PL_TRACK_PAGE_SIZE = 5
MAX_PLAYLISTS = 5

# --- КЛАВИАТУРЫ ---
def get_menu(uid) -> ReplyKeyboardMarkup:
    """Главное меню на языке пользователя (uid — id или код языка)."""
    t = lambda k: KeyboardButton(text=tr(uid, k))
    return ReplyKeyboardMarkup(keyboard=[
        [t("b_search"), t("b_random")],
        [t("b_top"), t("b_new")],
        [t("b_foryou"), t("b_bass")],
        [t("b_profile"), t("b_winners")],
    ], resize_keyboard=True, input_field_placeholder=tr(uid, "placeholder"))

menu = get_menu("ru")

def clean_artist(a):
    """Ник вместо исполнителя (например «@channel», даже с пробелами/невидимыми символами спереди) не считаем исполнителем."""
    a = a or ""
    if "@" in a and not re.sub(r"\b(?:via|by|from|от)\b|[\W_]+", "", re.sub(r"@\w+", "", a), flags=re.I):
        return ""
    return "" if re.sub(r"^[^\w@]+", "", a).startswith("@") else a


_TITLE_ARTIST_RE = re.compile(r"^(.+?)\s+[–—-]\s+")

def real_artist(artist, title) -> str:
    """Исполнитель трека. Если в поле «исполнитель» ник канала/Unknown/пусто — берём из названия («Artist – Title»)."""
    a = clean_artist(artist).strip()
    if a and a.lower() != "unknown":
        return a
    m = _TITLE_ARTIST_RE.match(title or "")
    return m.group(1).strip() if m else ""

def sql_real_artist(alias: str) -> str:
    """То же в SQL (в нижнем регистре); alias — псевдоним таблицы tracks."""
    a, t = f"{alias}.artist", f"{alias}.title"
    return (f"lower(btrim(CASE WHEN {a} IS NULL OR {a} LIKE '@%' OR lower({a}) IN ('unknown', '') "
            f"THEN COALESCE(substring({t} from '^(.+?)\\s+[–—-]\\s+'), '') ELSE {a} END))")

def format_track(a, t):
    return f"{a} — {t}" if clean_artist(a) else t

DIGITS = ["1️⃣","2️⃣","3️⃣","4️⃣","5️⃣","6️⃣","7️⃣","8️⃣","9️⃣","🔟"]

async def log_play(conn, track_id: int, user_id):
    """Считает прослушивание: общий счётчик + запись в журнал (для топа по периодам).
    Сбой журнала не должен ломать воспроизведение."""
    # COALESCE: если в старой базе у трека plays = NULL, обычный plays+1 так и остался бы NULL
    await conn.execute("UPDATE tracks SET plays=COALESCE(plays,0)+1 WHERE id=$1", track_id)
    try:
        await conn.execute(
            "INSERT INTO track_plays (track_id, user_id) VALUES ($1, $2)", track_id, user_id
        )
    except Exception as e:
        logging.warning(f"Не удалось записать прослушивание в журнал: {e}")

def track_line(i, artist, title, extra=""):
    """Двухстрочный блок трека: номер-эмодзи (совпадает с кнопкой), название, исполнитель."""
    a = clean_artist(artist)
    if a == "Unknown":
        a = ""
    marker = DIGITS[i] if i < len(DIGITS) else f"{i + 1}."
    text = f"{marker} <b>{html.escape(title)}</b>"
    sub = " · ".join(x for x in (html.escape(a) if a else "", extra) if x)
    if sub:
        text += f"\n      └ {sub}"
    return text

def num_buttons(ids):
    b = [InlineKeyboardButton(text=DIGITS[i], callback_data=f"track_{tid}") for i, tid in enumerate(ids)]
    return [b[i:i+5] for i in range(0, len(b), 5)]

def _vn(col: str) -> str:
    """SQL: название без скобок, слов bass/boosted/бас и всего кроме букв и цифр — для поиска второй версии трека."""
    return (f"regexp_replace(regexp_replace(regexp_replace(lower({col}), '[\\(\\[][^\\)\\]]*[\\)\\]]', '', 'g'), "
            f"'(bass|boosted|басс?)', '', 'g'), '[^a-z0-9а-яё]', '', 'g')")

def _va(col: str) -> str:
    """SQL: исполнитель для сравнения версий ('' если это ник или Unknown)."""
    return (f"CASE WHEN {col} IS NULL OR {col} LIKE '@%' OR lower({col}) IN ('unknown', '') THEN '' "
            f"ELSE regexp_replace(lower({col}), '[^a-z0-9а-яё]', '', 'g') END")

async def _other_version(conn, tid):
    """Вторая версия того же трека (обычная ↔ бас). Возвращает (id, is_bass_у_найденного) или None."""
    return await conn.fetchrow(f"""
        SELECT o.id, COALESCE(o.is_bass, FALSE) AS is_bass
        FROM tracks c JOIN tracks o
          ON COALESCE(o.is_bass, FALSE) <> COALESCE(c.is_bass, FALSE) AND o.id <> c.id
         AND {_vn('o.title')} = {_vn('c.title')} AND {_vn('c.title')} <> ''
         AND ({_va('o.artist')} = {_va('c.artist')} OR {_va('o.artist')} = '' OR {_va('c.artist')} = '')
        WHERE c.id = $1 ORDER BY o.id LIMIT 1""", tid)

async def track_keyboard(tid, uid):
    pool = await get_db()
    other = None
    async with pool.acquire() as conn:
        result = await conn.fetchval("SELECT 1 FROM favorites WHERE user_id=$1 AND track_id=$2", uid, tid)
        inf = result is not None
        try:
            other = await _other_version(conn, tid)
        except Exception as e:
            logging.warning(f"_other_version: {e}")
    btn = InlineKeyboardButton(
        text=tr(uid, "btn_unfav") if inf else tr(uid, "btn_fav"),
        callback_data=f"unfav_{tid}" if inf else f"fav_{tid}"
    )
    rows = [
        [btn, InlineKeyboardButton(text=tr(uid, "btn_addpl"), callback_data=f"topl_{tid}")],
        [InlineKeyboardButton(text=tr(uid, "btn_similar"), callback_data=f"rec_{tid}")]
    ]
    if other:
        rows.insert(0, [InlineKeyboardButton(
            text=tr(uid, "btn_var_bass" if other['is_bass'] else "btn_var_norm"),
            callback_data=f"var_{other['id']}")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

# --- ПОИСК И ТРАНСЛИТЕРАЦИЯ ---
CYR_LAT = {
    'а':'a','б':'b','в':'v','г':'g','д':'d','е':'e','ё':'yo','ж':'zh','з':'z','и':'i',
    'й':'y','к':'k','л':'l','м':'m','н':'n','о':'o','п':'p','р':'r','с':'s','т':'t',
    'у':'u','ф':'f','х':'kh','ц':'ts','ч':'ch','ш':'sh','щ':'shch','ъ':'','ы':'y','ь':'',
    'э':'e','ю':'yu','я':'ya'
}

CYR_LAT_SIMPLE = {
    'а':'a','б':'b','в':'v','г':'g','д':'d','е':'e','ё':'e','ж':'zh','з':'z','и':'i',
    'й':'y','к':'k','л':'l','м':'m','н':'n','о':'o','п':'p','р':'r','с':'s','т':'t',
    'у':'u','ф':'f','х':'h','ц':'ts','ч':'ch','ш':'sh','щ':'sh','ъ':'','ы':'y','ь':'',
    'э':'e','ю':'yu','я':'ya'
}

LAT_CYR = {
    "shch":"щ","sch":"щ","sh":"ш","ch":"ч","zh":"ж","kh":"х","ph":"ф","ts":"ц",
    "yu":"ю","ya":"я","yo":"ё",
    "a":"а","b":"б","v":"в","g":"г","d":"д","e":"е","z":"з","i":"и",
    "y":"и","k":"к","l":"л","m":"м","n":"н","o":"о","p":"п","r":"р","s":"с",
    "t":"т","u":"у","f":"ф","h":"х","c":"к","w":"в","x":"х","j":"й"
}

def translit_to_latin(text):
    result = text.lower()
    for cyr in sorted(CYR_LAT.keys(), key=len, reverse=True):
        result = result.replace(cyr, CYR_LAT[cyr])
    return result

def translit_to_latin_simple(text):
    result = text.lower()
    for cyr in sorted(CYR_LAT_SIMPLE.keys(), key=len, reverse=True):
        result = result.replace(cyr, CYR_LAT_SIMPLE[cyr])
    return result

def translit_to_cyrillic(text):
    result = text.lower()
    for lat in sorted(LAT_CYR.keys(), key=len, reverse=True):
        result = result.replace(lat, LAT_CYR[lat])
    return result

def get_var(q):
    q = q.lower().strip()
    if not q: return []
    q = q.replace('\u200b','').replace('\u200c','').replace('\u200d','')
    if not q: return []
    v = [q]
    has_cyrillic = any(0x0400 <= ord(c) <= 0x04FF for c in q)
    has_latin = any(c.isascii() and c.isalpha() for c in q)
    if has_cyrillic:
        lat = translit_to_latin(q)
        if lat and lat != q: v.append(lat)
        lat2 = translit_to_latin_simple(q)
        if lat2 and lat2 != q and lat2 not in v: v.append(lat2)
    if has_latin:
        cyr = translit_to_cyrillic(q)
        if cyr and cyr != q: v.append(cyr)
    return v

def _esc_like(s: str) -> str:
    """Экранирует спецсимволы LIKE/ILIKE."""
    return s.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')

# Раскладки клавиатуры: «ghbdtn» -> «привет» и обратно
_EN_TO_RU = {e: r for e, r in zip("qwertyuiopasdfghjklzxcvbnm", "йцукенгшщзфывапролдячсмить")}
_EN_TO_RU.update({"[": "х", "]": "ъ", ";": "ж", "'": "э", ",": "б", ".": "ю", "`": "ё"})
_RU_TO_EN = {r: e for e, r in _EN_TO_RU.items()}

def _norm_query(q: str) -> str:
    """Нижний регистр, ё->е, без пунктуации и лишних пробелов:
    «ARTIK & ASTI — Лампочки» -> «artik asti лампочки»."""
    q = (q or "").lower()
    for z in ("​", "‌", "‍"):
        q = q.replace(z, "")
    q = q.replace("ё", "е")
    q = re.sub(r"['’`]", "", q)        # don't -> dont
    q = re.sub(r"[^\w\s]|_", " ", q)        # & - – , . ( ) и т.п. -> пробел
    return re.sub(r"\s+", " ", q).strip()

# Как английские слова пишут по-русски: «фейс» = face, «майк» = mike, «лайк» = like
_PH_CONS = "бвгджзклмнпрстфхцчшщ"
_PH_C2L = {"б": "b", "в": "v", "г": "g", "д": "d", "ж": "j", "з": "z", "к": "k", "л": "l", "м": "m", "н": "n",
           "п": "p", "р": "r", "с": "c", "т": "t", "ф": "f", "х": "h", "ц": "c", "ч": "ch", "ш": "sh", "щ": "sh"}

def _phon_cyr_to_lat(text: str) -> str:
    """«фейс» -> «face», «майк» -> «mike». Только правила «гласная+согласная+e» (ей/ай)."""
    out = re.sub(rf"ей([{_PH_CONS}])", lambda m: "a" + _PH_C2L[m.group(1)] + "e", text)
    out = re.sub(rf"ай([{_PH_CONS}])", lambda m: "i" + _PH_C2L[m.group(1)] + "e", out)
    return translit_to_latin(out) if out != text else ""

_PH_L2C = {"b": "б", "c": "с", "d": "д", "f": "ф", "g": "г", "k": "к", "l": "л", "m": "м", "n": "н",
           "p": "п", "r": "р", "s": "с", "t": "т", "v": "в", "z": "з"}

def _phon_lat_to_cyr(text: str) -> str:
    """«face» -> «фейс», «mike» -> «майк»."""
    out = re.sub(r"a([bcdfgklmnprstvz])e\b", lambda m: "ей" + _PH_L2C[m.group(1)], text)
    out = re.sub(r"i([bcdfgklmnprstvz])e\b", lambda m: "ай" + _PH_L2C[m.group(1)], out)
    return translit_to_cyrillic(out) if out != text else ""

def get_search_var(q):
    """Варианты запроса для поиска: как набрано, транслит, неверная раскладка."""
    base = _norm_query(q)
    if len(base) < 2:        # одна буква находит пол-базы — не ищем
        return []
    v = [base]
    letters = [c for c in base if c.isalpha()]
    only_lat = bool(letters) and all(c.isascii() for c in letters)
    only_cyr = bool(letters) and all(0x0400 <= ord(c) <= 0x04FF for c in letters)
    if only_cyr:
        for fn in (_phon_cyr_to_lat, translit_to_latin, translit_to_latin_simple):
            x = fn(base)
            if x and x not in v:
                v.append(x)
        x = "".join(_RU_TO_EN.get(c, c) for c in base)      # «утшьут» -> «eminem»
        if x not in v:
            v.append(x)
    elif letters and not only_lat and not only_cyr:
        # смешанный запрос: каждое слово приводим к одному алфавиту
        def _is_cyr(w):
            return any(0x0400 <= ord(c) <= 0x04FF for c in w)
        all_cyr = " ".join(w if _is_cyr(w) else translit_to_cyrillic(w) for w in base.split())
        all_lat = " ".join(translit_to_latin(w) if _is_cyr(w) else w for w in base.split())
        # слово с латинской буквой внутри кириллического («Мoт» с латинской o) -> всё кириллицей
        _homo = {"a": "а", "c": "с", "e": "е", "o": "о", "p": "р", "x": "х", "y": "у", "k": "к", "m": "м", "t": "т", "h": "н", "b": "в"}
        def _fix(w):
            if _is_cyr(w) and any(c.isascii() and c.isalpha() for c in w):
                return "".join(_homo.get(c, c) for c in w)
            return w
        homo = " ".join(_fix(w) for w in base.split())
        for x in (all_cyr, all_lat, homo):
            if x and x not in v:
                v.append(x)
    elif only_lat:
        for x in (_phon_lat_to_cyr(base), translit_to_cyrillic(base)):
            if x and x not in v:
                v.append(x)
        x = "".join(_EN_TO_RU.get(c, c) for c in base)      # «ghbdtn» -> «привет»
        if x not in v:
            v.append(x)
    return v[:5]

# Строка для поиска: «исполнитель название», нижний регистр, ё->е, без апострофов
_PUNCT = '&-–—()[]{}.,!?:;"«»/\\|+*#@~^=<>'
_HAY_EXPR = (
    "(' ' || translate(replace(replace(translate(lower(COALESCE(artist,'') || ' ' || COALESCE(title,'')), 'ё', 'е'),"
    " '''', ''), '’', ''), '" + _PUNCT.replace("'", "''") + "', '" + " " * len(_PUNCT) + "'))"
)
# По умолчанию считаем на лету. Если в базе получилось создать столбец search_text (см. init_db),
# используем его: он считается один раз при записи и ускоряет поиск через индекс.
HAY_SQL = _HAY_EXPR

# Слова, которые люди добавляют к запросу, но которых нет в названиях («мияги песня пламя»)
SEARCH_STOPWORDS = {
    "песня", "песню", "песни", "песен", "трек", "трека", "треки", "музыка", "музыку", "музыки",
    "скачать", "слушать", "послушать", "найти", "найди", "пожалуйста", "плиз", "хочу", "новая", "новую",
    "song", "songs", "track", "music", "mp3", "download", "listen", "full", "official",
}

# Служебные слова. В обычном поиске они обязательны («You and Me» найдётся только целиком),
# но на них нельзя строить «почти совпадения»: иначе «My Babylon» находит всё со словом «my».
WEAK_WORDS = {
    "my", "the", "a", "an", "of", "in", "on", "to", "and", "you", "me", "is", "it", "for", "with", "your", "at", "be",
    "мой", "моя", "мои", "моё", "мое", "мы", "ты", "он", "она", "не", "и", "в", "на", "по", "за", "от", "до", "из", "с", "у", "к", "о", "но",
}

def _tokens(v: str):
    toks = v.split()
    if len(toks) > 1:
        real = [t for t in toks if t not in SEARCH_STOPWORDS]
        toks = real or toks
    if len(toks) > 1:
        long_ = [t for t in toks if len(t) > 1]   # одиночные буквы («а», «и») ничего не значат
        toks = long_ or toks
    return toks[:6]

def _search_query_parts(variants, wordstart=True, partial=False, focus=None):
    """Собирает части SQL для поиска. Возвращает (where_expr, score_expr, params, next_param_index).
    wordstart=True: слово запроса должно быть НАЧАЛОМ слова («плам» найдёт «Пламя», но не «Лампа»);
    wordstart=False: слово может быть где угодно внутри (запасной вариант).
    partial=True: достаточно, чтобы совпали все слова, кроме одного (лишнее слово в запросе не мешает).
    Запрос разбивается на слова: каждое слово должно встретиться в «исполнитель + название»,
    порядок слов и поле не важны («артик асти лампочки» найдёт «ARTIK & ASTI – Лампочки»).
    Каждое слово проверяется во всех вариантах (как набрано / транслит / раскладка), поэтому
    строки со смешанным алфавитом тоже находятся.
    Ранжирование: точное совпадение > начало > слова в названии > слова у исполнителя.
    """
    score_terms, params = [], []
    p = 1
    for v in variants:
        v_esc = _esc_like(v)
        params.extend([v_esc, v_esc + '%', '%' + v_esc + '%'])
        i_exact, i_prefix, i_substr = p, p + 1, p + 2
        p += 3
        bonus = []
        for t in _tokens(v):
            params.append('%' + _esc_like(t) + '%')
            bonus.append(f"CASE WHEN title ILIKE ${p} THEN 10 ELSE 0 END")
            bonus.append(f"CASE WHEN artist ILIKE ${p} THEN 8 ELSE 0 END")
            p += 1
        score_terms.append(
            f"(CASE WHEN {HAY_SQL} ILIKE ${i_substr} THEN 20 ELSE 0 END"
            f" + CASE WHEN title  ILIKE ${i_exact}  THEN 100 ELSE 0 END"
            f" + CASE WHEN artist ILIKE ${i_exact}  THEN 80  ELSE 0 END"
            f" + CASE WHEN title  ILIKE ${i_prefix} THEN 30  ELSE 0 END"
            f" + CASE WHEN artist ILIKE ${i_prefix} THEN 25  ELSE 0 END"
            f" + CASE WHEN title  ILIKE ${i_substr} THEN 5   ELSE 0 END"
            f" + CASE WHEN artist ILIKE ${i_substr} THEN 4   ELSE 0 END"
            + (" + " + " + ".join(bonus) if bonus else "") + ")"
        )
    # WHERE: для каждого слова — «совпало в любом варианте», все слова обязательны
    split = [v.split() for v in variants]
    conds = []
    if split and all(len(x) == len(split[0]) for x in split):
        keep = [i for i, t in enumerate(split[0]) if t in _tokens(variants[0])] or list(range(len(split[0])))
        for i in keep[:6]:
            alts = []
            for x in split:
                if x[i] not in alts:
                    alts.append(x[i])
            ors = []
            for t in alts:
                params.append(('% ' if wordstart else '%') + _esc_like(t) + '%')
                ors.append(f"{HAY_SQL} ILIKE ${p}")
                p += 1
            conds.append("(" + " OR ".join(ors) + ")")
        if partial:
            if len(conds) >= 2:
                hits = " + ".join(f"({c})::int" for c in conds)
                if focus is not None and 0 <= focus < len(conds):
                    where_expr = conds[focus]          # только самое редкое слово запроса
                else:
                    where_expr = f"({hits}) >= {max(len(conds) - 1, 2)}"   # на одном слове «почти» не строим
                score_terms.append(f"(({hits}) * 15)")
            else:
                where_expr = "FALSE"
        else:
            where_expr = " AND ".join(conds) if conds else "FALSE"
    else:
        parts = []
        for v in variants:
            cs = []
            for t in _tokens(v):
                params.append(('% ' if wordstart else '%') + _esc_like(t) + '%')
                cs.append(f"{HAY_SQL} ILIKE ${p}")
                p += 1
            if cs:
                parts.append("(" + " AND ".join(cs) + ")")
        where_expr = " OR ".join(parts) if parts else "FALSE"
    score_expr = ' + '.join(score_terms) if score_terms else '0'
    return where_expr, score_expr, params, p

# Настройки поиска с опечатками. Менять можно переменными окружения, без правки кода.
async def _rarest_token(conn, var):
    """Номер самого редкого слова запроса (среди тех, что вообще есть в базе).
    «мияги приятная»: «мияги» у десятков треков, «приятная» у одного, значит нужно показать «Приятная»."""
    split = [v.split() for v in var]
    if not split or not all(len(x) == len(split[0]) for x in split):
        return None
    base_tokens = _tokens(var[0])
    keep = [i for i, t in enumerate(split[0]) if t in base_tokens] or list(range(len(split[0])))
    keep = keep[:6]
    if len(keep) < 2:
        return None
    cols, params = [], []
    for i in keep:
        alts = []
        for x in split:
            if x[i] not in alts:
                alts.append(x[i])
        ors = []
        for t in alts:
            params.append('% ' + _esc_like(t) + '%')
            ors.append(f"{HAY_SQL} ILIKE ${len(params)}")
        cols.append("COUNT(*) FILTER (WHERE " + " OR ".join(ors) + ")")
    row = await conn.fetchrow("SELECT " + ", ".join(cols) + " FROM tracks", *params)
    counts = list(row)
    strong = [k for k in range(len(keep)) if split[0][keep[k]] not in WEAK_WORDS]
    if any(counts[k] == 0 for k in strong):
        return None     # значимого слова в базе нет: на одном слове «почти совпадения» не строим (нужно ≥2 слов)
    nonzero = [(counts[k], k) for k in strong if counts[k] > 0]
    return min(nonzero)[1] if nonzero else None

FUZZY_MIN = float(os.environ.get("SEARCH_FUZZY_MIN", "0.5"))         # порог похожести (0..1): выше = строже
FUZZY_MIN_LEN = int(os.environ.get("SEARCH_FUZZY_MIN_LEN", "5"))     # короче этого опечатки не ищем

def _fuzzy_query_parts(variants):
    """Поиск с опечатками через pg_trgm: «лампочкм» -> «Лампочки».
    Возвращает (выражение похожести, параметры, следующий номер параметра)."""
    params = list(variants)
    sims = ", ".join(f"strict_word_similarity(${i + 1}, {HAY_SQL})" for i in range(len(params)))
    return f"GREATEST({sims})", params, len(params) + 1

# В поиске одна запись на песню: бас-версию прячем, если её обычная версия тоже найдена (переключатель — кнопкой под треком)
_NO_BASS_DUP = (
    "NOT (s.is_bass AND EXISTS (SELECT 1 FROM sub o WHERE NOT o.is_bass AND o.id <> s.id "
    f"AND {_vn('o.title')} = {_vn('s.title')} AND {_vn('s.title')} <> '' "
    f"AND ({_va('o.artist')} = {_va('s.artist')} OR {_va('o.artist')} = '' OR {_va('s.artist')} = '')))"
)

async def run_search(query, offset=0, limit=None):
    async with db_pool.acquire() as conn:
        var = get_search_var(query)
        if not var:
            return [], 0
        try:
            # 1) слово с начала слова; 2) слово где угодно внутри; 3) все слова, кроме одного; 4) опечатки
            for wordstart, partial in ((True, False), (False, False), (True, True)):
                focus = await _rarest_token(conn, var) if partial else None
                where_expr, score_expr, params, p = _search_query_parts(
                    var, wordstart=wordstart, partial=partial, focus=focus)
                if where_expr == "FALSE":
                    continue
                sql = (
                    f"WITH sub AS (SELECT id, title, artist, plays, COALESCE(is_bass, FALSE) AS is_bass, "
                    f"             ({score_expr}) AS score "
                    f"      FROM tracks WHERE {where_expr}) "
                    f"SELECT id, title, artist, is_bass, COUNT(*) OVER() AS total FROM sub s "
                    f"WHERE {_NO_BASS_DUP} "
                    f"ORDER BY score DESC, is_bass, plays DESC, id DESC "
                    f"LIMIT ${p} OFFSET ${p+1}"
                )
                params.extend([limit or PAGE_SIZE, offset])
                rows = await conn.fetch(sql, *params)
                if rows:
                    return rows, int(rows[0]['total'])
                if offset > 0:
                    # Страница за концом списка. Если эта ступень вообще что-то находит, то следующая
                    # ступень не нужна: иначе на 2-й странице появились бы чужие результаты.
                    probe = await conn.fetch(sql, *params[:-2], 1, 0)
                    if probe:
                        return [], int(probe[0]['total'])
            # Совпадений нет: ищем «примерно то же» (опечатки). Короткие слова дают много ложных
            # совпадений, поэтому для них порог выше, а совсем короткие не ищем.
            # Служебные слова («my», «the», «не»…) в опечатках не участвуют: иначе «My Babylon» похоже на «baby my type»
            var_f = [(" ".join(t for t in v.split() if t not in WEAK_WORDS) or v) for v in var]
            if len(var_f[0]) >= FUZZY_MIN_LEN:
                fuzzy_min = FUZZY_MIN
                sim_expr, fparams, fp = _fuzzy_query_parts(var_f)
                sql = (
                    f"WITH sub AS (SELECT id, title, artist, plays, COALESCE(is_bass, FALSE) AS is_bass, ({sim_expr}) AS sim FROM tracks) "
                    f"SELECT id, title, artist, is_bass, COUNT(*) OVER() AS total FROM sub s "
                    f"WHERE sim >= {fuzzy_min} AND {_NO_BASS_DUP} "
                    f"ORDER BY sim DESC, is_bass, plays DESC, id DESC "
                    f"LIMIT ${fp} OFFSET ${fp+1}"
                )
                fparams.extend([limit or PAGE_SIZE, offset])
                rows = await conn.fetch(sql, *fparams)
                if rows:
                    return rows, int(rows[0]['total'])
        except Exception as e:
            logging.error(f"❌ Ошибка поиска: {e}")
    return [], 0

# --- ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ПАГИНАЦИИ ---

async def show_fav_page(user_id: int, page: int, target, edit: bool = False, manage: bool = False):
    pool = await get_db()
    async with pool.acquire() as conn:
        total = await conn.fetchval(
            "SELECT COUNT(*) FROM favorites WHERE user_id=$1", user_id
        )
        if total == 0:
            text = tr(user_id, "fav_empty")
            if edit:
                try:
                    await target.message.edit_text(text, parse_mode="HTML")
                except Exception:
                    await target.message.answer(text, parse_mode="HTML")
            else:
                await target.answer(text, parse_mode="HTML")
            return
        if page * FAV_PAGE_SIZE >= total:
            page = max(0, (total - 1) // FAV_PAGE_SIZE)
        offset = page * FAV_PAGE_SIZE
        res = await conn.fetch(
            "SELECT tracks.id, tracks.title, tracks.artist FROM tracks "
            "JOIN favorites ON tracks.id=favorites.track_id "
            "WHERE favorites.user_id=$1 ORDER BY favorites.added_at DESC "
            "LIMIT $2 OFFSET $3",
            user_id, FAV_PAGE_SIZE, offset
        )
    total_pages = math.ceil(total / FAV_PAGE_SIZE)
    ids = [r['id'] for r in res]
    h = (
        tr(user_id, "fav_head", total=total, page=page + 1, pages=total_pages) + "\n\n"
        + tr(user_id, "fav_foot_m" if manage else "fav_foot")
    )
    if manage:
        play_rows = track_buttons(res, prefix="💔 ", cb=lambda r: f"ufm_{r['id']}_{page}")
    else:
        play_rows = track_buttons(res)
    unfav_rows = []
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text=tr(user_id, "nav_back"), callback_data=f"{'favq' if manage else 'favp'}_{page - 1}"))
    if page < total_pages - 1:
        nav.append(InlineKeyboardButton(text=tr(user_id, "nav_next"), callback_data=f"{'favq' if manage else 'favp'}_{page + 1}"))
    rows = play_rows + unfav_rows
    if manage:
        rows.append([InlineKeyboardButton(text=tr(user_id, "manage_off"), callback_data=f"favd_{page}")])
    else:
        rows.append([InlineKeyboardButton(text=tr(user_id, "fav_random"), callback_data="rnd_fav")])
        rows.append([InlineKeyboardButton(text=tr(user_id, "manage_on"), callback_data=f"favo_{page}")])
    if nav:
        rows.append(nav)
    if total_pages > 1:
        rows.append([InlineKeyboardButton(text=tr(user_id, "page_short", p=page + 1, n=total_pages), callback_data="noop")])
    kb = InlineKeyboardMarkup(inline_keyboard=rows)
    if edit:
        try:
            await target.message.edit_text(h, reply_markup=kb, parse_mode="HTML")
        except Exception:
            await target.message.answer(h, reply_markup=kb, parse_mode="HTML")
    else:
        await target.answer(h, reply_markup=kb, parse_mode="HTML")

async def show_playlist_page(pid: int, user_id: int, page: int, target, edit: bool = False, manage: bool = False):
    pool = await get_db()
    async with pool.acquire() as conn:
        pl = await conn.fetchrow(
            "SELECT name FROM playlists WHERE id=$1 AND user_id=$2", pid, user_id
        )
        if not pl:
            await target.answer("❌", show_alert=True)
            return
        total = await conn.fetchval(
            "SELECT COUNT(*) FROM playlist_tracks WHERE playlist_id=$1", pid
        )
        if total == 0:
            text = tr(user_id, "pl_empty", name=html.escape(pl['name']))
            if edit:
                try:
                    await target.message.edit_text(text, parse_mode="HTML")
                except Exception:
                    await target.message.answer(text, parse_mode="HTML")
            else:
                await target.message.answer(text, parse_mode="HTML")
            return
        if page * PL_TRACK_PAGE_SIZE >= total:
            page = max(0, (total - 1) // PL_TRACK_PAGE_SIZE)
        offset = page * PL_TRACK_PAGE_SIZE
        res = await conn.fetch(
            "SELECT tracks.id, tracks.title, tracks.artist FROM tracks "
            "JOIN playlist_tracks ON tracks.id=playlist_tracks.track_id "
            "WHERE playlist_tracks.playlist_id=$1 ORDER BY playlist_tracks.added_at "
            "LIMIT $2 OFFSET $3",
            pid, PL_TRACK_PAGE_SIZE, offset
        )
    total_pages = math.ceil(total / PL_TRACK_PAGE_SIZE)
    ids = [r['id'] for r in res]
    h = (
        tr(user_id, "pl_head", name=html.escape(pl['name']), total=total, page=page + 1, pages=total_pages) + "\n\n"
        + tr(user_id, "pl_foot_m" if manage else "pl_foot")
    )
    if manage:
        play_rows = track_buttons(res, prefix="🗑 ", cb=lambda r: f"plmr_{pid}_{r['id']}_{page}")
    else:
        play_rows = track_buttons(res)
    rm_rows = []
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text=tr(user_id, "nav_back"), callback_data=f"{'plmp' if manage else 'oplp'}_{pid}_{page - 1}"))
    if page < total_pages - 1:
        nav.append(InlineKeyboardButton(text=tr(user_id, "nav_next"), callback_data=f"{'plmp' if manage else 'oplp'}_{pid}_{page + 1}"))
    rows = play_rows + rm_rows
    if manage:
        rows.append([InlineKeyboardButton(text=tr(user_id, "manage_off"), callback_data=f"plmd_{pid}_{page}")])
    else:
        rows.append([InlineKeyboardButton(text=tr(user_id, "pl_random"), callback_data=f"rnd_pl_{pid}")])
        rows.append([InlineKeyboardButton(text=tr(user_id, "manage_on"), callback_data=f"plmo_{pid}_{page}")])
    if nav:
        rows.append(nav)
    if total_pages > 1:
        rows.append([InlineKeyboardButton(text=tr(user_id, "page_short", p=page + 1, n=total_pages), callback_data="noop")])
    kb = InlineKeyboardMarkup(inline_keyboard=rows)
    if edit:
        try:
            await target.message.edit_text(h, reply_markup=kb, parse_mode="HTML")
        except Exception:
            await target.message.answer(h, reply_markup=kb, parse_mode="HTML")
    else:
        await target.message.answer(h, reply_markup=kb, parse_mode="HTML")

# --- ХЭНДЛЕРЫ ---

@dp.callback_query(F.data == "check_sub")
async def check_sub_cb(cb: types.CallbackQuery):
    """Кнопка «Я подписался» — повторная проверка подписки."""
    SUB_CACHE.pop(cb.from_user.id, None)
    if await is_subscribed(cb.from_user.id):
        try:
            await cb.answer(tr(cb.from_user.id, "sub_ok_alert"), show_alert=False)
        except Exception:
            pass
        try:
            if cb.message:
                await cb.message.edit_text(tr(cb.from_user.id, "sub_ok_msg"))
        except Exception:
            try:
                if cb.message:
                    await cb.message.answer(tr(cb.from_user.id, "sub_ok_msg"))
            except Exception:
                pass
    else:
        try:
            await cb.answer(tr(cb.from_user.id, "sub_fail"), show_alert=True)
        except Exception:
            pass

def random_tip(uid=None) -> str:
    return tr(uid, "tip_prefix", tip=random.choice(STR[L(uid)]["tips"]))

def help_text(uid=None) -> str:
    return tr(uid, "help", max_pl=MAX_PLAYLISTS)

@dp.message(Command("start"))
async def start_cmd(m: types.Message, state: FSMContext):
    await state.clear()
    parts = m.text.split(maxsplit=1)
    payload = parts[1].strip() if len(parts) > 1 else ""
    if payload.startswith("req_"):
        try:
            sid = int(payload[4:])
        except ValueError:
            sid = None
        if sid:
            async with db_pool.acquire() as conn:
                session = await conn.fetchrow(
                    "SELECT id, status FROM request_sessions WHERE id=$1", sid
                )
            if not session or session['status'] != 'active':
                await m.answer(tr(m.from_user.id, "req_closed"), reply_markup=get_menu(m.from_user.id))
                return
            await state.set_state(RequestForm.waiting_text)
            await state.update_data(session_id=sid)
            await m.answer(tr(m.from_user.id, "req_prompt"), parse_mode="HTML")
            return
    uid = m.from_user.id
    name = html.escape(m.from_user.first_name or tr(uid, "friend"))
    greeting = random.choice(STR[L(uid)]["greetings"]).format(name=name)
    await m.answer(
        f"{greeting}\n\n" + help_text(uid) + "\n\n" + random_tip(uid),
        reply_markup=get_menu(uid),
        parse_mode="HTML"
    )

@dp.message(RequestForm.waiting_text, F.text & ~F.text.startswith("/"))
async def request_text_handler(m: types.Message, state: FSMContext):
    text = (m.text or "").strip()
    if not text:
        await m.answer(tr(m.from_user.id, "req_empty"))
        return
    if len(text) > 500:
        text = text[:500]
    data = await state.get_data()
    sid = data.get("session_id")
    if not sid:
        await state.clear()
        await m.answer(tr(m.from_user.id, "req_lost"))
        return
    async with db_pool.acquire() as conn:
        session = await conn.fetchrow(
            "SELECT id, status FROM request_sessions WHERE id=$1", sid
        )
        if not session or session['status'] != 'active':
            await state.clear()
            await m.answer(tr(m.from_user.id, "req_closed2"))
            return
        err_code, err_text = await _request_limit_status(conn, sid, m.from_user.id)
        if err_code:
            await state.clear()
            await m.answer(err_text, reply_markup=get_menu(m.from_user.id))
            return
        await conn.execute(
            "INSERT INTO track_requests "
            "(session_id, user_id, username, full_name, text) "
            "VALUES ($1, $2, $3, $4, $5)",
            sid,
            m.from_user.id,
            m.from_user.username,
            m.from_user.full_name,
            text
        )
    await state.clear()
    await m.answer(tr(m.from_user.id, "req_ok"), reply_markup=get_menu(m.from_user.id))

async def _send_missed_found(track_id: int, artist: str, title: str, hits: list) -> int:
    """Рассылает «трек появился» по списку [(query, user_id)]. Возвращает, скольким доставлено."""
    if not hits:
        return 0
    uids = list({r[1] for r in hits})
    async with db_pool.acquire() as conn:
        lrows = await conn.fetch("SELECT user_id, lang FROM users WHERE user_id = ANY($1::bigint[])", uids)
    langs = {x['user_id']: x['lang'] for x in lrows}
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
        text=("🎧 " + format_track(artist, title))[:60], callback_data=f"track_{track_id}")]])
    sent = 0
    for query, uid in hits:
        lang = USER_LANG.get(uid) or (langs.get(uid) if langs.get(uid) in LANGS else "ru")
        try:
            await bot.send_message(uid, tr(lang, "missed_found", q=html.escape(query[:50])),
                                   parse_mode="HTML", reply_markup=kb)
            sent += 1
        except Exception as e:
            if any(w in str(e).lower() for w in ("blocked", "deactivated", "forbidden", "chat not found")):
                try:
                    async with db_pool.acquire() as conn:
                        await conn.execute("UPDATE users SET is_active=FALSE WHERE user_id=$1", uid)
                except Exception:
                    pass
            logging.info(f"Не удалось уведомить {uid} о новом треке: {e}")
        await asyncio.sleep(0.05)
    return sent

async def notify_missed_found(track_id: int, artist: str, title: str):
    """Новый трек появился в базе: сообщаем тем, кто недавно искал его и не нашёл (один раз)."""
    try:
        hay0 = " " + _norm_query(f"{artist} {title}") + " "
        hays = [hay0]
        for fn in (translit_to_latin, translit_to_latin_simple):
            x = fn(hay0)
            if x and x not in hays:
                hays.append(x)
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT query, user_id FROM missed_searches "
                "WHERE user_id IS NOT NULL AND NOT COALESCE(notified, FALSE) "
                "AND created_at >= CURRENT_TIMESTAMP - INTERVAL '45 days' "
                "GROUP BY query, user_id"
            )
        hits = []
        for r in rows:
            for v in get_search_var(r['query']):
                toks = _tokens(v)
                if toks and any(all((" " + t) in h for t in toks) for h in hays):
                    hits.append((r['query'], r['user_id']))
                    break
        if not hits:
            return
        hits = hits[:100]
        sent = await _send_missed_found(track_id, artist, title, hits)
        async with db_pool.acquire() as conn:
            await conn.executemany(
                "UPDATE missed_searches SET notified = TRUE WHERE query = $1 AND user_id = $2", hits)
        if sent and ADMIN_ID:
            await bot.send_message(ADMIN_ID, f"📬 Сообщил о новом треке {sent} чел., которые его искали.")
    except Exception as e:
        logging.warning(f"notify_missed_found: {e}")

_BASS_TAG_RE = re.compile(r"#(bass|bassboosted|басс?)\b", re.IGNORECASE)

def _caption_is_bass(m: types.Message) -> bool:
    return bool(_BASS_TAG_RE.search((m.caption or "")))


LOUD_TARGET = float(os.getenv("LOUD_TARGET", "-14"))     # ориентир громкости, LUFS
LOUD_TOLERANCE = float(os.getenv("LOUD_TOLERANCE", "3"))  # допустимое отклонение, LU
_LOUD_WARNED = False
_LOUD_RE = re.compile(r"\bI:\s+(-?\d+(?:\.\d+)?)\s+LUFS")

async def _measure_lufs(path: str):
    """Интегральная громкость файла в LUFS через ffmpeg (None, если ffmpeg нет или не получилось)."""
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-nostats", "-hide_banner", "-i", path,
            "-af", "ebur128=framelog=quiet", "-f", "null", "-",
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        _, err = await asyncio.wait_for(proc.communicate(), timeout=90)
        found = _LOUD_RE.findall(err.decode("utf-8", "ignore"))
        return float(found[-1]) if found else None
    except FileNotFoundError:
        logging.warning("Проверка громкости: ffmpeg не найден, пропускаю")
        global _LOUD_WARNED
        if not _LOUD_WARNED and ADMIN_ID:
            _LOUD_WARNED = True
            try:
                await bot.send_message(ADMIN_ID, "🔈 Проверка громкости не работает: на сервере нет ffmpeg. "
                                       "Добавь в Railway → Variables переменную NIXPACKS_PKGS = ffmpeg и передеплой.")
            except Exception:
                pass
    except Exception as e:
        logging.info(f"Проверка громкости не удалась: {e}")
    return None

async def _loud_problem(audio, is_bass: bool = False):
    """Меряет громкость. Возвращает текст проблемы, если громкость сильно отличается от нормы, иначе None
    (также None, если измерить не удалось — тогда трек сохраняем как обычно)."""
    if not audio or (audio.file_size or 0) > 20 * 1024 * 1024:
        return None
    import tempfile
    path = None
    try:
        with tempfile.NamedTemporaryFile(suffix=".audio", delete=False) as tf:
            path = tf.name
        await bot.download(audio.file_id, destination=path)
        lufs = await _measure_lufs(path)
        if lufs is None:
            return None
        diff = lufs - LOUD_TARGET
        if (is_bass and diff > 0) or abs(diff) <= LOUD_TOLERANCE:
            return None
        word = "громче" if diff > 0 else "тише"
        return f"Громкость {lufs:.1f} LUFS — на {abs(diff):.0f} дБ {word} обычного ({LOUD_TARGET:.0f})."
    except Exception as e:
        logging.info(f"_loud_problem: {e}")
        return None
    finally:
        if path:
            try: os.remove(path)
            except Exception: pass

LOUD_HOLD: dict = {}   # ключ -> трек, ожидающий решения админа (в памяти; при перезапуске бота теряется)

async def _hold_track(title, artist, file_id, bass, problem: str, source: str):
    """Не сохраняем трек сразу: спрашиваем админа."""
    import uuid as _uuid
    key = _uuid.uuid4().hex[:10]
    LOUD_HOLD[key] = {"t": title, "a": artist, "f": file_id, "b": bass}
    if len(LOUD_HOLD) > 50:
        LOUD_HOLD.pop(next(iter(LOUD_HOLD)))
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Сохранить всё равно", callback_data=f"ld_ok_{key}"),
        InlineKeyboardButton(text="🗑 Не сохранять", callback_data=f"ld_no_{key}"),
    ]])
    await bot.send_message(
        ADMIN_ID,
        f"🔈 <b>Трек не сохранён: {html.escape(format_track(artist, title))}</b>\n{problem}\n"
        f"({source}) Слушатели заметят разницу. Что делаем?",
        parse_mode="HTML", reply_markup=kb)

@dp.callback_query(F.data.startswith("ld_"))
async def loud_hold_cb(c: types.CallbackQuery):
    if c.from_user.id != ADMIN_ID:
        await c.answer()
        return
    try:
        _, act, key = c.data.split("_", 2)
        tr_ = LOUD_HOLD.pop(key, None)
        if not tr_:
            await c.answer("Устарело (бот перезапускался) — пришли трек заново", show_alert=True)
            return
        if act == "no":
            await c.message.edit_text(c.message.html_text.replace("Трек не сохранён", "Отклонён, не сохранён") if c.message.html_text else "Отклонён", parse_mode="HTML")
            await c.answer("Не сохранён")
            return
        async with db_pool.acquire() as conn:
            new_id = await conn.fetchval(
                "INSERT INTO tracks (title, artist, file_id, is_bass) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING id",
                tr_["t"], tr_["a"], tr_["f"], tr_["b"])
        await c.answer("Сохранён" if new_id else "Уже есть")
        await c.message.edit_text(
            f"✅ Сохранён: <b>{html.escape(format_track(tr_['a'], tr_['t']))}</b>" + ("" if new_id else " (уже был)"),
            parse_mode="HTML")
        if new_id:
            asyncio.create_task(notify_missed_found(new_id, tr_["a"], tr_["t"]))
    except Exception as e:
        logging.error(f"loud_hold_cb: {e}")

@dp.channel_post(F.audio)
async def save_track(m: types.Message):
    t = m.audio.title or "Unknown"
    a = m.audio.performer or "Unknown"
    f = m.audio.file_id
    bass = _caption_is_bass(m)
    try:
        problem = await _loud_problem(m.audio, bass) if ADMIN_ID else None
        if problem:
            await _hold_track(t, a, f, bass, problem, "из канала")
            return
        async with db_pool.acquire() as conn:
            new_id = await conn.fetchval(
                "INSERT INTO tracks (title, artist, file_id, is_bass) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING id",
                t, a, f, bass
            )
        if new_id:
            asyncio.create_task(notify_missed_found(new_id, a, t))
        if new_id and ADMIN_ID:
            track_name = html.escape(format_track(a, t))
            await bot.send_message(
                ADMIN_ID,
                f"🎵 Новый трек из канала:\n<b>{track_name}</b>",
                parse_mode="HTML"
            )
    except Exception as e:
        logging.error(f"Ошибка сохранения трека: {e}")

RP_HOLD: dict = {}   # замены файла, ожидающие решения из-за громкости (в памяти)

async def _apply_replace(m: types.Message, tid, f, title, artist, key, page):
    async with db_pool.acquire() as conn:
        found = await conn.fetchval("UPDATE tracks SET file_id=$2, title=$3, artist=$4 WHERE id=$1 RETURNING id", tid, f, title, artist)
    if not found:
        await m.answer("❌ Трек уже удалён")
        return
    await m.answer(f"✅ Файл заменён: {format_track(artist, title)}")
    if key in MG_VIEWS:
        card = await _mg_card(key, page, tid)
        if card:
            await m.answer(card[0], reply_markup=card[1], parse_mode="HTML")

@dp.callback_query(F.data.startswith("rp_"))
async def mg_replace_hold_cb(c: types.CallbackQuery):
    if c.from_user.id != ADMIN_ID:
        await c.answer()
        return
    try:
        _, act, hk = c.data.split("_", 2)
        h = RP_HOLD.pop(hk, None)
        if not h:
            await c.answer("Устарело (бот перезапускался) — начни замену заново", show_alert=True)
            return
        await c.answer()
        try:
            await c.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        if act == "no":
            await c.message.answer("Отменено, файл не заменён.")
            return
        await _apply_replace(c.message, h["tid"], h["f"], h["t"], h["a"], h["key"], h["page"])
    except Exception as e:
        logging.error(f"mg_replace_hold_cb: {e}")

@dp.message(MgReplaceForm.waiting_audio, F.audio)
async def mg_replace_audio(m: types.Message, state: FSMContext):
    if m.from_user.id != ADMIN_ID:
        return
    try:
        data = await state.get_data()
        tid = data.get("rp_tid")
        f = m.audio.file_id
        async with db_pool.acquire() as conn:
            old = await conn.fetchrow("SELECT id, file_id, title, artist, is_bass FROM tracks WHERE id=$1", tid)
            if not old:
                await state.clear()
                await m.answer("❌ Трек уже удалён")
                return
            if old['file_id'] == f:
                await m.answer("⚠️ Это тот же файл, что уже стоит. Пришли другой или /cancel")
                return
            dup = await conn.fetchval("SELECT id FROM tracks WHERE file_id=$1 AND id<>$2", f, tid)
            if dup:
                await m.answer(f"⚠️ Такой файл уже есть как другой трек (#{dup}). Пришли другой или /cancel")
                return
        title = (m.audio.title or "").strip() or old['title']
        artist = (m.audio.performer or "").strip() or old['artist']
        await state.clear()
        problem = await _loud_problem(m.audio, bool(old['is_bass']))
        if problem:
            import uuid as _uuid
            hk = _uuid.uuid4().hex[:10]
            RP_HOLD[hk] = {"tid": tid, "f": f, "t": title, "a": artist, "key": data.get("rp_key"), "page": data.get("rp_page", 0)}
            if len(RP_HOLD) > 30:
                RP_HOLD.pop(next(iter(RP_HOLD)))
            kb = InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text="✅ Заменить всё равно", callback_data=f"rp_ok_{hk}"),
                InlineKeyboardButton(text="🗑 Не заменять", callback_data=f"rp_no_{hk}"),
            ]])
            await m.answer(f"🔈 <b>Файл не заменён: {html.escape(format_track(artist, title))}</b>\n{problem}\n"
                           "Слушатели заметят разницу. Что делаем?", parse_mode="HTML", reply_markup=kb)
            return
        await _apply_replace(m, tid, f, title, artist, data.get("rp_key"), data.get("rp_page", 0))
    except Exception as e:
        logging.error(f"Ошибка в mg_replace_audio: {e}")
        await m.answer(f"❌ Ошибка: {e}")

@dp.message(PromoForm.waiting_audio, F.audio)
async def promo_audio(m: types.Message, state: FSMContext):
    await state.update_data(pf=m.audio.file_id, pt=(m.audio.title or "").strip(), pa=(m.audio.performer or "").strip())
    await state.set_state(PromoForm.waiting_caption)
    await m.answer(tr(m.from_user.id, "promo_caption_q"))

@dp.message(F.audio)
async def imp_track(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    t = m.audio.title or "Unknown"
    a = m.audio.performer or "Unknown"
    f = m.audio.file_id
    pool = await get_db()
    async with pool.acquire() as conn:
        try:
            if await conn.fetchval("SELECT 1 FROM tracks WHERE file_id=$1", f):
                await m.answer("⚠️ Уже есть")
                return
            problem = await _loud_problem(m.audio, _caption_is_bass(m))
            if problem:
                await _hold_track(t, a, f, _caption_is_bass(m), problem, "загружен тебе")
                return
            new_id = await conn.fetchval("INSERT INTO tracks (title, artist, file_id, is_bass) VALUES ($1, $2, $3, $4) RETURNING id", t, a, f, _caption_is_bass(m))
            await m.answer(f"✅ Сохранено: {a} — {t}" + (" · 🔊 Бас" if _caption_is_bass(m) else ""))
            if new_id:
                asyncio.create_task(notify_missed_found(new_id, a, t))
        except Exception as e:
            logging.error(f"Ошибка импорта трека: {e}")

async def _send_random_track(target, user_id: int, query: str = ""):
    """Отправить случайный трек. query — SQL WHERE-условие (без WHERE)."""
    try:
        async with db_pool.acquire() as conn:
            bounds = await conn.fetchrow(
                f"SELECT MIN(id) AS mn, MAX(id) AS mx FROM tracks{' WHERE ' + query if query else ''}"
            )
            if not bounds or bounds['mx'] is None:
                text = tr(user_id, "rnd_db_empty" if not query else "rnd_no_match")
                if isinstance(target, types.Message):
                    await target.answer(text)
                else:
                    await target.answer(text, show_alert=True)
                return
            rand_id = random.randint(bounds['mn'], bounds['mx'])
            sql = f"SELECT id, file_id FROM tracks WHERE id >= $1{' AND ' + query if query else ''} ORDER BY id LIMIT 1"
            r = await conn.fetchrow(sql, rand_id)
            if not r:
                sql_fallback = f"SELECT id, file_id FROM tracks{' WHERE ' + query if query else ''} ORDER BY id LIMIT 1"
                r = await conn.fetchrow(sql_fallback)
            if not r:
                if isinstance(target, types.Message):
                    await target.answer(tr(user_id, "rnd_none"))
                else:
                    await target.answer(tr(user_id, "rnd_none"), show_alert=True)
                return
            await log_play(conn, r['id'], user_id)
        kb = await track_keyboard(r['id'], user_id)
        if isinstance(target, types.Message):
            await target.answer_audio(r['file_id'], reply_markup=kb)
        else:
            await target.message.answer_audio(r['file_id'], reply_markup=kb)
            await target.answer()
    except Exception as e:
        logging.error(f"Ошибка в _send_random_track: {e}")

@dp.message(F.text.in_(btn_all("b_random")))
async def rnd(m: types.Message):
    await _send_random_track(m, m.from_user.id, "NOT COALESCE(is_bass, FALSE)")

@dp.message(F.text.in_(btn_all("b_search")))
async def sb(m: types.Message, state: FSMContext):
    await state.clear()
    await m.answer(tr(m.from_user.id, "search_prompt"), parse_mode="HTML")

@dp.message(F.text.in_(btn_all("b_fav")))
async def sf(m: types.Message):
    try:
        await show_fav_page(m.from_user.id, 0, m)
    except Exception as e:
        logging.error(f"Ошибка в sf: {e}")

@dp.callback_query(F.data.startswith("favp_"))
async def fav_page_cb(c: types.CallbackQuery):
    try:
        page = int(c.data.split("_")[1])
        await show_fav_page(c.from_user.id, page, c, edit=True)
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в fav_page_cb: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

# Периоды топа: ключ -> (подпись кнопки, подпись в заголовке, SQL-интервал или None).
# Интервалы задаются только здесь (не приходят от пользователя), поэтому подставляются в SQL безопасно.
TOP_PERIODS = {
    "week":  ("week", "7 days"),
    "month": ("month", "30 days"),
    "all":   ("all", None),
}

async def _top_rows(period: str):
    pool = await get_db()
    async with pool.acquire() as conn:
        interval = TOP_PERIODS[period][1]
        if interval is None:
            return await conn.fetch(
                "SELECT id, artist, title, plays AS cnt FROM tracks "
                "WHERE plays > 0 AND NOT COALESCE(is_bass, FALSE) ORDER BY plays DESC, id LIMIT 10"
            )
        return await conn.fetch(
            f"SELECT t.id, t.artist, t.title, COUNT(*) AS cnt "
            f"FROM track_plays p JOIN tracks t ON t.id = p.track_id "
            f"WHERE p.played_at >= CURRENT_TIMESTAMP - INTERVAL '{interval}' AND NOT COALESCE(t.is_bass, FALSE) "
            f"GROUP BY t.id, t.artist, t.title "
            f"ORDER BY cnt DESC, t.id LIMIT 10"
        )

async def _top_total(period: str) -> int:
    """Сколько всего прослушиваний за период — меняется после каждого прослушивания."""
    pool = await get_db()
    async with pool.acquire() as conn:
        interval = TOP_PERIODS[period][1]
        if interval is None:
            return int(await conn.fetchval("SELECT COALESCE(SUM(plays),0) FROM tracks") or 0)
        return int(await conn.fetchval(
            f"SELECT COUNT(*) FROM track_plays "
            f"WHERE played_at >= CURRENT_TIMESTAMP - INTERVAL '{interval}'"
        ) or 0)

def _top_period_row(active: str, uid=None):
    return [
        InlineKeyboardButton(
            text=("✅ " if key == active else "") + tr(uid, f"top_{key}_btn"),
            callback_data=f"top_{key}"
        )
        for key in TOP_PERIODS
    ]

async def build_top(period: str, fallback_to_all: bool = False, uid=None):
    """Возвращает (текст, клавиатура) топа за период.
    fallback_to_all: если за период ещё нет прослушиваний, показать топ за всё время."""
    res = await _top_rows(period)
    note = ""
    if not res and fallback_to_all and period != "all":
        res = await _top_rows("all")
        if res:
            period = "all"
            note = "\n<i>" + tr(uid, "top_note") + "</i>"
    p_ttl = tr(uid, f"top_{period}_ttl")
    title = tr(uid, "top_title", p=p_ttl)
    period_row = _top_period_row(period, uid)
    refresh_row = [InlineKeyboardButton(text=tr(uid, "refresh"), callback_data=f"top_{period}")]
    if not res:
        return (
            f"{title}\n\n" + tr(uid, "top_none"),
            InlineKeyboardMarkup(inline_keyboard=[period_row, refresh_row])
        )
    medals = ["🥇", "🥈", "🥉"]
    lines = []
    for i, t in enumerate(res):
        block = track_line(i, t['artist'], t['title'], extra=f"{t['cnt']} 🎧")
        if i < 3:
            block = block.replace(DIGITS[i], medals[i], 1)
        lines.append(block)
    ids = [t['id'] for t in res]
    total = await _top_total(period)
    text = (
        title + "\n\n" + "\n\n".join(lines)
        + "\n\n" + tr(uid, "top_total", p=p_ttl, n=total)
        + "\n" + tr(uid, "tap_listen")
        + note
    )
    kb = InlineKeyboardMarkup(inline_keyboard=num_buttons(ids) + [period_row, refresh_row])
    return text, kb

@dp.message(F.text.in_(btn_all("b_top")))
async def top(m: types.Message):
    try:
        text, kb = await build_top("week", fallback_to_all=True, uid=m.from_user.id)
        await m.answer(text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в top: {e}")

@dp.callback_query(F.data.startswith("top_"))
async def top_period_cb(c: types.CallbackQuery):
    period = c.data[4:]
    if period not in TOP_PERIODS:
        await c.answer()
        return
    try:
        text, kb = await build_top(period, uid=c.from_user.id)
        try:
            await c.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
            await c.answer(tr(c.from_user.id, "refreshed"))
        except Exception as e:
            if "not modified" in str(e).lower():
                await c.answer(tr(c.from_user.id, "nochange"))
            else:
                logging.warning(f"Не удалось обновить сообщение топа: {e}")
                await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в top_period_cb: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

# --- ПРОФИЛЬ ---
PROFILE_BTNS = {"fav": "b_fav", "pl": "b_pl", "hist": "b_hist", "lang": "b_lang", "don": "b_donate"}

# --- СЕРИЯ (streak) ---
def _streak_info(days: set, today: datetime.date):
    """days — множество дат (по времени бота), когда человек слушал. Возвращает (серия, рекорд, последние 7 дней)."""
    one = datetime.timedelta(days=1)
    start = today if today in days else (today - one if (today - one) in days else None)
    cur = 0
    d = start
    while d is not None and d in days:
        cur += 1
        d -= one
    best = run = 0
    prev = None
    for d in sorted(days):
        run = run + 1 if prev is not None and d - prev == one else 1
        best = max(best, run)
        prev = d
    week = []
    for k in range(6, -1, -1):
        d = today - datetime.timedelta(days=k)
        week.append("🔥" if d in days else ("⏳" if d == today else "▫️"))
    return cur, best, week

def _days_word(uid, n: int) -> str:
    if (uid if uid in LANGS else L(uid)) == "en":
        return "day" if n == 1 else "days"
    return "день" if n % 10 == 1 and n % 100 != 11 else ("дня" if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else "дней")

def _streak_block(uid, days: set) -> str:
    today = datetime.datetime.now(_bot_tz()).date()
    cur, best, week = _streak_info(days, today)
    bar = " ".join(week)
    if cur == 0:
        return tr(uid, "streak_zero") + "\n" + bar
    lines = [tr(uid, "streak_line", n=cur, d=_days_word(uid, cur)), bar]
    if best > cur:
        lines.append(tr(uid, "streak_best", b=f"{best} {_days_word(uid, best)}"))
    if today not in days:
        lines.append(tr(uid, "streak_warn"))
    return "\n".join(lines)

async def _profile_text(uid: int, name: str) -> str:
    async with db_pool.acquire() as conn:
        st = await conn.fetchrow(
            "SELECT (SELECT COUNT(*) FROM track_plays WHERE user_id=$1) AS plays, "
            "(SELECT COUNT(DISTINCT track_id) FROM track_plays WHERE user_id=$1) AS uniq, "
            "(SELECT COUNT(*) FROM favorites WHERE user_id=$1) AS favs, "
            "(SELECT COUNT(*) FROM playlists WHERE user_id=$1) AS pls, "
            "(SELECT joined_at FROM users WHERE user_id=$1) AS joined", uid)
        tops = await conn.fetch(
            "SELECT t.artist, t.title, COUNT(*) AS c FROM track_plays p JOIN tracks t ON t.id = p.track_id "
            "WHERE p.user_id=$1 GROUP BY t.id, t.artist, t.title", uid)
        stamps = await conn.fetch(
            "SELECT DISTINCT date_trunc('minute', played_at) AS played_at FROM track_plays "
            "WHERE user_id=$1 AND played_at >= CURRENT_TIMESTAMP - INTERVAL '400 days'", uid)
    top = None
    cnt, shown = {}, {}
    for r_ in tops:   # исполнитель берём из тега или (если там ник канала) из названия «Artist – Title»
        nm = real_artist(r_['artist'], r_['title'])
        if nm:
            cnt[nm.lower()] = cnt.get(nm.lower(), 0) + r_['c']
            shown.setdefault(nm.lower(), nm)
    if cnt:
        k = max(cnt, key=lambda x: cnt[x])
        top = {"artist": shown[k], "c": cnt[k]}
    tz_days = {_to_local_date(r['played_at']) for r in stamps}
    SEP = "━━━━━━━━━━━━━━"
    head = f"👤 <b>{html.escape(name or str(uid))}</b>"
    try:
        async with db_pool.acquire() as conn:
            await _ensure_donations(conn)
            if await conn.fetchval("SELECT 1 FROM donations WHERE user_id=$1 AND NOT refunded LIMIT 1", uid):
                head += " 💎"
    except Exception as e:
        logging.warning(f"donor badge: {e}")
    if st['joined']:
        head += "\n<i>" + tr(uid, "prof_since", d=_to_local_date(st['joined']).strftime('%d.%m.%Y')) + "</i>"
    lines = [head, SEP, _streak_block(uid, tz_days), SEP]
    if st['plays']:
        lines.append(tr(uid, "prof_plays", n=st['plays'], u=st['uniq']))
    else:
        lines.append(tr(uid, "prof_empty"))
    lines.append(tr(uid, "prof_favs", f=st['favs'], p=st['pls']))
    if st['plays'] and top:
        lines.append(tr(uid, "prof_top", a=html.escape(clean_artist(top['artist'])), c=top['c']))
    return "\n".join(lines)

def _profile_kb(uid: int, remind: bool = True) -> InlineKeyboardMarkup:
    b = lambda key, cb: InlineKeyboardButton(text=tr(uid, key), callback_data=cb)
    return InlineKeyboardMarkup(inline_keyboard=[
        [b("b_fav", "pf_fav"), b("b_pl", "pf_pl")],
        [b("b_hist", "pf_hist"), b("b_winners", "pf_win")],
        [b("b_lang", "pf_lang")],
        [b("rem_toggle_on" if remind else "rem_toggle_off", "pf_rem")],
        [b("b_donate", "pf_don"), b("b_promo", "pf_promo")],
    ])

async def _get_remind(uid: int) -> bool:
    async with db_pool.acquire() as conn:
        v = await conn.fetchval("SELECT streak_remind FROM users WHERE user_id=$1", uid)
    return True if v is None else bool(v)

@dp.message(F.text.in_(btn_all("b_profile")))
@dp.message(Command("profile"))
async def profile_cmd(m: types.Message, state: FSMContext):
    await state.clear()
    try:
        uid = m.from_user.id
        await m.answer(await _profile_text(uid, m.from_user.first_name),
                       reply_markup=_profile_kb(uid, await _get_remind(uid)), parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в profile_cmd: {e}")

@dp.callback_query(F.data.startswith("pf_"))
async def profile_cb(c: types.CallbackQuery, state: FSMContext):
    uid = c.from_user.id
    try:
        act = c.data[3:]
        if act == "rem":
            async with db_pool.acquire() as conn:
                now = await conn.fetchval(
                    "UPDATE users SET streak_remind = NOT COALESCE(streak_remind, TRUE) WHERE user_id=$1 "
                    "RETURNING streak_remind", uid)
            now = True if now is None else bool(now)
            try:
                await c.message.edit_reply_markup(reply_markup=_profile_kb(uid, now))
            except Exception:
                pass
            await c.answer(tr(uid, "rem_on_toast" if now else "rem_off_toast"))
            return
        await c.answer()
        if act == "fav":
            await show_fav_page(uid, 0, c.message)
        elif act == "pl":
            await _pl_show(uid, c.message, state)
        elif act == "hist":
            await _hist_show(uid, c.message)
        elif act == "win":
            text, kb = await _winners_view(uid, "week", 0)
            await c.message.answer(text, reply_markup=kb, parse_mode="HTML")
        elif act == "lang":
            await _lang_show(uid, c.message, state)
        elif act == "don":
            await _donate_show(uid, c.message, state)
        elif act == "promo":
            await _promo_start(uid, c.message, state)
    except Exception as e:
        logging.error(f"Ошибка в profile_cb: {e}")

# --- ПОБЕДИТЕЛИ ГОЛОСОВАНИЙ ---
WIN_TABS = ("week", "day", "bass", "artist")
WIN_PAGE = 8

async def _winners_view(uid: int, tab: str, page: int):
    if tab not in WIN_TABS:
        tab = "week"
    page = max(page, 0)
    async with db_pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT * FROM (
                SELECT DISTINCT ON (s.id) s.id AS sid, s.period, t.id AS tid, t.artist, t.title, COUNT(v.id) AS cnt,
                       COALESCE(s.closed_at, s.closes_at, s.created_at) AS dt
                FROM vote_sessions s
                JOIN votes v ON v.session_id = s.id
                JOIN tracks t ON t.id = v.track_id
                WHERE s.status = 'closed' AND s.vote_type = $1
                GROUP BY s.id, s.period, t.id, t.artist, t.title, s.closed_at, s.closes_at, s.created_at
                ORDER BY s.id, COUNT(v.id) DESC, t.id
            ) w ORDER BY dt DESC, sid DESC LIMIT $2 OFFSET $3
        """, tab, WIN_PAGE + 1, page * WIN_PAGE)
    more = len(rows) > WIN_PAGE
    rows = rows[:WIN_PAGE]
    title = tr(uid, "win_title", tab=tr(uid, f"win_t_{tab}"))
    if not rows and page == 0:
        text = title + "\n\n" + tr(uid, "win_none")
    else:
        blocks = []
        for i, r in enumerate(rows):
            d = _to_local_date(r['dt']).strftime('%d.%m.%y') if r['dt'] else ""
            extra = f"🗳 {r['cnt']}" + (f" · {d}" if d else "")
            if tab == "artist":
                extra = (html.escape(r['period']) + " · " if r['period'] else "") + extra
            blocks.append(track_line(i, r['artist'], r['title'], extra=extra))
        text = title + "\n\n" + "\n\n".join(blocks) + "\n\n" + tr(uid, "tap_listen")
    tabs = [InlineKeyboardButton(text=("✅ " if t == tab else "") + tr(uid, f"win_t_{t}"), callback_data=f"wn_{t}_0") for t in WIN_TABS]
    kb_rows = num_buttons([r['tid'] for r in rows])
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="◀️", callback_data=f"wn_{tab}_{page - 1}"))
    if more:
        nav.append(InlineKeyboardButton(text="▶️", callback_data=f"wn_{tab}_{page + 1}"))
    if nav:
        kb_rows.append(nav)
    kb_rows.append(tabs[:2])
    kb_rows.append(tabs[2:])
    return text, InlineKeyboardMarkup(inline_keyboard=kb_rows)

@dp.message(F.text.in_(btn_all("b_winners")))
@dp.message(Command("winners"))
async def winners_cmd(m: types.Message):
    try:
        text, kb = await _winners_view(m.from_user.id, "week", 0)
        await m.answer(text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в winners_cmd: {e}")

@dp.callback_query(F.data.startswith("wn_"))
async def winners_cb(c: types.CallbackQuery):
    try:
        _, tab, page = c.data.split("_")
        text, kb = await _winners_view(c.from_user.id, tab, int(page))
        try:
            await c.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
        except Exception as e:
            if "not modified" not in str(e).lower():
                raise
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в winners_cb: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

# --- НАПОМИНАНИЯ О СЕРИИ ---
STREAK_REMIND_HOUR = int(os.environ.get("STREAK_REMIND_HOUR", "20"))   # во сколько напоминать (по времени бота)
STREAK_REMIND_MIN = int(os.environ.get("STREAK_REMIND_MIN", "3"))      # с какой длины серии напоминать
STREAK_REMIND_ON = os.environ.get("STREAK_REMIND", "1") != "0"         # STREAK_REMIND=0 — выключить совсем

STREAK_LAST = {"date": None, "targets": None, "sent": None}   # последний запуск рассылки (для /remindcheck)

async def _streak_targets(today):
    """Кому сейчас положено напоминание: [(user_id, серия)]."""
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT DISTINCT p.user_id, date_trunc('minute', p.played_at) AS h FROM track_plays p "
            "JOIN users u ON u.user_id = p.user_id "
            "WHERE p.played_at >= CURRENT_TIMESTAMP - INTERVAL '120 days' AND u.is_active = TRUE "
            "AND COALESCE(u.streak_remind, TRUE) AND u.streak_reminded_on IS DISTINCT FROM $1", today)
    per_user = {}
    for r in rows:
        per_user.setdefault(r['user_id'], set()).add(_to_local_date(r['h']))
    targets = []
    for uid, days in per_user.items():
        if today in days:
            continue
        cur, _, _ = _streak_info(days, today)
        if cur >= STREAK_REMIND_MIN:
            targets.append((uid, cur))
    return targets

async def send_streak_reminders() -> int:
    """Раз в день: тем, у кого серия >= STREAK_REMIND_MIN и сегодня ещё не слушали. Возвращает, сколько отправлено."""
    today = datetime.datetime.now(_bot_tz()).date()
    targets = await _streak_targets(today)
    STREAK_LAST.update(date=today, targets=len(targets), sent=0)
    if not targets:
        return 0
    async with db_pool.acquire() as conn:
        lrows = await conn.fetch("SELECT user_id, lang FROM users WHERE user_id = ANY($1::bigint[])", [u for u, _ in targets])
    langs = {x['user_id']: x['lang'] for x in lrows}
    sent = 0
    for uid, cur in targets:
        lang = USER_LANG.get(uid) or (langs.get(uid) if langs.get(uid) in LANGS else "ru")
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=tr(lang, "rem_btn_play"), callback_data="srem_play")],
            [InlineKeyboardButton(text=tr(lang, "rem_btn_off"), callback_data="srem_off")],
        ])
        try:
            await bot.send_message(uid, tr(lang, "rem_msg", n=cur, d=_days_word(lang, cur)), parse_mode="HTML", reply_markup=kb)
            sent += 1
        except Exception as e:
            err = str(e).lower()
            if any(w in err for w in ("blocked", "deactivated", "not found", "forbidden", "chat not found")):
                async with db_pool.acquire() as conn:
                    await conn.execute("UPDATE users SET is_active=FALSE WHERE user_id=$1", uid)
            else:
                logging.info(f"Напоминание о серии для {uid} не отправлено: {e}")
        async with db_pool.acquire() as conn:
            await conn.execute("UPDATE users SET streak_reminded_on=$1 WHERE user_id=$2", today, uid)
        await asyncio.sleep(0.05)
    STREAK_LAST["sent"] = sent
    return sent

@dp.message(Command("remindcheck"))
async def remindcheck_cmd(m: types.Message):
    """Админ: почему приходят/не приходят напоминания о серии."""
    if m.from_user.id != ADMIN_ID:
        return
    try:
        now = datetime.datetime.now(_bot_tz())
        today = now.date()
        uid = m.from_user.id
        targets = await _streak_targets(today)
        async with db_pool.acquire() as conn:
            stamps = await conn.fetch(
                "SELECT DISTINCT date_trunc('minute', played_at) AS h FROM track_plays "
                "WHERE user_id=$1 AND played_at >= CURRENT_TIMESTAMP - INTERVAL '120 days'", uid)
            u = await conn.fetchrow("SELECT is_active, COALESCE(streak_remind, TRUE) AS rem, streak_reminded_on FROM users WHERE user_id=$1", uid)
        days = {_to_local_date(r['h']) for r in stamps}
        cur, best, _ = _streak_info(days, today)
        mine = next((c for t, c in targets if t == uid), None)
        last = STREAK_LAST["date"]
        lines = [
            "🔔 <b>Напоминания о серии</b>",
            f"Сейчас у бота: {now:%d.%m %H:%M} · отправка с {STREAK_REMIND_HOUR}:00 до 22:59",
            f"Функция {'включена' if STREAK_REMIND_ON else 'ВЫКЛЮЧЕНА (STREAK_REMIND=0)'} · минимум серии: {STREAK_REMIND_MIN}",
            f"Последний запуск с момента старта бота: " + (f"{last:%d.%m}, подходило {STREAK_LAST['targets']}, отправлено {STREAK_LAST['sent']}" if last else "ещё не было"),
            f"Подходят под напоминание прямо сейчас: {len(targets)}",
            "",
            f"<b>У тебя:</b> серия {cur} (рекорд {best}), слушал сегодня: {'да' if today in days else 'нет'}, "
            f"напоминания: {'вкл' if u and u['rem'] else 'выкл'}, последнее: {u['streak_reminded_on'] if u and u['streak_reminded_on'] else '—'}",
            ("✅ Тебе напоминание положено." if mine else "ℹ️ Тебе напоминание сейчас не положено (серия короче минимума, ты уже слушал сегодня, оно выключено или уже было сегодня)."),
        ]
        await m.answer("\n".join(lines), parse_mode="HTML")
    except Exception as e:
        logging.error(f"remindcheck: {e}")
        await m.answer(f"❌ {e}")

@dp.callback_query(F.data == "srem_play")
async def streak_remind_play(c: types.CallbackQuery):
    await _send_random_track(c, c.from_user.id, "NOT COALESCE(is_bass, FALSE)")

@dp.callback_query(F.data == "srem_off")
async def streak_remind_off(c: types.CallbackQuery):
    try:
        async with db_pool.acquire() as conn:
            await conn.execute("UPDATE users SET streak_remind=FALSE WHERE user_id=$1", c.from_user.id)
        try:
            await c.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        await c.answer(tr(c.from_user.id, "rem_off_done"), show_alert=True)
    except Exception as e:
        logging.error(f"Ошибка в streak_remind_off: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

async def streak_remind_loop():
    """Каждые 10 минут проверяет, не пора ли отправить напоминания (раз в сутки в STREAK_REMIND_HOUR)."""
    last_run = None
    await asyncio.sleep(60)
    while True:
        try:
            now = datetime.datetime.now(_bot_tz())
            if STREAK_REMIND_HOUR <= now.hour <= 22 and last_run != now.date():
                last_run = now.date()
                n = await send_streak_reminders()
                logging.info(f"🔔 Напоминаний о серии отправлено: {n}")
        except Exception as e:
            logging.warning(f"streak_remind_loop: {e}")
        await asyncio.sleep(600)

# --- НЕДАВНЕЕ / ДЛЯ ТЕБЯ / БАС ---
@dp.message(F.text.in_(btn_all("b_hist")))
async def hist_cmd(m: types.Message):
    await _hist_show(m.from_user.id, m)

async def _hist_show(uid: int, m):
    try:
        async with db_pool.acquire() as conn:
            res = await conn.fetch(
                "SELECT t.id, t.title, t.artist, MAX(p.played_at) AS last FROM track_plays p "
                "JOIN tracks t ON t.id = p.track_id WHERE p.user_id = $1 "
                "GROUP BY t.id, t.title, t.artist ORDER BY last DESC LIMIT 10", uid)
        if not res:
            await m.answer(tr(uid, "hist_none"))
            return
        await m.answer(tr(uid, "hist_head") + "\n\n" + tr(uid, "search_pick"),
                       reply_markup=InlineKeyboardMarkup(inline_keyboard=track_buttons(res)),
                       parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в hist_cmd: {e}")

FOR_YOU_SQL = """
WITH mine AS (
    SELECT track_id, 3 AS w FROM favorites WHERE user_id = $1
    UNION ALL
    SELECT track_id, 1 AS w FROM track_plays
    WHERE user_id = $1 AND played_at >= CURRENT_TIMESTAMP - INTERVAL '120 days'
), mine_w AS (
    SELECT track_id, SUM(w) AS w FROM mine GROUP BY track_id
), art AS (
    SELECT __RA_T__ AS a, SUM(m.w) AS w FROM mine_w m JOIN tracks t ON t.id = m.track_id
    WHERE __RA_T__ <> ''
    GROUP BY 1
), peers AS (
    SELECT p.user_id, COUNT(DISTINCT p.track_id) AS c FROM track_plays p
    JOIN mine_w m ON m.track_id = p.track_id
    WHERE p.user_id IS NOT NULL AND p.user_id <> $1
    GROUP BY p.user_id ORDER BY c DESC LIMIT 200
), co AS (
    SELECT p.track_id, SUM(pe.c) AS s FROM track_plays p JOIN peers pe ON pe.user_id = p.user_id
    GROUP BY p.track_id
), played AS (
    SELECT track_id FROM track_plays WHERE user_id = $1 AND played_at >= CURRENT_TIMESTAMP - INTERVAL '30 days'
    UNION SELECT track_id FROM favorites WHERE user_id = $1
)
SELECT t.id, t.title, t.artist,
       COALESCE(a.w, 0) * 2.0 + COALESCE(co.s, 0) * 1.0 + LN(1 + COALESCE(t.plays, 0)) AS score
FROM tracks t
LEFT JOIN art a ON a.a = __RA_T__
LEFT JOIN co ON co.track_id = t.id
WHERE t.id NOT IN (SELECT track_id FROM played) AND NOT COALESCE(t.is_bass, FALSE)
ORDER BY score DESC, t.id DESC
LIMIT 30
""".replace("__RA_T__", sql_real_artist("t"))

async def _foryou_show(uid: int, target, edit: bool = False):
    async with db_pool.acquire() as conn:
        n = await conn.fetchval(
            "SELECT (SELECT COUNT(*) FROM track_plays WHERE user_id=$1) + (SELECT COUNT(*) FROM favorites WHERE user_id=$1)", uid)
        rows = await conn.fetch(FOR_YOU_SQL, uid)
    if not rows:
        text, kb = tr(uid, "foryou_none"), None
    else:
        pick = sorted(random.sample(list(rows), min(10, len(rows))), key=lambda r: -float(r['score']))
        text = (tr(uid, "foryou_head") + ("\n\n" + tr(uid, "foryou_cold") if (n or 0) < 3 else "")
                + "\n\n" + tr(uid, "search_pick"))
        kb_rows = track_buttons(pick)
        kb_rows.append([InlineKeyboardButton(text=tr(uid, "foryou_more"), callback_data="fy_more")])
        kb = InlineKeyboardMarkup(inline_keyboard=kb_rows)
    if edit:
        await target.edit_text(text, reply_markup=kb, parse_mode="HTML")
    else:
        await target.answer(text, reply_markup=kb, parse_mode="HTML")

@dp.message(F.text.in_(btn_all("b_foryou")))
async def foryou_cmd(m: types.Message):
    try:
        await _foryou_show(m.from_user.id, m)
    except Exception as e:
        logging.error(f"Ошибка в foryou_cmd: {e}")

@dp.callback_query(F.data == "fy_more")
async def foryou_more_cb(c: types.CallbackQuery):
    try:
        await _foryou_show(c.from_user.id, c.message, edit=True)
        await c.answer()
    except Exception as e:
        if "not modified" in str(e).lower():
            await c.answer()
        else:
            logging.error(f"Ошибка в foryou_more_cb: {e}")
            await c.answer(tr(c.from_user.id, "err"), show_alert=True)

async def _bass_view(uid: int, mode: str):
    order = "created_at DESC, id DESC" if mode == "new" else "plays DESC NULLS LAST, id DESC"
    async with db_pool.acquire() as conn:
        res = await conn.fetch(f"SELECT id, title, artist, plays FROM tracks WHERE is_bass ORDER BY {order} LIMIT 10")
    if not res:
        return tr(uid, "bass_none"), None
    head = tr(uid, "bass_head", mode=tr(uid, "bass_new" if mode == "new" else "bass_top"))
    medals = ["🥇", "🥈", "🥉"]
    blocks = []
    for i, t in enumerate(res):
        b = track_line(i, t['artist'], t['title'], extra=f"{t['plays'] or 0} 🎧")
        if mode != "new" and i < 3:
            b = b.replace(DIGITS[i], medals[i], 1)
        blocks.append(b)
    kb_rows = num_buttons([t['id'] for t in res])
    kb_rows.append([
        InlineKeyboardButton(text=tr(uid, "bass_top"), callback_data="bass_top"),
        InlineKeyboardButton(text=tr(uid, "bass_new"), callback_data="bass_new"),
    ])
    kb_rows.append([InlineKeyboardButton(text=tr(uid, "bass_rnd"), callback_data="bass_rnd")])
    return head + "\n\n" + "\n\n".join(blocks) + "\n\n" + tr(uid, "tap_listen"), InlineKeyboardMarkup(inline_keyboard=kb_rows)

@dp.message(F.text.in_(btn_all("b_bass")))
async def bass_cmd(m: types.Message):
    try:
        text, kb = await _bass_view(m.from_user.id, "top")
        await m.answer(text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в bass_cmd: {e}")

@dp.callback_query(F.data.in_({"bass_top", "bass_new"}))
async def bass_mode_cb(c: types.CallbackQuery):
    try:
        text, kb = await _bass_view(c.from_user.id, c.data[5:])
        try:
            await c.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
        except Exception as e:
            if "not modified" not in str(e).lower():
                raise
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в bass_mode_cb: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

@dp.callback_query(F.data == "bass_rnd")
async def bass_rnd_cb(c: types.CallbackQuery):
    await _send_random_track(c, c.from_user.id, "is_bass")

@dp.message(F.text.in_(btn_all("b_new")))
async def new_tracks(m: types.Message):
    try:
        async with db_pool.acquire() as conn:
            res = await conn.fetch(
                "SELECT id, title, artist, created_at FROM tracks WHERE NOT COALESCE(is_bass, FALSE) ORDER BY created_at DESC LIMIT 10"
            )
        if not res:
            await m.answer(tr(m.from_user.id, "new_none"))
            return
        kb = InlineKeyboardMarkup(inline_keyboard=track_buttons(res))
        await m.answer(
            tr(m.from_user.id, "new_head") + "\n\n" + tr(m.from_user.id, "search_pick"),
            reply_markup=kb,
            parse_mode="HTML"
        )
    except Exception as e:
        logging.error(f"Ошибка в new_tracks: {e}")

@dp.callback_query(F.data == "rnd_fav")
async def rnd_fav_cb(c: types.CallbackQuery):
    try:
        async with db_pool.acquire() as conn:
            track_ids = await conn.fetch(
                "SELECT track_id FROM favorites WHERE user_id=$1", c.from_user.id
            )
        if not track_ids:
            await c.answer(tr(c.from_user.id, "fav_empty_alert"), show_alert=True)
            return
        ids = [r['track_id'] for r in track_ids]
        chosen = random.choice(ids)
        async with db_pool.acquire() as conn:
            r = await conn.fetchrow("SELECT id, file_id FROM tracks WHERE id=$1", chosen)
            if r:
                await log_play(conn, chosen, c.from_user.id)
        kb = await track_keyboard(r['id'], c.from_user.id)
        await c.message.answer_audio(r['file_id'], reply_markup=kb)
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в rnd_fav_cb: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

@dp.callback_query(F.data.startswith("rnd_pl_"))
async def rnd_pl_cb(c: types.CallbackQuery):
    try:
        pid = int(c.data.split("_")[2])
        async with db_pool.acquire() as conn:
            pl = await conn.fetchrow(
                "SELECT id FROM playlists WHERE id=$1 AND user_id=$2", pid, c.from_user.id
            )
            if not pl:
                await c.answer("❌", show_alert=True)
                return
            track_ids = await conn.fetch(
                "SELECT track_id FROM playlist_tracks WHERE playlist_id=$1", pid
            )
        if not track_ids:
            await c.answer(tr(c.from_user.id, "pl_empty_alert"), show_alert=True)
            return
        ids = [r['track_id'] for r in track_ids]
        chosen = random.choice(ids)
        async with db_pool.acquire() as conn:
            r = await conn.fetchrow("SELECT id, file_id FROM tracks WHERE id=$1", chosen)
            if r:
                await log_play(conn, chosen, c.from_user.id)
        kb = await track_keyboard(r['id'], c.from_user.id)
        await c.message.answer_audio(r['file_id'], reply_markup=kb)
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в rnd_pl_cb: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

@dp.message(F.text.in_(btn_all("b_pl")))
async def spl(m: types.Message, state: FSMContext):
    await _pl_show(m.from_user.id, m, state)

async def _pl_show(uid: int, m, state: FSMContext):
    await state.clear()
    pool = await get_db()
    try:
        async with pool.acquire() as conn:
            res = await conn.fetch("SELECT id, name FROM playlists WHERE user_id=$1", uid)
        count = len(res)
        rows = [
            [
                InlineKeyboardButton(text=f"📋 {p['name']}", callback_data=f"opl_{p['id']}"),
                InlineKeyboardButton(text="🗑", callback_data=f"delpl_{p['id']}")
            ]
            for p in res
        ]
        if count < MAX_PLAYLISTS:
            rows.append([InlineKeyboardButton(
                text=tr(uid, "pls_new", c=count, m=MAX_PLAYLISTS), callback_data="plnew"
            )])
        else:
            rows.append([InlineKeyboardButton(
                text=tr(uid, "pls_limit", m=MAX_PLAYLISTS), callback_data="noop"
            )])
        if count:
            text = tr(uid, "pls_head", c=count, m=MAX_PLAYLISTS)
        else:
            text = tr(uid, "pls_none")
        await m.answer(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в spl: {e}")

@dp.callback_query(F.data == "plnew")
async def cpn(c: types.CallbackQuery, state: FSMContext):
    await state.set_state(PlaylistForm.waiting_name)
    await c.message.answer(tr(c.from_user.id, "pl_ask_name"))
    await c.answer()

@dp.message(PlaylistForm.waiting_name)
async def rpn(m: types.Message, state: FSMContext):
    n = m.text.strip()
    if not n or len(n) > 50:
        await m.answer(tr(m.from_user.id, "pl_bad_name"))
        return
    pool = await get_db()
    try:
        async with pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT COUNT(*) FROM playlists WHERE user_id=$1", m.from_user.id
            )
            if count >= MAX_PLAYLISTS:
                await state.clear()
                await m.answer(tr(m.from_user.id, "pl_max", m=MAX_PLAYLISTS))
                return
            await conn.execute("INSERT INTO playlists (user_id, name) VALUES ($1, $2)", m.from_user.id, n)
        await state.clear()
        await m.answer(tr(m.from_user.id, "pl_created", name=html.escape(n)), parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в rpn: {e}")

@dp.callback_query(F.data.startswith("delpl_"))
async def dpl(c: types.CallbackQuery):
    try:
        pid = int(c.data.split("_")[1])
        pool = await get_db()
        async with pool.acquire() as conn:
            if not await conn.fetchval("SELECT 1 FROM playlists WHERE id=$1 AND user_id=$2", pid, c.from_user.id):
                await c.answer("❌", show_alert=True)
                return
            await conn.execute("DELETE FROM playlists WHERE id=$1", pid)
        await c.answer(tr(c.from_user.id, "pl_deleted"))
        try: await c.message.delete()
        except: pass
    except Exception as e:
        logging.error(f"Ошибка в dpl: {e}")

@dp.callback_query(F.data.startswith("opl_"))
async def opl(c: types.CallbackQuery):
    try:
        pid = int(c.data.split("_")[1])
        await show_playlist_page(pid, c.from_user.id, 0, c, edit=False)
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в opl: {e}")

@dp.callback_query(F.data.startswith("oplp_"))
async def oplp(c: types.CallbackQuery):
    try:
        parts = c.data.split("_")
        pid, page = int(parts[1]), int(parts[2])
        await show_playlist_page(pid, c.from_user.id, page, c, edit=True)
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в oplp: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

@dp.callback_query(F.data.startswith("topl_"))
async def cpl(c: types.CallbackQuery):
    try:
        tid = int(c.data.split("_")[1])
        pool = await get_db()
        async with pool.acquire() as conn:
            pls = await conn.fetch("SELECT id, name FROM playlists WHERE user_id=$1", c.from_user.id)
        if not pls:
            await c.answer(tr(c.from_user.id, "pl_first"), show_alert=True)
            return
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=f"📋 {p['name']}", callback_data=f"apl_{p['id']}_{tid}")]
            for p in pls
        ])
        await c.message.answer(tr(c.from_user.id, "pl_which"), reply_markup=kb, parse_mode="HTML")
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в cpl: {e}")

@dp.callback_query(F.data.startswith("apl_"))
async def apl(c: types.CallbackQuery):
    try:
        p = c.data.split("_")
        pid, tid = int(p[1]), int(p[2])
        pool = await get_db()
        async with pool.acquire() as conn:
            ok = await conn.fetchval(
                "INSERT INTO playlist_tracks (playlist_id, track_id) SELECT $1, id FROM tracks WHERE id = $2 "
                "ON CONFLICT DO NOTHING RETURNING 1", pid, tid)
            gone = not ok and not await conn.fetchval("SELECT 1 FROM tracks WHERE id=$1", tid)
        if gone:
            await c.answer(tr(c.from_user.id, "not_found"), show_alert=True)
            return
        await c.answer(tr(c.from_user.id, "pl_added"))
        try: await c.message.delete()
        except: pass
    except Exception as e:
        logging.error(f"Ошибка в apl: {e}")

@dp.callback_query(F.data.startswith("rmpl_"))
async def rmpl(c: types.CallbackQuery):
    try:
        p = c.data.split("_")
        pid, tid = int(p[1]), int(p[2])
        page = int(p[3]) if len(p) > 3 else 0
        pool = await get_db()
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM playlist_tracks WHERE playlist_id=$1 AND track_id=$2",
                pid, tid
            )
        await c.answer(tr(c.from_user.id, "pl_removed"))
        await show_playlist_page(pid, c.from_user.id, page, c, edit=True)
    except Exception as e:
        logging.error(f"Ошибка в rmpl: {e}")

@dp.callback_query(F.data.startswith("var_"))
async def switch_version(c: types.CallbackQuery):
    """Переключение обычная ↔ бас версии: заменяем аудио в том же сообщении (если не вышло — шлём новым)."""
    try:
        tid = int(c.data.split("_")[1])
        uid = c.from_user.id
        async with db_pool.acquire() as conn:
            r = await conn.fetchrow("SELECT id, file_id FROM tracks WHERE id=$1", tid)
            if not r:
                await c.answer(tr(uid, "not_found"), show_alert=True)
                return
            await log_play(conn, tid, uid)
        kb = await track_keyboard(tid, uid)
        try:
            await c.message.edit_media(types.InputMediaAudio(media=r['file_id']), reply_markup=kb)
        except Exception as e:
            if "not modified" in str(e).lower():
                pass
            else:
                logging.info(f"edit_media не удалось ({e}), отправляю новым сообщением")
                await c.message.answer_audio(r['file_id'], reply_markup=kb)
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в switch_version: {e}")

@dp.callback_query(F.data.startswith("track_"))
async def st(c: types.CallbackQuery):
    try:
        tid = int(c.data.split("_")[1])
        pool = await get_db()
        async with pool.acquire() as conn:
            r = await conn.fetchrow("SELECT id, file_id FROM tracks WHERE id=$1", tid)
            if not r:
                await c.answer(tr(c.from_user.id, "not_found"), show_alert=True)
                return
            await log_play(conn, tid, c.from_user.id)
        await c.message.answer_audio(r['file_id'], reply_markup=await track_keyboard(tid, c.from_user.id))
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в st: {e}")

@dp.callback_query(F.data.startswith("del_"))
async def dt(c: types.CallbackQuery):
    if c.from_user.id != ADMIN_ID:
        await c.answer("❌", show_alert=True)
        return
    try:
        tid = int(c.data.split("_")[1])
        pool = await get_db()
        async with pool.acquire() as conn:
            if not await conn.fetchval("SELECT 1 FROM tracks WHERE id=$1", tid):
                await c.answer("❌ Не найден", show_alert=True)
                return
            await conn.execute("DELETE FROM tracks WHERE id=$1", tid)
        await c.answer("✅ Удалено", show_alert=True)
        try: await c.message.delete()
        except: pass
    except Exception as e:
        logging.error(f"Ошибка в dt: {e}")

@dp.callback_query(F.data.startswith("fav_"))
async def fav(c: types.CallbackQuery):
    try:
        tid = int(c.data.split("_")[1])
        pool = await get_db()
        async with pool.acquire() as conn:
            ok = await conn.fetchval(
                "INSERT INTO favorites (user_id, track_id) SELECT $1, id FROM tracks WHERE id = $2 "
                "ON CONFLICT DO NOTHING RETURNING 1", c.from_user.id, tid)
            gone = not ok and not await conn.fetchval("SELECT 1 FROM tracks WHERE id=$1", tid)
        if gone:
            await c.answer(tr(c.from_user.id, "not_found"), show_alert=True)
            return
        await c.answer(tr(c.from_user.id, "fav_added"))
        try:
            await c.message.edit_reply_markup(reply_markup=await track_keyboard(tid, c.from_user.id))
        except: pass
    except Exception as e:
        logging.error(f"Ошибка в fav: {e}")

@dp.callback_query(F.data.regexp(r"^(favo|favd|favq|ufm)_\d+"))
async def fav_manage_cb(c: types.CallbackQuery):
    try:
        p = c.data.split("_")
        uid = c.from_user.id
        if p[0] == "ufm":
            tid, page = int(p[1]), int(p[2])
            pool = await get_db()
            async with pool.acquire() as conn:
                await conn.execute("DELETE FROM favorites WHERE user_id=$1 AND track_id=$2", uid, tid)
            await c.answer(tr(uid, "fav_removed"))
            await show_fav_page(uid, page, c, edit=True, manage=True)
            return
        page = int(p[1])
        await c.answer()
        await show_fav_page(uid, page, c, edit=True, manage=p[0] in ("favo", "favq"))
    except Exception as e:
        if "not modified" not in str(e).lower():
            logging.error(f"Ошибка в fav_manage_cb: {e}")

@dp.callback_query(F.data.regexp(r"^(plmo|plmd|plmp|plmr)_\d+"))
async def pl_manage_cb(c: types.CallbackQuery):
    try:
        p = c.data.split("_")
        uid = c.from_user.id
        pid = int(p[1])
        if p[0] == "plmr":
            tid, page = int(p[2]), int(p[3])
            pool = await get_db()
            async with pool.acquire() as conn:
                own = await conn.fetchval("SELECT 1 FROM playlists WHERE id=$1 AND user_id=$2", pid, uid)
                if own:
                    await conn.execute("DELETE FROM playlist_tracks WHERE playlist_id=$1 AND track_id=$2", pid, tid)
            await c.answer(tr(uid, "pl_removed"))
            await show_playlist_page(pid, uid, page, c, edit=True, manage=True)
            return
        page = int(p[2])
        await c.answer()
        await show_playlist_page(pid, uid, page, c, edit=True, manage=p[0] in ("plmo", "plmp"))
    except Exception as e:
        if "not modified" not in str(e).lower():
            logging.error(f"Ошибка в pl_manage_cb: {e}")

@dp.callback_query(F.data.startswith("unfav_"))
async def unfav(c: types.CallbackQuery):
    try:
        parts = c.data.split("_")
        if parts[1] == "f":
            tid = int(parts[2])
            page = int(parts[3]) if len(parts) > 3 else 0
            pool = await get_db()
            async with pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM favorites WHERE user_id=$1 AND track_id=$2",
                    c.from_user.id, tid
                )
            await c.answer(tr(c.from_user.id, "fav_removed"))
            await show_fav_page(c.from_user.id, page, c, edit=True)
        else:
            tid = int(parts[1])
            pool = await get_db()
            async with pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM favorites WHERE user_id=$1 AND track_id=$2",
                    c.from_user.id, tid
                )
            await c.answer(tr(c.from_user.id, "fav_removed"))
            try:
                await c.message.edit_reply_markup(reply_markup=await track_keyboard(tid, c.from_user.id))
            except: pass
    except Exception as e:
        logging.error(f"Ошибка в unfav: {e}")

# --- РЕКОМЕНДАЦИИ ---

@dp.callback_query(F.data.startswith("rec_"))
async def rec_cmd(c: types.CallbackQuery):
    try:
        tid = int(c.data.split("_")[1])
        pool = await get_db()
        async with pool.acquire() as conn:
            track = await conn.fetchrow("SELECT id, title, artist, COALESCE(is_bass, FALSE) AS is_bass FROM tracks WHERE id=$1", tid)
            if not track:
                await c.answer(tr(c.from_user.id, "not_found"), show_alert=True)
                return
            cls = "COALESCE(is_bass, FALSE) = " + ("TRUE" if track['is_bass'] else "FALSE")
            recs = []
            artist = real_artist(track['artist'], track['title'])
            if artist:
                recs = list(await conn.fetch(
                    "SELECT id, title, artist FROM tracks "
                    f"WHERE {sql_real_artist('tracks')} = lower($1) AND id != $2 AND {cls} ORDER BY plays DESC LIMIT 5",
                    artist, tid
                ))
            if len(recs) < 5:
                need = 5 - len(recs)
                exclude = [tid] + [r['id'] for r in recs]
                placeholders = ', '.join(f'${i + 1}' for i in range(len(exclude)))
                top = list(await conn.fetch(
                    f"SELECT id, title, artist FROM tracks "
                    f"WHERE id NOT IN ({placeholders}) AND {cls} "
                    f"ORDER BY plays DESC LIMIT ${len(exclude) + 1}",
                    *exclude, need
                ))
                recs += top
        if not recs:
            await c.answer(tr(c.from_user.id, "no_similar"), show_alert=True)
            return
        ids = [r['id'] for r in recs]
        lines = [track_line(i, r['artist'], r['title']) for i, r in enumerate(recs)]
        title_str = html.escape(format_track(track['artist'], track['title']))
        h = tr(c.from_user.id, "similar_head", t=title_str) + "\n\n" + "\n\n".join(lines)
        kb = InlineKeyboardMarkup(inline_keyboard=num_buttons(ids))
        await c.message.answer(h, reply_markup=kb, parse_mode="HTML")
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в rec_cmd: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

@dp.message(Command("cancel"))
async def cancel_cmd(m: types.Message, state: FSMContext):
    cur = await state.get_state()
    if cur:
        await state.clear()
        await m.answer(tr(m.from_user.id, "cancelled"), reply_markup=get_menu(m.from_user.id))
    else:
        await m.answer(tr(m.from_user.id, "nothing_cancel"), reply_markup=get_menu(m.from_user.id))

# --- ПРОДВИЖЕНИЕ ТРЕКА ЗА STARS ---
PROMO_PRICE = int(os.environ.get("PROMO_PRICE", "100"))   # цена в Stars
_PROMO_READY = False

async def _ensure_promo(conn):
    global _PROMO_READY
    if not _PROMO_READY:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS promo_requests (id SERIAL PRIMARY KEY, user_id BIGINT NOT NULL, username TEXT, "
            "file_id TEXT NOT NULL, title TEXT, artist TEXT, caption TEXT, status TEXT DEFAULT 'pending', charge_id TEXT, "
            "created_at TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'))")
        _PROMO_READY = True

@dp.message(Command("promo"))
async def promo_cmd(m: types.Message, state: FSMContext):
    await _promo_start(m.from_user.id, m, state)

async def _send_promo_invoice(uid: int, rid: int):
    await bot.send_message(uid, tr(uid, "promo_approved", p=PROMO_PRICE), parse_mode="HTML")
    await bot.send_invoice(
        chat_id=uid,
        title=tr(uid, "promo_inv_title"), description=tr(uid, "promo_inv_desc"),
        payload=f"promo:{rid}", currency="XTR",
        prices=[LabeledPrice(label=tr(uid, "promo_inv_label"), amount=PROMO_PRICE)])

async def _promo_start(uid: int, m, state: FSMContext):
    await state.clear()
    async with db_pool.acquire() as conn:
        await _ensure_promo(conn)
        cur = await conn.fetchrow(
            "SELECT id, status FROM promo_requests WHERE user_id=$1 AND status IN ('pending','approved') ORDER BY id DESC LIMIT 1", uid)
    if cur:
        if cur['status'] == 'approved':
            try:
                await _send_promo_invoice(uid, cur['id'])
                return
            except Exception as e:
                logging.error(f"promo invoice resend: {e}")
        await m.answer(tr(uid, "promo_exists"))
        return
    await state.set_state(PromoForm.waiting_audio)
    await m.answer(tr(uid, "promo_intro", p=PROMO_PRICE), parse_mode="HTML")

@dp.message(PromoForm.waiting_audio, ~F.text.startswith("/"))
async def promo_not_audio(m: types.Message):
    await m.answer(tr(m.from_user.id, "promo_not_audio"))

@dp.message(PromoForm.waiting_caption, F.text & ~F.text.startswith("/"))
async def promo_caption(m: types.Message, state: FSMContext):
    uid = m.from_user.id
    cap = m.text.strip()
    if len(cap) > 300:
        await m.answer(tr(uid, "promo_long"))
        return
    if cap == "-":
        cap = ""
    data = await state.get_data()
    await state.clear()
    try:
        async with db_pool.acquire() as conn:
            await _ensure_promo(conn)
            rid = await conn.fetchval(
                "INSERT INTO promo_requests (user_id, username, file_id, title, artist, caption) VALUES ($1,$2,$3,$4,$5,$6) RETURNING id",
                uid, m.from_user.username, data["pf"], data.get("pt"), data.get("pa"), cap)
        await m.answer(tr(uid, "promo_sent"), reply_markup=get_menu(uid))
        if ADMIN_ID:
            await _promo_notify_admin(rid, uid, m.from_user.username, m.from_user.full_name, data, cap)
    except Exception as e:
        logging.error(f"promo_caption: {e}")
        await m.answer(tr(uid, "err"))

def _promo_kb(rid: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Одобрить", callback_data=f"pr_ok_{rid}"),
        InlineKeyboardButton(text="❌ Отклонить", callback_data=f"pr_no_{rid}")]])

async def _promo_notify_admin(rid, uid, username, full_name, data, cap):
    who = f"@{username}" if username else (full_name or str(uid))
    await bot.send_audio(ADMIN_ID, data["pf"])
    await bot.send_message(
        ADMIN_ID,
        f"📣 <b>Заявка на продвижение #{rid}</b>\nОт: {html.escape(who)} (id <code>{uid}</code>)\n"
        f"Трек: {html.escape(format_track(data.get('pa'), data.get('pt')) or '—')}\n"
        f"Подпись: {html.escape(cap) if cap else '—'}\nЦена: {PROMO_PRICE} ⭐️",
        parse_mode="HTML", reply_markup=_promo_kb(rid))

@dp.callback_query(F.data.startswith("pr_"))
async def promo_admin_cb(c: types.CallbackQuery):
    if c.from_user.id != ADMIN_ID:
        await c.answer()
        return
    try:
        _, act, rid = c.data.split("_")
        rid = int(rid)
        async with db_pool.acquire() as conn:
            await _ensure_promo(conn)
            r = await conn.fetchrow("SELECT id, user_id, status FROM promo_requests WHERE id=$1", rid)
            if not r or r['status'] != 'pending':
                await c.answer("Уже обработана", show_alert=True)
                return
            await conn.execute("UPDATE promo_requests SET status=$2 WHERE id=$1", rid, "approved" if act == "ok" else "rejected")
        await c.answer()
        try:
            await c.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        if act == "ok":
            try:
                await _send_promo_invoice(r['user_id'], rid)
                await c.message.answer(f"✅ Заявка #{rid} одобрена, счёт отправлен.")
            except Exception as e:
                await c.message.answer(f"⚠️ Одобрено, но счёт не отправился ({e}). Человек может открыть /promo, и счёт придёт снова.")
        else:
            try:
                await bot.send_message(r['user_id'], tr(r['user_id'], "promo_rejected"))
            except Exception:
                pass
            await c.message.answer(f"❌ Заявка #{rid} отклонена.")
    except Exception as e:
        logging.error(f"promo_admin_cb: {e}")

async def _promo_publish(rid: int, uid: int, charge_id: str):
    """После оплаты: публикуем пост в канале с пометкой «Реклама»."""
    async with db_pool.acquire() as conn:
        await _ensure_promo(conn)
        r = await conn.fetchrow("SELECT * FROM promo_requests WHERE id=$1", rid)
        if not r:
            return
        await conn.execute("UPDATE promo_requests SET status='paid', charge_id=$2 WHERE id=$1", rid, charge_id)
    caption = "📣 <b>Реклама</b>\n\n" + (f"<b>{html.escape(format_track(r['artist'], r['title']))}</b>" if (r['title'] or r['artist']) else "")
    if r['caption']:
        caption += "\n\n" + html.escape(r['caption'])
    try:
        await bot.send_audio(get_channel_id(), r['file_id'], caption=caption.strip(), parse_mode="HTML")
        async with db_pool.acquire() as conn:
            await conn.execute("UPDATE promo_requests SET status='published' WHERE id=$1", rid)
        await bot.send_message(uid, tr(uid, "promo_done"))
        if ADMIN_ID:
            await bot.send_message(ADMIN_ID, f"📣 Реклама #{rid} оплачена ({PROMO_PRICE} ⭐️) и опубликована в канале.")
    except Exception as e:
        logging.error(f"promo publish: {e}")
        try:
            await bot.send_message(uid, tr(uid, "promo_paid_wait"))
        except Exception:
            pass
        if ADMIN_ID:
            await bot.send_message(ADMIN_ID, f"⚠️ Реклама #{rid} оплачена, но пост не опубликовался: {e}\nОпубликуй вручную или верни деньги: /refund p{rid}")

@dp.message(Command("promos"))
async def promos_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID:
        return
    try:
        async with db_pool.acquire() as conn:
            await _ensure_promo(conn)
            pend = await conn.fetch("SELECT id, user_id, username, title, artist FROM promo_requests WHERE status='pending' ORDER BY id LIMIT 10")
            last = await conn.fetch("SELECT id, user_id, username, status, title, artist FROM promo_requests ORDER BY id DESC LIMIT 10")
        icons = {"pending": "⏳", "approved": "💳", "rejected": "❌", "paid": "⚠️", "published": "✅", "refunded": "↩️"}
        lines = [f"📣 <b>Продвижение</b> · цена {PROMO_PRICE} ⭐️ (PROMO_PRICE)"]
        if not last:
            lines.append("\nЗаявок пока нет.")
        for r in last:
            who = f"@{r['username']}" if r['username'] else str(r['user_id'])
            lines.append(f"{icons.get(r['status'], '•')} #{r['id']} {html.escape(who)} · {html.escape(format_track(r['artist'], r['title']) or '—')} · {r['status']}")
        await m.answer("\n".join(lines), parse_mode="HTML")
        for r in pend:
            await m.answer(f"⏳ Заявка #{r['id']} ждёт решения", reply_markup=_promo_kb(r['id']))
    except Exception as e:
        logging.error(f"promos_cmd: {e}")
        await m.answer(f"❌ {e}")

# --- ДОНАТ (Telegram Stars) ---
DONATE_MIN = 1
DONATE_MAX = 100000

@dp.message(F.text.in_(btn_all("b_donate")))
async def donate_start(m: types.Message, state: FSMContext):
    await _donate_show(m.from_user.id, m, state)

async def _donate_show(uid: int, m, state: FSMContext):
    await state.set_state(DonateForm.waiting_amount)
    await m.answer(tr(uid, "don_start", a=DONATE_MIN, b=DONATE_MAX), parse_mode="HTML")

@dp.message(DonateForm.waiting_amount)
async def donate_amount(m: types.Message, state: FSMContext):
    txt = (m.text or "").strip()
    if not txt.isdigit():
        await m.answer(tr(m.from_user.id, "don_nan"), parse_mode="HTML")
        return
    amount = int(txt)
    if amount < DONATE_MIN or amount > DONATE_MAX:
        await m.answer(tr(m.from_user.id, "don_range", a=DONATE_MIN, b=DONATE_MAX))
        return
    await state.clear()
    try:
        await bot.send_invoice(
            chat_id=m.chat.id,
            title=tr(m.from_user.id, "don_title"),
            description=tr(m.from_user.id, "don_desc", n=amount),
            payload=f"donate:{m.from_user.id}:{amount}",
            currency="XTR",
            prices=[LabeledPrice(label=tr(m.from_user.id, "don_label", n=amount), amount=amount)],
        )
    except Exception as e:
        logging.error(f"Ошибка отправки счёта: {e}")
        await m.answer(tr(m.from_user.id, "don_fail"))

@dp.pre_checkout_query()
async def pre_checkout(q: PreCheckoutQuery):
    try:
        if (q.invoice_payload or "").startswith("promo:"):
            async with db_pool.acquire() as conn:
                await _ensure_promo(conn)
                st = await conn.fetchval("SELECT status FROM promo_requests WHERE id=$1", int(q.invoice_payload.split(":")[1]))
            if st != "approved":
                await bot.answer_pre_checkout_query(q.id, ok=False, error_message="Заявка уже неактуальна")
                return
        await bot.answer_pre_checkout_query(q.id, ok=True)
    except Exception as e:
        logging.error(f"Ошибка pre_checkout: {e}")

_DON_READY = False

async def _ensure_donations(conn):
    global _DON_READY
    if not _DON_READY:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS donations (id SERIAL PRIMARY KEY, user_id BIGINT NOT NULL, amount INTEGER NOT NULL, "
            "charge_id TEXT UNIQUE, created_at TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'), refunded BOOLEAN DEFAULT FALSE)")
        _DON_READY = True

@dp.message(F.successful_payment)
async def on_payment(m: types.Message):
    sp = m.successful_payment
    amount = sp.total_amount
    if (sp.invoice_payload or "").startswith("promo:"):
        await _promo_publish(int(sp.invoice_payload.split(":")[1]), m.from_user.id, sp.telegram_payment_charge_id)
        return
    try:
        async with db_pool.acquire() as conn:
            await _ensure_donations(conn)
            await conn.execute(
                "INSERT INTO donations (user_id, amount, charge_id) VALUES ($1, $2, $3) ON CONFLICT (charge_id) DO NOTHING",
                m.from_user.id, amount, sp.telegram_payment_charge_id)
    except Exception as e:
        logging.error(f"Не удалось сохранить донат: {e}")
    await m.answer(
        tr(m.from_user.id, "don_thanks", n=amount),
        parse_mode="HTML",
        reply_markup=get_menu(m.from_user.id)
    )
    if ADMIN_ID and m.from_user.id != ADMIN_ID:
        try:
            uname = f"@{m.from_user.username}" if m.from_user.username else m.from_user.full_name
            await bot.send_message(
                ADMIN_ID,
                f"💝 Новый донат: <b>{amount} ⭐️</b>\nОт: {html.escape(uname)} (id <code>{m.from_user.id}</code>)",
                parse_mode="HTML"
            )
        except Exception as e:
            logging.error(f"Не удалось уведомить админа о донате: {e}")

@dp.message(Command("donations"))
async def donations_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID:
        return
    try:
        month0 = datetime.datetime.combine(_local_today().replace(day=1), datetime.time.min, tzinfo=_bot_tz()).astimezone(datetime.timezone.utc).replace(tzinfo=None)
        async with db_pool.acquire() as conn:
            await _ensure_donations(conn)
            tot = await conn.fetchrow(
                "SELECT COALESCE(SUM(amount) FILTER (WHERE NOT refunded), 0) AS s, COUNT(*) FILTER (WHERE NOT refunded) AS n, "
                "COALESCE(SUM(amount) FILTER (WHERE NOT refunded AND created_at >= $1), 0) AS sm FROM donations", month0)
            top = await conn.fetch(
                "SELECT d.user_id, SUM(d.amount) AS s, MAX(u.username) AS un, MAX(u.first_name) AS fn FROM donations d "
                "LEFT JOIN users u ON u.user_id = d.user_id WHERE NOT d.refunded GROUP BY d.user_id ORDER BY s DESC LIMIT 5")
            last = await conn.fetch(
                "SELECT d.id, d.user_id, d.amount, d.created_at, d.refunded, u.username, u.first_name FROM donations d "
                "LEFT JOIN users u ON u.user_id = d.user_id ORDER BY d.id DESC LIMIT 10")
        def who(un, fn, uid_):
            return html.escape(f"@{un}" if un else (fn or str(uid_)))
        lines = [f"💝 <b>Донаты</b>", f"Всего: <b>{tot['s']} ⭐️</b> ({tot['n']} шт.) · в этом месяце: <b>{tot['sm']} ⭐️</b>"]
        if top:
            lines += ["", "<b>Топ поддержавших</b>"] + [f"{i}. {who(r['un'], r['fn'], r['user_id'])} — {r['s']} ⭐️" for i, r in enumerate(top, 1)]
        if last:
            lines += ["", "<b>Последние</b> (номер для /refund)"]
            for r in last:
                d = _to_local_date(r['created_at']).strftime('%d.%m') if r['created_at'] else ""
                lines.append(f"#{r['id']} · {d} · {who(r['username'], r['first_name'], r['user_id'])} · {r['amount']} ⭐️" + (" · ↩️ возврат" if r['refunded'] else ""))
        if not top and not last:
            lines.append("\nПока донатов нет.")
        await m.answer("\n".join(lines), parse_mode="HTML")
    except Exception as e:
        logging.error(f"donations_cmd: {e}")
        await m.answer(f"❌ {e}")

@dp.message(Command("refund"))
async def refund_cmd(m: types.Message, command: CommandObject):
    """Админ: /refund <номер доната из /donations> — вернуть Stars."""
    if m.from_user.id != ADMIN_ID:
        return
    try:
        arg = (command.args or "").strip().lstrip("#")
        if arg.lower().startswith("p") and arg[1:].isdigit():   # возврат за рекламу: /refund p3
            async with db_pool.acquire() as conn:
                await _ensure_promo(conn)
                pr = await conn.fetchrow("SELECT id, user_id, charge_id, status FROM promo_requests WHERE id=$1", int(arg[1:]))
                if not pr or not pr['charge_id']:
                    await m.answer("Такой оплаченной рекламы нет")
                    return
                if pr['status'] == 'refunded':
                    await m.answer("Эта реклама уже возвращена")
                    return
                await bot.refund_star_payment(user_id=pr['user_id'], telegram_payment_charge_id=pr['charge_id'])
                await conn.execute("UPDATE promo_requests SET status='refunded' WHERE id=$1", pr['id'])
            await m.answer(f"↩️ Возвращено за рекламу #{pr['id']}")
            return
        if not arg.isdigit():
            await m.answer("Использование: /refund <номер доната из /donations> или /refund p<номер рекламы>")
            return
        async with db_pool.acquire() as conn:
            await _ensure_donations(conn)
            d = await conn.fetchrow("SELECT id, user_id, amount, charge_id, refunded FROM donations WHERE id=$1", int(arg))
            if not d:
                await m.answer("Такого доната нет")
                return
            if d['refunded']:
                await m.answer("Этот донат уже возвращён")
                return
            await bot.refund_star_payment(user_id=d['user_id'], telegram_payment_charge_id=d['charge_id'])
            await conn.execute("UPDATE donations SET refunded=TRUE WHERE id=$1", d['id'])
        await m.answer(f"↩️ Возвращено {d['amount']} ⭐️ (донат #{d['id']})")
    except Exception as e:
        logging.error(f"refund_cmd: {e}")
        await m.answer(f"❌ Не удалось вернуть: {e}")

@dp.message(Command("stats"))
async def stats_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    pool = await get_db()
    try:
        async with pool.acquire() as conn:
            tc = await conn.fetchval("SELECT COUNT(*) FROM tracks")
            tp = await conn.fetchval("SELECT COALESCE(SUM(plays),0) FROM tracks")
            fc = await conn.fetchval("SELECT COUNT(*) FROM favorites")
            pc = await conn.fetchval("SELECT COUNT(*) FROM playlists")
            uc = await conn.fetchval("SELECT COUNT(*) FROM users WHERE is_active = TRUE")
            # Периоды считаем по местному времени бота (BOT_TZ), границы переводим в UTC, как хранится в базе
            day0 = datetime.datetime.combine(_local_today(), datetime.time.min, tzinfo=_bot_tz())
            t_today = day0.astimezone(datetime.timezone.utc).replace(tzinfo=None)
            t_week = t_today - datetime.timedelta(days=6)
            new_t = await conn.fetchval("SELECT COUNT(*) FROM users WHERE joined_at >= $1", t_today)
            new_w = await conn.fetchval("SELECT COUNT(*) FROM users WHERE joined_at >= $1", t_week)
            act_t = await conn.fetchval("SELECT COUNT(*) FROM users WHERE last_seen >= $1", t_today)
            act_w = await conn.fetchval("SELECT COUNT(*) FROM users WHERE last_seen >= $1", t_week)
            left = await conn.fetchval("SELECT COUNT(*) FROM users WHERE is_active = FALSE")
            pl_t = await conn.fetchval("SELECT COUNT(*) FROM track_plays WHERE played_at >= $1", t_today)
            pl_w = await conn.fetchval("SELECT COUNT(*) FROM track_plays WHERE played_at >= $1", t_week)
            top = await conn.fetch(
                "SELECT t.artist, t.title, COUNT(*) AS c FROM track_plays p JOIN tracks t ON t.id = p.track_id "
                "WHERE p.played_at >= $1 GROUP BY t.id, t.artist, t.title ORDER BY c DESC, t.id LIMIT 3", t_week
            )
        text = (
            f"📊 <b>Статистика</b>\n\n"
            f"Треков: {tc}\nПрослушиваний: {tp}\nИзбранных: {fc}\nПлейлистов: {pc}\n"
            f"Пользователей: {uc}"
            f"\n\n👥 <b>Пользователи</b>\n"
            f"Новых: {new_t} сегодня · {new_w} за 7 дней\n"
            f"Были в боте: {act_t} сегодня · {act_w} за 7 дней\n"
            f"Ушли из канала: {left}"
            f"\n\n🎧 <b>Прослушивания</b>\n"
            f"Сегодня: {pl_t} · За 7 дней: {pl_w}"
        )
        if top:
            medals = ["🥇", "🥈", "🥉"]
            text += "\n\n🔥 <b>Топ недели</b>\n" + "\n".join(
                f"{medals[i]} {html.escape(format_track(r['artist'], r['title']))} — {r['c']}"
                for i, r in enumerate(top)
            )
        await m.answer(text, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в stats: {e}")

# --- ОПОВЕЩЕНИЯ АДМИНУ ОБ ОШИБКАХ ---
import contextvars
_in_alert = contextvars.ContextVar("in_alert", default=False)
# Эти ошибки Telegram — обычное дело, не шумим
_ALERT_IGNORE = ("message is not modified", "query is too old", "bot was blocked by the user",
                 "user is deactivated", "chat not found", "message to edit not found",
                 "message can't be deleted", "message to delete not found")

class AdminAlertHandler(logging.Handler):
    """Присылает админу в личку записи уровня ERROR. Одинаковые ошибки — не чаще раза в 10 минут,
    всего не больше 10 сообщений в час, чтобы не завалить чат при массовом сбое."""
    def __init__(self):
        super().__init__(level=logging.ERROR)
        self._seen: dict = {}
        self._sent: list = []

    def emit(self, record):
        try:
            if not ADMIN_ID or _in_alert.get():
                return
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            msg = record.getMessage()
            if record.exc_info and record.exc_info[1] is not None:
                msg += f"\n{type(record.exc_info[1]).__name__}: {record.exc_info[1]}"
            low = msg.lower()
            if any(x in low for x in _ALERT_IGNORE):
                return
            key = msg[:120]
            now = time.time()
            if now - self._seen.get(key, 0) < 600:
                return
            self._sent = [t for t in self._sent if now - t < 3600]
            if len(self._sent) >= 10:
                return
            if len(self._seen) > 200:
                self._seen = {k: v for k, v in self._seen.items() if now - v < 600}
            self._seen[key] = now
            self._sent.append(now)
            text = "🚨 <b>Ошибка в боте</b>\n<code>" + html.escape(msg[:1500]) + "</code>"
            loop.create_task(self._send(text))
        except Exception:
            pass

    async def _send(self, text):
        _in_alert.set(True)
        try:
            await bot.send_message(ADMIN_ID, text, parse_mode="HTML")
        except Exception:
            pass

@dp.message(Command("testalert"))
async def testalert_cmd(m: types.Message):
    """Админ: проверка, что оповещения об ошибках доходят."""
    if m.from_user.id != ADMIN_ID: return
    logging.error("Тестовая ошибка (команда /testalert) — оповещения работают")

@dp.message(Command("topusers"))
async def topusers_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    try:
        async with db_pool.acquire() as conn:
            res = await conn.fetch("""
                SELECT u.user_id, u.first_name, u.username,
                       COUNT(DISTINCT f.track_id) AS fav_count,
                       COUNT(DISTINCT p.id) AS pl_count,
                       u.last_seen
                FROM users u
                LEFT JOIN favorites f ON f.user_id = u.user_id
                LEFT JOIN playlists p ON p.user_id = u.user_id
                WHERE u.is_active = TRUE
                GROUP BY u.user_id, u.first_name, u.username, u.last_seen
                ORDER BY fav_count DESC
                LIMIT 15
            """)
        if not res:
            await m.answer("❌ Нет пользователей")
            return
        lines = []
        for i, r in enumerate(res, 1):
            name = html.escape(r['first_name'] or "без имени")
            uname = f" (@{r['username']})" if r['username'] else ""
            seen = r['last_seen'].strftime('%d.%m.%y') if r['last_seen'] else "—"
            lines.append(
                f"{i}. <b>{name}</b>{html.escape(uname)}\n"
                f"   🆔 <code>{r['user_id']}</code>\n"
                f"   ❤️ {r['fav_count']} • 📋 {r['pl_count']} • 🕐 {seen}"
            )
        await m.answer(
            "👥 <b>Топ пользователей по избранному:</b>\n\n" + "\n\n".join(lines)
            + "\n\n💡 Нажми на ID, чтобы скопировать (например, для /block)",
            parse_mode="HTML"
        )
    except Exception as e:
        logging.error(f"Ошибка в topusers_cmd: {e}")

ML_VIEWS: dict = {}     # ключ списка /missed -> [запросы] (чтобы не класть текст запроса в callback_data)

async def _missed_render():
    """Текст и клавиатура списка /missed. Возвращает (text, kb, key)."""
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT query, COUNT(*) AS cnt, COUNT(DISTINCT user_id) AS users, "
            "BOOL_OR(COALESCE(suggested, FALSE)) AS sugg "
            "FROM missed_searches "
            "WHERE created_at >= CURRENT_TIMESTAMP - INTERVAL '30 days' AND NOT COALESCE(notified, FALSE) "
            "GROUP BY query ORDER BY cnt DESC, MAX(created_at) DESC LIMIT 20"
        )
        total = await conn.fetchval(
            "SELECT COUNT(*) FROM missed_searches "
            "WHERE created_at >= CURRENT_TIMESTAMP - INTERVAL '30 days' AND NOT COALESCE(notified, FALSE)"
        )
    if not rows:
        return ("🔎 <b>Пустых запросов нет</b>\n\nЕсли пользователи будут искать то, чего нет в базе, "
                "список появится здесь."), None, None
    key = uuid.uuid4().hex[:6]
    if len(ML_VIEWS) > 30:
        ML_VIEWS.pop(next(iter(ML_VIEWS)))
    ML_VIEWS[key] = [r['query'] for r in rows]
    lines = [
        f"{i}. <b>{html.escape(r['query'])}</b> — {r['cnt']}× · {r['users']} чел." + (" 💡" if r['sugg'] else "")
        for i, r in enumerate(rows, 1)
    ]
    text = (
        f"🔎 <b>Искали, но не нашли</b> (30 дней, всего {total})\n\n" + "\n".join(lines)
        + "\n\n📬 Когда трек появится в канале, бот сам сообщит тем, кто его искал.\n"
        "💡 — бот предложил похожие треки, но точного совпадения не было.\n"
        "👇🏼 Нажми на номер запроса, чтобы привязать к нему трек (например, если это строчка из песни).\n"
        "Очистить список: <code>/missed clear</code>"
    )
    btns = [InlineKeyboardButton(text=str(i), callback_data=f"ml_o_{key}_{i - 1}") for i in range(1, len(rows) + 1)]
    return text, InlineKeyboardMarkup(inline_keyboard=[btns[k:k + 5] for k in range(0, len(btns), 5)]), key

@dp.message(Command("missed"))
async def missed_cmd(m: types.Message):
    """Что искали, но не нашли (за 30 дней). `/missed clear` — очистить список."""
    if m.from_user.id != ADMIN_ID:
        return
    args = (m.text or "").split(maxsplit=1)
    arg = args[1].strip().lower() if len(args) > 1 else ""
    try:
        if arg == "clear":
            async with db_pool.acquire() as conn:
                n = await conn.fetchval(
                    "WITH d AS (DELETE FROM missed_searches RETURNING 1) SELECT COUNT(*) FROM d"
                )
            await m.answer(f"🧹 Список очищен: удалено записей {n}")
            return
        text, kb, _ = await _missed_render()
        await m.answer(text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в missed_cmd: {e}")
        await m.answer("❌ Не удалось получить список")

async def _ml_query(c: types.CallbackQuery, key: str, idx: int):
    """Запрос по ключу списка; None — список устарел."""
    qs = ML_VIEWS.get(key)
    if not qs or idx < 0 or idx >= len(qs):
        await c.answer("⚠️ Список устарел — открой /missed заново", show_alert=True)
        return None
    return qs[idx]

async def _ml_edit(c: types.CallbackQuery, text: str, kb):
    try:
        await c.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        if "not modified" not in str(e).lower():
            raise

@dp.callback_query(F.data.startswith("ml_"))
async def missed_link_callbacks(c: types.CallbackQuery, state: FSMContext):
    if c.from_user.id != ADMIN_ID:
        await c.answer()
        return
    try:
        parts = c.data.split("_")
        action, key = parts[1], parts[2]
        if action == "b":                       # назад к списку
            text, kb, _ = await _missed_render()
            await _ml_edit(c, text, kb)
            await c.answer()
            return
        idx = int(parts[3])
        query = await _ml_query(c, key, idx)
        if query is None:
            return
        qh = html.escape(query)

        if action == "o":                       # карточка запроса
            await state.clear()
            async with db_pool.acquire() as conn:
                r = await conn.fetchrow(
                    "SELECT COUNT(*) AS cnt, COUNT(DISTINCT user_id) AS users FROM missed_searches "
                    "WHERE query=$1 AND NOT COALESCE(notified, FALSE) "
                    "AND created_at >= CURRENT_TIMESTAMP - INTERVAL '30 days'", query)
            kb = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔗 Привязать трек", callback_data=f"ml_l_{key}_{idx}")],
                [InlineKeyboardButton(text="↩️ К списку", callback_data=f"ml_b_{key}")],
            ])
            await _ml_edit(c, f"🔎 <b>«{qh}»</b>\n\nИскали: {r['cnt']}× · {r['users']} чел.\n\n"
                              "Если нужный трек уже есть в базе, привяжи его: бот сообщит всем, кто это искал.", kb)
            await c.answer()

        elif action == "l":                     # ждём название трека
            await state.set_state(MissedLinkForm.waiting_query)
            await state.update_data(ml_key=key, ml_idx=idx)
            await c.message.answer(
                f"🔗 Запрос: <b>«{qh}»</b>\n\nНапиши название или исполнителя трека, который нужно привязать.\n"
                "Отмена: /cancel", parse_mode="HTML")
            await c.answer()

        elif action == "p":                     # выбран трек: просим подтверждение
            tid = int(parts[4])
            async with db_pool.acquire() as conn:
                t = await conn.fetchrow("SELECT id, title, artist FROM tracks WHERE id=$1", tid)
                n = await conn.fetchval(
                    "SELECT COUNT(DISTINCT user_id) FROM missed_searches WHERE query=$1 AND user_id IS NOT NULL "
                    "AND NOT COALESCE(notified, FALSE) AND created_at >= CURRENT_TIMESTAMP - INTERVAL '30 days'", query)
            if not t:
                await c.answer("❌ Трек уже удалён", show_alert=True)
                return
            if not n:
                await c.answer("Некому сообщать: этот запрос уже закрыт", show_alert=True)
                return
            kb = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text=f"✅ Сообщить {n} чел.", callback_data=f"ml_y_{key}_{idx}_{tid}")],
                [InlineKeyboardButton(text="↩️ Отмена", callback_data=f"ml_o_{key}_{idx}")],
            ])
            await _ml_edit(c, f"Запрос: <b>«{qh}»</b>\nТрек: <b>{html.escape(format_track(t['artist'], t['title']))}</b>\n\n"
                              f"Сообщить <b>{n}</b> чел., что трек появился?", kb)
            await c.answer()

        elif action == "y":                     # подтверждено: рассылаем
            tid = int(parts[4])
            async with db_pool.acquire() as conn:
                t = await conn.fetchrow("SELECT id, title, artist FROM tracks WHERE id=$1", tid)
                if not t:
                    await c.answer("❌ Трек уже удалён", show_alert=True)
                    return
                # «забираем» получателей одним запросом: повторное нажатие уже ничего не найдёт
                claimed = await conn.fetch(
                    "UPDATE missed_searches SET notified = TRUE WHERE query=$1 AND user_id IS NOT NULL "
                    "AND NOT COALESCE(notified, FALSE) AND created_at >= CURRENT_TIMESTAMP - INTERVAL '30 days' "
                    "RETURNING user_id", query)
            if not claimed:
                await c.answer("Уже отправлено", show_alert=True)
                return
            await c.answer("📬 Отправляю…")
            uids = list(dict.fromkeys(r['user_id'] for r in claimed))
            sent = await _send_missed_found(t['id'], t['artist'], t['title'], [(query, u) for u in uids])
            kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="↩️ К списку", callback_data=f"ml_b_{key}")]])
            await _ml_edit(c, f"✅ Готово: «{qh}» → <b>{html.escape(format_track(t['artist'], t['title']))}</b>\n"
                              f"Доставлено: <b>{sent}</b> из {len(uids)}", kb)
        else:
            await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в missed_link_callbacks: {e}")
        await c.answer("❌ Ошибка", show_alert=True)

@dp.message(MissedLinkForm.waiting_query, F.text & ~F.text.startswith("/"))
async def missed_link_query_msg(m: types.Message, state: FSMContext):
    if m.from_user.id != ADMIN_ID:
        return
    data = await state.get_data()
    key, idx = data.get("ml_key"), data.get("ml_idx")
    qs = ML_VIEWS.get(key) or []
    if idx is None or idx >= len(qs):
        await state.clear()
        await m.answer("⚠️ Список устарел — открой /missed заново")
        return
    res, total = await run_search(m.text.strip(), offset=0, limit=8)
    if not res:
        await m.answer("😕 Ничего не нашлось. Попробуй другое название или /cancel")
        return
    await state.clear()
    lines = [track_line(i, r['artist'], r['title']) for i, r in enumerate(res)]
    btns = [InlineKeyboardButton(text=DIGITS[i], callback_data=f"ml_p_{key}_{idx}_{r['id']}") for i, r in enumerate(res)]
    rows_kb = [btns[k:k + 5] for k in range(0, len(btns), 5)]
    rows_kb.append([InlineKeyboardButton(text="🔍 Искать снова", callback_data=f"ml_l_{key}_{idx}"),
                    InlineKeyboardButton(text="↩️ Назад", callback_data=f"ml_o_{key}_{idx}")])
    await m.answer(f"🔗 Запрос: <b>«{html.escape(qs[idx])}»</b>\n\nВыбери трек:\n\n" + "\n\n".join(lines),
                   reply_markup=InlineKeyboardMarkup(inline_keyboard=rows_kb), parse_mode="HTML")

@dp.message(Command("broadcast"))
async def broadcast_cmd(m: types.Message, state: FSMContext):
    if m.from_user.id != ADMIN_ID: return
    try:
        async with db_pool.acquire() as conn:
            count = await conn.fetchval("SELECT COUNT(*) FROM users WHERE is_active = TRUE")
        await state.set_state(BroadcastForm.waiting_text)
        await m.answer(
            f"📢 <b>Рассылка</b>\n\n"
            f"Активных пользователей: <b>{count}</b>\n\n"
            f"Отправь сообщение для рассылки (текст, фото, аудио, видео, стикер).\n"
            f"Для отмены: /cancel",
            parse_mode="HTML"
        )
    except Exception as e:
        logging.error(f"Ошибка в broadcast_cmd: {e}")

@dp.message(BroadcastForm.waiting_text)
async def broadcast_send(m: types.Message, state: FSMContext):
    await state.clear()
    try:
        async with db_pool.acquire() as conn:
            users = await conn.fetch("SELECT user_id FROM users WHERE is_active = TRUE")
        total = len(users)
        if total == 0:
            await m.answer("❌ Нет активных пользователей")
            return
        sent = 0
        failed = 0
        blocked = 0
        menu_ok = []
        status_msg = await m.answer(f"📤 Отправляю... 0/{total}")
        for i, row in enumerate(users):
            uid = row['user_id']
            try:
                await m.copy_to(uid, reply_markup=get_menu(uid))   # заодно обновляем меню у всех
                sent += 1
                menu_ok.append(uid)
            except Exception as e:
                err_text = str(e).lower()
                if any(w in err_text for w in ("blocked", "deactivated", "not found", "forbidden", "chat not found")):
                    blocked += 1
                    async with db_pool.acquire() as conn:
                        await conn.execute("UPDATE users SET is_active=FALSE WHERE user_id=$1", uid)
                else:
                    failed += 1
            if (i + 1) % 25 == 0:
                try:
                    await status_msg.edit_text(f"📤 Отправляю... {i+1}/{total}")
                except Exception:
                    pass
            await asyncio.sleep(0.05)
        if menu_ok:
            try:
                async with db_pool.acquire() as conn:
                    await conn.execute("UPDATE users SET menu_ver=$2 WHERE user_id = ANY($1::bigint[])", menu_ok, MENU_VER)
            except Exception as e:
                logging.warning(f"menu_ver после рассылки: {e}")
        await status_msg.edit_text(
            f"✅ <b>Рассылка завершена!</b>\n\n"
            f"📤 Отправлено: {sent}\n"
            f"🚫 Заблокировали бота: {blocked}\n"
            f"❌ Другие ошибки: {failed}\n"
            f"👥 Всего: {total}",
            parse_mode="HTML"
        )
    except Exception as e:
        logging.error(f"Ошибка в broadcast_send: {e}")
        await m.answer(f"❌ Ошибка рассылки: {e}")

def build_search_keyboard(query: str, offset: int, total: int, uid=None) -> InlineKeyboardMarkup:
    total_pages = math.ceil(total / PAGE_SIZE)
    current_page = offset // PAGE_SIZE + 1
    nav = []
    q = query[:50]
    if offset > 0:
        nav.append(InlineKeyboardButton(text=tr(uid, "nav_back"), callback_data=f"pg_{offset - PAGE_SIZE}:{q}"))
    if offset + PAGE_SIZE < total:
        nav.append(InlineKeyboardButton(text=tr(uid, "nav_next"), callback_data=f"pg_{offset + PAGE_SIZE}:{q}"))
    rows = []
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton(text=tr(uid, "page_of", p=current_page, n=total_pages), callback_data="noop")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

async def log_missed_search(query: str, user_id, suggested: bool = False):
    """Запоминает запрос без результатов — для админской команды /missed."""
    if user_id == ADMIN_ID:
        return  # тестовые запросы админа не засоряют статистику
    q = " ".join(query.lower().split())[:100]
    if not q:
        return
    try:
        async with db_pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO missed_searches (query, user_id, suggested) VALUES ($1, $2, $3)", q, user_id, suggested
            )
    except Exception as e:
        logging.warning(f"Не удалось записать пустой запрос: {e}")

SEARCH_SHORT_LABEL = 20     # название не длиннее — можно ставить по два в ряд

def _track_label(r, limit: int = 52) -> str:
    label = format_track(r['artist'], r['title'])
    try:
        if r['is_bass']:
            label = "🔊 " + label   # бас-версия отличается от обычной значком
    except (KeyError, IndexError):
        pass
    return label if len(label) <= limit else label[:limit - 1].rstrip() + "…"

def track_buttons(res, side=None, prefix="", cb=None) -> list:
    """Кнопки-треки. Без side: два коротких названия подряд — в один ряд, длинное — на всю ширину.
    С side (функция запись -> кнопка): в каждом ряду трек и маленькая кнопка справа (💔, 🗑)."""
    rows = []
    if prefix:   # режим удаления: все кнопки на всю ширину, с иконкой спереди
        return [[InlineKeyboardButton(text=prefix + _track_label(r, 48), callback_data=cb(r))] for r in res]
    if side is not None:
        for r in res:
            rows.append([InlineKeyboardButton(text=_track_label(r, 44), callback_data=f"track_{r['id']}"), side(r)])
        return rows
    for r in res:   # каждый трек — отдельная строка на всю ширину
        rows.append([InlineKeyboardButton(text=_track_label(r), callback_data=f"track_{r['id']}")])
    return rows

def _cb_text(text: str, max_bytes: int) -> str:
    """Обрезает строку так, чтобы она занимала не больше max_bytes в UTF-8 (без разрезанных символов)."""
    return text.encode("utf-8")[:max(max_bytes, 0)].decode("utf-8", "ignore")

def build_search_view(query: str, total: int, offset: int, res, uid=None):
    """Результаты поиска: каждый трек — отдельная кнопка на всю ширину, снизу ✖️ и стрелки страниц."""
    total_pages = math.ceil(total / PAGE_SIZE)
    current_page = offset // PAGE_SIZE + 1
    text = (tr(uid, "search_head", q=html.escape(query[:50]), total=total, page=current_page, pages=total_pages)
            + "\n\n" + tr(uid, "search_pick"))
    rows = track_buttons(res)
    q = _cb_text(query, 64 - len(f"pg_{offset + PAGE_SIZE}:".encode()))   # callback_data ≤ 64 байт (кириллица — 2 байта/буква)
    nav = [InlineKeyboardButton(text="✖️", callback_data="srch_close")]
    if offset > 0:
        nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"pg_{offset - PAGE_SIZE}:{q}"))
    if offset + PAGE_SIZE < total:
        nav.append(InlineKeyboardButton(text="➡️", callback_data=f"pg_{offset + PAGE_SIZE}:{q}"))
    rows.append(nav)
    return text, InlineKeyboardMarkup(inline_keyboard=rows)

def build_search_text(query: str, total: int, offset: int, res, uid=None) -> str:
    total_pages = math.ceil(total / PAGE_SIZE)
    current_page = offset // PAGE_SIZE + 1
    lines = [track_line(i, r['artist'], r['title']) for i, r in enumerate(res)]
    return (
        tr(uid, "search_head", q=html.escape(query[:50]), total=total, page=current_page, pages=total_pages) + "\n\n"
        + "\n\n".join(lines)
        + "\n\n" + tr(uid, "tap_listen")
    )

# --- УМНЫЙ ПОДБОР КАНДИДАТОВ ---
VOTE_RECENT_DAYS = {'day': 3, 'week': 7}   # за какой срок считаем «горячие» треки
VOTE_FRESH_DAYS = 30                        # «новый» трек — добавлен не раньше чем столько дней назад
VOTE_EXCLUDE_WINNERS = 3                    # не брать победителей последних N голосований

def _track_key(r) -> str:
    return _norm_query(f"{r['artist'] or ''} {r['title'] or ''}")

async def _smart_pick(conn, vote_type: str, limit: int):
    """Подбор для общего голосования (дня/недели):
    • «горячие» — самые прослушиваемые за последние дни (не за всё время);
    • не берём победителей последних голосований и треки из уже идущих;
    • не больше ~30% треков одного исполнителя, без дублей по названию;
    • 1–2 места под свежие добавления.
    Возвращает (список треков, пояснение для админа)."""
    is_bass_vote = vote_type == 'bass'
    pool_cond = "COALESCE(t.is_bass, FALSE)" if is_bass_vote else "NOT COALESCE(t.is_bass, FALSE)"
    pool_cond0 = pool_cond.replace("t.", "")
    kinds = "('bass')" if is_bass_vote else "('day', 'week')"
    days = VOTE_RECENT_DAYS.get('week' if is_bass_vote else vote_type, 7)
    since = datetime.datetime.utcnow() - datetime.timedelta(days=days)
    fresh_since = datetime.datetime.utcnow() - datetime.timedelta(days=VOTE_FRESH_DAYS)
    excl_rows = await conn.fetch(
        f"""
        SELECT w.track_id FROM (
            SELECT (SELECT v.track_id FROM votes v WHERE v.session_id = s.id
                    GROUP BY v.track_id ORDER BY COUNT(*) DESC, v.track_id LIMIT 1) AS track_id
            FROM vote_sessions s
            WHERE s.status <> 'active' AND s.vote_type IN {kinds}
            ORDER BY s.id DESC LIMIT $1
        ) w WHERE w.track_id IS NOT NULL
        UNION
        SELECT vc.track_id FROM vote_candidates vc JOIN vote_sessions s ON s.id = vc.session_id
        WHERE s.status = 'active' AND s.vote_type IN {kinds}
        """, VOTE_EXCLUDE_WINNERS
    )
    excluded = [r['track_id'] for r in excl_rows]
    fresh_slots = 1 if limit <= 5 else 2
    main_slots = max(limit - fresh_slots, 1)
    cap = max(1, math.ceil(limit * 0.3))

    chosen, keys, per_artist = [], set(), {}

    def take(rows, n, tag):
        got = 0
        for r in rows:
            if got >= n or len(chosen) >= limit:
                break
            key = _track_key(r)
            art = _norm_query(r['artist'] or '')
            if key in keys or per_artist.get(art, 0) >= cap:
                continue
            keys.add(key)
            per_artist[art] = per_artist.get(art, 0) + 1
            d = dict(r)
            d['tag'] = tag
            chosen.append(d)
            got += 1
        return got

    recent = await conn.fetch(
        "SELECT t.id, t.title, t.artist, t.plays FROM tracks t "
        "JOIN track_plays p ON p.track_id = t.id AND p.played_at >= $1 "
        f"WHERE t.id <> ALL($2::int[]) AND {pool_cond} GROUP BY t.id "
        "ORDER BY COUNT(p.id) DESC, t.plays DESC NULLS LAST, t.id LIMIT 80", since, excluded
    )
    take(recent, main_slots, 'hot')
    alltime = await conn.fetch(
        f"SELECT id, title, artist, plays FROM tracks t WHERE id <> ALL($1::int[]) AND {pool_cond} "
        "ORDER BY plays DESC NULLS LAST, id LIMIT 120", excluded
    )
    if len(chosen) < main_slots:           # за период мало прослушиваний — добираем лидерами за всё время
        take(alltime, main_slots - len(chosen), 'top')
    taken_ids = [c['id'] for c in chosen]
    fresh = await conn.fetch(
        f"SELECT id, title, artist, plays FROM tracks t WHERE created_at >= $1 AND id <> ALL($2::int[]) AND {pool_cond} "
        "ORDER BY created_at DESC, id DESC LIMIT 40", fresh_since, excluded + taken_ids
    )
    take(fresh, fresh_slots, 'new')
    if len(chosen) < limit:                # всё ещё не набрали — добираем из общего списка
        take(alltime, limit - len(chosen), 'top')
    n_hot = sum(1 for c in chosen if c['tag'] == 'hot')
    n_new = sum(1 for c in chosen if c['tag'] == 'new')
    note = (f"Подбор: 🔥 {n_hot} горячих за {days} дн."
            + (f" · 🆕 {n_new} новых" if n_new else "")
            + (f" · исключено прошлых победителей/участвующих: {len(excluded)}" if excluded else ""))
    return chosen, note

# --- ПРЕДПРОСМОТР ГОЛОСОВАНИЯ ---
VOTE_DRAFTS: dict[str, dict] = {}
VOTE_MAX_CANDIDATES = 10

def _vd_text(d) -> str:
    label = html.escape(_vote_short_label(d['vote_type'], d['period']))
    timer = f"закроется через {d['hours']} ч" if d['hours'] else "без таймера (закроешь вручную)"
    lines = []
    for i, t in enumerate(d['tracks'], 1):
        mark = " 🆕" if t.get('tag') == 'new' else ""
        lines.append(f"{i}. {html.escape(format_track(t['artist'], t['title']))}{mark} · {t.get('plays') or 0} 🎧")
    warn = "\n\n⚠️ Нужно минимум 2 трека." if len(d['tracks']) < 2 else ""
    return (
        f"🔎 <b>Предпросмотр голосования</b>\n«{label}» · {timer}\n\n"
        + "\n".join(lines) + warn
        + (f"\n\n<i>{html.escape(d['note'])}</i>" if d.get('note') else "")
        + "\n\n❌ N — убрать трек · ➕ — добавить свой · ⏱ — таймер\n"
        "<i>В канал пока ничего не отправлено.</i>"
    )

def _vd_kb(d) -> InlineKeyboardMarkup:
    did = d['id']
    rm = [InlineKeyboardButton(text=f"❌ {i + 1}", callback_data=f"vd_rm_{did}_{t['id']}")
          for i, t in enumerate(d['tracks'])]
    rows = [rm[i:i + 5] for i in range(0, len(rm), 5)]
    timer = f"{d['hours']} ч" if d['hours'] else "нет"
    rows.append([
        InlineKeyboardButton(text="➕ Добавить трек", callback_data=f"vd_add_{did}"),
        InlineKeyboardButton(text=f"⏱ Таймер: {timer}", callback_data=f"vd_time_{did}"),
    ])
    rows.append([
        InlineKeyboardButton(text="✅ Опубликовать", callback_data=f"vd_pub_{did}"),
        InlineKeyboardButton(text="✖️ Отмена", callback_data=f"vd_cancel_{did}"),
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)

async def _vd_refresh(d):
    try:
        await bot.edit_message_text(
            _vd_text(d), chat_id=d['chat_id'], message_id=d['msg_id'],
            parse_mode="HTML", reply_markup=_vd_kb(d)
        )
    except Exception as e:
        if "not modified" not in str(e).lower():
            logging.warning(f"Не удалось обновить предпросмотр голосования: {e}")

async def _vd_create_and_show(m: types.Message, vote_type: str, period: str, artist, hours, tracks, note=None):
    did = os.urandom(4).hex()
    d = {
        'id': did, 'vote_type': vote_type, 'period': period, 'artist': artist, 'hours': hours,
        'tracks': [dict(t) for t in tracks], 'note': note,
    }
    while len(VOTE_DRAFTS) >= 10:
        VOTE_DRAFTS.pop(next(iter(VOTE_DRAFTS)))
    VOTE_DRAFTS[did] = d
    sent = await m.answer(_vd_text(d), parse_mode="HTML", reply_markup=_vd_kb(d))
    d['chat_id'] = sent.chat.id
    d['msg_id'] = sent.message_id

async def _vd_publish(d):
    """Публикует черновик в канал. Возвращает (успех, сообщение_админу)."""
    channel_id = get_channel_id()
    if not channel_id:
        return False, "❌ CHANNEL_ID не задан"
    tracks = d['tracks']
    if len(tracks) < 2:
        return False, "❌ Нужно минимум 2 трека"
    vote_type, period, hours = d['vote_type'], d['period'], d['hours']
    async with db_pool.acquire() as conn:
        alive = {r['id'] for r in await conn.fetch("SELECT id FROM tracks WHERE id = ANY($1::int[])", [t['id'] for t in tracks])}
        if len(alive) < len(tracks):
            d['tracks'] = [t for t in tracks if t['id'] in alive]
            await _vd_refresh(d)
            return False, "⚠️ Часть треков уже удалена из базы — я убрал их из списка. Проверь предпросмотр и опубликуй снова."
        existing = await conn.fetchval(
            "SELECT id FROM vote_sessions WHERE vote_type=$1 AND period=$2 AND status='active'",
            vote_type, period
        )
        if existing:
            return False, "⚠️ Такое голосование уже идёт"
        await conn.execute(
            "DELETE FROM vote_sessions WHERE vote_type=$1 AND period=$2 AND status<>'active'",
            vote_type, period
        )
        closes_at = datetime.datetime.utcnow() + datetime.timedelta(hours=hours) if hours else None
        session_id = await conn.fetchval(
            "INSERT INTO vote_sessions (vote_type, period, closes_at) VALUES ($1, $2, $3) RETURNING id",
            vote_type, period, closes_at
        )
        await conn.executemany(
            "INSERT INTO vote_candidates (session_id, track_id) VALUES ($1, $2)",
            [(session_id, t['id']) for t in tracks]
        )
    rows = await get_vote_counts(session_id)
    created = None if vote_type == 'artist' else datetime.datetime.utcnow()
    text = build_vote_text(vote_type, period, rows, closes_at=closes_at, created_at=created)
    kb = build_vote_keyboard(session_id, rows)
    try:
        msg = await bot.send_message(channel_id, text, parse_mode="HTML", reply_markup=kb)
    except Exception as e:
        async with db_pool.acquire() as conn:   # откат, чтобы «пустое» голосование не блокировало новый запуск
            await conn.execute("DELETE FROM vote_candidates WHERE session_id=$1", session_id)
            await conn.execute("DELETE FROM vote_sessions WHERE id=$1", session_id)
        return False, f"❌ Не удалось отправить в канал: {e}"
    async with db_pool.acquire() as conn:
        await conn.execute(
            "UPDATE vote_sessions SET channel_message_id=$1, channel_chat_id=$2 WHERE id=$3",
            msg.message_id, channel_id, session_id
        )
    timer_info = f" Закроется через {hours} ч." if hours else ""
    return True, f"✅ Голосование «{_vote_short_label(vote_type, period)}» запущено! {len(tracks)} треков.{timer_info}"

@dp.callback_query(F.data.startswith("vd_"))
async def vd_callbacks(c: types.CallbackQuery, state: FSMContext):
    if c.from_user.id != ADMIN_ID:
        await c.answer("❌", show_alert=True)
        return
    parts = c.data.split("_")
    action, did = parts[1], parts[2] if len(parts) > 2 else ""
    d = VOTE_DRAFTS.get(did)
    if not d:
        await c.answer("⚠️ Черновик устарел (бот перезапускался). Запусти команду заново.", show_alert=True)
        try:
            await c.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        return
    try:
        if action == "rm":
            tid = int(parts[3])
            d['tracks'] = [t for t in d['tracks'] if t['id'] != tid]
            await c.answer("Убрано")
            await _vd_refresh(d)
        elif action == "add":
            if len(d['tracks']) >= VOTE_MAX_CANDIDATES:
                await c.answer(f"Максимум {VOTE_MAX_CANDIDATES} треков. Сначала убери лишний.", show_alert=True)
                return
            await state.set_state(VoteDraftForm.waiting_query)
            await state.update_data(did=did)
            await c.answer()
            await c.message.answer("🔍 Напиши название трека или исполнителя, которого добавить.\nОтмена: /cancel")
        elif action == "pick":
            tid = int(parts[3])
            if any(t['id'] == tid for t in d['tracks']):
                await c.answer("Этот трек уже в списке", show_alert=True)
                return
            if len(d['tracks']) >= VOTE_MAX_CANDIDATES:
                await c.answer(f"Максимум {VOTE_MAX_CANDIDATES} треков", show_alert=True)
                return
            async with db_pool.acquire() as conn:
                r = await conn.fetchrow("SELECT id, title, artist, plays FROM tracks WHERE id=$1", tid)
            if not r:
                await c.answer("❌ Трек не найден", show_alert=True)
                return
            d['tracks'].append(dict(r))
            await state.clear()
            await c.answer("Добавлено")
            try:
                await c.message.delete()
            except Exception:
                pass
            await _vd_refresh(d)
        elif action == "time":
            await state.set_state(VoteDraftForm.waiting_hours)
            await state.update_data(did=did)
            await c.answer()
            await c.message.answer("⏱ Через сколько часов закрыть голосование? Число от 1 до 720, или 0 — без таймера.\nОтмена: /cancel")
        elif action == "pub":
            ok, msg_text = await _vd_publish(d)
            if ok:
                VOTE_DRAFTS.pop(did, None)
                await c.answer("Опубликовано")
                try:
                    await c.message.edit_text(msg_text)
                except Exception:
                    pass
            else:
                await c.answer(msg_text, show_alert=True)
        elif action == "cancel":
            VOTE_DRAFTS.pop(did, None)
            await state.clear()
            await c.answer("Отменено")
            try:
                await c.message.edit_text("✖️ Предпросмотр отменён, в канал ничего не отправлено.")
            except Exception:
                pass
        else:
            await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в vd_callbacks: {e}")
        await c.answer("❌ Ошибка", show_alert=True)

@dp.message(VoteDraftForm.waiting_query, F.text & ~F.text.startswith("/"))
async def vd_query_msg(m: types.Message, state: FSMContext):
    if m.from_user.id != ADMIN_ID:
        return
    data = await state.get_data()
    d = VOTE_DRAFTS.get(data.get("did"))
    if not d:
        await state.clear()
        await m.answer("⚠️ Черновик устарел. Запусти команду заново.")
        return
    res, _ = await run_search(m.text.strip(), limit=8)
    have = {t['id'] for t in d['tracks']}
    res = [r for r in res if r['id'] not in have]
    if not res:
        await m.answer("😕 Ничего не нашлось (или эти треки уже в списке). Попробуй другой запрос или /cancel")
        return
    rows = [[InlineKeyboardButton(
        text="➕ " + format_track(r['artist'], r['title'])[:55],
        callback_data=f"vd_pick_{d['id']}_{r['id']}"
    )] for r in res]
    await m.answer("Выбери трек, чтобы добавить:", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))

@dp.message(VoteDraftForm.waiting_hours, F.text & ~F.text.startswith("/"))
async def vd_hours_msg(m: types.Message, state: FSMContext):
    if m.from_user.id != ADMIN_ID:
        return
    data = await state.get_data()
    d = VOTE_DRAFTS.get(data.get("did"))
    if not d:
        await state.clear()
        await m.answer("⚠️ Черновик устарел. Запусти команду заново.")
        return
    txt = (m.text or "").strip()
    if not txt.isdigit() or int(txt) > 720:
        await m.answer("❌ Введи число часов от 1 до 720, или 0 — без таймера.")
        return
    d['hours'] = int(txt) or None
    await state.clear()
    await _vd_refresh(d)
    await m.answer("✅ Таймер обновлён")

# --- ПРЕДПРОСМОТР ПОСТА-ПРИГЛАШЕНИЯ (/askreq) ---
REQ_DRAFTS: dict[str, dict] = {}

def _rq_post_kb() -> InlineKeyboardMarkup:
    # в предпросмотре кнопка «неживая»: настоящая ссылка появится при публикации
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="📝 Подать заявку", callback_data="noop")]])

def _rq_ctrl_kb(did: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Опубликовать", callback_data=f"rq_pub_{did}")],
        [InlineKeyboardButton(text="✏️ Изменить текст", callback_data=f"rq_edit_{did}"),
         InlineKeyboardButton(text="✖️ Отмена", callback_data=f"rq_cancel_{did}")],
    ])

def _rq_body(m: types.Message, is_command: bool) -> str:
    """Текст поста из сообщения админа. Если он оформил текст средствами Telegram (жирный и т.п.) —
    берём как HTML; если писал теги руками — оставляем как есть."""
    ents = [e for e in (m.entities or []) if e.type != "bot_command"]
    src = m.html_text if ents else (m.text or "")
    if is_command:
        parts = src.split(maxsplit=1)
        return parts[1].strip() if len(parts) > 1 else ""
    return src.strip()

async def _rq_show(m: types.Message, custom_text: str):
    """Показывает админу пост так, как он будет выглядеть в канале, и кнопки управления."""
    try:
        post_msg = await m.answer(custom_text or REQUEST_DEFAULT_TEXT, parse_mode="HTML", reply_markup=_rq_post_kb())
    except Exception as e:
        await m.answer(f"❌ Не получается показать пост (проверь HTML-разметку): {html.escape(str(e))}", parse_mode="HTML")
        return
    did = os.urandom(4).hex()
    while len(REQ_DRAFTS) >= 10:
        REQ_DRAFTS.pop(next(iter(REQ_DRAFTS)))
    ctrl = await m.answer(
        "🔎 <b>Предпросмотр поста</b>\nТак он будет выглядеть в канале. В канал пока ничего не отправлено.",
        parse_mode="HTML", reply_markup=_rq_ctrl_kb(did))
    REQ_DRAFTS[did] = {'id': did, 'text': custom_text, 'chat_id': m.chat.id,
                       'post_msg_id': post_msg.message_id, 'ctrl_msg_id': ctrl.message_id}

async def _rq_publish(d):
    """Публикует пост и открывает новую сессию заявок. Старая сессия закрывается только после успешной отправки.
    Возвращает (успех, текст админу)."""
    channel_id = get_channel_id()
    if not channel_id:
        return False, "❌ CHANNEL_ID не задан в переменных окружения"
    if not BOT_USERNAME:
        return False, "❌ Имя бота ещё не определено, попробуй через пару секунд"
    custom_text = d['text']
    post_text = custom_text if custom_text else REQUEST_DEFAULT_TEXT
    async with db_pool.acquire() as conn:
        session_id = await conn.fetchval(
            "INSERT INTO request_sessions (channel_chat_id, channel_message_id, title) "
            "VALUES (NULL, NULL, $1) RETURNING id",
            (custom_text[:100] if custom_text else "Заявки на трек")
        )
    deep_link = f"https://t.me/{BOT_USERNAME}?start=req_{session_id}"
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="📝 Подать заявку", url=deep_link)]])
    try:
        sent = await bot.send_message(channel_id, post_text, parse_mode="HTML", reply_markup=kb)
    except Exception as e:
        async with db_pool.acquire() as conn:
            await conn.execute("DELETE FROM request_sessions WHERE id=$1", session_id)
        return False, f"❌ Не удалось отправить пост в канал, предыдущая сессия не тронута: {e}"
    async with db_pool.acquire() as conn:
        await conn.execute("UPDATE request_sessions SET status='closed' WHERE status='active' AND id<>$1", session_id)
        await conn.execute(
            "UPDATE request_sessions SET channel_chat_id=$1, channel_message_id=$2 WHERE id=$3",
            sent.chat.id, sent.message_id, session_id)
    return True, (
        f"✅ Пост опубликован (сессия #{session_id}).\n"
        f"Заявки идут двумя путями:\n"
        f"• кнопка «Подать заявку» под постом → личка с ботом;\n"
        f"• комментарии под постом (если у канала есть обсуждалка).\n\n"
        f"Собрать список — /requests"
    )

@dp.callback_query(F.data.startswith("rq_"))
async def rq_callbacks(c: types.CallbackQuery, state: FSMContext):
    if c.from_user.id != ADMIN_ID:
        await c.answer("❌", show_alert=True)
        return
    _, action, did = c.data.split("_", 2)
    d = REQ_DRAFTS.get(did)
    if not d:
        await c.answer("⚠️ Черновик устарел (бот перезапускался). Запусти /askreq заново.", show_alert=True)
        try:
            await c.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        return
    try:
        if action == "edit":
            await state.set_state(ReqDraftForm.waiting_text)
            await state.update_data(did=did)
            await c.answer()
            await c.message.answer("✏️ Пришли новый текст поста (можно с HTML-разметкой). «-» вернёт текст по умолчанию.\nОтмена: /cancel")
        elif action == "pub":
            ok, msg_text = await _rq_publish(d)
            if ok:
                REQ_DRAFTS.pop(did, None)
                await c.answer("Опубликовано")
                try:
                    await c.message.edit_text(msg_text)
                except Exception:
                    pass
            else:
                await c.answer(msg_text[:190], show_alert=True)
        elif action == "cancel":
            REQ_DRAFTS.pop(did, None)
            await state.clear()
            await c.answer("Отменено")
            try:
                await c.message.edit_text("✖️ Предпросмотр отменён, в канал ничего не отправлено.")
            except Exception:
                pass
        else:
            await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в rq_callbacks: {e}")
        await c.answer("❌ Ошибка", show_alert=True)

@dp.message(ReqDraftForm.waiting_text, F.text & ~F.text.startswith("/"))
async def rq_text_msg(m: types.Message, state: FSMContext):
    if m.from_user.id != ADMIN_ID:
        return
    data = await state.get_data()
    d = REQ_DRAFTS.get(data.get("did"))
    if not d:
        await state.clear()
        await m.answer("⚠️ Черновик устарел. Запусти /askreq заново.")
        return
    new_text = _rq_body(m, False) if m.text.strip() != "-" else ""
    try:
        await bot.edit_message_text(
            new_text or REQUEST_DEFAULT_TEXT, chat_id=d['chat_id'], message_id=d['post_msg_id'],
            parse_mode="HTML", reply_markup=_rq_post_kb())
    except Exception as e:
        if "not modified" not in str(e).lower():
            await m.answer(f"❌ Не получилось (проверь HTML-разметку): {html.escape(str(e))}\nПришли текст ещё раз или /cancel", parse_mode="HTML")
            return
    d['text'] = new_text
    await state.clear()
    await m.answer("✅ Текст обновлён. Проверь пост выше и нажми «Опубликовать».")

# --- ПОДСКАЗКИ «ВОЗМОЖНО, ВЫ ИМЕЛИ В ВИДУ…» ---
SUGGEST_FUZZY_MIN = float(os.environ.get("SUGGEST_FUZZY_MIN", "0.55"))

async def _suggest_tracks(query: str, limit: int = 5):
    """Когда точных совпадений нет: треки, где встречается хотя бы одно слово запроса
    (с начала слова) или слово, похожее на него (опечатка). Ранжирование: больше совпавших слов, затем популярность."""
    try:
        var = get_search_var(query)
        if not var:
            return []
        toks = []
        for v in var:
            for t in _tokens(v):
                if len(t) >= 4 and t not in SEARCH_STOPWORDS and t not in toks:
                    toks.append(t)
        toks = toks[:8]
        if not toks:
            return []
        params, conds, scores = [], [], []
        for t in toks:
            params.append("% " + _esc_like(t) + "%")          # слово начинается с t
            p_w = len(params)
            cond = f"{HAY_SQL} ILIKE ${p_w}"
            score = f"CASE WHEN {HAY_SQL} ILIKE ${p_w} THEN 10 ELSE 0 END"
            if len(t) >= 5:
                params.append(t)
                p_f = len(params)
                sim = f"strict_word_similarity(${p_f}, {HAY_SQL})"
                cond += f" OR {sim} >= {SUGGEST_FUZZY_MIN}"
                score += f" + CASE WHEN {sim} >= {SUGGEST_FUZZY_MIN} THEN 6 ELSE 0 END"
            conds.append("(" + cond + ")")
            scores.append("(" + score + ")")
        sql = (
            f"SELECT id, title, artist, plays FROM tracks WHERE {' OR '.join(conds)} "
            f"ORDER BY ({' + '.join(scores)}) DESC, plays DESC NULLS LAST, id DESC LIMIT ${len(params) + 1}"
        )
        async with db_pool.acquire() as conn:
            return await conn.fetch(sql, *params, limit)
    except Exception as e:
        logging.warning(f"Не удалось подобрать подсказки: {e}")
        return []

_MENU_TEXTS = set()
for _k in ("b_search", "b_random", "b_top", "b_new", "b_fav", "b_pl", "b_donate", "b_lang", "b_hist", "b_foryou", "b_bass", "b_profile", "b_winners"):
    _MENU_TEXTS |= btn_all(_k)
_MENU_TEXTS.add("⭐️ Купить Stars")

@dp.message(F.chat.type == "private", F.text & ~F.text.startswith("/") & ~F.text.in_(_MENU_TEXTS))
async def search(m: types.Message, state: FSMContext):
    cur = await state.get_state()
    if cur in (PlaylistForm.waiting_name, BroadcastForm.waiting_text, DonateForm.waiting_amount, RequestForm.waiting_text, BuyStarsForm.waiting_amount,
               VoteDraftForm.waiting_query, VoteDraftForm.waiting_hours, ReqDraftForm.waiting_text,
               MissedLinkForm.waiting_query, MgReplaceForm.waiting_audio,
               PromoForm.waiting_audio, PromoForm.waiting_caption):
        return
    q = m.text.strip()
    if not q: return
    await bot.send_chat_action(m.chat.id, ChatAction.TYPING)
    res, total = await run_search(q, offset=0)
    if total == 0:
        sugg = await _suggest_tracks(q)
        await log_missed_search(q, m.from_user.id, bool(sugg))
        if sugg:
            kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                text=("🎧 " + format_track(r['artist'], r['title']))[:60], callback_data=f"track_{r['id']}"
            )] for r in sugg])
            await m.answer(tr(m.from_user.id, "sugg_head", q=html.escape(q[:50])), reply_markup=kb, parse_mode="HTML")
        else:
            await m.answer(tr(m.from_user.id, "nothing_found", q=html.escape(q[:50])), parse_mode="HTML")
        return
    h, kb = build_search_view(q, total, 0, res, m.from_user.id)
    await m.answer(h, reply_markup=kb, parse_mode="HTML")

# --- INLINE-РЕЖИМ: @бот название в любом чате ---
INLINE_PAGE = 20
INLINE_SUB_TTL = 30.0
INLINE_SUB_CACHE: dict[int, float] = {}

async def _inline_allowed(user_id: int) -> bool:
    """Подписка нужна и в inline-режиме. Успех кешируется на 30 с, иначе get_chat_member
    вызывался бы на каждую набранную букву."""
    if user_id == ADMIN_ID:
        return True
    now = asyncio.get_event_loop().time()
    ts = INLINE_SUB_CACHE.get(user_id)
    if ts is not None and now - ts < INLINE_SUB_TTL:
        return True
    if await is_subscribed(user_id):
        if len(INLINE_SUB_CACHE) > 5000:
            INLINE_SUB_CACHE.clear()
        INLINE_SUB_CACHE[user_id] = now
        return True
    INLINE_SUB_CACHE.pop(user_id, None)
    return False

@dp.inline_query()
async def inline_search(iq: types.InlineQuery):
    try:
        ilang = await get_lang(iq.from_user)
        if not await _inline_allowed(iq.from_user.id):
            await iq.answer(
                [], cache_time=5, is_personal=True,
                button=InlineQueryResultsButton(
                    text=tr(ilang, "inl_sub"), start_parameter="sub"
                ),
            )
            return
        q = (iq.query or "").strip()
        offset = int(iq.offset) if iq.offset and iq.offset.isdigit() else 0
        ids: list[int] = []
        if q:
            rows, _ = await run_search(q, offset=offset, limit=INLINE_PAGE)
            ids = [r['id'] for r in rows]
        async with db_pool.acquire() as conn:
            if not q:
                # Пустой запрос — показываем самые популярные треки
                top = await conn.fetch(
                    "SELECT id FROM tracks ORDER BY plays DESC NULLS LAST, id LIMIT $1 OFFSET $2",
                    INLINE_PAGE, offset
                )
                ids = [r['id'] for r in top]
            files = {}
            if ids:
                frows = await conn.fetch(
                    "SELECT id, file_id FROM tracks WHERE id = ANY($1::int[])", ids
                )
                files = {r['id']: r['file_id'] for r in frows if r['file_id']}
        markup = None
        if BOT_USERNAME:
            markup = InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text=tr(ilang, "inl_more"), url=f"https://t.me/{BOT_USERNAME}")
            ]])
        results = [
            InlineQueryResultCachedAudio(id=str(tid), audio_file_id=files[tid], reply_markup=markup)
            for tid in ids if tid in files
        ]
        next_offset = str(offset + INLINE_PAGE) if len(ids) == INLINE_PAGE else ""
        button = None
        if not results and offset == 0:
            button = InlineQueryResultsButton(
                text=tr(ilang, "inl_none"), start_parameter="none"
            )
        await iq.answer(
            results, cache_time=10, is_personal=True, next_offset=next_offset, button=button
        )
    except Exception as e:
        logging.error(f"Ошибка inline-поиска: {e}")
        try:
            await iq.answer([], cache_time=1, is_personal=True)
        except Exception:
            pass

@dp.chosen_inline_result()
async def inline_chosen(res: types.ChosenInlineResult):
    """Считает прослушивание, когда трек отправили через inline.
    Приходит только если в @BotFather включён /setinlinefeedback."""
    try:
        tid = int(res.result_id)
    except (TypeError, ValueError):
        return
    try:
        async with db_pool.acquire() as conn:
            await log_play(conn, tid, res.from_user.id)
    except Exception as e:
        logging.warning(f"Не удалось засчитать inline-прослушивание: {e}")

@dp.message(F.text.in_(btn_all("b_lang")))
@dp.message(Command("language"))
async def lang_cmd(m: types.Message, state: FSMContext):
    await _lang_show(m.from_user.id, m, state)

async def _lang_show(uid: int, m, state: FSMContext):
    await state.clear()
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🇷🇺 Русский", callback_data="lang_ru"),
        InlineKeyboardButton(text="🇬🇧 English", callback_data="lang_en"),
    ]])
    await m.answer(tr(uid, "lang_choose"), reply_markup=kb)

@dp.callback_query(F.data.startswith("lang_"))
async def lang_set_cb(c: types.CallbackQuery):
    lang = c.data[5:]
    if lang not in LANGS:
        await c.answer()
        return
    try:
        await set_user_lang(c.from_user.id, lang)
        await c.answer()
        try:
            await c.message.delete()
        except Exception:
            pass
        await c.message.answer(tr(lang, "lang_set"), reply_markup=get_menu(lang))
    except Exception as e:
        logging.error(f"Ошибка смены языка: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

@dp.callback_query(F.data == "noop")
async def noop(c: types.CallbackQuery):
    await c.answer()

@dp.callback_query(F.data == "srch_close")
async def search_close(c: types.CallbackQuery):
    try:
        await c.message.delete()
    except Exception:
        pass
    await c.answer()

@dp.callback_query(F.data.startswith("pg_"))
async def page_nav(c: types.CallbackQuery):
    try:
        raw = c.data[3:]
        sep = raw.index(":")
        offset = int(raw[:sep])
        q = raw[sep+1:]
        res, total = await run_search(q, offset=offset)
        if total == 0:
            await c.answer(tr(c.from_user.id, "nf_alert"), show_alert=True)
            return
        if not res:
            await c.answer(tr(c.from_user.id, "nopage"), show_alert=True)
            return
        h, kb = build_search_view(q, total, offset, res, c.from_user.id)
        await c.message.edit_text(h, reply_markup=kb, parse_mode="HTML")
        await c.answer()
    except Exception as e:
        logging.error(f"Ошибка в page_nav: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

# --- МЕНЕДЖЕР ТРЕКОВ (/mg) ---
MG_PAGE = 10
MG_VIEWS: dict[str, str] = {}   # ключ списка -> поисковый запрос ("" = последние треки)

async def _mg_fetch(query: str, page: int):
    """Возвращает (строки страницы, всего, фактическая страница)."""
    async with db_pool.acquire() as conn:
        for pg in dict.fromkeys([page, max(page - 1, 0), 0]):
            offset = pg * MG_PAGE
            if query:
                var = get_search_var(query)
                if not var:
                    return [], 0, 0
                where_expr, score_expr, params, p = _search_query_parts(var, wordstart=False)
                sql = (
                    f"SELECT id, title, artist, plays, is_bass, created_at, COUNT(*) OVER() AS total FROM ("
                    f"  SELECT id, title, artist, plays, is_bass, created_at, ({score_expr}) AS score "
                    f"  FROM tracks WHERE {where_expr}"
                    f") sub ORDER BY score DESC, plays DESC NULLS LAST, id DESC "
                    f"LIMIT ${p} OFFSET ${p + 1}"
                )
                rows = await conn.fetch(sql, *params, MG_PAGE, offset)
            else:
                rows = await conn.fetch(
                    "SELECT id, title, artist, plays, is_bass, created_at, COUNT(*) OVER() AS total FROM tracks "
                    "ORDER BY id DESC LIMIT $1 OFFSET $2", MG_PAGE, offset
                )
            if rows:
                return rows, int(rows[0]['total']), pg
    return [], 0, 0

async def _mg_render(key: str, page: int):
    """Текст и клавиатура страницы списка. None — если список устарел."""
    if key not in MG_VIEWS:
        return None
    query = MG_VIEWS[key]
    rows, total, page = await _mg_fetch(query, page)
    head = f"🔍 <b>«{html.escape(query)}»</b>" if query else "🛠 <b>Менеджер треков</b>"
    if not rows:
        return head + "\n\n😕 Ничего не найдено", InlineKeyboardMarkup(inline_keyboard=[])
    pages = (total + MG_PAGE - 1) // MG_PAGE
    blocks = []
    for i, r in enumerate(rows):
        added = _to_local_date(r['created_at']).strftime('%d.%m.%y') if r['created_at'] else "—"
        blocks.append(
            f"{DIGITS[i]} <b>{html.escape(format_track(r['artist'], r['title']))}</b>{' 🔊' if r['is_bass'] else ''}\n"
            f"<code>#{r['id']}</code> · 🎧 {r['plays'] or 0} · {added}"
        )
    text = (
        f"{head}\n"
        f"Всего: <b>{total}</b> · стр. {page + 1}/{pages}\n\n"
        + "\n\n".join(blocks)
        + "\n\n<i>👇🏼 Нажми на номер — откроется карточка трека (бас, удаление, прослушать)</i>"
    )
    kb_rows = num_buttons_cb([f"mg_o_{key}_{page}_{r['id']}" for r in rows])
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="◀️", callback_data=f"mg_p_{key}_{page - 1}"))
    nav.append(InlineKeyboardButton(text=f"{page + 1}/{pages}", callback_data="noop"))
    if page + 1 < pages:
        nav.append(InlineKeyboardButton(text="▶️", callback_data=f"mg_p_{key}_{page + 1}"))
    kb_rows.append(nav)
    return text, InlineKeyboardMarkup(inline_keyboard=kb_rows)

def num_buttons_cb(cbs):
    b = [InlineKeyboardButton(text=DIGITS[i], callback_data=cb) for i, cb in enumerate(cbs)]
    return [b[k:k + 5] for k in range(0, len(b), 5)]

async def _mg_card(key: str, page: int, tid: int):
    """Карточка одного трека. None — трек уже удалён."""
    async with db_pool.acquire() as conn:
        r = await conn.fetchrow(
            "SELECT id, title, artist, plays, is_bass, created_at FROM tracks WHERE id=$1", tid)
        favs = await conn.fetchval("SELECT COUNT(*) FROM favorites WHERE track_id=$1", tid) if r else 0
    if not r:
        return None
    added = _to_local_date(r['created_at']).strftime('%d.%m.%Y') if r['created_at'] else "—"
    text = (
        f"🎵 <b>{html.escape(format_track(r['artist'], r['title']))}</b>\n\n"
        f"🆔 <code>#{r['id']}</code>\n"
        f"🎧 Прослушиваний: <b>{r['plays'] or 0}</b>\n"
        f"❤️ В избранном у: <b>{favs}</b>\n"
        f"📅 Добавлен: {added}\n"
        f"🔊 Раздел «Бас»: <b>{'да' if r['is_bass'] else 'нет'}</b>"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔇 Убрать из «Бас»" if r['is_bass'] else "🔊 Добавить в «Бас»",
                              callback_data=f"mg_b_{key}_{page}_{tid}")],
        [InlineKeyboardButton(text="🎧 Послушать", callback_data=f"mg_l_{key}_{page}_{tid}"),
         InlineKeyboardButton(text="🗑 Удалить", callback_data=f"mg_d_{key}_{page}_{tid}")],
        [InlineKeyboardButton(text="🔄 Заменить файл", callback_data=f"mg_r_{key}_{page}_{tid}")],
        [InlineKeyboardButton(text="↩️ К списку", callback_data=f"mg_p_{key}_{page}")],
    ])
    return text, kb

@dp.message(Command("mg"))
async def mg_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    try:
        args = m.text.split(maxsplit=1)
        query = args[1].strip() if len(args) > 1 else ""
        if query and not get_search_var(query):
            await m.answer("❌ Пустой запрос")
            return
        key = os.urandom(3).hex()
        while len(MG_VIEWS) >= 30:
            MG_VIEWS.pop(next(iter(MG_VIEWS)))
        MG_VIEWS[key] = query
        res = await _mg_render(key, 0)
        text, kb = res
        await m.answer(text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка в mg: {e}")
        await m.answer(f"❌ Ошибка: {e}")

@dp.callback_query(F.data.startswith("mg_"))
async def mg_callbacks(c: types.CallbackQuery, state: FSMContext):
    if c.from_user.id != ADMIN_ID:
        await c.answer("❌", show_alert=True)
        return
    try:
        parts = c.data.split("_")
        action, key, page = parts[1], parts[2], int(parts[3])
        if key not in MG_VIEWS:
            await c.answer("⚠️ Список устарел. Открой /mg заново.", show_alert=True)
            return
        if action == "d":      # спросить подтверждение
            tid = int(parts[4])
            async with db_pool.acquire() as conn:
                r = await conn.fetchrow("SELECT id, title, artist, plays FROM tracks WHERE id=$1", tid)
            if not r:
                await c.answer("❌ Трек уже удалён", show_alert=True)
            else:
                kb = InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(text="✅ Да, удалить", callback_data=f"mg_y_{key}_{page}_{tid}"),
                    InlineKeyboardButton(text="↩️ Отмена", callback_data=f"mg_o_{key}_{page}_{tid}"),
                ]])
                await c.message.edit_text(
                    f"🗑 <b>Удалить трек?</b>\n\n<b>{html.escape(format_track(r['artist'], r['title']))}</b>\n"
                    f"<code>#{r['id']}</code> · 🎧 {r['plays'] or 0}\n\n<i>Это действие нельзя отменить.</i>",
                    reply_markup=kb, parse_mode="HTML"
                )
                await c.answer()
                return
        elif action == "r":    # заменить файл трека
            tid = int(parts[4])
            async with db_pool.acquire() as conn:
                r = await conn.fetchrow("SELECT id, title, artist FROM tracks WHERE id=$1", tid)
            if not r:
                await c.answer("❌ Трек уже удалён", show_alert=True)
                return
            await state.set_state(MgReplaceForm.waiting_audio)
            await state.update_data(rp_key=key, rp_page=page, rp_tid=tid)
            await c.message.answer(
                f"🔄 <b>Замена файла</b>\n<b>{html.escape(format_track(r['artist'], r['title']))}</b> · <code>#{r['id']}</code>\n\n"
                "Пришли новый аудиофайл. Название и исполнитель возьмутся из его тегов. "
                "Прослушивания, избранное, плейлисты и голоса сохранятся.\n\nОтмена: /cancel",
                parse_mode="HTML")
            await c.answer()
            return
        elif action in ("o", "b", "l"):    # карточка / бас / послушать
            tid = int(parts[4])
            if action == "b":
                async with db_pool.acquire() as conn:
                    now = await conn.fetchval(
                        "UPDATE tracks SET is_bass = NOT COALESCE(is_bass, FALSE) WHERE id=$1 RETURNING is_bass", tid)
                await c.answer("🔊 Добавлен в «Бас»" if now else ("🔇 Убран из «Бас»" if now is not None else "❌ Трек удалён"))
            elif action == "l":
                async with db_pool.acquire() as conn:
                    fid = await conn.fetchval("SELECT file_id FROM tracks WHERE id=$1", tid)
                if fid:
                    await c.message.answer_audio(fid)
                await c.answer()
                return
            card = await _mg_card(key, page, tid)
            if card:
                try:
                    await c.message.edit_text(card[0], reply_markup=card[1], parse_mode="HTML")
                except Exception as e:
                    if "not modified" not in str(e).lower():
                        raise
                if action == "o":
                    await c.answer()
                return
            if action == "o":
                await c.answer("❌ Трек уже удалён", show_alert=True)
        elif action == "y":    # удалить
            tid = int(parts[4])
            async with db_pool.acquire() as conn:
                await conn.execute("DELETE FROM tracks WHERE id=$1", tid)
            await c.answer("✅ Удалено")
        else:
            await c.answer()
        res = await _mg_render(key, page)
        if res:
            try:
                await c.message.edit_text(res[0], reply_markup=res[1], parse_mode="HTML")
            except Exception as e:
                if "not modified" not in str(e).lower():
                    raise
    except Exception as e:
        logging.error(f"Ошибка в mg_callbacks: {e}")
        await c.answer("❌ Ошибка", show_alert=True)

# --- ГОЛОСОВАНИЕ ---

_MONTHS_RU = ["янв", "фев", "мар", "апр", "май", "июн",
              "июл", "авг", "сен", "окт", "ноя", "дек"]

def _bot_tz():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo(os.environ.get("BOT_TZ", "Asia/Yerevan"))
    except Exception:
        return datetime.timezone(datetime.timedelta(hours=int(os.environ.get("BOT_TZ_OFFSET", "4"))))

def _to_local_date(dt_utc_naive) -> datetime.date:
    """Время из базы (UTC без пояса) -> дата по времени бота."""
    return dt_utc_naive.replace(tzinfo=datetime.timezone.utc).astimezone(_bot_tz()).date()

def _range_label(start: datetime.date, end: datetime.date) -> str:
    """22–29 ноя 2026 / 29 ноя – 6 дек 2026 / 22 ноя 2026."""
    if end <= start:
        return f"{start.day} {_MONTHS_RU[start.month - 1]} {start.year}"
    if start.year == end.year and start.month == end.month:
        return f"{start.day}–{end.day} {_MONTHS_RU[start.month - 1]} {end.year}"
    if start.year == end.year:
        return f"{start.day} {_MONTHS_RU[start.month - 1]} – {end.day} {_MONTHS_RU[end.month - 1]} {end.year}"
    return (f"{start.day} {_MONTHS_RU[start.month - 1]} {start.year} – "
            f"{end.day} {_MONTHS_RU[end.month - 1]} {end.year}")

def _vote_dates_label(vote_type, date_part, created_at, closes_at, closed=False):
    """Даты голосования по факту: от запуска до закрытия, а не по календарной неделе (пн–вс).
    Запустили в воскресенье 22 ноября на 168 ч -> «22–29 ноя 2026»."""
    if vote_type in ('week', 'bass') and created_at:
        try:
            start = _to_local_date(created_at)
            if closes_at:
                end_dt = closes_at
                if closed:
                    end_dt = min(closes_at, datetime.datetime.utcnow())
                return _range_label(start, _to_local_date(end_dt))
            if closed:
                return _range_label(start, _to_local_date(datetime.datetime.utcnow()))
            return f"с {start.day} {_MONTHS_RU[start.month - 1]} {start.year}"
        except Exception:
            pass
    return _pretty_vote_date(date_part)

def _local_today() -> datetime.date:
    """Сегодняшняя дата по времени бота (по умолчанию Ереван, UTC+4), а не по часам сервера (UTC).
    Иначе с 00:00 до 04:00 в голосовании писалась вчерашняя дата.
    Настройки: BOT_TZ (например Europe/Moscow); если такой пояс недоступен, BOT_TZ_OFFSET в часах."""
    return datetime.datetime.now(_bot_tz()).date()

def current_period(vote_type: str) -> str:
    today = _local_today()
    if vote_type == 'day':
        return today.strftime("%d.%m.%Y")
    weekday = today.weekday()
    monday = today - datetime.timedelta(days=weekday)
    sunday = monday + datetime.timedelta(days=6)
    if monday.month == sunday.month:
        return f"{monday.day}–{sunday.day} {_MONTHS_RU[monday.month - 1]} {sunday.year}"
    return (f"{monday.day} {_MONTHS_RU[monday.month - 1]} – "
            f"{sunday.day} {_MONTHS_RU[sunday.month - 1]} {sunday.year}")

async def get_vote_counts(session_id: int):
    pool = await get_db()
    async with pool.acquire() as conn:
        return await conn.fetch("""
            SELECT vc.track_id, t.title, t.artist,
                   COUNT(v.id) AS vote_count
            FROM vote_candidates vc
            JOIN tracks t ON t.id = vc.track_id
            LEFT JOIN votes v ON v.track_id = vc.track_id AND v.session_id = vc.session_id
            WHERE vc.session_id = $1
            GROUP BY vc.track_id, t.title, t.artist
            ORDER BY vote_count DESC, vc.track_id
        """, session_id)

def _split_period(period: str):
    """Возвращает (date_part, artist_or_None). Период с артистом хранится как 'date|artist'."""
    if period and '|' in period:
        d, a = period.split('|', 1)
        return d, a
    return period, None

def _vote_short_label(vote_type: str, period: str) -> str:
    date_part, artist = _split_period(period)
    if vote_type == 'day':
        base = "Трек дня"
    elif vote_type == 'week':
        base = "Трек недели"
    elif vote_type == 'bass':
        base = "Бас недели"
    elif vote_type == 'artist':
        return f"Лучшие треки {period}"
    else:
        return vote_type
    return f"{base} — {artist}" if artist else base

def _plural_ru(n: int, forms) -> str:
    """1 голос, 2 голоса, 5 голосов."""
    n = abs(int(n))
    if n % 10 == 1 and n % 100 != 11:
        return forms[0]
    if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14:
        return forms[1]
    return forms[2]

def _votes_word(n: int) -> str:
    return f"{n} {_plural_ru(n, ('голос', 'голоса', 'голосов'))}"

def _pretty_vote_date(date_part: str) -> str:
    """«24.11.2026» -> «24 ноя 2026». Недельный период («17–23 ноя 2026») уже читаемый."""
    try:
        d = datetime.datetime.strptime(date_part, "%d.%m.%Y")
        return f"{d.day} {_MONTHS_RU[d.month - 1]} {d.year}"
    except Exception:
        return date_part

def _time_left_text(closes_at) -> str:
    secs = (closes_at - datetime.datetime.utcnow()).total_seconds()
    if secs <= 0:
        return ""
    days, rest = divmod(int(secs), 86400)
    hours, rest = divmod(rest, 3600)
    minutes = rest // 60
    if days:
        return f"{days} дн {hours} ч"
    if hours:
        return f"{hours} ч {minutes} мин"
    return f"{max(minutes, 1)} мин"

_NUM_EMOJI = ["1️⃣", "2️⃣", "3️⃣", "4️⃣", "5️⃣", "6️⃣", "7️⃣", "8️⃣", "9️⃣", "🔟"]

def _num_emoji(n: int) -> str:
    return _NUM_EMOJI[n - 1] if 1 <= n <= len(_NUM_EMOJI) else f"{n}."

def _vote_fixed_order(rows):
    """Порядок кандидатов не зависит от голосов: номера на кнопках не прыгают."""
    return sorted(rows, key=lambda r: r['track_id'])

def _pan_line(votes: int, top: int, width: int = 11) -> str:
    """8D-панорама: точка бежит слева направо. Лидер у правого края, пока голосов нет, все по центру."""
    pos = width // 2 if top <= 0 else round(votes / top * (width - 1))
    cells = ["·"] * width
    cells[max(0, min(width - 1, pos))] = "●"
    return "L " + "".join(cells) + " R"

def _vote_bar(pct: int, width: int = 10) -> str:
    filled = max(0, min(width, round(pct / 100 * width)))
    return "▰" * filled + "▱" * (width - filled)

def build_vote_text(vote_type: str, period: str, rows, closed=False, closes_at=None, created_at=None) -> str:
    date_part, artist = _split_period(period)
    if vote_type == 'artist':
        title = f"Лучшие треки — {html.escape(period)}"
        date_line = ""
    else:
        label = "дня" if vote_type == 'day' else "недели"
        title = ("🔊 Бас недели" if vote_type == 'bass' else f"Трек {label}") + (f" — {html.escape(artist)}" if artist else "")
        date_line = f"<i>{html.escape(_vote_dates_label(vote_type, date_part, created_at, closes_at, closed))}</i>\n"
    total = sum(r['vote_count'] for r in rows)
    medals = ["🥇", "🥈", "🥉"]

    def pct_of(r):
        return round(r['vote_count'] / total * 100) if total > 0 else 0

    def name_of(r):
        return html.escape(format_track(r['artist'], r['title']))

    # ---------- Итоги ----------
    if closed:
        head = f"🏆 <b>Итоги: {title}</b>\n{date_line}".rstrip("\n")
        if not rows or total == 0:
            return head + "\n\nГолосов не набралось. В следующий раз будет жарче 🔥"
        w = rows[0]
        parts = [
            head,
            "👑 <b>Победитель</b>\n"
            f"<b>{name_of(w)}</b>\n"
            f"{_vote_bar(pct_of(w))}  {pct_of(w)}% · {_votes_word(w['vote_count'])}",
        ]
        rest = []
        for i, r in enumerate(rows[1:], start=1):
            mark = medals[i] if i < 3 else f"{i + 1}."
            rest.append(f"{mark} {name_of(r)} — {_votes_word(r['vote_count'])} ({pct_of(r)}%)")
        if rest:
            parts.append("Остальные\n" + "\n".join(rest))
        parts.append(f"👥 Всего проголосовало: <b>{total}</b>")
        return "\n\n".join(parts)

    # ---------- Идёт голосование ----------
    head = f"🗳 <b>{title}</b>\n{date_line}".rstrip("\n")
    intro = "Выбери трек, который заслуживает победы 🎧"
    lines = []
    for i, r in enumerate(rows):
        # пока никто не голосовал, медали ничего не значат
        mark = (medals[i] if i < 3 else f"{i + 1}.") if total > 0 else f"{i + 1}."
        lines.append(
            f"{mark} <b>{name_of(r)}</b>\n"
            f"{_vote_bar(pct_of(r))}  {pct_of(r)}% · {r['vote_count']}"
        )
    status = [f"👥 Проголосовало: <b>{total}</b>"]
    if closes_at:
        left = _time_left_text(closes_at)
        if left:
            status.append(f"⏰ До конца: <b>{left}</b>")
    foot = " · ".join(status) + "\n👇 Один голос на человека. Жми на кнопку с треком"
    return head + "\n\n" + intro + "\n\n" + "\n\n".join(lines) + "\n\n" + foot

def build_vote_keyboard(session_id: int, rows, closed=False) -> InlineKeyboardMarkup:
    if closed:
        return InlineKeyboardMarkup(inline_keyboard=[])
    total = sum(r['vote_count'] for r in rows)
    # Порядок кнопок постоянный (по номеру трека), иначе они «прыгают» при каждом новом голосе
    # и можно нажать не на тот трек. Места видны в тексте поста.
    buttons = []
    for r in sorted(rows, key=lambda r: r['track_id']):
        name = format_track(r['artist'], r['title'])
        if len(name) > 34:
            name = name[:33] + "…"
        label = f"🎧 {name}" + (f"  ·  {r['vote_count']}" if total > 0 else "")
        buttons.append([InlineKeyboardButton(
            text=label,
            callback_data=f"vote_{session_id}_{r['track_id']}"
        )])
    return InlineKeyboardMarkup(inline_keyboard=buttons)

async def _start_vote(m: types.Message, vote_type: str, limit: int, hours: int = None, artist: str = None):
    """Готовит голосование и присылает админу предпросмотр. В канал публикуется после кнопки «Опубликовать»."""
    if m.from_user.id != ADMIN_ID: return
    channel_id = get_channel_id()
    if not channel_id:
        await m.answer("❌ CHANNEL_ID не задан в переменных окружения")
        return
    date_period = current_period(vote_type)
    canonical_artist = None
    async with db_pool.acquire() as conn:
        if artist:
            cands = await _find_artist_candidates(conn, artist, limit=8)
            if not cands:
                await m.answer(f"❌ Исполнитель «{html.escape(artist)}» не найден в базе")
                return
            if len(cands) > 1 and not cands[0]['exact']:
                await m.answer(_format_artist_candidates(cands, artist), parse_mode="HTML")
                return
            canonical_artist = cands[0]['artist']
        period = f"{date_period}|{canonical_artist}" if canonical_artist else date_period
        existing = await conn.fetchval(
            "SELECT id FROM vote_sessions WHERE vote_type=$1 AND period=$2 AND status='active'",
            vote_type, period
        )
        if existing:
            if canonical_artist:
                await m.answer(f"⚠️ Голосование за {html.escape(canonical_artist)} ({date_period}) уже идёт")
            else:
                label = "сегодня" if vote_type == 'day' else ("бас на этой неделе" if vote_type == 'bass' else "эту неделю")
                await m.answer(f"⚠️ Голосование за {label} уже запущено")
            return
        if canonical_artist:
            tracks = await _fetch_vote_tracks(conn, cands[0], limit)
        else:
            tracks, note = await _smart_pick(conn, vote_type, limit)
            if len(tracks) < 2:      # база маленькая или всё исключено — берём просто лидеров
                tracks = await conn.fetch(
                    "SELECT id, title, artist, plays FROM tracks WHERE "
                    + ("COALESCE(is_bass, FALSE)" if vote_type == 'bass' else "NOT COALESCE(is_bass, FALSE)")
                    + " ORDER BY plays DESC NULLS LAST, id LIMIT $1", limit
                )
                note = "Подбор: просто лидеры по прослушиваниям (для умного подбора мало данных)"
        if len(tracks) < 2:
            who = f"у {html.escape(canonical_artist)}" if canonical_artist else "в базе"
            await m.answer(f"❌ Мало треков {who} (нужно минимум 2)")
            return
    await _vd_create_and_show(m, vote_type, period, canonical_artist, hours, tracks, note if not canonical_artist else None)

async def _do_close_vote(session: dict):
    """Закрыть голосование по объекту сессии (используется вручную и авто-таймером)."""
    async with db_pool.acquire() as conn:
        await conn.execute("UPDATE vote_sessions SET status='closed', closed_at=(NOW() AT TIME ZONE 'UTC') WHERE id=$1", session['id'])
    rows = await get_vote_counts(session['id'])
    text = build_vote_text(session['vote_type'], session['period'], rows, closed=True,
                           closes_at=session.get('closes_at'), created_at=session.get('created_at'))
    kb = build_vote_keyboard(session['id'], rows, closed=True)
    if session['channel_message_id'] and session['channel_chat_id']:
        try:
            await bot.edit_message_text(
                text,
                chat_id=session['channel_chat_id'],
                message_id=session['channel_message_id'],
                parse_mode="HTML",
                reply_markup=kb
            )
        except Exception as e:
            logging.warning(f"Не удалось обновить сообщение в канале: {e}")
    await _post_winner(session, rows)
    return rows

async def _post_winner(session: dict, rows):
    """Отдельный пост в канал: аудио победителя с подписью (ответом на пост голосования), чтобы пришло уведомление."""
    try:
        chat_id = session.get('channel_chat_id')
        if not chat_id or not rows:
            return
        total = sum(r['vote_count'] for r in rows)
        w = rows[0]
        if total <= 0 or w['vote_count'] <= 0:
            return
        async with db_pool.acquire() as conn:
            fid = await conn.fetchval("SELECT file_id FROM tracks WHERE id=$1", w['track_id'])
        if not fid:
            return
        label = _vote_short_label(session['vote_type'], session['period'])
        caption = (
            f"🏆 <b>{html.escape(label)}</b>\n\n"
            f"👑 <b>{html.escape(format_track(w['artist'], w['title']))}</b>\n"
            f"{_votes_word(w['vote_count'])} из {total} ({round(w['vote_count'] / total * 100)}%)\n\n"
            f"Спасибо всем, кто голосовал 🎧"
        )
        kwargs = {}
        if session.get('channel_message_id'):
            kwargs = {"reply_to_message_id": session['channel_message_id'], "allow_sending_without_reply": True}
        await bot.send_audio(chat_id, fid, caption=caption, parse_mode="HTML", **kwargs)
    except Exception as e:
        logging.warning(f"Не удалось опубликовать победителя в канале: {e}")
        if ADMIN_ID:
            try:
                await bot.send_message(ADMIN_ID, f"⚠️ Голосование закрыто, но пост с победителем в канал не опубликовался: {e}")
            except Exception:
                pass

async def _close_vote(m: types.Message, vote_type: str):
    if m.from_user.id != ADMIN_ID: return
    pool = await get_db()
    async with pool.acquire() as conn:
        session = await conn.fetchrow(
            "SELECT * FROM vote_sessions WHERE vote_type=$1 AND status='active' "
            "ORDER BY created_at DESC LIMIT 1",
            vote_type
        )
        if not session:
            await m.answer("❌ Нет активного голосования")
            return
    rows = await _do_close_vote(dict(session))
    if rows:
        winner = rows[0]
        total = sum(r['vote_count'] for r in rows)
        await m.answer(
            f"✅ Голосование закрыто!\n"
            f"🏆 Победитель: <b>{html.escape(format_track(winner['artist'], winner['title']))}</b>\n"
            f"Голосов: {winner['vote_count']} из {total}",
            parse_mode="HTML"
        )
    else:
        await m.answer("✅ Голосование закрыто. Голосов не было.")

async def vote_auto_close_loop():
    """Фоновая задача: автоматически закрывает голосования по истечении таймера."""
    while True:
        try:
            await asyncio.sleep(60)
            async with db_pool.acquire() as conn:
                expired = await conn.fetch(
                    "SELECT * FROM vote_sessions "
                    "WHERE status='active' AND closes_at IS NOT NULL AND closes_at <= (NOW() AT TIME ZONE 'UTC')"
                )
            for session in expired:
                logging.info(f"Авто-закрытие голосования #{session['id']} ({session['vote_type']})")
                try:
                    await _do_close_vote(dict(session))
                    if ADMIN_ID:
                        label = _vote_short_label(session['vote_type'], session['period'])
                        await bot.send_message(
                            ADMIN_ID,
                            f"⏰ Голосование «{label}» автоматически закрыто.",
                        )
                except Exception as e:
                    logging.error(f"Ошибка авто-закрытия голосования #{session['id']}: {e}")
        except Exception as e:
            logging.error(f"Ошибка в vote_auto_close_loop: {e}")

# ---------- Размер базы данных ----------
DB_LIMIT_MB = float(os.environ.get("DB_LIMIT_MB", "500"))   # лимит тарифа (Supabase Free = 500 МБ)
DB_WARN_PCT = 80                                            # предупреждать с этого заполнения

def _fmt_mb(b) -> str:
    mb = (b or 0) / 1048576
    return f"{mb:.1f} МБ" if mb < 1024 else f"{mb / 1024:.2f} ГБ"

async def _db_size_info():
    """Возвращает (размер базы в байтах, [(таблица, размер в байтах, строк)])."""
    async with db_pool.acquire() as conn:
        total = await conn.fetchval("SELECT pg_database_size(current_database())")
        rows = await conn.fetch(
            "SELECT c.relname AS name, pg_total_relation_size(c.oid) AS size, c.reltuples::bigint AS n "
            "FROM pg_class c JOIN pg_namespace ns ON ns.oid = c.relnamespace "
            "WHERE c.relkind = 'r' AND ns.nspname = 'public' "
            "ORDER BY size DESC LIMIT 6"
        )
    return int(total or 0), rows

@dp.message(Command("dbsize"))
async def dbsize_cmd(m: types.Message):
    """Админ: сколько места занимает база и сколько осталось до лимита."""
    if m.from_user.id != ADMIN_ID: return
    try:
        total, rows = await _db_size_info()
    except Exception as e:
        await m.answer(f"❌ Не удалось получить размер базы: {html.escape(str(e))}")
        return
    limit = DB_LIMIT_MB * 1048576
    pct = total / limit * 100 if limit else 0
    filled = max(0, min(10, round(pct / 10)))
    bar = "▰" * filled + "▱" * (10 - filled)
    icon = "🟢" if pct < 60 else ("🟡" if pct < DB_WARN_PCT else "🔴")
    lines = [
        "💾 <b>База данных</b>",
        "",
        f"{icon} {bar} <b>{pct:.1f}%</b>",
        f"Занято: <b>{_fmt_mb(total)}</b> из {DB_LIMIT_MB:g} МБ",
        f"Свободно: <b>{_fmt_mb(max(limit - total, 0))}</b>",
        "",
        "<b>Самые большие таблицы</b>",
    ]
    for r in rows:
        lines.append(f"• {html.escape(r['name'])} — {_fmt_mb(r['size'])} (~{max(r['n'], 0)} строк)")
    if pct >= DB_WARN_PCT:
        lines += ["", "⚠️ Место заканчивается. При 100% база станет «только чтение» и записи перестанут работать."]
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="💾 Создать бэкап (JSON)", callback_data="dbbackup")
    ]])
    await m.answer("\n".join(lines), parse_mode="HTML", reply_markup=kb)

_backup_running = False

def _json_default(o):
    if isinstance(o, (datetime.datetime, datetime.date, datetime.time)):
        return o.isoformat()
    if isinstance(o, (bytes, bytearray, memoryview)):
        return {"__bytes_b64__": __import__("base64").b64encode(bytes(o)).decode()}
    return str(o)   # Decimal, UUID и т.п.

async def _make_backup_file():
    """Выгружает все таблицы схемы public в один JSON-файл. Возвращает (путь, {таблица: строк}).
    Вычисляемые столбцы (search_text) пропускаются: они сами пересчитаются при восстановлении."""
    import json, tempfile
    counts = {}
    fd, path = tempfile.mkstemp(prefix="backup_", suffix=".json")
    os.close(fd)
    async with db_pool.acquire() as conn:
        tables = [r['table_name'] for r in await conn.fetch(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema='public' AND table_type='BASE TABLE' ORDER BY table_name")]
        with open(path, "w", encoding="utf-8") as f:
            meta = {"created_utc": datetime.datetime.utcnow().isoformat(), "format": 1}
            f.write('{"meta": ' + json.dumps(meta) + ', "tables": {')
            for ti, t in enumerate(tables):
                cols = [r['column_name'] for r in await conn.fetch(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema='public' AND table_name=$1 AND is_generated <> 'ALWAYS' "
                    "ORDER BY ordinal_position", t)]
                if not cols:
                    continue
                col_sql = ", ".join('"' + c.replace('"', '""') + '"' for c in cols)
                rows = await conn.fetch(f'SELECT {col_sql} FROM "{t}"')
                counts[t] = len(rows)
                f.write(("," if ti else "") + json.dumps(t) + ': {"columns": ' + json.dumps(cols) + ', "rows": [')
                for ri, r in enumerate(rows):
                    f.write(("," if ri else "") + json.dumps([r[c] for c in cols], default=_json_default, ensure_ascii=False))
                f.write("]}")
                rows = None
            f.write("}}")
    return path, counts

async def _send_backup(chat_id: int, auto: bool = False) -> bool:
    """Создаёт бэкап и отправляет файлом в чат. Возвращает True при успехе."""
    global _backup_running
    if _backup_running:
        return False
    _backup_running = True
    path = None
    try:
        path, counts = await _make_backup_file()
        send_path, name = path, "backup_" + datetime.datetime.now(_bot_tz()).strftime("%Y-%m-%d_%H%M") + ".json"
        if os.path.getsize(path) > 45 * 1048576:     # лимит Telegram на файл бота — 50 МБ
            import gzip, shutil
            send_path = path + ".gz"
            with open(path, "rb") as fi, gzip.open(send_path, "wb") as fo:
                shutil.copyfileobj(fi, fo)
            name += ".gz"
        if os.path.getsize(send_path) > 49 * 1048576:
            await bot.send_message(chat_id, "❌ Бэкап получился больше 49 МБ — Telegram не принимает такие файлы. Нужен pg_dump.")
            return False
        summary = ", ".join(f"{t}: {n}" for t, n in counts.items() if n)
        title = "🗓 Автобэкап базы" if auto else "💾 Бэкап базы"
        await bot.send_document(
            chat_id,
            FSInputFile(send_path, filename=name),
            caption=(f"{title} · {_fmt_mb(os.path.getsize(send_path))}\n{summary}")[:1000]
        )
        return True
    except Exception as e:
        logging.error(f"Ошибка создания бэкапа: {e}")
        if not auto:
            await bot.send_message(chat_id, f"❌ Не удалось создать бэкап: {html.escape(str(e))}", parse_mode="HTML")
        return False
    finally:
        _backup_running = False
        for p in (path, (path + ".gz") if path else None):
            try:
                if p and os.path.exists(p): os.remove(p)
            except Exception:
                pass

@dp.callback_query(F.data == "dbbackup")
async def dbbackup_cb(c: types.CallbackQuery):
    if c.from_user.id != ADMIN_ID:
        await c.answer("❌", show_alert=True)
        return
    if _backup_running:
        await c.answer("⏳ Бэкап уже создаётся", show_alert=True)
        return
    await c.answer("⏳ Создаю бэкап…")
    ok = await _send_backup(c.message.chat.id)
    if ok:
        try:
            await _set_setting("last_backup_utc", str(time.time()))   # кнопка тоже считается «свежим» бэкапом
        except Exception:
            pass

# --- ВОССТАНОВЛЕНИЕ ИЗ БЭКАПА ---
RESTORE_PENDING: dict[int, str] = {}    # id админа -> путь к скачанному файлу бэкапа
_restore_running = False

def _restore_convert(v, dtype: str):
    """Значение из JSON -> тип, который ждёт PostgreSQL."""
    import base64, decimal
    if v is None:
        return None
    if isinstance(v, dict) and "__bytes_b64__" in v:
        return base64.b64decode(v["__bytes_b64__"])
    if dtype in ("timestamp without time zone", "timestamp with time zone"):
        return datetime.datetime.fromisoformat(v)
    if dtype == "date":
        return datetime.date.fromisoformat(v)
    if dtype.startswith("time"):
        return datetime.time.fromisoformat(v)
    if dtype == "numeric":
        return decimal.Decimal(str(v))
    if dtype in ("json", "jsonb") and not isinstance(v, str):
        import json
        return json.dumps(v)
    return v

def _restore_load(path: str) -> dict:
    import json, gzip
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict) or not isinstance(data.get("tables"), dict):
        raise ValueError("это не файл бэкапа бота")
    for name, t in data["tables"].items():
        if not isinstance(t, dict) or "columns" not in t or "rows" not in t:
            raise ValueError(f"таблица {name}: неверный формат")
    return data

async def _restore_data(conn, data: dict, replace: bool):
    """Заливает данные в базу в одной транзакции (при ошибке всё откатывается).
    replace=False — только добавляет недостающие строки (существующие не трогает).
    replace=True — сначала очищает таблицы из файла. Возвращает список строк отчёта."""
    report = []
    tables = data["tables"]
    async with conn.transaction():
        existing = {r['table_name'] for r in await conn.fetch(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE'")}
        names = [t for t in tables if t in existing]
        for t in tables:
            if t not in existing:
                report.append(f"⚠️ {t}: такой таблицы нет в базе, пропущена")
        # порядок: сначала родительские таблицы (на которые ссылаются внешние ключи)
        deps = {t: set() for t in names}
        for r in await conn.fetch(
            "SELECT c.conrelid::regclass::text AS child, c.confrelid::regclass::text AS parent "
            "FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace "
            "WHERE c.contype = 'f' AND n.nspname = 'public'"):
            ch, pa = r['child'].strip('"'), r['parent'].strip('"')
            if ch in deps and pa in deps and ch != pa:
                deps[ch].add(pa)
        order, left = [], dict(deps)
        while left:
            ready = sorted(t for t, d in left.items() if not (d - set(order)))
            if not ready:            # цикл — берём как есть
                ready = sorted(left)
            for t in ready:
                order.append(t)
                left.pop(t)
        if replace and names:
            q = ", ".join(f'"{t}"' for t in names)
            await conn.execute(f"TRUNCATE {q} RESTART IDENTITY CASCADE")
        for t in order:
            colinfo = {r['column_name']: r['data_type'] for r in await conn.fetch(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema='public' AND table_name=$1", t)}
            src_cols = tables[t]["columns"]
            keep = [i for i, c in enumerate(src_cols) if c in colinfo]
            cols = [src_cols[i] for i in keep]
            if not cols:
                continue
            before = await conn.fetchval(f'SELECT COUNT(*) FROM "{t}"')
            col_sql = ", ".join('"' + c.replace('"', '""') + '"' for c in cols)
            ph = ", ".join(f"${i + 1}" for i in range(len(cols)))
            sql = f'INSERT INTO "{t}" ({col_sql}) VALUES ({ph}) ON CONFLICT DO NOTHING'
            rows = tables[t]["rows"]
            for k in range(0, len(rows), 1000):
                batch = [tuple(_restore_convert(row[i], colinfo[src_cols[i]]) for i in keep)
                         for row in rows[k:k + 1000]]
                await conn.executemany(sql, batch)
            after = await conn.fetchval(f'SELECT COUNT(*) FROM "{t}"')
            # счётчики автонумерации — на максимум, чтобы новые записи не получали занятые id
            for c in cols:
                seq = await conn.fetchval("SELECT pg_get_serial_sequence($1, $2)", f'public."{t}"', c)
                if seq:
                    qc = '"' + c.replace('"', '""') + '"'
                    await conn.execute(
                        f'SELECT setval($1, COALESCE((SELECT MAX({qc}) FROM "{t}"), 1), '
                        f'(SELECT MAX({qc}) FROM "{t}") IS NOT NULL)', seq)
            report.append(f"• {t}: в файле {len(rows)}, добавлено {after - before}, всего {after}")
    return report

def _restore_summary(data: dict) -> str:
    meta = data.get("meta") or {}
    lines = [f"• {t}: {len(v['rows'])}" for t, v in data["tables"].items()]
    return f"Создан: {meta.get('created_utc', 'неизвестно')} (UTC)\n" + "\n".join(lines)

@dp.message(F.document, F.caption.startswith("/restore"))
async def restore_file_msg(m: types.Message):
    """Админ присылает файл бэкапа с подписью /restore."""
    if m.from_user.id != ADMIN_ID:
        return
    doc = m.document
    name = (doc.file_name or "").lower()
    if not (name.endswith(".json") or name.endswith(".json.gz")):
        await m.answer("❌ Нужен файл бэкапа: .json или .json.gz")
        return
    if (doc.file_size or 0) > 19 * 1048576:
        await m.answer("❌ Файл больше 19 МБ — бот не может его скачать (лимит Telegram). Нужен скрипт на компьютере.")
        return
    import tempfile
    fd, path = tempfile.mkstemp(prefix="restore_", suffix=".json.gz" if name.endswith(".gz") else ".json")
    os.close(fd)
    try:
        await bot.download(doc, destination=path)
        data = _restore_load(path)
    except Exception as e:
        try: os.remove(path)
        except Exception: pass
        await m.answer(f"❌ Не удалось прочитать файл: {html.escape(str(e))}", parse_mode="HTML")
        return
    old = RESTORE_PENDING.pop(m.from_user.id, None)
    if old:
        try: os.remove(old)
        except Exception: pass
    RESTORE_PENDING[m.from_user.id] = path
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Добавить недостающее (безопасно)", callback_data="rs_merge")],
        [InlineKeyboardButton(text="♻️ Заменить всё из файла", callback_data="rs_replace")],
        [InlineKeyboardButton(text="✖️ Отмена", callback_data="rs_cancel")],
    ])
    await m.answer(
        "📥 <b>Файл бэкапа прочитан</b>\n\n" + html.escape(_restore_summary(data))
        + "\n\n<b>Добавить недостающее</b> — существующие данные не трогаются, "
        "добавляется только то, чего в базе нет (подходит для пустой или новой базы).\n"
        "<b>Заменить всё</b> — таблицы из файла очищаются и заливаются заново. "
        "Перед этим бот пришлёт тебе бэкап текущей базы.",
        parse_mode="HTML", reply_markup=kb
    )

@dp.callback_query(F.data.startswith("rs_"))
async def restore_callbacks(c: types.CallbackQuery):
    global _restore_running
    if c.from_user.id != ADMIN_ID:
        await c.answer("❌", show_alert=True)
        return
    action = c.data[3:]
    path = RESTORE_PENDING.get(c.from_user.id)
    if action == "cancel":
        RESTORE_PENDING.pop(c.from_user.id, None)
        if path:
            try: os.remove(path)
            except Exception: pass
        await c.answer("Отменено")
        try: await c.message.edit_text("✖️ Восстановление отменено, база не менялась.")
        except Exception: pass
        return
    if not path or not os.path.exists(path):
        await c.answer("⚠️ Файл устарел. Пришли его ещё раз с подписью /restore.", show_alert=True)
        return
    if action == "replace":           # второй шаг — подтверждение
        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="⚠️ Да, заменить", callback_data="rs_replaceyes"),
            InlineKeyboardButton(text="✖️ Отмена", callback_data="rs_cancel"),
        ]])
        await c.answer()
        await c.message.edit_text(
            "⚠️ <b>Заменить всё?</b>\n\nТаблицы из файла будут очищены и заполнены данными из бэкапа. "
            "Всё, что появилось в базе после создания бэкапа (новые треки, голоса, пользователи), "
            "будет потеряно. Сначала бот пришлёт тебе бэкап текущей базы.",
            parse_mode="HTML", reply_markup=kb
        )
        return
    if action not in ("merge", "replaceyes"):
        await c.answer()
        return
    if _restore_running:
        await c.answer("⏳ Восстановление уже идёт", show_alert=True)
        return
    replace = action == "replaceyes"
    _restore_running = True
    try:
        await c.answer("⏳ Восстанавливаю…")
        if replace:
            await c.message.edit_text("🛟 Сначала сохраняю бэкап текущей базы…")
            if not await _send_backup(c.message.chat.id):
                await c.message.answer("❌ Не удалось сделать бэкап текущей базы, поэтому замена отменена.")
                return
        await c.message.edit_text("⏳ Восстанавливаю данные…")
        data = _restore_load(path)
        async with db_pool.acquire() as conn:
            report = await _restore_data(conn, data, replace)
        USER_LANG.clear()
        await c.message.answer(
            "✅ <b>Готово</b>\n\n" + html.escape("\n".join(report)), parse_mode="HTML"
        )
    except Exception as e:
        logging.error(f"Ошибка восстановления из бэкапа: {e}")
        await c.message.answer(
            f"❌ Восстановление не удалось, изменения откатились: {html.escape(str(e))}", parse_mode="HTML")
    finally:
        _restore_running = False
        RESTORE_PENDING.pop(c.from_user.id, None)
        try: os.remove(path)
        except Exception: pass

BACKUP_EVERY_DAYS = float(os.environ.get("BACKUP_DAYS", "7"))   # 0 — отключить автоотправку

# --- СОХРАНЕНИЕ ЧЕРНОВИКОВ В БАЗЕ (переживают перезапуск/деплой) ---
_DRAFTS_LAST = None

def _drafts_snapshot() -> dict:
    import json as _json
    snap = {}
    for kind, store in (("vote", VOTE_DRAFTS), ("req", REQ_DRAFTS)):
        for k, v in list(store.items()):
            snap[(kind, k)] = _json.dumps(v, ensure_ascii=False, default=str)
    for k, v in list(MG_VIEWS.items()):
        snap[("mg", k)] = _json.dumps(v, ensure_ascii=False)
    return snap

async def drafts_load():
    """При запуске: поднимает черновики из базы."""
    import json as _json
    global _DRAFTS_LAST
    try:
        async with db_pool.acquire() as conn:
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS bot_drafts (kind TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL, "
                "updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (kind, id))"
            )
            rows = await conn.fetch("SELECT kind, id, data FROM bot_drafts ORDER BY updated_at")
        n = 0
        for r in rows:
            try:
                val = _json.loads(r['data'])
            except Exception:
                continue
            if r['kind'] == 'vote' and isinstance(val, dict):
                VOTE_DRAFTS[r['id']] = val; n += 1
            elif r['kind'] == 'req' and isinstance(val, dict):
                REQ_DRAFTS[r['id']] = val; n += 1
            elif r['kind'] == 'mg' and isinstance(val, str):
                MG_VIEWS[r['id']] = val
        _DRAFTS_LAST = _drafts_snapshot()
        if n:
            logging.info(f"✅ Восстановлено черновиков: {n}")
    except Exception as e:
        logging.warning(f"Не удалось загрузить черновики: {e}")

async def drafts_save(force: bool = False):
    """Записывает черновики в базу, если что-то изменилось."""
    global _DRAFTS_LAST
    snap = _drafts_snapshot()
    if not force and snap == _DRAFTS_LAST:
        return
    try:
        async with db_pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("DELETE FROM bot_drafts")
                if snap:
                    await conn.executemany(
                        "INSERT INTO bot_drafts (kind, id, data) VALUES ($1, $2, $3)",
                        [(k[0], k[1], v) for k, v in snap.items()]
                    )
        _DRAFTS_LAST = snap
    except Exception as e:
        logging.warning(f"Не удалось сохранить черновики: {e}")

async def drafts_save_loop():
    while True:
        await asyncio.sleep(15)
        try:
            await drafts_save()
        except Exception as e:
            logging.warning(f"drafts_save_loop: {e}")

async def backup_auto_loop():
    """Раз в BACKUP_DAYS дней присылает админу бэкап. Время последнего бэкапа хранится в базе,
    поэтому перезапуски бота (деплои) не сбивают график и не вызывают лишних отправок."""
    if not BACKUP_EVERY_DAYS or not ADMIN_ID:
        return
    await asyncio.sleep(180)
    while True:
        try:
            last = float(await _get_setting("last_backup_utc") or 0)
            if time.time() - last >= BACKUP_EVERY_DAYS * 86400:
                if await _send_backup(ADMIN_ID, auto=True):
                    await _set_setting("last_backup_utc", str(time.time()))
        except Exception as e:
            logging.error(f"Ошибка в backup_auto_loop: {e}")
        await asyncio.sleep(3600)

async def db_size_watch_loop():
    """Раз в сутки проверяет размер базы и пишет админу, если заполнено ≥ DB_WARN_PCT.
    Повторное предупреждение — не чаще раза в 3 дня."""
    last_warn = 0.0
    await asyncio.sleep(120)
    while True:
        try:
            total, _ = await _db_size_info()
            pct = total / (DB_LIMIT_MB * 1048576) * 100 if DB_LIMIT_MB else 0
            if ADMIN_ID and pct >= DB_WARN_PCT and time.time() - last_warn > 3 * 86400:
                await bot.send_message(
                    ADMIN_ID,
                    f"⚠️ База занята на {pct:.0f}% ({_fmt_mb(total)} из {DB_LIMIT_MB:g} МБ). "
                    f"Подробнее: /dbsize",
                )
                last_warn = time.time()
        except Exception as e:
            logging.error(f"Ошибка в db_size_watch_loop: {e}")
        await asyncio.sleep(86400)

@dp.message(Command("debugenv"))
async def debug_env(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    raw = os.environ.get("CHANNEL_ID")
    parsed = get_channel_id()
    await m.answer(
        f"<b>Диагностика CHANNEL_ID</b>\n\n"
        f"Сырое значение: <code>{repr(raw)}</code>\n"
        f"После парсинга: <code>{parsed}</code>",
        parse_mode="HTML"
    )

@dp.message(Command("checkchannel"))
async def check_channel_cmd(m: types.Message):
    """Проверка доступности канала и прав бота."""
    if m.from_user.id != ADMIN_ID:
        return
    channel_id = get_channel_id()
    if not channel_id:
        await m.answer("❌ CHANNEL_ID не задан или имеет некорректный формат.")
        return
    try:
        chat = await bot.get_chat(channel_id)
        me = await bot.get_me()
        member = await bot.get_chat_member(channel_id, me.id)
        status = getattr(member, "status", "unknown")
        can_restrict = getattr(member, "can_restrict_members", None)
        if status == "creator":
            rights = "создатель канала"
        elif status == "administrator" and can_restrict:
            rights = "администратор, блокировка участников разрешена"
        elif status == "administrator":
            rights = "администратор, но права блокировки нет"
        else:
            rights = f"статус {status}, прав администратора недостаточно"
        await m.answer(
            f"✅ Канал найден: <b>{html.escape(chat.title or 'без названия')}</b>\n"
            f"🤖 Права бота: <b>{html.escape(rights)}</b>",
            parse_mode="HTML",
        )
    except Exception as e:
        logging.error("Проверка канала не пройдена: %s", e)
        await m.answer(
            "❌ Бот не видит канал по текущему CHANNEL_ID.\n"
            "Добавь этого бота в нужный канал администратором и проверь CHANNEL_ID."
        )

_WS_RE = re.compile(r'\s+')
_ALNUM_RE = re.compile(r'[^a-z0-9а-яё]+')

def _normalize_str(s: str) -> str:
    """Нормализует строку для сравнения: убирает невидимые символы,
    NFKC-нормализация, нижний регистр, обрезка и схлопывание пробелов."""
    if not s:
        return ""
    for ch in ('\u200b', '\u200c', '\u200d', '\ufeff', '\u00a0'):
        s = s.replace(ch, ' ' if ch == '\u00a0' else '')
    s = unicodedata.normalize('NFKC', s)
    s = s.lower().strip()
    s = _WS_RE.sub(' ', s)
    return s

def _alnum_only(s: str) -> str:
    """Только буквы и цифры в нижнем регистре (всё остальное удаляется)."""
    return _ALNUM_RE.sub('', _normalize_str(s))

def _artist_keys(name: str) -> set:
    """Множество ключей для сравнения имени артиста: нормализованные
    варианты + версии без пробелов + только буквы/цифры + translit."""
    keys = set()
    n = _normalize_str(name)
    if not n:
        return keys
    keys.add(n)
    keys.add(n.replace(' ', ''))
    keys.add(_alnum_only(n))
    for v in get_var(n):
        nv = _normalize_str(v)
        if nv:
            keys.add(nv)
            keys.add(nv.replace(' ', ''))
            keys.add(_alnum_only(nv))
    keys.discard('')
    return keys

async def _find_artist_candidates(conn, query: str, limit: int = 8):
    """Ищет артистов в Python — это надёжнее, чем чистый SQL ILIKE,
    потому что мы можем нормализовать невидимые символы, схлопнуть
    повторные пробелы, применить NFKC и translit-варианты с обеих сторон.
    Возвращает [{"artist", "track_count", "exact"}] по убыванию релевантности.
    """
    q_keys = _artist_keys(query)
    if not q_keys:
        return []

    q_norm = _normalize_str(query)
    q_subs = set(k for k in q_keys if k)
    q_tokens = [t for t in q_norm.split(' ') if t]

    rows = await conn.fetch(
        "SELECT artist, COUNT(*) AS track_count FROM tracks "
        "WHERE artist IS NOT NULL AND artist <> '' "
        "GROUP BY artist"
    )

    exact_hits, sub_hits, token_hits = [], [], []
    for r in rows:
        artist = r['artist']
        a_keys = _artist_keys(artist)
        if not a_keys:
            continue
        if a_keys & q_keys:
            exact_hits.append((artist, r['track_count']))
            continue
        matched = False
        for ak in a_keys:
            for qs in q_subs:
                if qs and qs in ak:
                    sub_hits.append((artist, r['track_count']))
                    matched = True
                    break
            if matched:
                break
        if matched:
            continue
        if len(q_tokens) >= 2:
            if all(any(tok in ak for ak in a_keys) for tok in q_tokens):
                token_hits.append((artist, r['track_count']))

    def _sort(hits):
        hits.sort(key=lambda x: (-x[1], x[0].lower()))
        return hits

    if exact_hits:
        return [{"artist": a, "track_count": c, "exact": True, "match_field": "artist"}
                for a, c in _sort(exact_hits)[:limit]]
    if sub_hits:
        return [{"artist": a, "track_count": c, "exact": False, "match_field": "artist"}
                for a, c in _sort(sub_hits)[:limit]]
    if token_hits:
        return [{"artist": a, "track_count": c, "exact": False, "match_field": "artist"}
                for a, c in _sort(token_hits)[:limit]]

    # Fallback: ничего не нашли в колонке artist — ищем в title (как обычный поиск).
    # Возвращаем синтетический кандидат с меткой запроса.
    var = get_var(query)
    if var:
        where_parts = []
        params = []
        for v in var:
            v_esc = _esc_like(v)
            params.append('%' + v_esc + '%')
            where_parts.append(f"title ILIKE ${len(params)}")
        if where_parts:
            where = ' OR '.join(where_parts)
            cnt = await conn.fetchval(
                f"SELECT COUNT(*) FROM tracks WHERE {where}", *params
            )
            if cnt and cnt > 0:
                return [{
                    "artist": query.strip(),
                    "track_count": int(cnt),
                    "exact": True,
                    "match_field": "title",
                }]
    return []

async def _fetch_vote_tracks(conn, cand, limit: int):
    """Достаёт треки для голосования по найденному кандидату-артисту.
    Если совпадение было по колонке title — ищет по title (через ILIKE
    со всеми вариантами транслита), иначе строго по artist=$1."""
    if cand.get('match_field') == 'title':
        var = get_var(cand['artist'])
        where_parts = []
        params = []
        for v in var:
            v_esc = _esc_like(v)
            params.append('%' + v_esc + '%')
            where_parts.append(f"title ILIKE ${len(params)}")
        if not where_parts:
            return []
        where = ' OR '.join(where_parts)
        params.append(limit)
        return await conn.fetch(
            f"SELECT id, title, artist, plays FROM tracks WHERE {where} "
            f"ORDER BY plays DESC NULLS LAST, id LIMIT ${len(params)}",
            *params
        )
    return await conn.fetch(
        "SELECT id, title, artist, plays FROM tracks WHERE artist=$1 "
        "ORDER BY plays DESC NULLS LAST, id LIMIT $2",
        cand['artist'], limit
    )

async def _resolve_artist(conn, query: str):
    """Возвращает каноничное имя артиста или None (лучший кандидат)."""
    cands = await _find_artist_candidates(conn, query, limit=1)
    return cands[0]["artist"] if cands else None

@dp.message(Command("findartist"))
async def find_artist_cmd(m: types.Message):
    """Диагностика поиска артиста. Показывает, кого находит бот по запросу."""
    if m.from_user.id != ADMIN_ID:
        return
    args = m.text.split(maxsplit=1)
    query = args[1].strip() if len(args) > 1 else ""
    if not query:
        await m.answer(
            "Использование: <code>/findartist &lt;запрос&gt;</code>",
            parse_mode="HTML"
        )
        return
    async with db_pool.acquire() as conn:
        total_artists = await conn.fetchval(
            "SELECT COUNT(DISTINCT artist) FROM tracks "
            "WHERE artist IS NOT NULL AND artist <> ''"
        )
        cands = await _find_artist_candidates(conn, query, limit=10)
    keys = sorted(_artist_keys(query))
    lines = [
        f"🔍 <b>Запрос:</b> <code>{html.escape(query)}</code>",
        f"📚 <b>Артистов в базе:</b> {total_artists}",
        f"🔑 <b>Ключи поиска ({len(keys)}):</b> <code>{html.escape(', '.join(keys))}</code>",
        "",
    ]
    if not cands:
        lines.append("❌ Совпадений не найдено")
        async with db_pool.acquire() as conn:
            sample = await conn.fetch(
                "SELECT artist, COUNT(*) AS c FROM tracks "
                "WHERE artist IS NOT NULL AND artist <> '' "
                "GROUP BY artist ORDER BY c DESC, artist ASC LIMIT 20"
            )
        if sample:
            lines.append("")
            lines.append(f"📂 <b>Что есть в базе (до 20):</b>")
            for r in sample:
                lines.append(
                    f"• <b>{html.escape(r['artist'])}</b> — {r['c']} тр."
                )
    else:
        lines.append(f"✅ <b>Найдено ({len(cands)}):</b>")
        for i, c in enumerate(cands, 1):
            mark = "★" if c['exact'] else "·"
            lines.append(
                f"{i}. {mark} <b>{html.escape(c['artist'])}</b> — {c['track_count']} тр."
            )
    await m.answer("\n".join(lines), parse_mode="HTML")

def _format_artist_candidates(cands, query: str) -> str:
    """Форматирует список кандидатов для показа админу."""
    lines = [f"❓ По запросу «{html.escape(query)}» нашлось несколько артистов:\n"]
    for i, c in enumerate(cands, 1):
        lines.append(f"{i}. <b>{html.escape(c['artist'])}</b> — {c['track_count']} тр.")
    lines.append("\nУточни имя в команде.")
    return "\n".join(lines)

def _parse_hours(arg: str):
    """Парсит аргумент часов. Возвращает (hours, error_msg)."""
    stripped = arg.strip()
    if not stripped:
        return None, None
    if stripped.isdigit():
        h = int(stripped)
        if h < 1:
            return None, "❌ Минимум 1 час."
        if h > 720:
            return None, "❌ Максимум 720 часов (30 дней)."
        return h, None
    return None, f"❌ Неверный формат времени: <code>{html.escape(stripped)}</code>\nУкажи целое число часов, например: /startday 24"

def _parse_artist_and_hours(text: str):
    """Разбирает '<команда> [артист...] [часов]'. Возвращает (artist_or_None, hours_or_None, err_or_None)."""
    parts = text.split()[1:]
    hours = None
    if parts and parts[-1].isdigit():
        h, err = _parse_hours(parts[-1])
        if err:
            return None, None, err
        hours = h
        parts = parts[:-1]
    artist = " ".join(parts).strip() or None
    return artist, hours, None

@dp.message(Command("startday"))
async def start_day(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    artist, hours, err = _parse_artist_and_hours(m.text)
    if err:
        await m.answer(err, parse_mode="HTML")
        return
    await _start_vote(m, 'day', limit=5, hours=hours, artist=artist)

@dp.message(Command("startweek"))
async def start_week(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    artist, hours, err = _parse_artist_and_hours(m.text)
    if err:
        await m.answer(err, parse_mode="HTML")
        return
    await _start_vote(m, 'week', limit=10, hours=hours, artist=artist)

@dp.message(Command("startbass"))
async def start_bass(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    artist, hours, err = _parse_artist_and_hours(m.text)
    if err:
        await m.answer(err, parse_mode="HTML")
        return
    if artist:
        await m.answer("ℹ️ Для баса исполнитель не нужен: <code>/startbass [часов]</code>", parse_mode="HTML")
        return
    await _start_vote(m, 'bass', limit=10, hours=hours)

@dp.message(Command("closebass"))
async def close_bass(m: types.Message):
    await _close_vote(m, 'bass')

@dp.message(Command("closeday"))
async def close_day(m: types.Message):
    await _close_vote(m, 'day')

@dp.message(Command("closeweek"))
async def close_week(m: types.Message):
    await _close_vote(m, 'week')

@dp.message(Command("startartist"))
async def start_artist(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    args = m.text.split(maxsplit=2)
    if len(args) < 2:
        await m.answer(
            "Использование: <code>/startartist &lt;исполнитель&gt; [часов]</code>\n"
            "Например: <code>/startartist Eminem 24</code>",
            parse_mode="HTML"
        )
        return
    artist_query = args[1].strip()
    hours, err = _parse_hours(args[2] if len(args) > 2 else "")
    if err:
        await m.answer(err, parse_mode="HTML")
        return
    channel_id = get_channel_id()
    if not channel_id:
        await m.answer("❌ CHANNEL_ID не задан в переменных окружения")
        return
    async with db_pool.acquire() as conn:
        cands = await _find_artist_candidates(conn, artist_query, limit=8)
        if not cands:
            await m.answer(f"❌ Исполнитель «{html.escape(artist_query)}» не найден в базе")
            return
        if len(cands) > 1 and not cands[0]['exact']:
            await m.answer(_format_artist_candidates(cands, artist_query), parse_mode="HTML")
            return
        canonical = cands[0]['artist']
        existing = await conn.fetchval(
            "SELECT id FROM vote_sessions WHERE vote_type='artist' AND period=$1 AND status='active'",
            canonical
        )
        if existing:
            await m.answer(f"⚠️ Голосование за {html.escape(canonical)} уже идёт")
            return
        tracks = await _fetch_vote_tracks(conn, cands[0], 10)
        if len(tracks) < 2:
            await m.answer(f"❌ У {html.escape(canonical)} меньше 2 треков в базе")
            return
    await _vd_create_and_show(m, 'artist', canonical, canonical, hours, tracks)

@dp.message(Command("closeartist"))
async def close_artist(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    args = m.text.split(maxsplit=1)
    artist_query = args[1].strip() if len(args) > 1 else None
    async with db_pool.acquire() as conn:
        if artist_query:
            session = await conn.fetchrow(
                "SELECT * FROM vote_sessions WHERE vote_type='artist' AND status='active' "
                "AND period ILIKE $1 ORDER BY created_at DESC LIMIT 1",
                artist_query
            )
        else:
            session = await conn.fetchrow(
                "SELECT * FROM vote_sessions WHERE vote_type='artist' AND status='active' "
                "ORDER BY created_at DESC LIMIT 1"
            )
    if not session:
        await m.answer("❌ Нет активного голосования по исполнителю")
        return
    rows = await _do_close_vote(dict(session))
    if rows:
        winner = rows[0]
        total = sum(r['vote_count'] for r in rows)
        winner_name = html.escape(format_track(winner['artist'], winner['title']))
        await m.answer(
            f"✅ Голосование закрыто.\n🏆 Победитель: <b>{winner_name}</b>\n"
            f"👥 Всего голосов: {total}",
            parse_mode="HTML"
        )
    else:
        await m.answer("✅ Голосование закрыто.")

async def _refresh_active_votes() -> tuple[int, int]:
    """Перерисовывает посты всех идущих голосований в канале (новый вид, актуальные счётчики).
    Возвращает (обновлено, ошибок)."""
    done, failed = 0, 0
    async with db_pool.acquire() as conn:
        sessions = await conn.fetch("SELECT * FROM vote_sessions WHERE status='active'")
    for session in sessions:
        if not session['channel_message_id'] or not session['channel_chat_id']:
            continue
        try:
            rows = await get_vote_counts(session['id'])
            text = build_vote_text(session['vote_type'], session['period'], rows,
                                   closes_at=session['closes_at'], created_at=session['created_at'])
            kb = build_vote_keyboard(session['id'], rows)
            await bot.edit_message_text(
                text,
                chat_id=session['channel_chat_id'],
                message_id=session['channel_message_id'],
                parse_mode="HTML",
                reply_markup=kb,
            )
            done += 1
        except Exception as e:
            if "message is not modified" in str(e):
                done += 1          # пост уже выглядит как нужно
            else:
                failed += 1
                logging.warning(f"Не удалось обновить пост голосования #{session['id']}: {e}")
    return done, failed

@dp.message(Command("refreshvote"))
async def refresh_vote_cmd(m: types.Message):
    """Админ: обновить пост идущего голосования в канале без нового голоса."""
    if m.from_user.id != ADMIN_ID: return
    done, failed = await _refresh_active_votes()
    if not done and not failed:
        await m.answer("ℹ️ Нет идущих голосований.")
    elif failed:
        await m.answer(f"⚠️ Обновлено: {done}, не удалось: {failed}. Подробности в логах.")
    else:
        await m.answer(f"✅ Пост голосования обновлён ({done}).")

@dp.message(Command("votestatus"))
async def vote_status(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    pool = await get_db()
    async with pool.acquire() as conn:
        sessions = await conn.fetch(
            "SELECT * FROM vote_sessions WHERE status='active' ORDER BY created_at DESC"
        )
    if not sessions:
        await m.answer("Нет активных голосований")
        return
    for s in sessions:
        rows = await get_vote_counts(s['id'])
        total = sum(r['vote_count'] for r in rows)
        label = _vote_short_label(s['vote_type'], s['period'])
        lines = [f"{i+1}. {html.escape(format_track(r['artist'], r['title']))} — {r['vote_count']} гол."
                 for i, r in enumerate(rows)]
        await m.answer(
            f"📊 <b>{html.escape(label)}</b>\nВсего голосов: {total}\n\n" + "\n".join(lines),
            parse_mode="HTML"
        )

@dp.callback_query(F.data.startswith("vote_"))
async def handle_vote(c: types.CallbackQuery):
    try:
        parts = c.data.split("_")
        session_id, track_id = int(parts[1]), int(parts[2])
        pool = await get_db()
        async with pool.acquire() as conn:
            session = await conn.fetchrow("SELECT * FROM vote_sessions WHERE id=$1", session_id)
            if not session or session['status'] != 'active':
                await c.answer(tr(c.from_user.id, "v_closed"), show_alert=True)
                return
            existing = await conn.fetchval(
                "SELECT track_id FROM votes WHERE session_id=$1 AND user_id=$2",
                session_id, c.from_user.id
            )
            if existing is not None:
                if existing == track_id:
                    await c.answer(tr(c.from_user.id, "v_same"), show_alert=True)
                else:
                    await c.answer(tr(c.from_user.id, "v_already"), show_alert=True)
                return
            is_candidate = await conn.fetchval(
                "SELECT 1 FROM vote_candidates WHERE session_id=$1 AND track_id=$2",
                session_id, track_id
            )
            if not is_candidate:
                await c.answer(tr(c.from_user.id, "not_found"), show_alert=True)
                return
            await conn.execute(
                "INSERT INTO votes (session_id, track_id, user_id) VALUES ($1, $2, $3)",
                session_id, track_id, c.from_user.id
            )
        rows = await get_vote_counts(session_id)
        text = build_vote_text(session['vote_type'], session['period'], rows, closes_at=session['closes_at'],
                               created_at=session['created_at'])
        kb = build_vote_keyboard(session_id, rows)
        try:
            await c.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
        except Exception:
            pass
        voted_row = next((r for r in rows if r['track_id'] == track_id), None)
        name = html.escape(format_track(voted_row['artist'], voted_row['title'])) if voted_row else tr(c.from_user.id, "v_track")
        await c.answer(tr(c.from_user.id, "v_ok", name=name), show_alert=True)
    except Exception as e:
        logging.error(f"Ошибка в handle_vote: {e}")
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)

# --- ПРОДАЖА STARS ---

async def _get_setting(key: str) -> str:
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT value FROM bot_settings WHERE key=$1", key)
        return row['value'] if row else ""

async def _set_setting(key: str, value: str):
    async with db_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO bot_settings (key, value) VALUES ($1, $2) "
            "ON CONFLICT (key) DO UPDATE SET value=$2",
            key, value
        )

@dp.message(F.text == "⭐️ Купить Stars")
async def buy_stars_start(m: types.Message, state: FSMContext):
    rate_str = await _get_setting("star_rate")
    payment_info = await _get_setting("star_payment")
    if not rate_str or not payment_info:
        await m.answer(
            "⭐️ Продажа Stars временно недоступна.\n"
            "Попробуй позже или напиши администратору."
        )
        return
    rate = float(rate_str)
    currency = await _get_setting("star_currency") or "руб."
    presets = [50, 100, 250, 500, 1000, 2500]
    preset_buttons = [
        [InlineKeyboardButton(
            text=f"{n} ⭐️ — {round(n / 50 * rate, 2):g} {currency}",
            callback_data=f"starbuy_{n}"
        )]
        for n in presets
    ]
    preset_buttons.append(
        [InlineKeyboardButton(text="✏️ Ввести другое количество", callback_data="starbuy_custom")]
    )
    kb = InlineKeyboardMarkup(inline_keyboard=preset_buttons)
    await state.set_state(BuyStarsForm.waiting_amount)
    await m.answer(
        f"⭐️ <b>Купить Telegram Stars</b>\n\n"
        f"Выбери количество или введи своё (минимум 50):",
        parse_mode="HTML",
        reply_markup=kb
    )

@dp.message(BuyStarsForm.waiting_amount, F.text & ~F.text.startswith("/"))
async def buy_stars_amount(m: types.Message, state: FSMContext):
    txt = (m.text or "").strip()
    if not txt.isdigit():
        await m.answer("❌ Введи целое число, например: <code>100</code>", parse_mode="HTML")
        return
    amount = int(txt)
    if amount < 50 or amount > 10000:
        await m.answer("❌ Минимум 50, максимум 10 000 Stars.")
        return
    rate_str = await _get_setting("star_rate")
    payment_info = await _get_setting("star_payment")
    if not rate_str or not payment_info:
        await state.clear()
        await m.answer("❌ Продажа недоступна, попробуй позже.")
        return
    rate = float(rate_str)
    currency = await _get_setting("star_currency") or "руб."
    total = round(amount / 50 * rate, 2)
    await state.update_data(amount=amount, total=total)
    confirm_kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Оплатил", callback_data=f"starpaid_{amount}_{total}")],
        [InlineKeyboardButton(text="❌ Отмена", callback_data="starcancel_user")]
    ])
    await m.answer(
        f"⭐️ <b>Твой заказ:</b> {amount} Stars\n"
        f"💰 <b>Сумма к оплате:</b> {total:g} {html.escape(currency)}\n\n"
        f"<b>Реквизиты для оплаты:</b>\n{html.escape(payment_info)}\n\n"
        f"После оплаты нажми «✅ Оплатил» — мы проверим и отправим Stars.",
        parse_mode="HTML",
        reply_markup=confirm_kb
    )
    await state.clear()

@dp.callback_query(F.data.startswith("starbuy_"))
async def starbuy_preset(c: types.CallbackQuery, state: FSMContext):
    val = c.data[len("starbuy_"):]
    if val == "custom":
        await c.answer()
        await c.message.edit_reply_markup(reply_markup=None)
        await c.message.answer(
            "✏️ Введи количество Stars (минимум 10, максимум 10 000):\n\nДля отмены: /cancel"
        )
        return
    try:
        amount = int(val)
    except ValueError:
        await c.answer(tr(c.from_user.id, "err"), show_alert=True)
        return
    rate_str = await _get_setting("star_rate")
    payment_info = await _get_setting("star_payment")
    currency = await _get_setting("star_currency") or "руб."
    if not rate_str or not payment_info:
        await c.answer("❌ Продажа недоступна, попробуй позже.", show_alert=True)
        return
    rate = float(rate_str)
    total = round(amount / 50 * rate, 2)
    await state.clear()
    confirm_kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Оплатил", callback_data=f"starpaid_{amount}_{total}")],
        [InlineKeyboardButton(text="❌ Отмена", callback_data="starcancel_user")]
    ])
    await c.answer()
    await c.message.edit_reply_markup(reply_markup=None)
    await c.message.answer(
        f"⭐️ <b>Твой заказ:</b> {amount} Stars\n"
        f"💰 <b>Сумма к оплате:</b> {total:g} {html.escape(currency)}\n\n"
        f"<b>Реквизиты для оплаты:</b>\n{html.escape(payment_info)}\n\n"
        f"После оплаты нажми «✅ Оплатил» — мы проверим и отправим Stars.",
        parse_mode="HTML",
        reply_markup=confirm_kb
    )

@dp.callback_query(F.data.startswith("starpaid_"))
async def buy_stars_paid(c: types.CallbackQuery):
    parts = c.data.split("_")
    amount = int(parts[1])
    total = float(parts[2])
    async with db_pool.acquire() as conn:
        order_id = await conn.fetchval(
            "INSERT INTO star_orders (user_id, username, full_name, amount_stars, price_total) "
            "VALUES ($1, $2, $3, $4, $5) RETURNING id",
            c.from_user.id, c.from_user.username, c.from_user.full_name,
            amount, total
        )
    if ADMIN_ID:
        who = f"@{c.from_user.username}" if c.from_user.username else c.from_user.full_name
        try:
            await bot.send_message(
                ADMIN_ID,
                f"⭐️ <b>Новый заказ Stars #{order_id}</b>\n"
                f"👤 {html.escape(who or str(c.from_user.id))} (id: <code>{c.from_user.id}</code>)\n"
                f"🌟 Количество: <b>{amount} Stars</b>\n"
                f"💰 Сумма: <b>{total:g} руб.</b>\n\n"
                f"Чтобы выполнить: <code>/stardone {order_id}</code>\n"
                f"Чтобы отменить: <code>/stardecline {order_id}</code>",
                parse_mode="HTML"
            )
        except Exception as e:
            logging.error(f"Ошибка уведомления админа о заказе Stars: {e}")
    await c.message.edit_reply_markup(reply_markup=None)
    await c.answer()
    await c.message.answer(
        f"✅ <b>Заявка #{order_id} принята!</b>\n\n"
        f"Мы проверим оплату и отправим <b>{amount} ⭐️</b> в ближайшее время.\n"
        f"Если возникнут вопросы — напиши администратору.",
        parse_mode="HTML"
    )

@dp.callback_query(F.data == "starcancel_user")
async def buy_stars_cancel_user(c: types.CallbackQuery):
    await c.message.edit_reply_markup(reply_markup=None)
    await c.answer("Заявка отменена")
    await c.message.answer("❌ Заявка отменена.", reply_markup=menu)

@dp.message(Command("setcurrency"))
async def set_currency_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    args = m.text.split(maxsplit=1)
    if len(args) < 2:
        cur = await _get_setting("star_currency") or "руб."
        await m.answer(
            f"Текущая валюта: <b>{html.escape(cur)}</b>\n\n"
            f"Использование: <code>/setcurrency USDT</code> или <code>/setcurrency AMD</code> или <code>/setcurrency $</code>",
            parse_mode="HTML"
        )
        return
    currency = args[1].strip()[:20]
    await _set_setting("star_currency", currency)
    await m.answer(f"✅ Валюта установлена: <b>{html.escape(currency)}</b>", parse_mode="HTML")

@dp.message(Command("setstarrate"))
async def set_star_rate(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    args = m.text.split(maxsplit=1)
    currency = await _get_setting("star_currency") or "руб."
    if len(args) < 2:
        cur = await _get_setting("star_rate")
        cur_txt = f"Текущая цена: 50 Stars = {cur} {currency}" if cur else "Цена не установлена"
        await m.answer(
            f"{cur_txt}\n\nИспользование: <code>/setstarrate 2.5</code>\n"
            f"(цена за минимальный пакет — 50 Stars)",
            parse_mode="HTML"
        )
        return
    try:
        rate = float(args[1].replace(",", "."))
        assert rate > 0
    except Exception:
        await m.answer("❌ Введи корректное число, например: <code>/setstarrate 2.5</code>", parse_mode="HTML")
        return
    await _set_setting("star_rate", str(rate))
    await m.answer(
        f"✅ Цена установлена: 50 Stars = <b>{rate:g} {html.escape(currency)}</b>",
        parse_mode="HTML"
    )

@dp.message(Command("setpayment"))
async def set_payment_info(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    args = m.text.split(maxsplit=1)
    if len(args) < 2:
        cur = await _get_setting("star_payment")
        cur_txt = f"Текущие реквизиты:\n{cur}" if cur else "Реквизиты не установлены"
        await m.answer(
            f"{cur_txt}\n\nИспользование:\n<code>/setpayment Карта 4276... Иванов И.И.</code>",
            parse_mode="HTML"
        )
        return
    await _set_setting("star_payment", args[1].strip())
    await m.answer("✅ Реквизиты сохранены.", parse_mode="HTML")

@dp.message(Command("starorders"))
async def star_orders_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, user_id, username, full_name, amount_stars, price_total, status, created_at "
            "FROM star_orders ORDER BY created_at DESC LIMIT 20"
        )
    if not rows:
        await m.answer("📭 Заказов Stars пока нет.")
        return
    lines = ["⭐️ <b>Последние 20 заказов Stars:</b>\n"]
    status_icons = {"pending": "⏳", "done": "✅", "declined": "❌"}
    for r in rows:
        who = f"@{r['username']}" if r['username'] else (r['full_name'] or f"id{r['user_id']}")
        icon = status_icons.get(r['status'], "❓")
        lines.append(
            f"{icon} <b>#{r['id']}</b> {html.escape(who)} — "
            f"<b>{r['amount_stars']} ⭐️</b> ({r['price_total']:g} руб.)"
        )
    await m.answer("\n".join(lines), parse_mode="HTML")

@dp.message(Command("stardone"))
async def star_done_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    args = m.text.split(maxsplit=1)
    if len(args) < 2 or not args[1].strip().isdigit():
        await m.answer("Использование: <code>/stardone <id></code>", parse_mode="HTML")
        return
    oid = int(args[1].strip())
    async with db_pool.acquire() as conn:
        order = await conn.fetchrow(
            "SELECT * FROM star_orders WHERE id=$1", oid
        )
        if not order:
            await m.answer(f"❌ Заказ #{oid} не найден.")
            return
        if order['status'] != 'pending':
            await m.answer(f"⚠️ Заказ #{oid} уже {order['status']}.")
            return
        await conn.execute(
            "UPDATE star_orders SET status='done', updated_at=NOW() WHERE id=$1", oid
        )
    try:
        await bot.send_message(
            order['user_id'],
            f"✅ <b>Заказ #{oid} выполнен!</b>\n\n"
            f"Тебе отправлено <b>{order['amount_stars']} ⭐️</b>. Спасибо за покупку!",
            parse_mode="HTML"
        )
    except Exception as e:
        await m.answer(f"⚠️ Не удалось уведомить пользователя: {e}")
    await m.answer(f"✅ Заказ #{oid} помечен выполненным, пользователь уведомлён.")

@dp.message(Command("stardecline"))
async def star_decline_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID: return
    args = m.text.split(maxsplit=1)
    if len(args) < 2 or not args[1].strip().isdigit():
        await m.answer("Использование: <code>/stardecline <id></code>", parse_mode="HTML")
        return
    oid = int(args[1].strip())
    async with db_pool.acquire() as conn:
        order = await conn.fetchrow(
            "SELECT * FROM star_orders WHERE id=$1", oid
        )
        if not order:
            await m.answer(f"❌ Заказ #{oid} не найден.")
            return
        if order['status'] != 'pending':
            await m.answer(f"⚠️ Заказ #{oid} уже {order['status']}.")
            return
        await conn.execute(
            "UPDATE star_orders SET status='declined', updated_at=NOW() WHERE id=$1", oid
        )
    try:
        await bot.send_message(
            order['user_id'],
            f"❌ <b>Заказ #{oid} отменён.</b>\n\n"
            f"К сожалению, мы не смогли подтвердить оплату. "
            f"Если это ошибка — свяжись с администратором.",
            parse_mode="HTML"
        )
    except Exception as e:
        await m.answer(f"⚠️ Не удалось уведомить пользователя: {e}")
    await m.answer(f"✅ Заказ #{oid} отклонён, пользователь уведомлён.")

def _manual_user_id(m: types.Message) -> int | None:
    """Берёт ID из аргумента команды или из сообщения, на которое ответили."""
    args = m.text.split(maxsplit=1) if m.text else []
    if len(args) > 1 and args[1].strip().isdigit():
        return int(args[1].strip())
    replied = m.reply_to_message
    if replied and replied.from_user:
        return replied.from_user.id
    return None

@dp.message(Command("block"))
async def block_user_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID:
        return
    channel_id = get_channel_id()
    if not channel_id:
        await m.answer("❌ CHANNEL_ID не задан в переменных окружения.")
        return
    user_id = _manual_user_id(m)
    if not user_id:
        await m.answer(
            "Использование: <code>/block &lt;user_id&gt;</code>\n"
            "Или ответь командой /block на сообщение пользователя.",
            parse_mode="HTML",
        )
        return
    try:
        await bot.ban_chat_member(chat_id=channel_id, user_id=user_id)
        SUB_CACHE.pop(user_id, None)
        await m.answer(
            f"✅ Пользователь <code>{user_id}</code> заблокирован в канале.",
            parse_mode="HTML",
        )
    except Exception as e:
        logging.error("Не удалось вручную заблокировать user=%s: %s", user_id, e)
        await m.answer(
            "❌ Не удалось заблокировать пользователя. Проверь, что бот "
            "администратор канала с правом блокировки участников."
        )

@dp.message(Command("unblock"))
async def unblock_user_cmd(m: types.Message):
    if m.from_user.id != ADMIN_ID:
        return
    channel_id = get_channel_id()
    if not channel_id:
        await m.answer("❌ CHANNEL_ID не задан в переменных окружения.")
        return
    user_id = _manual_user_id(m)
    if not user_id:
        await m.answer(
            "Использование: <code>/unblock &lt;user_id&gt;</code>\n"
            "Или ответь командой /unblock на сообщение пользователя.",
            parse_mode="HTML",
        )
        return
    try:
        await bot.unban_chat_member(
            chat_id=channel_id,
            user_id=user_id,
            only_if_banned=True,
        )
        SUB_CACHE.pop(user_id, None)
        await m.answer(
            f"✅ Блокировка пользователя <code>{user_id}</code> снята.",
            parse_mode="HTML",
        )
    except Exception as e:
        logging.error("Не удалось снять блокировку user=%s: %s", user_id, e)
        await m.answer(
            "❌ Не удалось снять блокировку. Проверь ID пользователя и права бота."
        )

# --- ЗАЯВКИ НА ТРЕКИ (ПОСТ + КОММЕНТАРИИ В ОБСУЖДАЛКЕ) ---

REQUEST_DEFAULT_TEXT = (
    "🎵 <b>Какую песню хотите следующей?</b>\n\n"
    "Нажмите кнопку ниже и напишите боту в личку: исполнитель — название."
)
MAX_REQUESTS_PER_USER = 3
MAX_REQUESTS_PER_SESSION = 500

async def _request_limit_status(conn, session_id: int, user_id: int):
    """Проверка лимитов заявок. Возвращает (None, None) если можно,
    иначе (код_ошибки, текст_для_пользователя)."""
    total = await conn.fetchval(
        "SELECT COUNT(*) FROM track_requests WHERE session_id=$1", session_id
    )
    if total and total >= MAX_REQUESTS_PER_SESSION:
        return ("session_full",
                tr(user_id, "req_full"))
    if user_id:
        from_user = await conn.fetchval(
            "SELECT COUNT(*) FROM track_requests "
            "WHERE session_id=$1 AND user_id=$2",
            session_id, user_id
        )
        if from_user and from_user >= MAX_REQUESTS_PER_USER:
            return ("user_limit",
                    tr(user_id, "req_user_limit", n=MAX_REQUESTS_PER_USER,
                       word=tr(user_id, "req_word_one" if MAX_REQUESTS_PER_USER == 1 else "req_word_many")))
    return (None, None)

@dp.message(Command("askreq"))
async def ask_requests_cmd(m: types.Message):
    """Предпросмотр поста-приглашения для заявок. Использование: /askreq [текст поста].
    Без текста — текст по умолчанию. В канал публикуется после кнопки «Опубликовать»."""
    if m.from_user.id != ADMIN_ID:
        return
    if not get_channel_id():
        await m.answer("❌ CHANNEL_ID не задан в переменных окружения")
        return
    await _rq_show(m, _rq_body(m, True))

@dp.message(F.is_automatic_forward, F.forward_from_chat)
async def request_thread_anchor(m: types.Message):
    """Авто-форвард поста из канала в обсуждалку. Привязываем
    активную сессию к этому треду, чтобы потом ловить комментарии."""
    if m.forward_from_chat.type != "channel":
        return
    async with db_pool.acquire() as conn:
        await conn.execute(
            "UPDATE request_sessions SET discussion_chat_id=$1, "
            "discussion_thread_id=$2 "
            "WHERE channel_chat_id=$3 AND channel_message_id=$4 "
            "AND status='active'",
            m.chat.id, m.message_id,
            m.forward_from_chat.id, m.forward_from_message_id
        )

@dp.message(F.chat.type.in_({"group", "supergroup"}), F.message_thread_id)
async def request_comment_handler(m: types.Message):
    """Комментарии под постом-приглашением (в связанной обсуждалке)."""
    if m.from_user and m.from_user.is_bot:
        return
    text = (m.text or m.caption or "").strip()
    if not text:
        return
    async with db_pool.acquire() as conn:
        session = await conn.fetchrow(
            "SELECT id FROM request_sessions "
            "WHERE discussion_chat_id=$1 AND discussion_thread_id=$2 "
            "AND status='active'",
            m.chat.id, m.message_thread_id
        )
        if not session:
            return
        uid = m.from_user.id if m.from_user else None
        err_code, _ = await _request_limit_status(conn, session['id'], uid)
        if err_code:
            return
        await conn.execute(
            "INSERT INTO track_requests "
            "(session_id, user_id, username, full_name, text, discussion_message_id) "
            "VALUES ($1, $2, $3, $4, $5, $6)",
            session['id'],
            uid,
            m.from_user.username if m.from_user else None,
            m.from_user.full_name if m.from_user else None,
            text[:500],
            m.message_id
        )

def _format_user_label(username: str, full_name: str, user_id: int) -> str:
    if username:
        return f"@{username}"
    if full_name:
        return full_name
    return f"id{user_id}" if user_id else "anon"

@dp.message(Command("requests"))
async def list_requests_cmd(m: types.Message):
    """Показать список заявок последней активной сессии."""
    if m.from_user.id != ADMIN_ID:
        return
    async with db_pool.acquire() as conn:
        session = await conn.fetchrow(
            "SELECT id, status, discussion_thread_id, created_at "
            "FROM request_sessions ORDER BY created_at DESC LIMIT 1"
        )
        if not session:
            await m.answer(
                "❌ Сессий заявок нет. Запусти: <code>/askreq</code>",
                parse_mode="HTML"
            )
            return
        rows = await conn.fetch(
            "SELECT id, user_id, username, full_name, text, created_at "
            "FROM track_requests WHERE session_id=$1 "
            "ORDER BY created_at ASC",
            session['id']
        )
    status_label = "активна" if session['status'] == 'active' else "закрыта"
    thread_warn = ""
    if session['status'] == 'active' and not session['discussion_thread_id']:
        thread_warn = (
            "\n⚠️ Бот пока не получил авто-форвард поста в обсуждалку. "
            "Убедись, что бот добавлен в обсуждалку канала."
        )
    if not rows:
        await m.answer(
            f"📭 Сессия #{session['id']} ({status_label}) — заявок пока нет.{thread_warn}",
            parse_mode="HTML"
        )
        return
    lines = [
        f"📥 <b>Заявки сессии #{session['id']}</b> ({status_label}, всего {len(rows)}):"
    ]
    for r in rows:
        who = _format_user_label(r['username'], r['full_name'], r['user_id'])
        lines.append(
            f"{r['id']}. <b>{html.escape(who)}</b>: {html.escape(r['text'])}"
        )
    if thread_warn:
        lines.append(thread_warn)
    text = "\n".join(lines)
    for chunk_start in range(0, len(text), 3500):
        await m.answer(text[chunk_start:chunk_start + 3500], parse_mode="HTML")

@dp.message(Command("closereq"))
async def close_requests_cmd(m: types.Message):
    """Закрыть текущую активную сессию заявок."""
    if m.from_user.id != ADMIN_ID:
        return
    async with db_pool.acquire() as conn:
        session = await conn.fetchrow(
            "SELECT id FROM request_sessions WHERE status='active' "
            "ORDER BY created_at DESC LIMIT 1"
        )
        if not session:
            await m.answer("❌ Активных сессий заявок нет")
            return
        await conn.execute(
            "UPDATE request_sessions SET status='closed' WHERE id=$1",
            session['id']
        )
    await m.answer(f"✅ Сессия #{session['id']} закрыта. Новые комментарии не учитываются.")

@dp.message(Command("clearreq"))
async def clear_requests_cmd(m: types.Message):
    """Удалить все заявки последней сессии."""
    if m.from_user.id != ADMIN_ID:
        return
    async with db_pool.acquire() as conn:
        session = await conn.fetchrow(
            "SELECT id FROM request_sessions ORDER BY created_at DESC LIMIT 1"
        )
        if not session:
            await m.answer("❌ Сессий заявок нет")
            return
        deleted = await conn.fetchval(
            "WITH d AS (DELETE FROM track_requests WHERE session_id=$1 RETURNING 1) "
            "SELECT COUNT(*) FROM d",
            session['id']
        )
    await m.answer(f"🧹 Удалено заявок: {deleted} (сессия #{session['id']})")

# --- HEALTH CHECK ---
WEBHOOK_PATH = "/webhook"

async def health_check(request):
    return web.Response(text="ok")

async def main():
    from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application

    dp.message.middleware(ThrottleMiddleware())
    dp.callback_query.middleware(ThrottleMiddleware())
    dp.message.middleware(RegisterUserMiddleware())
    dp.callback_query.middleware(RegisterUserMiddleware())
    dp.message.middleware(SubscriptionMiddleware())
    dp.callback_query.middleware(SubscriptionMiddleware())
    logging.getLogger().addHandler(AdminAlertHandler())

    webhook_url = os.environ.get("WEBHOOK_URL", "")
    if not webhook_url:
        replit_domain = os.environ.get("REPLIT_DEV_DOMAIN", "")
        if replit_domain:
            webhook_url = f"https://{replit_domain}"
            logging.info(f"WEBHOOK_URL не задан, используется REPLIT_DEV_DOMAIN: {webhook_url}")
        else:
            raise ValueError("CRITICAL: WEBHOOK_URL не задан!")

    port = int(os.environ.get("PORT", 5000))

    app = web.Application()
    app.router.add_get("/", health_check)
    app.router.add_get("/health", health_check)

    webapp_enabled = False
    # Mini App выключен по умолчанию. Включить: переменная MINIAPP=1
    if register_webapp is not None and os.environ.get("MINIAPP", "0").strip() == "1":
        webapp_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "webapp")
        if os.path.isfile(os.path.join(webapp_dir, "index.html")):
            webapp_kwargs = dict(
                app=app,
                dp=dp,
                bot=bot,
                db_pool_getter=lambda: db_pool,
                bot_token=BOT_TOKEN,
                is_subscribed=_inline_allowed,   # та же проверка подписки на канал (кеш 30 с)
                run_search=run_search,
                format_track=format_track,
                track_keyboard=track_keyboard,
                num_buttons=num_buttons,
                static_dir=webapp_dir,
                max_playlists=MAX_PLAYLISTS,
                log_play=log_play,
                log_missed=log_missed_search,
            )
            # Если рядом лежит старый webapp_api.py, передаём только то, что он принимает.
            # Сбой Mini App не должен останавливать бота.
            try:
                import inspect
                params = inspect.signature(register_webapp).parameters
                if not any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
                    skipped = [k for k in webapp_kwargs if k not in params]
                    if skipped:
                        logging.warning(f"webapp_api.py устарел, не поддерживает: {', '.join(skipped)}")
                    webapp_kwargs = {k: v for k, v in webapp_kwargs.items() if k in params}
                register_webapp(**webapp_kwargs)
                webapp_enabled = True
                logging.info("✅ Mini App подключён: /app")
            except Exception as e:
                logging.error(f"❌ Mini App не подключён, бот работает без него: {e}")
        else:
            logging.warning("Mini App отключён: нет папки webapp/index.html рядом с main.py")

    SimpleRequestHandler(dispatcher=dp, bot=bot).register(app, path=WEBHOOK_PATH)
    setup_application(app, dp, bot=bot)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logging.info(f"🚀 Сервер запущен на порту {port}")

    await init_db_pool()
    await init_db()

    global BOT_USERNAME
    try:
        me = await bot.get_me()
        BOT_USERNAME = me.username or ""
        logging.info(f"✅ Bot username: @{BOT_USERNAME}")
    except Exception as e:
        logging.error(f"❌ Не удалось получить username бота: {e}")

    if webapp_enabled:
        try:
            from urllib.parse import urlparse
            parsed = urlparse(webhook_url)
            webapp_url = os.environ.get("WEBAPP_URL", "").strip() or f"{parsed.scheme}://{parsed.netloc}/app"
            await bot.set_chat_menu_button(
                menu_button=MenuButtonWebApp(text="🎵 Плеер", web_app=WebAppInfo(url=webapp_url))
            )
            logging.info(f"✅ Кнопка меню «Плеер» → {webapp_url}")
        except Exception as e:
            logging.warning(f"Не удалось установить кнопку меню Mini App: {e}")

    try:
        await bot.set_my_commands([
            BotCommand(command="start", description="🏠 Главное меню"),
        ])
    except Exception as e:
        logging.warning(f"Не удалось установить список команд: {e}")

    # Расширенный список команд — только для админа (обычные пользователи видят одну /start)
    if ADMIN_ID:
        try:
            C = lambda c, d: BotCommand(command=c, description=d)
            await bot.set_my_commands([
                C("start", "🏠 Главное меню"),
                C("startday", "🗳 Голосование: трек дня [часов]"),
                C("startweek", "🗳 Голосование: трек недели [часов]"),
                C("startbass", "🔊 Голосование: бас недели [часов]"),
                C("startartist", "🎤 Голосование по исполнителю: имя [часов]"),
                C("closeday", "🏁 Закрыть голосование дня"),
                C("closeweek", "🏁 Закрыть голосование недели"),
                C("closebass", "🏁 Закрыть бас недели"),
                C("closeartist", "🏁 Закрыть голосование по исполнителю"),
                C("votestatus", "📈 Идущие голосования"),
                C("refreshvote", "🔄 Обновить пост голосования в канале"),
                C("mg", "🛠 Менеджер треков: бас, удаление [поиск]"),
                C("missed", "🔎 Что искали, но не нашли"),
                C("findartist", "🕵️ Проверить поиск исполнителя"),
                C("stats", "📊 Статистика бота"),
                C("topusers", "🏆 Самые активные пользователи"),
                C("dbsize", "💾 Размер базы и бэкап (восстановить: файл с подписью /restore)"),
                C("askreq", "📝 Пост-приглашение для заявок (с предпросмотром)"),
                C("requests", "📋 Заявки на треки"),
                C("closereq", "🔒 Закрыть сессию заявок"),
                C("clearreq", "🧹 Очистить заявки"),
                C("broadcast", "📢 Рассылка всем"),
                C("block", "⛔ Заблокировать пользователя"),
                C("unblock", "✅ Разблокировать пользователя"),
                C("starorders", "⭐ Заказы за Stars"),
                C("donations", "💝 Донаты: итоги и список"),
                C("refund", "↩️ Вернуть Stars: номер доната или pНОМЕР рекламы"),
                C("promos", "📣 Заявки на продвижение треков"),
                C("remindcheck", "🔔 Проверка напоминаний о серии"),
                C("checkchannel", "🩺 Проверка канала и прав бота"),
                C("testalert", "🚨 Проверить оповещение об ошибке"),
                C("cancel", "↩️ Отменить текущее действие"),
            ], scope=BotCommandScopeChat(chat_id=ADMIN_ID))
            logging.info("✅ Список команд админа установлен")
        except Exception as e:
            logging.warning(f"Не удалось установить список команд админа: {e}")

    full_url = webhook_url.rstrip("/") + WEBHOOK_PATH
    try:
        info = await bot.get_webhook_info()
        current_url = (info.url or "").rstrip("/")
    except Exception as e:
        logging.warning(f"Не удалось получить webhook info: {e}")
        current_url = ""
    allowed_updates = [
        "message",
        "callback_query",
        "channel_post",
        "pre_checkout_query",
        "chat_member",
        "my_chat_member",
        "inline_query",
        "chosen_inline_result",
    ]
    await bot.set_webhook(
        url=full_url,
        drop_pending_updates=False,
        allowed_updates=allowed_updates,
    )
    if current_url != full_url:
        logging.info(f"✅ Webhook обновлён: {full_url}")
    else:
        logging.info("✅ Webhook проверен — chat_member апдейты включены")

    await drafts_load()
    asyncio.create_task(drafts_save_loop())
    if STREAK_REMIND_ON:
        asyncio.create_task(streak_remind_loop())
    asyncio.create_task(vote_auto_close_loop())
    asyncio.create_task(db_size_watch_loop())
    asyncio.create_task(backup_auto_loop())
    logging.info("✅ Авто-закрытие голосований запущено")

    # После перезапуска (например, обновления кода) сразу обновляем посты идущих голосований
    try:
        done, failed = await _refresh_active_votes()
        if done or failed:
            logging.info(f"Посты голосований обновлены: {done}, ошибок: {failed}")
    except Exception as e:
        logging.warning(f"Не удалось обновить посты голосований при запуске: {e}")

    try:
        while True:
            await asyncio.sleep(3600)
    except (KeyboardInterrupt, SystemExit):
        logging.info("Остановка бота... webhook оставляем зарегистрированным, "
                     "чтобы Telegram копил апдейты до следующего запуска")
        try:
            await drafts_save()
        except Exception:
            pass
        await runner.cleanup()
        if db_pool:
            await db_pool.close()

if __name__ == "__main__":
    asyncio.run(main())