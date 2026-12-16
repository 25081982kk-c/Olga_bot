#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Бот-напоминалка для личного рабочего чата (Telegram Business).

Что делает:
  • через Telegram Business видит ваш личный чат с сотрудником;
  • раз в час (в рабочее время) отдаёт новую переписку Claude, который находит
    ваши вопросы и поручения без ответа;
  • если ответа долго нет — пишет в этот же чат от вашего имени
    «🤖 Напоминание: жду ответа — …»;
  • если после нескольких напоминаний ответа всё нет — сообщает вам;
  • голосовые и кружки расшифровывает (faster-whisper на сервере), фото описывает
    (Claude видит изображения); если Ольга ответила голосом/фото — присылает вам
    вопрос + расшифровку + оригинал; если неясно, ответ ли это — спрашивает вас кнопками.

Команды (в личном чате с ботом, работают только у владелицы):
  /status        — открытые вопросы
  /check         — проверить переписку прямо сейчас
  /remind        — отправить напоминания прямо сейчас
  /done 5        — закрыть вопрос №5 вручную (/done all — закрыть все)
  /pause /resume — выключить / включить напоминания
  + отправьте боту файл result.json (экспорт чата из Telegram Desktop),
    чтобы он изучил старую переписку.
"""
import asyncio
import json
import logging
import os
import re
import base64
import sqlite3
import tempfile
import time
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from aiogram import Bot, Dispatcher, Router, F
from aiogram.filters import Command, CommandObject
from aiogram.types import (BusinessConnection, BusinessMessagesDeleted, CallbackQuery,
                           InlineKeyboardButton, InlineKeyboardMarkup, Message, ReplyParameters)
from anthropic import AsyncAnthropic
import aiohttp

load_dotenv()

# ─────────── НАСТРОЙКИ (меняются в файле .env) ───────────
BOT_TOKEN = os.environ["BOT_TOKEN"]
ANTHROPIC_API_KEY = os.environ["ANTHROPIC_API_KEY"]
MODEL = os.getenv("CLAUDE_MODEL", "claude-sonnet-5-5")
TZ = ZoneInfo(os.getenv("TIMEZONE", "Europe/Moscow"))
WORK_START = int(os.getenv("WORK_START", "10"))          # с какого часа можно напоминать
WORK_END = int(os.getenv("WORK_END", "21"))              # до какого часа
CHECK_EVERY_MIN = int(os.getenv("CHECK_EVERY_MIN", "60"))  # как часто проверять
FIRST_REMIND_AFTER_H = float(os.getenv("FIRST_REMIND_AFTER_H", "3"))  # первое напоминание через N часов после вопроса
REMIND_EVERY_H = float(os.getenv("REMIND_EVERY_H", "6"))  # повтор не чаще чем раз в N часов
MAX_REMINDERS = 1   # по запросу из переписки — одно напоминание; дальше — в ежедневный список владелице
# выходные дни, когда напоминания не отправляются (по московскому времени)
_DAYS = {"пн": 0, "вт": 1, "ср": 2, "чт": 3, "пт": 4, "сб": 5, "вс": 6}
DAYS_OFF = {_DAYS[d] for d in re.findall(r"[а-я]{2}", os.getenv("DAYS_OFF", "ср,вс").lower()) if d in _DAYS}
# перенос в Google Таблицу задач: после стольких напоминаний вопрос уходит в таблицу
SHEET_URL = os.getenv("SHEET_WEBHOOK_URL", "").strip()
SHEET_SECRET = os.getenv("SHEET_SECRET", "").strip()
MOVE_AFTER = int(os.getenv("MOVE_AFTER_REMINDERS", "2"))
WEEKDAY_SHEETS = {0: "🧭 Упр Пн", 1: "🧭 Упр Вт", 3: "🧭 Упр Чт", 4: "🧭 Упр Пт", 5: "🧭 Упр Сб"}
# фокусы на день: анализ владелице вечером, отправка управляющей утром (часы по Москве)
FOCUS_ENABLED = os.getenv("FOCUS_ENABLED", "1") == "1"
FOCUS_PREP_HOUR = int(os.getenv("FOCUS_PREP_HOUR", "22"))
FOCUS_SEND_HOUR = int(os.getenv("FOCUS_SEND_HOUR", "10"))
# как часто анализировать переписку сам (часы); /check — в любой момент
ANALYZE_EVERY_H = float(os.getenv("ANALYZE_EVERY_H", "6"))
# рабочий формат: задачи через бота, чек-лист утром, созвон, вечерний отчёт (часы МСК)
CALL_HOUR = int(os.getenv("CALL_HOUR", "18"))
REPORT_HOUR, REPORT_MIN = 20, 30
NUDGE_ENABLED = os.getenv("NUDGE_ENABLED", "1") == "1"
QUIET_MIN = int(os.getenv("QUIET_AFTER_ACTIVITY_MIN", "30"))  # не влезать, если в чате переписываются прямо сейчас
LOOKBACK_DAYS = int(os.getenv("LOOKBACK_DAYS", "7"))      # сколько дней переписки анализировать
PREFIX = os.getenv("REMINDER_PREFIX", "🤖 Напоминание")
OWNER_IDS = {int(x) for x in re.findall(r"\d+", os.getenv("OWNER_IDS", ""))}
DB_PATH = os.getenv("DB_PATH", "reminder_bot.db")
WHISPER_MODEL = os.getenv("WHISPER_MODEL", "small")      # off — не расшифровывать голосовые
FORWARD_MEDIA_ANSWERS = os.getenv("FORWARD_MEDIA_ANSWERS", "1") == "1"  # присылать вам ответы голосом/фото

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("reminder-bot")

router = Router()
owner_only = F.chat.type == "private"
claude = AsyncAnthropic(api_key=ANTHROPIC_API_KEY)

# ─────────── БАЗА ДАННЫХ ───────────
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
db.executescript("""
CREATE TABLE IF NOT EXISTS conn (
  id TEXT PRIMARY KEY, owner_id INTEGER, owner_name TEXT,
  user_chat_id INTEGER, can_reply INTEGER, enabled INTEGER);
CREATE TABLE IF NOT EXISTS chats (
  chat_id INTEGER PRIMARY KEY, title TEXT, conn_id TEXT,
  analyzed_upto INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS msgs (
  chat_id INTEGER, msg_id INTEGER, who TEXT, name TEXT, text TEXT,
  ts INTEGER, deleted INTEGER DEFAULT 0, PRIMARY KEY (chat_id, msg_id));
CREATE TABLE IF NOT EXISTS items (
  id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER, question TEXT,
  asked_msg_id INTEGER, asked_ts INTEGER, status TEXT DEFAULT 'open',
  reminders INTEGER DEFAULT 0, last_remind INTEGER DEFAULT 0,
  escalated INTEGER DEFAULT 0, created INTEGER, closed_ts INTEGER);
CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS agreements (
  id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT, src TEXT, created INTEGER, active INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS kb_answers (
  id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER, q_msg_id INTEGER, question TEXT,
  answer TEXT, source TEXT, status TEXT DEFAULT 'sent', created INTEGER);
CREATE TABLE IF NOT EXISTS tasks2 (
  id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER, kind TEXT, text TEXT, due TEXT, done_def TEXT,
  proof INTEGER DEFAULT 0, status TEXT DEFAULT 'draft', created INTEGER, sent_date TEXT, done_ts INTEGER,
  carries INTEGER DEFAULT 0, reason TEXT, sheet_id TEXT, cl_msg_id INTEGER, cl_task_id INTEGER);
CREATE TABLE IF NOT EXISTS ctl_log (
  task_id INTEGER, date TEXT, msg_id INTEGER, item_id INTEGER, done INTEGER DEFAULT 0, PRIMARY KEY (task_id, date));
CREATE TABLE IF NOT EXISTS bz (
  id INTEGER PRIMARY KEY AUTOINCREMENT, section TEXT, title TEXT, text TEXT, src TEXT,
  status TEXT DEFAULT 'ok', created INTEGER);
CREATE TABLE IF NOT EXISTS news (
  id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT, summary TEXT, tasks TEXT, src TEXT, status TEXT DEFAULT 'draft',
  created INTEGER, sent_date TEXT, cl_msg_id INTEGER, read_ts INTEGER, added_ts INTEGER, added_by TEXT);
CREATE TABLE IF NOT EXISTS mgr_rules (
  id INTEGER PRIMARY KEY AUTOINCREMENT, sheet TEXT, text TEXT, hm TEXT, days TEXT, active INTEGER DEFAULT 1, created INTEGER);
CREATE TABLE IF NOT EXISTS mgr_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT, kind TEXT, text TEXT, status TEXT DEFAULT 'sent',
  note TEXT DEFAULT '', ts INTEGER, UNIQUE(day, kind));
CREATE TABLE IF NOT EXISTS ctl2 (
  id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT, days TEXT, hm TEXT, proof TEXT DEFAULT '',
  active INTEGER DEFAULT 1, created INTEGER);
CREATE TABLE IF NOT EXISTS ctl2_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT, ctl_id INTEGER, day TEXT, status TEXT DEFAULT 'wait',
  rem_msg INTEGER, ask_msg INTEGER, done_ts INTEGER, note TEXT DEFAULT '', owner_told INTEGER DEFAULT 0,
  UNIQUE(ctl_id, day));
CREATE TABLE IF NOT EXISTS ev (
  id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER, task_id INTEGER, msg_id INTEGER,
  text TEXT, file_id TEXT, day TEXT, ts INTEGER);
CREATE TABLE IF NOT EXISTS rem (
  id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT, next_ts INTEGER, repeat TEXT DEFAULT 'none',
  status TEXT DEFAULT 'active', nags INTEGER DEFAULT 0, last_sent INTEGER DEFAULT 0, created INTEGER,
  mday INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS kb_learned (
  id INTEGER PRIMARY KEY AUTOINCREMENT, question TEXT, answer TEXT, created INTEGER);
""")
for table, col, decl in [("msgs", "media", "TEXT"), ("msgs", "file_id", "TEXT"),
                         ("msgs", "pending", "INTEGER DEFAULT 0"), ("msgs", "forwarded", "INTEGER DEFAULT 0"),
                         ("items", "answer_ids", "TEXT"), ("items", "sheet_id", "TEXT"),
                         ("tasks2", "ask_ts", "INTEGER DEFAULT 0"), ("tasks2", "photo", "TEXT"),
                         ("tasks2", "src_msg", "INTEGER"), ("tasks2", "comment", "TEXT"),
                         ("tasks2", "about", "TEXT"), ("tasks2", "snooze", "INTEGER DEFAULT 0"),
                         ("tasks2", "link_id", "TEXT"), ("tasks2", "link_text", "TEXT"),
                         ("tasks2", "day", "TEXT"), ("rem", "cal_id", "TEXT"), ("rem", "timed", "INTEGER DEFAULT 1")]:
    if col not in [r[1] for r in db.execute(f"PRAGMA table_info({table})")]:
        db.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")
db.commit()


def q(sql, *a):
    return db.execute(sql, a).fetchall()


def q1(sql, *a):
    return db.execute(sql, a).fetchone()


def ex(sql, *a):
    db.execute(sql, a)
    db.commit()


def now() -> int:
    return int(time.time())


def fmt_ts(ts: int) -> str:
    return datetime.fromtimestamp(ts, TZ).strftime("%d.%m %H:%M")


def kv_get(k, default=None):
    r = q1("SELECT v FROM kv WHERE k=?", k)
    if not r:
        return default
    try:
        return json.loads(r["v"])
    except Exception:
        return r["v"]


def kv_set(k, v):
    ex("INSERT OR REPLACE INTO kv(k,v) VALUES(?,?)", k, json.dumps(v, ensure_ascii=False))


def is_paused() -> bool:
    r = q1("SELECT v FROM kv WHERE k='paused'")
    return bool(r and r["v"] == "1")


def olga_rest() -> bool:
    """Ольга написала про усталость/конфликт/увольнение — напоминания на паузе до 9:00 МСК."""
    return (kv_get("olga_rest") or 0) > now()


def olga_quiet() -> bool:
    """Тихие часы 21:00–9:00 МСК (кроме 🔥 Срочно и плановых 21:00/22:00) или пауза после тяжёлого сообщения."""
    h = datetime.now(TZ).hour
    return not (9 <= h < 21) or olga_rest()


def is_owner(uid: int) -> bool:
    if uid in OWNER_IDS:
        return True
    return bool(q1("SELECT 1 FROM conn WHERE owner_id=?", uid))


# ─────────── ТЕКСТ СООБЩЕНИЯ ───────────
def msg_text(m: Message) -> str:
    t = m.text or m.caption or ""
    tag = ""
    if m.voice:
        tag = "[голосовое]"
    elif m.video_note:
        tag = "[видеокружок]"
    elif m.photo:
        tag = "[фото]"
    elif m.video:
        tag = "[видео]"
    elif m.document:
        tag = f"[файл: {m.document.file_name or ''}]"
    elif m.sticker:
        tag = f"[стикер {m.sticker.emoji or ''}]"
    elif m.location:
        tag = "[геолокация]"
    elif m.contact:
        tag = "[контакт]"
    return (tag + " " + t).strip()[:1500] or "[сообщение]"


def media_of(m: Message):
    """(тип, file_id) для голосового / кружка / фото, иначе (None, None)."""
    if m.voice:
        return "voice", m.voice.file_id
    if m.video_note:
        return "video_note", m.video_note.file_id
    if m.photo:
        return "photo", m.photo[-1].file_id
    return None, None


def store_msg(chat_id, msg_id, who, name, text, ts, media=None, file_id=None, pending=0):
    db.execute("""INSERT INTO msgs(chat_id,msg_id,who,name,text,ts,media,file_id,pending)
                  VALUES(?,?,?,?,?,?,?,?,?)
                  ON CONFLICT(chat_id,msg_id) DO UPDATE SET text=excluded.text""",
               (chat_id, msg_id, who, name, text, ts, media, file_id, pending))
    db.commit()


# ─────────── ЗАПРОС К CLAUDE ───────────
async def ask_claude(max_tokens: int = 8000, **kw) -> str:
    """Возвращает текст ответа. Если текста нет — ошибка с причиной (а не тихий пустой ответ)."""
    resp = await claude.messages.create(model=MODEL, max_tokens=max_tokens, **kw)
    text = "".join(getattr(b, "text", "") or "" for b in resp.content if b.type == "text").strip()
    if not text:
        raise RuntimeError(f"Claude вернул пустой ответ (stop_reason={resp.stop_reason}, "
                           f"блоки={[b.type for b in resp.content]})")
    return text


# ─────────── РАСШИФРОВКА ГОЛОСОВЫХ И ОПИСАНИЕ ФОТО ───────────
_whisper = None
_media_lock = asyncio.Lock()


def _decode_audio(path: str):
    """Своё декодирование в 16 кГц моно: встроенное в faster-whisper ломается на новых версиях PyAV."""
    import av
    import numpy as np
    chunks = []
    with av.open(path) as cont:
        st = cont.streams.audio[0]
        res = av.AudioResampler(format="s16", layout="mono", rate=16000)
        for frame in cont.decode(st):
            for f in res.resample(frame):
                chunks.append(f.to_ndarray())
        for f in res.resample(None):
            chunks.append(f.to_ndarray())
    if not chunks:
        return np.zeros(1600, dtype=np.float32)
    return np.concatenate(chunks, axis=1).flatten().astype(np.float32) / 32768.0


def _transcribe_sync(path: str) -> str:
    global _whisper
    if _whisper is None:
        from faster_whisper import WhisperModel
        log.info("Загружаю модель распознавания речи %s (первый раз скачивается)…", WHISPER_MODEL)
        _whisper = WhisperModel(WHISPER_MODEL, device="cpu", compute_type="int8")
    segments, _ = _whisper.transcribe(_decode_audio(path), language="ru", vad_filter=True)
    return " ".join(s.text.strip() for s in segments).strip()


async def transcribe(bot: Bot, file_id: str) -> str | None:
    if WHISPER_MODEL.lower() == "off":
        return None
    with tempfile.NamedTemporaryFile(suffix=".ogg") as tmp:
        await bot.download(file_id, destination=tmp.name, timeout=120)
        return await asyncio.to_thread(_transcribe_sync, tmp.name)


async def describe_photo(bot: Bot, file_id: str, caption: str) -> str:
    buf = await bot.download(file_id, timeout=120)
    b64 = base64.b64encode(buf.read()).decode()
    return await ask_claude(
        max_tokens=2000,
        messages=[{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": b64}},
            {"type": "text", "text": "Это фото из рабочего чата пиццерии" +
             (f" с подписью «{caption}»" if caption else "") +
             ". Опиши в 1–2 предложениях, что на нём, и перепиши ключевые цифры и текст, если есть. Только описание."}]}])


async def process_media(bot: Bot, chat_id: int, msg_id: int, media: str, file_id: str, caption: str):
    """Расшифровывает голосовое/кружок или описывает фото и сохраняет текст в базу."""
    async with _media_lock:
        try:
            if media in ("voice", "video_note"):
                label = "голосовое" if media == "voice" else "видеокружок"
                t = await transcribe(bot, file_id)
                text = f"[{label}, расшифровка] {t}" if t else f"[{label}, не удалось расшифровать]"
            else:  # фото не описываем — владелица видит само фото; для анализа хватает подписи
                text = "[фото]" + (f" подпись: {caption}" if caption else "")
        except Exception as e:
            log.warning("Не смог обработать %s: %s", media, e)
            text = f"[{ {'voice': 'голосовое', 'video_note': 'видеокружок'}.get(media, 'фото') }, не удалось обработать]"
        ex("UPDATE msgs SET text=?, pending=0 WHERE chat_id=? AND msg_id=?", text[:3000], chat_id, msg_id)
    row = q1("SELECT who FROM msgs WHERE chat_id=? AND msg_id=?", chat_id, msg_id)
    if row and row["who"] == "owner" and BZ_TRIGGER.search(text):
        asyncio.create_task(bz_extract(bot, chat_id, msg_id))


# ─────────── TELEGRAM BUSINESS: ПОДКЛЮЧЕНИЕ И СООБЩЕНИЯ ───────────
@router.business_connection()
async def on_connection(bc: BusinessConnection, bot: Bot):
    rights = getattr(bc, "rights", None)
    can_reply = bool(getattr(rights, "can_reply", False)) if rights else bool(getattr(bc, "can_reply", False))
    ex("""INSERT INTO conn(id,owner_id,owner_name,user_chat_id,can_reply,enabled) VALUES(?,?,?,?,?,?)
          ON CONFLICT(id) DO UPDATE SET can_reply=excluded.can_reply, enabled=excluded.enabled""",
       bc.id, bc.user.id, bc.user.first_name, bc.user_chat_id, int(can_reply), int(bc.is_enabled))
    ex("UPDATE chats SET conn_id=? WHERE conn_id IS NULL", bc.id)
    if not bc.is_enabled:
        text = "Бот отключён от вашего аккаунта. Напоминания остановлены."
    elif can_reply:
        text = ("✅ Подключено. Слежу за чатами, к которым вы дали доступ.\n"
                "Чтобы я изучил старую переписку — пришлите мне файл result.json "
                "(экспорт чата из Telegram Desktop). Команды: /help")
    else:
        text = ("⚠️ Подключено, но у бота нет права отвечать на сообщения — напоминания отправлять не смогу. "
                "Включите это право в настройках: Telegram для бизнеса → Чат-боты.")
    try:
        await bot.send_message(bc.user_chat_id, text)
    except Exception as e:
        log.warning("Не смог написать владелице: %s", e)


TIRED_RE = re.compile(r"устал|устаю|выгор|нет сил|сил нет|не вывожу|не справляюсь|уволюсь|уволиться|увольняюсь|хочу уйти|подам заявлени|уйду с работ|ухожу с работ|"
                      r"заявлени[ея] на увольн|по собственному|конфликт|поругал|скандал|достал[иоа]?\b|надоел|"
                      r"больше не могу|сколько можно|на нервах|до слёз|до слез|плачу|тошнит от", re.I)


async def olga_tired(bot: Bot, m: Message):
    """Ольга пишет про усталость/конфликт/увольнение: без задач, пауза до 9:00 МСК, владелице — «Нужен разговор»."""
    from datetime import timedelta
    n = datetime.now(TZ)
    until = n.replace(hour=9, minute=0, second=0, microsecond=0)
    if n.hour >= 9:
        until += timedelta(days=1)
    kv_set("olga_rest", int(until.timestamp()))
    ex("DELETE FROM kv WHERE k LIKE 'fu_ask:%' OR k LIKE 'clarify_wait:%'")
    chat = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
    if now() - (kv_get("tired_told") or 0) < 3 * 3600:
        return
    kv_set("tired_told", now())
    await notify_owner(bot, chat, f"🫂 Нужен разговор с Олей.\n\nОна написала: «{(m.text or m.caption or '')[:600]}»\n\n"
                                  f"Напоминания и вопросы ей — на паузе до {until.strftime('%d.%m')} 9:00 МСК.",
                       InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                           text="▶️ Снять паузу сейчас", callback_data="rest:off")]]))


@router.callback_query(F.data == "rest:off")
async def on_rest_off(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    ex("DELETE FROM kv WHERE k='olga_rest'")
    await cb.answer("Пауза снята")
    try:
        await cb.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass


@router.business_message()
async def on_business_message(m: Message, bot: Bot):
    c = q1("SELECT * FROM conn WHERE id=?", m.business_connection_id)
    owner_id = c["owner_id"] if c else None
    if m.sender_business_bot:
        who = "bot"
    elif m.from_user and m.from_user.id == owner_id:
        who = "owner"
    else:
        who = "other"
    if (m.from_user and m.from_user.is_bot and not m.sender_business_bot) or \
            (m.chat.username or "").lower().endswith("bot"):
        kv_set("botchat_last", {"chat": m.chat.full_name or m.chat.username or str(m.chat.id), "who": who,
                                "ts": now(), "text": (m.text or m.caption or "[без текста]")[:120]})
        if who == "other":  # сообщение от бота-источника новостей (например, Codo)
            asyncio.create_task(news_ingest(bot, m))
        return
    name = m.from_user.first_name if m.from_user else "?"
    title = m.chat.full_name or m.chat.first_name or str(m.chat.id)
    ex("""INSERT INTO chats(chat_id,title,conn_id) VALUES(?,?,?)
          ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title, conn_id=excluded.conn_id""",
       m.chat.id, title, m.business_connection_id)
    if who != "bot" and not (m.text or m.caption) and msg_text(m) == "[сообщение]":
        try:   # диагностика: что за служебное сообщение пришло (галочки чек-листа и т.п.)
            log.info("Служебное от %s: %s", who, m.model_dump_json(exclude_none=True)[:1500])
        except Exception as e:
            log.info("Служебное от %s (не разобрал: %s)", who, e)
    media, file_id = media_of(m)
    need = media is not None and who != "bot"
    store_msg(m.chat.id, m.message_id, who, name, msg_text(m), int(m.date.timestamp()),
              media, file_id, pending=int(need))
    if need:
        asyncio.create_task(process_media(bot, m.chat.id, m.message_id, media, file_id, m.caption or ""))
    if who in ("other", "owner") and OLGA_LIST_RE.match((m.text or "").strip()):   # «список» может написать и Ольга, и владелица
        crow = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
        if crow and crow["conn_id"]:
            asyncio.create_task(bot.send_message(crow["chat_id"], "📋 Что показать?", reply_markup=olga_list_kb(),
                                                 business_connection_id=crow["conn_id"]))
        return
    if who == "other" and not m.checklist_tasks_done:
        _uc = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
        if _uc and _uc["conn_id"] and await urg_on_olga_msg(bot, _uc, m):
            asyncio.create_task(olga_active(bot, _uc))
            return
    if who == "other" and await olga_comment(bot, m):
        return
    if who == "other" and not m.checklist_tasks_done and await clarify_answer(bot, m):
        return
    if who == "other" and (m.text or m.caption) and TIRED_RE.search(m.text or m.caption or ""):
        await olga_tired(bot, m)
        if not m.checklist_tasks_done:
            reply_watch(bot, m)
        return
    if who == "other":
        crow = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
        if crow and crow["conn_id"]:
            asyncio.create_task(olga_active(bot, crow))
        if NUDGE_ENABLED and m.text:
            asyncio.create_task(nudge_check(bot, m))
        if not m.checklist_tasks_done:
            reply_watch(bot, m)
    if m.checklist_tasks_done:
        await on_checklist_ticks(bot, m)
    if who == "owner" and BZ_TRIGGER.search(m.text or m.caption or ""):
        asyncio.create_task(bz_extract(bot, m.chat.id, m.message_id))


@router.edited_business_message()
async def on_edit(m: Message, bot: Bot):
    ex("UPDATE msgs SET text=? WHERE chat_id=? AND msg_id=?", msg_text(m), m.chat.id, m.message_id)
    if m.checklist:
        await checklist_state(bot, m.chat.id, m.message_id, m.checklist.tasks or [])


async def checklist_state(bot: Bot, cid: int, cl_id: int, tasks):
    """Состояние чек-листа целиком: отмечено → выполнено, снято → снова открыто."""
    for ct in tasks:
        done = bool(ct.completion_date or ct.completed_by_user or ct.completed_by_chat)
        if q1("SELECT 1 FROM ctl_log WHERE msg_id=? AND item_id=?", cl_id, ct.id):
            ex("UPDATE ctl_log SET done=? WHERE msg_id=? AND item_id=?", int(done), cl_id, ct.id)
            continue
        t = cl_task(cid, cl_id, ct.id)
        if not t:
            continue
        if done and t["status"] not in ("done", "merged", "cancelled"):
            log.info("Галочка (чек-лист): msg=%s пункт=%s → задача %s", cl_id, ct.id, t["id"])
            ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), t["id"])
            if t["kind"] == "question":
                ex("UPDATE items SET status='resolved', closed_ts=? WHERE chat_id=? AND question=? AND status='open'",
                   now(), cid, t["text"])
            await sheet_done(t)
        elif not done and t["status"] == "done":
            ex("UPDATE tasks2 SET status='sent', done_ts=NULL WHERE id=?", t["id"])


@router.deleted_business_messages()
async def on_delete(d: BusinessMessagesDeleted):
    for mid in d.message_ids:
        ex("UPDATE msgs SET deleted=1 WHERE chat_id=? AND msg_id=?", d.chat.id, mid)


# ─────────── АНАЛИЗ ПЕРЕПИСКИ (CLAUDE) ───────────
SYSTEM = """Ты помощник владелицы бизнеса. Тебе дают переписку из личного рабочего чата между владелицей ({owner}) и сотрудником ({other}). Задача — найти вопросы, просьбы и поручения владелицы, на которые {other} ещё не ответил(а).

Пункт ОТКРЫТ, если владелица спросила или попросила что-то, где от собеседника ожидается ответ, информация, решение или подтверждение, и дальше в переписке собеседник на это по существу не ответил.

Пункт ЗАКРЫТ, если:
- собеседник ответил по существу (информация, цифры, фото, решение);
- на поручение с конкретным действием собеседник подтвердил ВЫПОЛНЕНИЕ («сделала», «готово», «отправила», прислал фото или отчёт);
- это правило или инструкция на будущее («если будет X — делай Y», «так больше не делаем») и собеседник подтвердил, что понял («хорошо», «поняла», «ок»);
- ответ дан голосовым, кружком или фото и по расшифровке/описанию понятно, что это ответ на вопрос;
- владелица сама сняла вопрос («уже не надо», «разобралась») или ответ очевиден из дальнейшей переписки.

Голосовые и кружки даны расшифровкой: используй их как обычные ответы.
Фото даны БЕЗ описания: «[фото]» и подпись, если есть. Фото, которое собеседник прислал в течение ~15 минут ПОСЛЕ вопроса
владелицы (особенно когда просили номер, скрин, документ, показать что-то), считай ответом на этот вопрос — status
"resolved" и номер фото в answer_msg_ids (программа перешлёт фото владелице). Если подпись или текст рядом говорят, что фото
про другое, — не считай. Если вопросов было несколько и неясно, к какому фото, — "unclear". Если голосовое помечено «без расшифровки» (старая история) — считай его ответом на предыдущий вопрос.
Статус «unclear» ставь, когда после вопроса пришло голосовое, кружок или фото, но непонятно, отвечает ли оно на этот вопрос (расшифровка не удалась или по смыслу неясно).

ВАЖНО: «хорошо», «ок», «да», «поняла», «сделаю», «посмотрю», «уточню», смайлик или реакция НЕ закрывают:
- вопрос, на который нужна информация, цифра, дата, имя или решение — нужен сам ответ по существу;
- поручение с конкретным действием — нужно подтверждение выполнения, а не обещание.
Обещание «сделаю / посмотрю / уточню» без последующего результата — пункт ОТКРЫТ.

Не считай вопросами: приветствия, «как дела», благодарности, риторические вопросы, реплики без ожидания ответа. Если в одном сообщении несколько отдельных вопросов, а ответили только на часть — каждый неотвеченный отдельным пунктом. Свежие вопросы (последние минуты переписки) тоже включай: время напоминания решает программа.

Формулировка нового пункта: кратко, до 15 слов, по-русски, так, как спросила бы владелица, без имени в начале. Пример: «сколько коробок 30 см осталось на складе?»

Ответь ТОЛЬКО JSON, без пояснений и без ```:
{{"existing":[{{"id":<номер>,"status":"open"|"resolved"|"unclear","answer_msg_ids":[<номера сообщений с ответом>]}}],
"new":[{{"question":"...","msg_id":<номер сообщения владелицы с вопросом>,"status":"open"|"resolved"|"unclear","answer_msg_ids":[...]}}]}}
В existing — статус для КАЖДОГО известного открытого пункта. В new — вопросы, которых нет ни среди открытых, ни среди уже разобранных: открытые, неясные, а также закрытые ответом ГОЛОСОМ, КРУЖКОМ или ФОТО (чтобы переслать их владелице). Вопросы, закрытые обычным текстом, в new не добавляй. В answer_msg_ids — номера сообщений собеседника, которые являются ответом."""


def parse_json(text: str) -> dict:
    text = re.sub(r"```(json)?", "", text).strip()
    a, b = text.find("{"), text.rfind("}")
    return json.loads(text[a:b + 1]) if a >= 0 and b > a else {}


def owner_name_for(chat) -> str:
    c = q1("SELECT owner_name FROM conn WHERE id=?", chat["conn_id"]) if chat["conn_id"] else None
    return (c["owner_name"] if c else None) or "Владелица"


async def analyze_chat(chat_id: int, delay_first: bool = False, bot: Bot | None = None) -> int:
    """Анализирует чат, обновляет список открытых вопросов. Возвращает число новых пунктов."""
    chat = q1("SELECT * FROM chats WHERE chat_id=?", chat_id)
    msgs = q("""SELECT * FROM (SELECT * FROM msgs WHERE chat_id=? AND deleted=0 AND who!='bot' AND ts>=?
                ORDER BY ts DESC LIMIT 500) ORDER BY ts""", chat_id, now() - LOOKBACK_DAYS * 86400)
    if not msgs:
        return 0
    owner, other = owner_name_for(chat), chat["title"]
    known = q("SELECT * FROM items WHERE chat_id=? AND status IN ('open','moved')", chat_id)
    done = q("SELECT * FROM items WHERE chat_id=? AND status NOT IN ('open','moved') AND asked_ts>=?",
             chat_id, now() - LOOKBACK_DAYS * 86400)
    lines = [f"[#{m['msg_id']} {fmt_ts(m['ts'])}] {owner if m['who'] == 'owner' else other}: {m['text']}" for m in msgs]
    known_txt = "\n".join(f"{i['id']}. {i['question']} (сообщение #{i['asked_msg_id']})" for i in known) or "нет"
    user = (f"Сейчас: {datetime.now(TZ).strftime('%d.%m.%Y %H:%M')}\n\n"
            f"Уже известные открытые пункты:\n{known_txt}\n\n"
            f"Уже разобранные (не добавляй заново):\n"
            + ("\n".join(f"- {i['question']} (сообщение #{i['asked_msg_id']})" for i in done) or "нет") + "\n\n"
            f"Переписка (формат: [#номер дата время] Имя: текст):\n" + "\n".join(lines))

    raw = await ask_claude(system=SYSTEM.format(owner=owner, other=other),
                           messages=[{"role": "user", "content": user}])
    try:
        data = parse_json(raw)
    except Exception:
        data = None
    if not isinstance(data, dict) or ("existing" not in data and "new" not in data):
        raise RuntimeError("Не удалось разобрать ответ Claude: " + raw[:300])

    other_ids = {m["msg_id"] for m in msgs if m["who"] == "other"}

    def answers(e):
        return [i for i in (e.get("answer_msg_ids") or []) if i in other_ids]

    known_ids = {i["id"] for i in known}
    to_report = []  # (item_id, ответ-сообщения)
    for e in data.get("existing", []):
        st, iid = e.get("status"), e.get("id")
        if iid not in known_ids or st not in ("resolved", "unclear"):
            continue
        old = q1("SELECT * FROM items WHERE id=?", iid)
        if old["status"] == "moved" and st == "resolved" and old["sheet_id"]:
            await sheet_call({"action": "status", "id": old["sheet_id"], "status": "Выполнено"})
        ex("UPDATE items SET status=?, closed_ts=?, answer_ids=? WHERE id=?",
           "resolved" if st == "resolved" else "review", now(), json.dumps(answers(e)), iid)
        to_report.append(iid)

    owner_msgs = {m["msg_id"]: m["ts"] for m in msgs if m["who"] == "owner"}
    added = 0
    for n in data.get("new", []):
        mid, question = n.get("msg_id"), (n.get("question") or "").strip()
        st = n.get("status") if n.get("status") in ("open", "resolved", "unclear") else "open"
        if not question or mid not in owner_msgs:
            continue
        if q1("SELECT 1 FROM items WHERE chat_id=? AND asked_msg_id=? AND question=?", chat_id, mid, question):
            continue
        status = {"open": "open", "resolved": "resolved", "unclear": "review"}[st]
        cur = db.execute("""INSERT INTO items(chat_id,question,asked_msg_id,asked_ts,created,last_remind,
                            status,answer_ids,closed_ts) VALUES(?,?,?,?,?,?,?,?,?)""",
                         (chat_id, question, mid, owner_msgs[mid], now(), now() if delay_first else 0,
                          status, json.dumps(answers(n)), None if status == "open" else now()))
        db.commit()
        if status == "open":
            added += 1
        else:
            to_report.append(cur.lastrowid)
    if bot is not None:
        for iid in to_report:
            await report_media_answer(bot, iid)
    ex("UPDATE chats SET analyzed_upto=? WHERE chat_id=?", max(m["ts"] for m in msgs), chat_id)
    log.info("Чат %s: новых пунктов %s, всего открыто %s", other, added,
             q1("SELECT COUNT(*) n FROM items WHERE chat_id=? AND status='open'", chat_id)["n"])
    return added


# ─────────── НАПОМИНАНИЯ ───────────
def owner_targets(chat) -> list:
    c = q1("SELECT * FROM conn WHERE id=?", chat["conn_id"]) if chat["conn_id"] else None
    return [c["user_chat_id"]] if c else list(OWNER_IDS)


QUIET_DAY = os.getenv("QUIET_DAY", "1") == "1"   # информационные сообщения днём не слать


def day_note(text: str):
    """Отложить сообщение владелице до итога 22:00 (без повторов)."""
    k = f"digest:{datetime.now(TZ).strftime('%Y-%m-%d')}"
    lst = kv_get(k) or []
    if text not in lst:
        lst.append(text)
        kv_set(k, lst[-60:])


async def notify_day(bot: Bot, chat, text: str, kind: str = "digest"):
    """kind='skip' — уже будет в итоге дня; 'digest' — сводкой в 22:00."""
    if not QUIET_DAY:
        return await notify_owner(bot, chat, text)
    if kind == "digest":
        day_note(text)


async def notify_owner(bot: Bot, chat, text: str, markup=None):
    for t in owner_targets(chat):
        try:
            await bot.send_message(t, text, reply_markup=markup)
        except Exception as e:
            log.warning("Не смог написать владелице: %s", e)


MEDIA_LABEL = {"voice": "голосовое", "video_note": "видеокружок", "photo": "фото"}


async def report_media_answer(bot: Bot, item_id: int):
    """Присылает владелице вопрос + ответ голосом/фото (расшифровка + оригинал).
    Если неясно, ответ ли это, — с кнопками."""
    it = q1("SELECT * FROM items WHERE id=?", item_id)
    chat = q1("SELECT * FROM chats WHERE chat_id=?", it["chat_id"])
    ids = json.loads(it["answer_ids"] or "[]")
    ans = [q1("SELECT * FROM msgs WHERE chat_id=? AND msg_id=?", it["chat_id"], i) for i in ids]
    ans = [a for a in ans if a]
    media = [a for a in ans if a["media"]]
    review = it["status"] == "review"
    if not review and (not FORWARD_MEDIA_ANSWERS or not media or all(a["forwarded"] for a in media)):
        return
    head = (f"❓ Не уверен, что {chat['title']} ответила на вопрос:" if review
            else f"💬 {chat['title']} ответила голосом/фото:")
    body = f"{head}\n\nВопрос ({fmt_ts(it['asked_ts'])}): {it['question']}\n\n"
    body += ("Ответ:\n" + "\n".join(f"{fmt_ts(a['ts'])} {a['text']}" for a in ans)) if ans else "Ответа не найдено."
    markup = None
    if review:
        markup = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Ответ принят", callback_data=f"ok:{item_id}"),
            InlineKeyboardButton(text="🔔 Напомнить", callback_data=f"re:{item_id}")],
            [InlineKeyboardButton(text="🗑 Неактуально", callback_data=f"no:{item_id}")]])
    for t in owner_targets(chat):
        for a in media:
            if not a["file_id"]:
                continue
            try:
                send = getattr(bot, {"voice": "send_voice", "video_note": "send_video_note",
                                     "photo": "send_photo"}[a["media"]])
                await send(t, a["file_id"])
            except Exception as e:
                log.warning("Не смог переслать %s: %s", a["media"], e)
        try:
            await bot.send_message(t, body[:4000], reply_markup=markup)
        except Exception as e:
            log.warning("Не смог написать владелице: %s", e)
    for a in media:
        ex("UPDATE msgs SET forwarded=1 WHERE chat_id=? AND msg_id=?", a["chat_id"], a["msg_id"])


async def remind_items(bot: Bot, chat, due) -> bool:
    """Отправляет напоминание по списку вопросов в чат. True — если ушло."""
    cid, t = chat["chat_id"], now()
    if len(due) == 1:
        text = f"{PREFIX}: жду ответа — {due[0]['question']}"
        reply = ReplyParameters(message_id=due[0]["asked_msg_id"], allow_sending_without_reply=True)
    else:
        text = f"{PREFIX}. Жду ответа:\n" + "\n".join(f"{n}. {i['question']}" for n, i in enumerate(due, 1))
        reply = None
    try:
        sent = await bot.send_message(cid, text, business_connection_id=chat["conn_id"], reply_parameters=reply)
        store_msg(cid, sent.message_id, "bot", "bot", text, t)
        for i in due:
            ex("UPDATE items SET reminders=reminders+1, last_remind=? WHERE id=?", t, i["id"])
        return True
    except Exception as e:
        log.warning("Напоминание через ваш аккаунт не отправлено: %s", e)
        # запасной путь: личный чат бота с сотрудником (работает, если он(а) хоть раз нажал(а) «Старт» у бота)
        owner = owner_name_for(chat)
        if len(due) == 1:
            alt = f"🤖 Напоминание ({owner}): жду ответа — {due[0]['question']}"
        else:
            alt = f"🤖 Напоминание ({owner}). Жду ответа:\n" + "\n".join(
                f"{n}. {i['question']}" for n, i in enumerate(due, 1))
        alt += "\n\nОтветьте, пожалуйста, в нашем обычном чате."
        try:
            await bot.send_message(cid, alt)
            for i in due:
                ex("UPDATE items SET reminders=reminders+1, last_remind=? WHERE id=?", t, i["id"])
            log.info("Напоминание отправлено через чат бота")
            return True
        except Exception as e2:
            log.warning("И через чат бота не получилось: %s", e2)
        for i in due:
            ex("UPDATE items SET last_remind=? WHERE id=?", t, i["id"])
        await notify_owner(bot, chat,
            f"Не получилось отправить напоминание в чат «{chat['title']}».\n"
            f"Обычно так бывает, если в чате не было сообщений больше суток: тогда Telegram "
            f"не даёт боту писать первым. Напишите туда что-нибудь сами — и бот продолжит.\n\n"
            f"Ждут ответа:\n" + "\n".join(f"• {i['question']}" for i in due) + f"\n\n(ошибка: {e})")
        return False


# ─────────── ПЕРЕНОС В GOOGLE ТАБЛИЦУ ───────────
async def sheet_call(payload: dict) -> bool:
    if not SHEET_URL:
        return False
    payload = dict(payload, secret=SHEET_SECRET)
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as s:
            async with s.post(SHEET_URL, json=payload, allow_redirects=True) as r:
                txt = await r.text()
        ok = '"ok":true' in txt.replace(" ", "")
        if not ok:
            log.warning("Таблица ответила: %s", txt[:300])
        return ok
    except Exception as e:
        log.warning("Ошибка связи с таблицей: %s", e)
        return False


async def sheet_json(payload: dict):
    """Запрос к таблице с ответом (для чтения планировщика)."""
    if not SHEET_URL:
        return None
    payload = dict(payload, secret=SHEET_SECRET)
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90)) as s:
            async with s.post(SHEET_URL, json=payload, allow_redirects=True) as r:
                data = json.loads(await r.text())
        if not data.get("ok"):
            log.warning("Таблица отказала (%s): %s", payload.get("action"), str(data.get("error") or data)[:300])
            kv_set("sheet_last_err", f"{payload.get('action')}: {str(data.get('error') or data)[:200]}")
        return data if data.get("ok") else None
    except Exception as e:
        log.warning("Не удалось прочитать таблицу: %s", e)
        kv_set("sheet_last_err", f"{payload.get('action')}: {e}"[:200])
        return None


def work_day_sheet():
    """Сегодняшняя (или ближайшая рабочая) вкладка и дата."""
    from datetime import timedelta
    d = datetime.now(TZ)
    for _ in range(7):
        if d.weekday() in WEEKDAY_SHEETS and d.weekday() not in DAYS_OFF:
            return WEEKDAY_SHEETS[d.weekday()], d.strftime("%Y-%m-%d")
        d += timedelta(days=1)
    return "🧭 Упр Пн", datetime.now(TZ).strftime("%Y-%m-%d")


async def move_to_sheet(bot: Bot, chat, items) -> None:
    sheet, date = work_day_sheet()
    moved = []
    for i in items:
        sid = "tg:" + str(uuid.uuid4())
        text = f"{i['question']} (вопрос из Telegram от {fmt_ts(i['asked_ts'])[:5]}, без ответа)"
        if await sheet_call({"action": "add", "id": sid, "date": date, "text": text, "sheet": sheet}):
            ex("UPDATE items SET status='moved', sheet_id=?, closed_ts=? WHERE id=?", sid, now(), i["id"])
            moved.append(i)
    if moved:
        await notify_day(bot, chat, text=
            f"📋 Перенесено в таблицу задач (вкладка «{sheet}») — {chat['title']} не ответила "
            f"после {MOVE_AFTER} напоминаний:\n" + "\n".join(f"• {i['question']}" for i in moved))


async def send_reminders(bot: Bot, force: bool = False):
    t = now()
    for chat in q("SELECT * FROM chats WHERE conn_id IS NOT NULL"):
        cid = chat["chat_id"]
        last = q1("SELECT MAX(ts) t FROM msgs WHERE chat_id=?", cid)["t"] or 0
        if not force and t - last < QUIET_MIN * 60:
            continue  # в чате прямо сейчас идёт разговор — не встреваем
        if force:
            due = q("SELECT * FROM items WHERE chat_id=? AND status='open' ORDER BY asked_ts", cid)
        else:
            due = q("""SELECT * FROM items WHERE chat_id=? AND status='open' AND reminders<?
                       AND ?-asked_ts>=? AND ?-last_remind>=? ORDER BY asked_ts""",
                    cid, MAX_REMINDERS, t, FIRST_REMIND_AFTER_H * 3600, t, REMIND_EVERY_H * 3600)
        if due and SHEET_URL and not force:
            to_move = [i for i in due if i["reminders"] >= MOVE_AFTER]
            due = [i for i in due if i["reminders"] < MOVE_AFTER]
            pass   # больше не тянем в план: раз в день список владелице (owner_open_requests)
        if due:
            await remind_items(bot, chat, due)

        # эскалация: напоминаний было максимум, ответа всё нет
        esc = []   # эскалации заменены ежедневным списком владелице
        if esc:
            await notify_owner(bot, chat,
                f"⚠️ {chat['title']} не ответила после {MAX_REMINDERS} напоминаний:\n"
                + "\n".join(f"• {i['question']} (спросили {fmt_ts(i['asked_ts'])})" for i in esc)
                + "\n\nСписок с номерами: /status")
            for i in esc:
                ex("UPDATE items SET escalated=1 WHERE id=?", i["id"])


async def tick(bot: Bot):
    if is_paused() or olga_quiet():
        return
    h = datetime.now(TZ).hour
    if not (WORK_START <= h < WORK_END):
        return
    if datetime.now(TZ).weekday() in DAYS_OFF:
        return  # выходной — не проверяем и не напоминаем
    t = now()
    scheduled = t - (kv_get("last_analyze", 0) or 0) >= ANALYZE_EVERY_H * 3600 - 300
    if scheduled:
        kv_set("last_analyze", t)
    for chat in q("SELECT * FROM chats"):
        cid = chat["chat_id"]
        newest = q1("SELECT MAX(ts) t FROM msgs WHERE chat_id=? AND who!='bot'", cid)["t"] or 0
        pending = q1("SELECT 1 FROM msgs WHERE chat_id=? AND pending=1 AND ts>?", cid, t - 600)
        # перед напоминанием проверяем свежие ответы, чтобы не напоминать о том, на что уже ответили
        due_soon = q1("""SELECT 1 FROM items WHERE chat_id=? AND status='open' AND reminders<?
                         AND ?-asked_ts>=? AND ?-last_remind>=?""",
                      cid, MAX_REMINDERS, t, FIRST_REMIND_AFTER_H * 3600, t, REMIND_EVERY_H * 3600)
        if newest > (chat["analyzed_upto"] or 0) and not pending and (scheduled or due_soon):
            try:
                await analyze_chat(cid, bot=bot)
            except Exception as e:
                log.exception("Ошибка анализа: %s", e)
                await api_error_notify(bot, chat, e)
    await send_reminders(bot)


async def api_error_notify(bot: Bot, chat, e):
    """Если кончились деньги на балансе Claude API — сообщить владелице (не чаще раза в 12 ч)."""
    txt = str(e).lower()
    if not any(w in txt for w in ("credit balance", "billing", "insufficient", "quota")):
        return
    if now() - (kv_get("api_alert", 0) or 0) < 12 * 3600:
        return
    kv_set("api_alert", now())
    await notify_owner(bot, chat, "⚠️ На балансе Claude API закончились деньги — бот не может анализировать "
                                  "переписку и отвечать по базе знаний. Пополните: platform.claude.com → Billing.")



# ─────────── СБОР БАЗЫ ЗНАНИЙ УПРАВЛЯЮЩЕГО ───────────
# Когда владелица пишет Ольге со словами «база знаний» / «в базу» / «БЗ» / #бз — знание сохраняется отдельно.
BZ_TRIGGER = re.compile(r"баз[аеуы] знани|\bв базу\b|#бз|\bбз\b|\bв карточк|дополни карточк", re.I)
BZ_SECTIONS = ["Тесто и продукт", "Заказы и поставки", "Персонал и график", "Обучение", "Чистота и санитария",
               "Оборудование и ремонт", "Касса и деньги", "Качество и проверки", "Гости и жалобы",
               "Управление и отчётность", "Другое"]
BZ_SYSTEM = """Ты ведёшь базу знаний управляющего пиццерии Додо Коммунарка. Владелица отметила своё сообщение как знание для базы.
Выдели из него (с учётом контекста переписки) правило, стандарт или инструкцию так, чтобы их понял новый управляющий без контекста.
Убери эмоции, упрёки, имена и разовые детали — оставь суть: что делать, как, когда, почему важно. Ничего не придумывай сверх сказанного.
Если в сообщении несколько разных знаний — верни несколько карточек.
Уже есть карточки (номер: название):
{existing}
Если владелица просит дополнить/добавить что-то в существующую карточку («в карточку …», «добавь к …», «дополни …») или новое знание
явно про тот же предмет, что существующая карточка, — верни append: номер карточки и только то, что дописать (ссылки, телефоны,
названия — дословно). Иначе — новые карточки в cards.
section — одно из: {sections}.
Ответь ТОЛЬКО JSON без ```: {{"append":[{{"card":номер,"text":"что дописать"}}],"cards":[{{"section":"...","title":"до 60 символов","text":"1–8 строк"}}]}}
Если знания для базы нет — {{"append":[],"cards":[]}}"""


def bz_upd_markup(cid):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Принять", callback_data=f"bu:ok:{cid}"),
        InlineKeyboardButton(text="✏️ Исправить", callback_data=f"bu:ed:{cid}"),
        InlineKeyboardButton(text="↩️ Отменить", callback_data=f"bu:no:{cid}")]])


async def bz_propose_append(bot: Bot, chat, cid: int, add: str):
    card = q1("SELECT * FROM bz WHERE id=?", cid)
    if not card:
        return
    new = (card["text"].rstrip() + "\n" + add.strip()).strip()
    kv_set(f"bz_upd:{cid}", {"old": card["text"], "new": new})
    await notify_owner(bot, chat, f"📚 Дополнение карточки «{card['title']}»\n\nБыло:\n{card['text']}\n\nСтало:\n{new}"[:4000],
                       bz_upd_markup(cid))


@router.callback_query(F.data.regexp(r"^bu:(ok|ed|no):\d+$"))
async def on_bz_upd(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, act, cid = cb.data.split(":")
    cid = int(cid)
    u = kv_get(f"bz_upd:{cid}")
    card = q1("SELECT * FROM bz WHERE id=?", cid)
    if not u or not card:
        return await cb.answer("Уже неактуально")
    if act == "ok":
        ex("UPDATE bz SET text=?, status='ok' WHERE id=?", u["new"], cid)
        ex("DELETE FROM kv WHERE k=?", f"bz_upd:{cid}")
        await cb.message.edit_text(f"✅ Карточка «{card['title']}» дополнена:\n{u['new']}"[:4000])
    elif act == "no":
        ex("DELETE FROM kv WHERE k=?", f"bz_upd:{cid}")
        await cb.message.edit_text(f"↩️ Отменено — карточка «{card['title']}» без изменений.")
    else:
        ex("UPDATE bz SET text=? WHERE id=?", u["new"], cid)
        ex("DELETE FROM kv WHERE k=?", f"bz_upd:{cid}")
        kv_set("bz_edit", cid)
        await cb.message.answer("Напишите итоговый текст карточки целиком — заменю (можно скопировать «Стало» и поправить).")
    await cb.answer()


def bz_markup(bid):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Принять", callback_data=f"bz:ok:{bid}")],
        [InlineKeyboardButton(text="✏️ Исправить", callback_data=f"bz:ed:{bid}"),
         InlineKeyboardButton(text="🗑 Удалить", callback_data=f"bz:rm:{bid}")]])


async def bz_extract(bot: Bot, chat_id: int, msg_id: int):
    try:
        await asyncio.sleep(5)
        m = q1("SELECT * FROM msgs WHERE chat_id=? AND msg_id=?", chat_id, msg_id)
        if not m:
            return
        ctx = q("""SELECT * FROM (SELECT * FROM msgs WHERE chat_id=? AND ts<=? AND deleted=0 ORDER BY ts DESC LIMIT 12)
                   ORDER BY ts""", chat_id, m["ts"])
        chat = q1("SELECT * FROM chats WHERE chat_id=?", chat_id)
        conv = "\n".join(f"{'Владелица' if c['who'] == 'owner' else 'Управляющая' if c['who'] == 'other' else 'бот'}: {c['text']}"
                         for c in ctx)
        cards = q("SELECT id, title FROM bz WHERE status IN ('ok','pending') ORDER BY id")
        existing = "\n".join(f"{c['id']}: {c['title']}" for c in cards) or "нет"
        raw = await ask_claude(max_tokens=2000, system=BZ_SYSTEM.format(sections=", ".join(BZ_SECTIONS), existing=existing),
                               messages=[{"role": "user", "content": f"Контекст:\n{conv}\n\nОтмеченное сообщение:\n{m['text']}"}])
        data = parse_json(raw)
        ids = {c["id"] for c in cards}
        for a in data.get("append", [])[:5]:
            if int(a.get("card") or 0) in ids and a.get("text"):
                await bz_propose_append(bot, chat, int(a["card"]), str(a["text"]))
        for c in data.get("cards", [])[:5]:
            sec = c.get("section") if c.get("section") in BZ_SECTIONS else "Другое"
            cur = db.execute("INSERT INTO bz(section,title,text,src,created,status) VALUES(?,?,?,?,?,'pending')",
                             (sec, str(c.get("title", ""))[:80], str(c.get("text", "")), m["text"][:1000], now()))
            db.commit()
            await notify_owner(bot, chat, f"📚 В базу знаний · {sec}\n«{c.get('title', '')}»\n{c.get('text', '')}",
                               bz_markup(cur.lastrowid))
    except Exception as e:
        log.warning("БЗ: %s", e)


@router.callback_query(F.data.regexp(r"^bz:(ok|ed|rm):\d+$"))
async def on_bz_button(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, action, bid = cb.data.split(":")
    if action == "ok":
        ex("UPDATE bz SET status='ok' WHERE id=?", int(bid))
        r = q1("SELECT * FROM bz WHERE id=?", int(bid))
        await cb.message.edit_text(f"✅ Принято в базу знаний · {r['section']}\n«{r['title']}»\n{r['text']}")
        return await cb.answer("Принято")
    if action == "rm":
        ex("UPDATE bz SET status='deleted' WHERE id=?", int(bid))
        await cb.message.edit_text("🗑 Удалено из базы знаний.")
    else:
        kv_set("bz_edit", int(bid))
        await cb.message.answer("Напишите правильный текст карточки одним сообщением — заменю.")
    await cb.answer()


@router.message(owner_only, Command("bz"))
async def cmd_bz(m: Message):
    if not is_owner(m.from_user.id):
        return
    rows = q("SELECT * FROM bz WHERE status='ok' ORDER BY section, id")
    kv_set("bz_next", now())
    if not rows:
        return await m.answer("📚 База знаний пока пуста. Следующее сообщение сюда (в течение 10 минут) я сохраню в базу знаний.\n"
                              "Ещё способы: «в базу знаний» или «#бз» в чате с Ольгой, или сообщение сюда, начинающееся с «БЗ:».")
    by = {}
    for r in rows:
        by.setdefault(r["section"], []).append(r)
    pend = q1("SELECT COUNT(*) n FROM bz WHERE status='pending'")["n"]
    out = [f"📚 База знаний управляющего — карточек: {len(rows)}"
           + (f" (ещё {pend} ждут вашего «✅ Принять»)" if pend else "")]
    for sec, rs in by.items():
        out.append(f"\n{sec} ({len(rs)}):")
        out += [f"• {r['title']}" for r in rs[-8:]]
    out.append("\nВесь текст файлом: /bz_file\nДополнить карточку — кнопка ниже или «БЗ: в карточку … добавь …».")
    kb = [[InlineKeyboardButton(text=f"➕ {r['title'][:50]}", callback_data=f"ba:{r['id']}")] for r in rows[:40]]
    await m.answer("\n".join(out)[:4000], reply_markup=InlineKeyboardMarkup(inline_keyboard=kb) if kb else None)


@router.callback_query(F.data.regexp(r"^ba:\d+$"))
async def on_bz_append_btn(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    cid = int(cb.data.split(":")[1])
    card = q1("SELECT * FROM bz WHERE id=?", cid)
    kv_set("bz_append", cid)
    await cb.answer()
    await cb.message.answer(f"➕ Что дописать в карточку «{card['title']}»? Напишите одним сообщением (ссылки сохраню как есть).")


@router.message(owner_only, Command("bz_file"))
async def cmd_bz_file(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    from aiogram.types import BufferedInputFile
    rows = q("SELECT * FROM bz WHERE status='ok' ORDER BY section, id")
    if not rows:
        return await m.answer("База знаний пока пуста.")
    lines = ["# База знаний управляющего — Додо Коммунарка", ""]
    sec = None
    for r in rows:
        if r["section"] != sec:
            sec = r["section"]
            lines += ["", f"## {sec}", ""]
        d = datetime.fromtimestamp(r["created"], TZ).strftime("%d.%m.%Y")
        lines += [f"### {r['title']}", r["text"], f"_добавлено {d}_", ""]
    await bot.send_document(m.chat.id, BufferedInputFile("\n".join(lines).encode("utf-8"), filename="baza_znaniy_kommunarka.md"),
                            caption=f"📚 База знаний — карточек: {len(rows)}")



# ─────────── НОВОСТИ (Codo и др.) → ЗАДАЧИ УПРАВЛЯЮЩЕЙ ───────────
NEWS_SYSTEM = """Ты помощник владелицы пиццерии Додо Коммунарка. Это сообщение из канала новостей сети Додо.
Реши, важно ли оно для работы управляющей пиццерии: запуск/вывод продукта, изменение стандартов или регламентов,
акции и промо, сроки и дедлайны, обязательные обучения, проверки, изменения в Додо ИС. Рейтинги, вакансии, поздравления,
истории других пиццерий и мотивационные посты — НЕ важны (is_news=false), если в них нет действия для нашей пиццерии.
Сейчас {now} (МСК).
Если важно: title — до 60 символов; summary — суть в 2–5 строках простым языком; tasks — что конкретно сделать управляющей
(до 6 пунктов, каждый до 110 символов, повелительно) со сроком due "YYYY-MM-DD HH:MM" (МСК) — если срок не указан, ставь разумный
срок до даты запуска или +2 дня 20:00. ВАЖНО: каждая задача должна быть понятна БЕЗ новости — называй, о чём речь
(продукт, акция, регламент, сервис): не «Проверьте список», а «Проверьте, есть ли Коммунарка в списке 2-й волны автографиков».
Ответь ТОЛЬКО JSON без ```: {{"is_news":true|false,"title":"...","summary":"...","tasks":[{{"text":"...","due":"..."}}]}}"""


def news_markup(nid):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Утвердить", callback_data=f"nw:ok:{nid}"),
         InlineKeyboardButton(text="📨 Отправить сейчас", callback_data=f"nw:now:{nid}")],
        [InlineKeyboardButton(text="➕ Добавить задачу", callback_data=f"nw:add:{nid}"),
         InlineKeyboardButton(text="✏️ Изменить задачи", callback_data=f"nw:edt:{nid}")],
        [InlineKeyboardButton(text="🗑 Убрать задачи", callback_data=f"nw:rmt:{nid}"),
         InlineKeyboardButton(text="📝 Текст новости", callback_data=f"nw:ed:{nid}")],
        [InlineKeyboardButton(text="🗑 Удалить новость", callback_data=f"nw:rm:{nid}")]])


def fix_news_dues(tasks):
    """Сроки на выходные управляющей (Ср, Вс) — на ближайший рабочий день."""
    for x in tasks:
        due = x.get("due") or ""
        if len(due) >= 10:
            x["due"] = shift_workday(due[:10]) + due[10:]
    return tasks


NEWS_TASKS_SYSTEM = """Ты правишь список задач управляющей по новости сети пиццерий. Сейчас {now} (МСК).
Текущие задачи (JSON, по порядку = номера 1, 2, 3…):
{tasks}
Примени указание владелицы: добавить, убрать, изменить текст или срок. Сроки — "YYYY-MM-DD HH:MM" (МСК); «пятница» — ближайшая
пятница 20:00; если срок не назван у новой задачи — через 2 дня 20:00. Текст задачи — до 90 символов, повелительно.
Ответь ТОЛЬКО JSON без ```: {{"tasks":[{{"text":"...","due":"..."}}]}}"""


async def news_tasks_apply(nid: int, instruction: str):
    n = q1("SELECT * FROM news WHERE id=?", nid)
    tasks = json.loads(n["tasks"] or "[]")
    raw = await ask_claude(max_tokens=2000, system=NEWS_TASKS_SYSTEM.format(
        now=datetime.now(TZ).strftime("%A %d.%m.%Y %H:%M"), tasks=json.dumps(tasks, ensure_ascii=False)),
        messages=[{"role": "user", "content": instruction}])
    new = parse_json(raw).get("tasks")
    if isinstance(new, list):
        ex("UPDATE news SET tasks=? WHERE id=?", json.dumps(fix_news_dues(new)[:10], ensure_ascii=False), nid)
    return q1("SELECT * FROM news WHERE id=?", nid)


def news_rm_markup(nid):
    n = q1("SELECT * FROM news WHERE id=?", nid)
    sel = set(kv_get(f"news_rm:{nid}") or [])
    tasks = json.loads(n["tasks"] or "[]")
    kb = [[InlineKeyboardButton(text=("☑️ " if i in sel else "⬜ ") + f"{i + 1}. {x['text'][:45]}",
                                callback_data=f"nt:{nid}:{i}")] for i, x in enumerate(tasks)]
    kb.append([InlineKeyboardButton(text=f"🗑 Убрать отмеченные ({len(sel)})", callback_data=f"nt:{nid}:go")])
    kb.append([InlineKeyboardButton(text="🗑 Убрать все задачи", callback_data=f"nt:{nid}:all"),
               InlineKeyboardButton(text="↩️ Назад", callback_data=f"nt:{nid}:back")])
    return InlineKeyboardMarkup(inline_keyboard=kb)


@router.callback_query(F.data.regexp(r"^nt:\d+:(\d+|go|all|back)$"))
async def on_news_rm(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, nid, act = cb.data.split(":")
    nid = int(nid)
    n = q1("SELECT * FROM news WHERE id=?", nid)
    if not n:
        return await cb.answer("Не найдено")
    tasks = json.loads(n["tasks"] or "[]")
    if act.isdigit():
        sel = set(kv_get(f"news_rm:{nid}") or [])
        i = int(act)
        sel = sel - {i} if i in sel else sel | {i}
        kv_set(f"news_rm:{nid}", sorted(sel))
        await cb.message.edit_reply_markup(reply_markup=news_rm_markup(nid))
        return await cb.answer()
    if act in ("go", "all"):
        sel = set(range(len(tasks))) if act == "all" else set(kv_get(f"news_rm:{nid}") or [])
        tasks = [x for i, x in enumerate(tasks) if i not in sel]
        ex("UPDATE news SET tasks=? WHERE id=?", json.dumps(tasks, ensure_ascii=False), nid)
    ex("DELETE FROM kv WHERE k=?", f"news_rm:{nid}")
    n = q1("SELECT * FROM news WHERE id=?", nid)
    await cb.message.edit_text(news_text(n)[:4000], reply_markup=news_markup(nid))
    await cb.answer()


# ─────────── ДУБЛИ: приоритет у поручения, из новостей повтор убираем ───────────
OPEN_ST = ("queued", "approved", "sent", "draft")


def same_task(a: str, b: str) -> bool:
    stop = {"чтобы", "котор", "сегод", "завтр", "надо", "нужно", "пожал"}
    wa = {w[:5] for w in _words(a)} - stop   # основа слова: «розыгрыша» = «розыгрыш»
    wb = {w[:5] for w in _words(b)} - stop
    return bool(wa and wb) and len(wa & wb) >= max(2, round(0.6 * min(len(wa), len(wb))))


def open_task_like(text: str, exclude: int = 0):
    for t in q(f"SELECT * FROM tasks2 WHERE kind IN ('task','question') AND status IN ({','.join('?' * len(OPEN_ST))}) AND id!=?",
               *OPEN_ST, exclude):
        if same_task(text, t["text"]):
            return t
    return None


def news_strip_dups(nid: int) -> list:
    """Из задач новости убрать то, что уже есть поручением, и повторы внутри самой новости."""
    n = q1("SELECT * FROM news WHERE id=?", nid)
    if not n:
        return []
    keep, gone = [], []
    for x in json.loads(n["tasks"] or "[]"):
        tx = str(x.get("text", ""))
        if open_task_like(tx) or any(same_task(tx, k.get("text", "")) for k in keep):
            gone.append(tx)
        else:
            keep.append(x)
    if gone:
        ex("UPDATE news SET tasks=? WHERE id=?", json.dumps(keep, ensure_ascii=False), nid)
    return gone


def dedupe_all() -> list:
    """Разовая/ежедневная чистка: повторы поручений, задачи новостей = поручения, повторы новостей."""
    notes = []
    seen = []
    for t in q(f"SELECT * FROM tasks2 WHERE kind IN ('task','question') AND status IN ({','.join('?' * len(OPEN_ST))}) ORDER BY id",
               *OPEN_ST):
        if any(same_task(t["text"], s_["text"]) for s_ in seen):
            ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", t["id"])
            notes.append(f"📋 повтор поручения убран: {t['text'][:70]}")
        else:
            seen.append(t)
    titles = []
    for n in q("SELECT * FROM news WHERE status IN ('draft','approved') ORDER BY id"):
        if any(same_task(n["title"], x) for x in titles):
            ex("UPDATE news SET status='deleted' WHERE id=?", n["id"])
            notes.append(f"📰 повтор новости убран: {n['title'][:70]}")
            continue
        titles.append(n["title"])
        for g in news_strip_dups(n["id"]):
            notes.append(f"📰→📋 задача из новости уже есть поручением: {g[:70]}")
    return notes


NEWS_AUTO_MIN = 15   # после «Утвердить» новость уходит Ольге через 15 мин
NEWS_SELF_H = 3      # не подтвердили — уходит сама через 3 часа


def news_links(n) -> list:
    return kv_get(f"news_link:{n['id']}") or []


def news_text(n) -> str:
    tasks = json.loads(n["tasks"] or "[]")
    t = f"📰 {n['title']}\n{n['summary']}"
    if news_links(n):
        t += "\n🔗 Статья: " + news_links(n)[0]
    if tasks:
        t += "\n\nЗадачи:\n" + "\n".join(f"{i}. {x['text']} — до {fmt_due(x.get('due', ''))}"
                                         for i, x in enumerate(tasks, 1))
    return t


async def news_ingest(bot: Bot, m: Message, from_owner: bool = False):
    """Новость из чата с ботом сети (через Telegram для бизнеса) или пересланная владелицей."""
    try:
        text = (m.text or m.caption or "").strip()
        links = re.findall(r"https?://\S+", text)
        for e in (m.entities or []) + (m.caption_entities or []):   # ссылки «под словом» (статья Додо)
            if getattr(e, "url", None):
                links.append(e.url)
        links = list(dict.fromkeys(links))[:3]
        if m.photo and len(text) < 200:
            try:
                text += "\n[картинка: " + await describe_photo(bot, m.photo[-1].file_id, text) + "]"
            except Exception:
                pass
        if len(text) < 40:
            if from_owner:
                await m.answer("В пересланном сообщении слишком мало текста — не похоже на новость.")
            return
        import hashlib
        h = hashlib.md5(re.sub(r"[^a-zа-яё0-9]+", " ", text.lower().replace("ё", "е"))[:600].encode()).hexdigest()
        if kv_get(f"news_h:{h}"):   # тот же текст уже разбирали (Codo прислал повторно или переслали ещё раз)
            if from_owner:
                await m.answer("📰 Эта новость уже есть — второй раз не добавляю. Список: /news")
            return
        kv_set(f"news_h:{h}", now())
        raw = await ask_claude(max_tokens=2000, system=NEWS_SYSTEM.format(now=datetime.now(TZ).strftime("%d.%m.%Y %H:%M")),
                               messages=[{"role": "user", "content": text[:6000]}])
        data = parse_json(raw)
        if not data.get("is_news"):
            if from_owner:
                await m.answer("🤷 Не вижу в этом действий для пиццерии. Если нужно — напишите задачи сами, я их разберу.")
            return
        tw = _words(data.get("title", ""))
        for old in q("SELECT id, title FROM news WHERE created>? AND status!='deleted'", now() - 14 * 86400):
            ow = _words(old["title"])
            if tw and ow and len(tw & ow) >= max(2, int(0.6 * min(len(tw), len(ow)))):
                if from_owner:
                    await m.answer(f"📰 Похоже, эта новость уже есть: «{old['title']}» — не дублирую. Список: /news")
                return
        cur = db.execute("INSERT INTO news(title,summary,tasks,src,created) VALUES(?,?,?,?,?)",
                         (str(data.get("title", ""))[:80], str(data.get("summary", "")),
                          json.dumps(fix_news_dues(data.get("tasks", [])[:6]), ensure_ascii=False), text[:3000], now()))
        db.commit()
        if links:
            kv_set(f"news_link:{cur.lastrowid}", links)
        gone = news_strip_dups(cur.lastrowid)
        n = q1("SELECT * FROM news WHERE id=?", cur.lastrowid)
        chat = main_chat()
        if chat:
            await notify_owner(bot, chat, "📰 Новость сети для Ольги:\n\n" + news_text(n)
                               + ("\n\n🔁 Убрала задачи, которые уже есть поручениями: " + "; ".join(g[:50] for g in gone)
                                  if gone else "")
                               + f"\n\n⏱ После «Утвердить» уйдёт Ольге через {NEWS_AUTO_MIN} мин. Не подтвердите — уйдёт сама через {NEWS_SELF_H} ч "
                                 f"(в её рабочее время 10–21 МСК). «🗑 Удалить» — не отправлять.",
                               news_markup(n["id"]))
    except Exception as e:
        log.warning("Новость: %s", e)


@router.callback_query(F.data.regexp(r"^nw:(ok|rm|now|ed|add|edt|rmt):\d+$"))
async def on_news_button(cb: CallbackQuery, bot: Bot):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, action, nid = cb.data.split(":")
    n = q1("SELECT * FROM news WHERE id=?", int(nid))
    if not n:
        return await cb.answer("Не найдено")
    if n["status"] == "sent":
        await cb.message.edit_reply_markup(reply_markup=None)
        return await cb.answer("Уже отправлена Ольге")
    if action == "rmt":
        kv_set(f"news_rm:{n['id']}", [])
        await cb.message.edit_reply_markup(reply_markup=news_rm_markup(n["id"]))
        return await cb.answer("Отметьте, что убрать")
    if action in ("add", "edt"):
        kv_set("news_task_edit", {"id": n["id"], "mode": action})
        await cb.answer()
        return await cb.message.answer("➕ Напишите или наговорите задачу — добавлю к новости." if action == "add" else
                                       "✏️ Напишите, что поменять: «во 2 срок пятница», «3 замени на: …», «убери 1».")
    if action == "ed":
        kv_set("news_edit", n["id"])
        await cb.answer()
        return await cb.message.answer("Напишите новый текст новости для Ольги одним сообщением — заменю (задачи останутся, "
                                       "их можно поправить в плане).")
    if action == "now":
        chat = main_chat()
        ex("UPDATE news SET status='approved' WHERE id=?", n["id"])
        if datetime.now(TZ).weekday() in DAYS_OFF:
            await cb.message.edit_text("✅ Утверждено. Сегодня у Ольги выходной — уйдёт в ближайший рабочий день в "
                                       f"15:00.\n\n" + news_text(n))
        else:
            await send_news(bot, chat, datetime.now(TZ).strftime("%Y-%m-%d"))
            await cb.message.edit_text("📨 Отправлено Ольге.\n\n" + news_text(n))
        return await cb.answer()
    if action == "ok":
        ex("UPDATE news SET status='approved' WHERE id=?", n["id"])
        kv_set(f"news_ok:{n['id']}", now())
        await cb.message.edit_text(f"✅ Утверждено — уйдёт Ольге через {NEWS_AUTO_MIN} мин (в её рабочее время).\n\n" + news_text(n))
    else:
        ex("UPDATE news SET status='skip' WHERE id=?", n["id"])
        await cb.message.edit_text("🗑 Пропущено: " + n["title"])
    await cb.answer()


def shift_workday(date_str: str) -> str:
    """Среда → четверг, воскресенье → понедельник (выходные управляющей)."""
    from datetime import timedelta
    d = datetime.strptime(date_str[:10], "%Y-%m-%d")
    while d.weekday() in DAYS_OFF:
        d += timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def news_accept_markup(nid, done=False):
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
        text="✅ Принято к действию" if done else "👍 Приняла к действию", callback_data=f"na:{nid}")]])


async def send_news(bot: Bot, chat, today: str) -> int:
    """Утверждённые новости — одним сообщением; задачи из них — в план этого дня."""
    cid = chat["chat_id"]
    news = q("SELECT * FROM news WHERE status='approved' ORDER BY id")
    if not news:
        return 0
    parts, n_tasks = [], 0
    for n in news:
        lk = news_links(n)
        tasks = [x for x in json.loads(n["tasks"] or "[]") if not open_task_like(str(x.get("text", "")))]
        parts.append(f"📰 {n['title']}\n{n['summary']}" + (f"\n🔗 {lk[0]}" if lk else ""))
        day = datetime.now(TZ).strftime("%Y-%m-%d")
        for x in tasks:
            ttx = f"{str(x.get('text', ''))[:110]} (новость «{n['title'][:45]}»)" + (f" 🔗 {lk[0]}" if lk else "")
            ex("""INSERT INTO tasks2(chat_id,kind,text,due,done_def,status,created,day)
                  VALUES(?,'task',?,'','','approved',?,?)""", cid, ttx, now(), day)
            n_tasks += 1
    text = "📰 Новости сети\n\n" + "\n\n".join(parts)
    if n_tasks:
        text += f"\n\n📋 Задачи из новостей ({n_tasks}) — следом отдельными поручениями" + \
            ("." if datetime.now(TZ).hour >= TASKS_HOUR else f" в {TASKS_HOUR}:00.")
    try:
        msg = await bot.send_message(cid, text[:4000], reply_markup=news_accept_markup(news[0]["id"]),
                                     business_connection_id=chat["conn_id"])
        store_msg(cid, msg.message_id, "bot", "bot", text, now())
        for n in news:
            ex("UPDATE news SET status='sent', sent_date=?, cl_msg_id=? WHERE id=?", today, msg.message_id, n["id"])
    except Exception as e:
        log.warning("Новости не отправлены: %s", e)
        return 0
    return len(news)


@router.callback_query(F.data.regexp(r"^na:\d+$"))
async def on_news_accept(cb: CallbackQuery, bot: Bot):
    n = q1("SELECT * FROM news WHERE id=?", int(cb.data.split(":")[1]))
    chat = main_chat()
    if not n or not chat:
        return await cb.answer()
    if is_owner(cb.from_user.id):
        return await cb.answer("Эту кнопку нажимает Ольга")
    if not n["read_ts"]:
        ex("UPDATE news SET read_ts=? WHERE cl_msg_id=? OR id=?", now(), n["cl_msg_id"] or -1, n["id"])
        await notify_day(bot, chat, text=f"👍 {chat['title']} приняла к действию новости: {n['title']}")
    asyncio.create_task(olga_active(bot, chat))
    try:
        await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=chat["chat_id"],
                                            message_id=cb.message.message_id, reply_markup=news_accept_markup(n["id"], True))
    except Exception as e:
        log.warning("Кнопка новости: %s", e)
    await cb.answer("Принято 👍")


async def news_checklist_tick(bot: Bot, m: Message, cl_id: int, item_id: int) -> bool:
    n = q1("SELECT * FROM news WHERE cl_msg_id=?", cl_id)
    if not n or item_id != 1:
        return False
    chat = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
    if item_id == 1 and not n["read_ts"]:
        ex("UPDATE news SET read_ts=? WHERE id=?", now(), n["id"])
        await notify_day(bot, chat, text=f"👀 {chat['title']} прочитала новость: {n['title']}")
    if item_id == 2 and not n["added_ts"]:
        ex("UPDATE news SET added_ts=?, added_by='manager' WHERE id=?", now(), n["id"])
        await notify_day(bot, chat, text=f"📋 {chat['title']} внесла задачи в чек-лист: {n['title']}")
    return True


async def news_deadline(bot: Bot, chat, today: str):
    """20:00 — если «Внесла в чек-лист» не отмечено, бот сам ставит задачи в планировщик."""
    for n in q("SELECT * FROM news WHERE status='sent' AND sent_date=? AND added_ts IS NULL", today):
        tids = kv_get(f"news_tasks:{n['id']}") or []
        date = shift_workday(today)
        added = 0
        for tid in tids:
            t = q1("SELECT * FROM tasks2 WHERE id=?", tid)
            if t and t["status"] != "done" and SHEET_URL and not t["sheet_id"]:
                sid = "tg:" + str(uuid.uuid4())
                if await sheet_call({"action": "add", "id": sid, "date": date, "text": task_line(t)[:450]}):
                    ex("UPDATE tasks2 SET sheet_id=? WHERE id=?", sid, tid)
                    added += 1
        ex("UPDATE news SET added_ts=?, added_by='bot' WHERE id=?", now(), n["id"])
        read = "прочитала" if n["read_ts"] else "НЕ отметила, что прочитала"
        await notify_owner(bot, chat, f"📰 «{n['title']}»: {chat['title']} {read}, задачи в чек-лист сама не внесла — "
                                      f"бот добавил в планировщик: {added}.")


@router.message(owner_only, Command("codo"))
async def cmd_codo(m: Message):
    """Проверка: видит ли бот чат с Codo через Telegram для бизнеса."""
    if not is_owner(m.from_user.id):
        return
    x = kv_get("botchat_last")
    if not x:
        return await m.answer("❌ Из чата с Codo пока ничего не получено.\n"
                              "Проверка: откройте Codo и отправьте ему /start, потом снова /codo здесь.\n"
                              "Если так и будет ❌ — Telegram не передаёт сообщения ботов, новости из Codo бот не увидит.")
    when = datetime.fromtimestamp(x["ts"], TZ).strftime("%d.%m %H:%M")
    await m.answer(f"✅ Бот видит чат «{x['chat']}» — последнее сообщение {when} МСК "
                   f"({'от вас' if x['who'] == 'owner' else 'от бота'}): {x['text']}")


@router.message(owner_only, Command("news"))
async def cmd_news(m: Message):
    """Новости Codo: что в плане, что отправлено, прочитала ли Ольга."""
    if not is_owner(m.from_user.id):
        return
    rows = q("SELECT * FROM news WHERE status!='skip' AND created>=? ORDER BY id DESC LIMIT 10", now() - 14 * 86400)
    if not rows:
        return await m.answer("📰 Новостей за 2 недели нет.")
    st = {"draft": "⏳ в плане, ждёт утверждения", "queued": "⏳ в плане, ждёт утверждения",
          "approved": f"✅ утверждена, уйдёт в 15:00", "sent": "📨 отправлена Ольге"}
    for n in reversed(rows):
        line = f"📰 {n['title']}\n{st.get(n['status'], n['status'])}"
        if n["status"] == "sent":
            line += (" · 👍 приняла к действию" if n["read_ts"] else " · ещё не нажала «Приняла к действию»")
            if n["added_ts"]:
                line += " · 📋 в чек-листе (" + ("внесла сама" if n["added_by"] == "manager" else "добавил бот") + ")"
        await m.answer(line + "\n\n" + news_text(n).split("\n", 1)[-1][:3000],
                       reply_markup=news_markup(n["id"]) if n["status"] in ("draft", "queued", "approved") else None)


@router.message(owner_only, F.forward_origin)
async def on_owner_forward(m: Message, bot: Bot):
    """Пересланное владелицей сообщение: кнопки «➕ Задача себе» / «📋 Поручение Ольге»; файл (PDF и т.п.) — вложение к поручению."""
    if not is_owner(m.from_user.id):
        return
    if m.document and not (m.document.file_name or "").lower().endswith(".json"):
        return await owner_file(m)
    text = (m.text or m.caption or "").strip()
    photo = m.photo[-1].file_id if m.photo else None
    if not text:
        if photo:   # фото без текста — вложение к следующей задаче, как обычно
            pp = kv_get("pending_photos") or {}
            if now() - pp.get("ts", 0) > 600:
                pp = {"ids": []}
            pp["ids"] = (pp.get("ids") or []) + [photo]
            pp["ts"] = now()
            kv_set("pending_photos", pp)
            return await m.answer("📷 Фото сохранено. Напишите задачу в течение 10 минут — прикреплю фото к ней.")
        return await m.answer("Не вижу текста в пересланном сообщении. Перешлите текст или подпись.")
    o = m.forward_origin
    who = ""
    try:
        if getattr(o, "sender_user", None):
            who = o.sender_user.first_name or ""
        elif getattr(o, "sender_user_name", None):
            who = o.sender_user_name
        elif getattr(o, "chat", None):
            who = o.chat.title or ""
        elif getattr(o, "sender_chat", None):
            who = o.sender_chat.title or ""
    except Exception:
        pass
    pid = now() * 10 + m.message_id % 10
    kv_set(f"fw_pending:{pid}", {"text": text[:1500], "who": who, "photo": photo})
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="➕ Задача себе", callback_data=f"fw:me:{pid}"),
        InlineKeyboardButton(text="📋 Поручение Ольге", callback_data=f"fw:tk:{pid}")],
        [InlineKeyboardButton(text="📌 Договорённость", callback_data=f"fw:ag:{pid}")]])
    await m.answer(f"📨 Пересланное{' от ' + who if who else ''}:\n«{text[:300]}»\n\nЧто сделать?", reply_markup=kb)


@router.callback_query(F.data.regexp(r"^fw:(me|tk|ag):\d+$"))
async def on_forward_choice(cb: CallbackQuery, bot: Bot):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, action, pid = cb.data.split(":")
    p = kv_get(f"fw_pending:{pid}")
    if not p:
        return await cb.answer("Уже обработано")
    ex("DELETE FROM kv WHERE k=?", f"fw_pending:{pid}")
    await cb.answer()
    try:
        await cb.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    text = re.sub(r"\s+", " ", p["text"]).strip()
    if action == "ag":
        return await agree_create(bot, cb.message, text)
    if action == "me":
        what = (text[:250] + (f" (от {p['who']})" if p.get("who") else ""))
        kv_set("rem_pending", {"text": what, "hm": "", "ts": now()})
        return await cb.message.answer(f"📅 Когда? «{what}»", reply_markup=rem_days_kb("rd:new"))
    kv_set("inbox_mode", {"mode": "task", "ts": now()})
    await cb.message.answer("📋 Ставлю поручение Ольге…")
    await inbox_process(bot, cb.message, text, photo=p.get("photo"), force_tasks=True)


# ─────────── ФОКУСЫ НА ДЕНЬ ───────────
WD_SHORT = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]

# Фокусы по дням недели (утверждены Екатериной). Вечерний анализ может добавить максимум 1 горящий пункт.
FOCUS_BASE = {
    0: ["Коррекция теста до 12:00, фото в группу",
        "Недельная ревизия: посчитать, свести, разобрать, план по недостачам (3 шага)",
        "Пятиминутка с менеджерами: итоги недели и задачи на неделю"],
    1: ["Заказ ВЗ до 12:00",
        "Рейтинг стандартов (РС): разбор ошибок, план, апелляции до 18:00 среды",
        "Аттестации и 2 часа бесед с сотрудниками (обучение стажёров и менеджеров)"],
    3: ["Заказ ВЗ (тесто) до 12:00",
        "График на следующую неделю составлен",
        "МД-аудит и техсостояние: разобрать, ОС, закрыть задачи; к 20:00 отчёт — сломано / сделано / купить (цена) / мастер"],
    4: ["Заказы Зейтц и Деловая Русь (проверить остатки)",
        "Проверка и корректировка графика на след. неделю + курьеры на выходные",
        "Быть на кухне с командой в пик: анализ работы, приоритеты"],
    5: ["Заказ ВЗ до 12:00",
        "Медкнижки, патенты, регистрации, ТД на каждого сотрудника",
        "Задачи на следующую неделю в планер: что сделано, что осталось"],
}

# Навык недели: 1 навык управляющего в неделю — отдельным фокусом каждый день
SKILLS = [
    "Отвечать по схеме «Факт — Цифра — Срок»",
    "Принимать задачу со сроком и закрывать её фактом (фото/цифра)",
    "Начинать день с фокуса №1 и доводить его до конца",
    "Контроль по факту: проверять работу менеджеров по фото и чек-листам",
    "Делегирование менеджерам: кто — что — до когда — как отчитаться",
    "Предупреждать о срыве срока заранее: причина + новый срок",
    "Обратная связь сотруднику: похвала за результат и коррекция по факту",
    "Пятиминутка с менеджерами с итогами и решениями",
]


def week_key(d) -> str:
    from datetime import timedelta
    return (d - timedelta(days=d.weekday())).strftime("%Y-%m-%d")


def current_skill(d) -> str:
    k = week_key(d)
    sk = kv_get(f"skill:{k}")
    if not sk:
        idx = (kv_get("skill_idx", -1) or 0) + 1 if kv_get("skill_idx") is not None else 0
        sk = SKILLS[idx % len(SKILLS)]
        kv_set("skill_idx", idx % len(SKILLS))
        kv_set(f"skill:{k}", sk)
    return sk


WORKDAYS = [0, 1, 3, 4, 5]


def focus_cfg() -> list:
    """Постоянные фокусы: [{id, text, days:[0..6]}]. При первом запуске — из FOCUS_BASE."""
    cfg = kv_get("focus_cfg")
    if cfg is None:
        cfg, n = [], 0
        for wd, items in FOCUS_BASE.items():
            for t in items:
                n += 1
                cfg.append({"id": n, "text": t, "days": [wd]})
        kv_set("focus_cfg", cfg)
    return cfg


def focus_items_for(wd: int) -> list:
    every = [f["text"] for f in focus_cfg() if sorted(f["days"]) == WORKDAYS]
    own = [f["text"] for f in focus_cfg() if wd in f["days"] and sorted(f["days"]) != WORKDAYS]
    return own + every


FOCUS_SYSTEM = """Ты помощник владелицы пиццерии Додо ({owner}), она управляет удалённо. Управляющая — {other}.
Каждый вечер ты готовишь владелице короткий анализ дня и фокусы управляющей на завтра.

Источники: задачи планировщика на сегодня и на завтра (со статусами), вопросы владелицы без ответа, переписка за последние 2 дня.

Ответь ТОЛЬКО JSON без пояснений и без ```:
{{"analysis":["...","..."],"extra":["..."],"skill_step":"..."}}

analysis — 3–6 коротких пунктов: что сделано сегодня, что зависло или просрочено, где повторяются переносы, на что владелице обратить внимание.
Фокусы на завтра уже заданы владелицей (см. «Обязательные фокусы»). extra — 0 или 1 дополнительный пункт, ТОЛЬКО если есть что-то критичное и горящее (D3, деньги, сорванный срок, проверка), чего нет в обязательных; до 15 слов, в повелительной форме. Если ничего критичного нет — пустой список.
skill_step — одно конкретное упражнение на день по «Навыку недели» (до 15 слов), привязанное к реальным задачам дня."""


def _fmt_tasks(day):
    if not day or not day.get("tasks"):
        return "нет данных"
    out = []
    for t in day["tasks"]:
        extra = f" [{t.get('info')}]" if t.get("info") else ""
        kind = " (чек-лист)" if t.get("kind") == "base" else ""
        out.append(f"- {t.get('status')}: {t.get('text')}{kind}{extra}")
    return "\n".join(out[:120])


def focus_markup(key, chat_id):
    tag = f"{chat_id}:{key}"
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Отправить утром", callback_data=f"fok:{tag}"),
         InlineKeyboardButton(text="✏️ Изменить", callback_data=f"fed:{tag}")],
        [InlineKeyboardButton(text="❌ Не отправлять", callback_data=f"fno:{tag}")]])


def focus_text_owner(draft):
    lines = [f"🌙 Анализ дня ({draft['title']}):"] + [f"• {a}" for a in draft.get("analysis", [])]
    lines += ["", f"🎯 Фокусы на завтра, {draft['label']}:"]
    lines += [f"{n}. {f}" for n, f in enumerate(draft["focuses"], 1)]
    status = {"draft": "Утвердите — отправлю утром в {h}:00 МСК.", "approved": "✅ Утверждено — отправлю в {h}:00 МСК.",
              "cancelled": "❌ Не отправляю.", "sent": "📨 Отправлено."}[draft["status"]]
    lines += ["", status.format(h=FOCUS_SEND_HOUR, o=draft["title"])]
    return "\n".join(lines)


def focus_text_staff(draft):
    lines = [f"🎯 Фокусы на сегодня, {draft['label']}:"]
    lines += [f"{n}. {f}" for n, f in enumerate(draft["focuses"], 1)]
    if draft.get("sheet"):
        lines += ["", f"Остальные задачи — в таблице на листе «{draft['sheet'].replace('🧭 ', '')}»."]
    return "\n".join(lines)


async def prepare_focus(bot: Bot, chat, key: str, today: str, send: bool = True):
    cid = chat["chat_id"]
    owner, other = owner_name_for(chat), chat["title"]
    d = datetime.strptime(key, "%Y-%m-%d")
    label = f"{WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}"
    plan = await sheet_json({"action": "list", "dates": [today, key]}) or {}
    days = plan.get("days", {})
    items = q("SELECT * FROM items WHERE chat_id=? AND status IN ('open','moved','review') ORDER BY asked_ts", cid)
    q_txt = "\n".join(f"- {i['question']} (спросили {fmt_ts(i['asked_ts'])}, напоминаний {i['reminders']}"
                      f"{', перенесено в таблицу' if i['status'] == 'moved' else ''})" for i in items) or "нет"
    msgs = q("""SELECT * FROM (SELECT * FROM msgs WHERE chat_id=? AND deleted=0 AND who!='bot' AND ts>=?
                ORDER BY ts DESC LIMIT 300) ORDER BY ts""", cid, now() - 2 * 86400)
    chat_txt = "\n".join(f"[{fmt_ts(m['ts'])}] {owner if m['who'] == 'owner' else other}: {m['text']}" for m in msgs) or "нет"
    base = focus_items_for(d.weekday())
    skill = current_skill(d)
    user = (f"Сегодня {today}, завтра {key} ({label}).\nНавык недели: {skill}\n\n"
            f"Обязательные фокусы на завтра:\n" + ("\n".join(f"- {b}" for b in base) or "нет") + "\n\n"
            f"Планировщик на СЕГОДНЯ ({(days.get(today) or {}).get('sheet', '')}):\n{_fmt_tasks(days.get(today))}\n\n"
            f"Планировщик на ЗАВТРА ({(days.get(key) or {}).get('sheet', '')}):\n{_fmt_tasks(days.get(key))}\n\n"
            f"Вопросы владелицы без ответа:\n{q_txt}\n\n"
            f"Задачи через бота сегодня: {day_stats_text(cid, today)}\n\nПереписка за 2 дня:\n{chat_txt}")
    raw = await ask_claude(system=FOCUS_SYSTEM.format(owner=owner, other=other),
                           messages=[{"role": "user", "content": user}])
    data = parse_json(raw)
    extra = [str(f).strip() for f in (data.get("extra") or data.get("focuses") or []) if str(f).strip()]
    focuses = list(base)  # только фокусы владелицы — бот ничего сам не добавляет
    step = str(data.get("skill_step") or "").strip()
    focuses.append(f"🎓 Навык недели: {skill}" + (f" — сегодня: {step}" if step else ""))
    if not focuses:
        raise RuntimeError("Нет фокусов на этот день: " + raw[:200])
    draft = {"chat_id": cid, "key": key, "label": label, "title": other, "status": "draft",
             "analysis": [str(a) for a in data.get("analysis", [])][:6], "focuses": focuses,
             "sheet": (days.get(key) or {}).get("sheet", "")}
    kv_set(f"focus:{cid}:{key}", draft)
    if send:
        await notify_owner(bot, chat, focus_text_owner(draft), focus_markup(key, cid))
    return draft


async def send_focus(bot: Bot, chat, draft) -> bool:
    text = focus_text_staff(draft)
    cid = chat["chat_id"]
    try:
        sent = await bot.send_message(cid, text, business_connection_id=chat["conn_id"])
        store_msg(cid, sent.message_id, "bot", "bot", text, now())
        return True
    except Exception as e:
        log.warning("Фокусы через ваш аккаунт не отправлены: %s", e)
    try:
        await bot.send_message(cid, f"{text}\n\n(от {owner_name_for(chat)})")
        return True
    except Exception as e:
        log.warning("Фокусы через чат бота не отправлены: %s", e)
    await notify_owner(bot, chat, "Не получилось отправить фокусы — Telegram не даёт боту написать первым "
                                  "(в чате не было переписки больше суток). Перешлите сами:\n\n" + text)
    return False


def next_work_day(dt):
    from datetime import timedelta
    n = dt + timedelta(days=1)
    return n if (n.weekday() not in DAYS_OFF and n.weekday() in WEEKDAY_SHEETS) else None


async def focus_tick(bot: Bot):
    return  # заменено вечерним планом на утверждение (plan_review)
    if not FOCUS_ENABLED or is_paused():
        return
    nowm = datetime.now(TZ)
    today = nowm.strftime("%Y-%m-%d")
    for chat in q("SELECT * FROM chats WHERE conn_id IS NOT NULL"):
        cid = chat["chat_id"]
        # вечер: подготовить фокусы на завтра
        tomorrow = next_work_day(nowm)
        if nowm.hour >= FOCUS_PREP_HOUR and tomorrow is not None:
            key = tomorrow.strftime("%Y-%m-%d")
            if not kv_get(f"focus:{cid}:{key}") and not kv_get(f"focus_try:{cid}:{key}"):
                kv_set(f"focus_try:{cid}:{key}", 1)
                try:
                    await prepare_focus(bot, chat, key, today)
                except Exception as e:
                    log.exception("Фокусы не подготовлены: %s", e)
                    await notify_owner(bot, chat, f"Не получилось подготовить фокусы на завтра: {e}")
        # утро: отправить утверждённые
        if nowm.hour >= FOCUS_SEND_HOUR and nowm.weekday() not in DAYS_OFF:
            draft = kv_get(f"focus:{cid}:{today}")
            if draft and draft.get("status") == "approved" and kv_get(f"focus_sent:{cid}:{today}"):
                # утверждено после 10:00 — отправляем фокусы сразу
                await send_focus_list(bot, chat, force=True)
            elif draft and draft.get("status") == "draft" and not draft.get("nagged"):
                draft["nagged"] = 1
                kv_set(f"focus:{cid}:{today}", draft)
                await notify_owner(bot, chat, "Фокусы на сегодня не утверждены — отправить сейчас?",
                                   focus_markup(today, cid))



# ─────────── РАБОЧИЙ ФОРМАТ: ЗАДАЧИ ЧЕРЕЗ БОТА ───────────
INBOX_SYSTEM = """Ты помощник владелицы пиццерии. Она надиктовала поток мыслей для управляющей ({other}).
Преврати его в чёткие пункты. Каждый пункт — либо задача (task: что-то СДЕЛАТЬ), либо короткий вопрос-уточнение
(question: ответить СЛОВАМИ в 1–2 предложения — объяснить, уточнить, назвать дату/цифру/причину).
Сейчас {now} (МСК). Выходные управляющей: {off}.

Правила для задачи:
- text: что сделать, в повелительной форме, конкретно, до 90 символов;
- due: срок в формате "YYYY-MM-DD HH:MM" (МСК). Если срок не назван — ближайший рабочий день управляющей 20:00. "Сегодня" — сегодня, "к вечеру" — 20:00;
- done: как выглядит «готово», до 60 символов (например «фото графика в чат», «скрин из Додо ИС»);
- proof: true, если нужен фото/скрин/файл как доказательство.
Вопрос: text — вопрос до 150 символов, due и done пустые; about — если вопрос про одно из открытых поручений ниже,
его краткое название (до 40 символов), иначе пусто.
Открытые поручения управляющей (только для поля about, не создавай из них пунктов):
{open}
Для каждого пункта выбери day — день недели по теме (если владелица не назвала день или «срочно/завтра»):
- "Пн": ревизия, учёт, отчёты по складским остаткам, Пайрус, цели на неделю, планирование заказов, согласование оплат с Катей;
- "Вт": график работы, обучение персонала, задачи по персоналу, беседы с сотрудниками;
- "Чт": закрыть график, отчёты, ремонты, оборудование;
- "Пт": мелкие задачи, не подходящие к другим дням; заготовки по планшету; обучение команды работе по конвейеру; работа в системе; чек-лист работы; баланс нагрузки; проверка стажёров; оставшиеся счета Кате;
- "Сб": отчётность по персоналу, документы, медкнижки, патенты; работа в пики, решение проблем, работа в команде; планшет; загрузка команды в тихие часы (посуда, разморозка, заготовки, генералка ресторана и крыльца).
Если владелица сказала «срочно», «завтра», «на завтра», «сегодня» — day: "завтра" (это ближайшая смена управляющей). Если назвала конкретную дату — "YYYY-MM-DD". Слово «завтра» важнее темы дня. Если срок раньше дня по теме — бери более ранний день. Срок due ставь на этот день 20:00, если не назван другой.
reason — почему рекомендуешь этот день, до 60 символов (например «день документов и медкнижек», «вы сказали „срочно“»).
Убери эмоции, повторы и лишнее. Не придумывай задач, которых нет в тексте. Объединяй дубли.
Сначала определи тип сообщения (type):
- "tasks" — поручения/вопросы на конкретные дни;
- "knowledge" — владелица объясняет правило, стандарт, порядок работы, «как надо делать» на будущее (база знаний), без конкретных поручений;
- "both" — есть и правило, и конкретные поручения.
Для "knowledge" items — пустой список.
Ответь ТОЛЬКО JSON без ```: {{"type":"tasks"|"knowledge"|"both","items":[{{"kind":"task"|"question","text":"...","day":"Пн"|"Вт"|"Чт"|"Пт"|"Сб"|"завтра"|"YYYY-MM-DD","reason":"...","due":"...","done":"...","proof":true|false,"about":"..."}}]}}"""


def main_chat():
    return q1("SELECT * FROM chats WHERE conn_id IS NOT NULL ORDER BY (SELECT COUNT(*) FROM msgs WHERE msgs.chat_id=chats.chat_id) DESC LIMIT 1")


def fmt_due(due: str) -> str:
    if not due:
        return ""
    try:
        d = datetime.strptime(due, "%Y-%m-%d %H:%M")
        return f"{WD_SHORT[d.weekday()]} {d.strftime('%d.%m %H:%M')}"   # всегда день и дата: «сегодня» путало (МСК vs Панама)
    except Exception:
        return due


def task_line(t) -> str:
    if t["kind"] == "question":
        return f"❓ {t['text']}"
    if t["kind"] == "focus":
        return t["text"]
    if t["kind"] == "control":
        till = t["due"][8:10] + "." + t["due"][5:7] if t["due"] and len(t["due"]) >= 10 else "?"
        return f"👁 {t['text']} — каждый день до {till}" + (f" (готово: {t['done_def']})" if t["done_def"] else "")
    s = f"{t['text']} — до {fmt_due(t['due'])}" if t["due"] else t["text"]
    if t["done_def"]:
        s += f" (готово: {t['done_def']})"
    return s


def draft_markup(tid):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ В очередь", callback_data=f"td:ok:{tid}"),
        InlineKeyboardButton(text="✏️ Изменить", callback_data=f"td:ed:{tid}"),
        InlineKeyboardButton(text="🗑", callback_data=f"td:rm:{tid}")]])


async def inbox_process(bot: Bot, m: Message, text: str, replace_id: int | None = None, photo: str | None = None,
                        force_tasks: bool = False):
    if not replace_id and REM_RE.match(text or "") and not REM_NOT.match(text or ""):
        return await rem_create(m, text)
    chat = main_chat()
    if not chat:
        return await m.answer("Сначала подключите бота к чату через Telegram для бизнеса.")
    kv_set("inbox_urls", {"ts": now(), "urls": re.findall(r"https?://\S+", text or "")})   # ссылки не теряем
    off = ", ".join(WD_SHORT[d] for d in sorted(DAYS_OFF)) or "нет"
    opn = "\n".join(f"- {r['text']}" for r in q("""SELECT text FROM tasks2 WHERE kind IN ('task','focus')
                     AND status IN ('queued','approved','sent') ORDER BY id DESC LIMIT 40""")) or "нет"
    raw = await ask_claude(max_tokens=3000,
                           system=INBOX_SYSTEM.format(other=chat["title"], now=datetime.now(TZ).strftime("%A %d.%m.%Y %H:%M"),
                                                      off=off, open=opn),
                           messages=[{"role": "user", "content": text}])
    data = parse_json(raw)
    items = data.get("items", [])
    md = kv_get("inbox_mode") or {}
    picked = md.get("mode") if now() - md.get("ts", 0) < 1800 else None   # нажала ➕ Поручение / ❓ Вопрос — не спорим
    if not replace_id and not force_tasks and not picked and data.get("type") in ("knowledge", "both"):
        pid = now()
        kv_set(f"inbox_pending:{pid}", {"text": text, "items": items, "photo": photo})
        kb = [[InlineKeyboardButton(text="📋 Поручение Ольге", callback_data=f"ib:tk:{pid}"),
               InlineKeyboardButton(text="❓ Вопрос Ольге", callback_data=f"ib:ask:{pid}")],
              [InlineKeyboardButton(text="📚 В базу знаний", callback_data=f"ib:kb:{pid}"),
               InlineKeyboardButton(text="📚+📋 И туда, и туда", callback_data=f"ib:both:{pid}")]]
        return await m.answer("🤔 Похоже на правило для базы знаний — но выбирать вам. Что это?",
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=kb))
    if picked and not items:
        items = [{"text": re.sub(r"\s+", " ", text).strip()[:300], "kind": "question" if picked == "ask" else "task"}]
    await save_inbox_items(m, chat, items, photo, replace_id)


DAY_IDX = {"Пн": 0, "Вт": 1, "Ср": 2, "Чт": 3, "Пт": 4, "Сб": 5, "Вс": 6}
DAY_THEME = {0: "склад, учёт, заказы", 1: "персонал, обучение", 3: "график, отчёты, ремонты",
             4: "мелкие задачи, заготовки, конвейер", 5: "документы, пики, тихие часы"}


def urgent_day() -> str:
    """«Завтра/срочно» = ближайший рабочий день Ольги, на который ещё не ушли поручения (с учётом разницы Панама–МСК)."""
    now_m = datetime.now(TZ)
    today = now_m.strftime("%Y-%m-%d")
    if now_m.weekday() not in DAYS_OFF and now_m.hour < TASKS_HOUR:
        return today
    return next_workday()


def next_workday(from_dt=None):
    from datetime import timedelta
    d = (from_dt or datetime.now(TZ)) + timedelta(days=1)
    while d.weekday() in DAYS_OFF:
        d += timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def resolve_day(val: str) -> str:
    """«Пн»…«Сб» → ближайшая такая дата (не раньше завтра); «завтра» → следующий рабочий день; дата — как есть."""
    from datetime import timedelta
    val = (val or "").strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", val):
        return shift_workday(val) if val >= datetime.now(TZ).strftime("%Y-%m-%d") else next_workday()
    if val in DAY_IDX and DAY_IDX[val] not in DAYS_OFF:
        d = datetime.now(TZ) + timedelta(days=1)
        while d.weekday() != DAY_IDX[val]:
            d += timedelta(days=1)
        return d.strftime("%Y-%m-%d")
    if val.lower() in ("завтра", "срочно"):
        return urgent_day()
    return resolve_day("Пт")


def day_label(day: str) -> str:
    d = datetime.strptime(day, "%Y-%m-%d")
    th = DAY_THEME.get(d.weekday())
    return f"{WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}" + (f" ({th})" if th else "")


def day_markup(tid, day: str | None = None):
    cur = datetime.strptime(day, "%Y-%m-%d").weekday() if day else -1
    rows = []
    if day:
        rows.append([InlineKeyboardButton(text=f"✅ Да, {day_label(day).split(' (')[0]}", callback_data=f"dy:ok:{tid}")])
    rows.append([InlineKeyboardButton(text="⚡ Завтра", callback_data=f"dy:tm:{tid}")]
                + [InlineKeyboardButton(text=("✓ " if i == cur else "") + w, callback_data=f"dy:{i}:{tid}")
                   for w, i in DAY_IDX.items() if i not in DAYS_OFF])
    return InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data.regexp(r"^dy:(tm|ch|ok|\d):\d+$"))
async def on_day_button(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, act, tid = cb.data.split(":")
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(tid))
    if not t:
        return await cb.answer("Не найдено")
    if act == "ch":
        await cb.message.edit_reply_markup(reply_markup=day_markup(t["id"]))
        return await cb.answer()
    if act == "ok":
        await cb.message.edit_text(("📌 " if t["kind"] == "task" else "") + task_line(t)
                                   + (" 📷" if t["photo"] else "") + f"\n📅 {day_label(t['day'])} ✅")
        return await cb.answer("Принято")
    day = urgent_day() if act == "tm" else resolve_day(WD_SHORT[int(act)])
    due = day + " " + (t["due"][11:16] if t["due"] and len(t["due"]) >= 16 else "20:00")
    ex("UPDATE tasks2 SET day=?, due=?, link_id=NULL, link_text=NULL WHERE id=?", day, due, t["id"])
    asyncio.create_task(link_twins(cb.message, [t["id"]]))
    if plan_ok(day) and t["status"] == "queued":
        ex("UPDATE tasks2 SET status='approved' WHERE id=?", t["id"])
    t = q1("SELECT * FROM tasks2 WHERE id=?", t["id"])
    await cb.message.edit_text(("📌 " if t["kind"] == "task" else "") + task_line(t) + (" 📷" if t["photo"] else "")
                               + f"\n📅 {day_label(day)} (выбрано вручную)")
    await cb.answer("Перенесено")


async def save_inbox_items(m, chat, items, photo=None, replace_id=None):
    if not items:
        return await m.answer("Не нашёл в сообщении задач или вопросов.")
    if replace_id:
        ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", replace_id)
    md = kv_get("inbox_mode") or {}
    mode = md.get("mode") if now() - md.get("ts", 0) < 1800 else None
    if md:
        ex("DELETE FROM kv WHERE k='inbox_mode'")
    if not photo:  # фото без подписи, присланное за последние 10 минут
        pp = kv_get("pending_photos") or {}
        if pp.get("ids") and now() - pp.get("ts", 0) < 600:
            photo = "|".join(pp["ids"])
        ex("DELETE FROM kv WHERE k='pending_photos'")
    clar, photo_used, new_tasks = [], False, []
    for i, it in enumerate(items[:15]):
        kind = it.get("kind", "task") if it.get("kind") in ("task", "question") else "task"
        if mode == "ask":
            kind = "question"
        elif mode == "task":
            kind = "task"
        if kind == "question":  # короткий вопрос → очередь уточнений «пока Ольга на связи»
            cur = db.execute("""INSERT INTO tasks2(chat_id,kind,text,due,done_def,proof,status,created,photo,src_msg,about)
                                VALUES(?,'clarify',?,'','',0,'cq',?,?,?,?)""",
                             (chat["chat_id"], str(it.get("text", ""))[:200], now(),
                              photo if photo and not photo_used else None,
                              getattr(m, "message_id", None) if getattr(m, "from_user", None) and is_owner(m.from_user.id) else None,
                              str(it.get("about") or "")[:60]))
            db.commit()
            photo_used = photo_used or bool(photo)
            clar.append(q1("SELECT * FROM tasks2 WHERE id=?", cur.lastrowid))
            continue
        dup = open_task_like(str(it.get("text", "")))
        if dup:
            await m.answer(f"🔁 Такое поручение уже есть — не дублирую:\n«{dup['text']}» ({day_label(dup['day'] or '') if dup['day'] else 'в работе'})")
            continue
        day = urgent_day() if mode == "urgent" else resolve_day(str(it.get("day") or ""))
        due = it.get("due") or ""
        if not due.startswith(day):
            due = day + " " + (due[11:16] if len(due) >= 16 else "20:00")
        ttext = str(it.get("text", ""))[:100]
        iu = kv_get("inbox_urls") or {}
        urls = iu.get("urls") if now() - iu.get("ts", 0) < 900 else []
        if urls and "http" not in ttext:   # ссылку из сообщения владелицы — в текст поручения
            many = len(items) > 1
            if not many or "ссылк" in ttext.lower() or it is items[0]:
                ttext = re.sub(r"\s*\(?ссылка в сообщении\)?", "", ttext).strip() + " 🔗 " + " ".join(urls[:3])
        cur = db.execute("""INSERT INTO tasks2(chat_id,kind,text,due,done_def,proof,status,created,photo,src_msg,day)
                            VALUES(?,?,?,?,?,?,'queued',?,?,?,?)""",
                         (chat["chat_id"], kind, ttext, due, str(it.get("done") or "")[:60],
                          int(bool(it.get("proof"))), now(), photo if photo and not photo_used else None,
                          getattr(m, "message_id", None) if getattr(m, "from_user", None) and is_owner(m.from_user.id) else None,
                          day))
        db.commit()
        if plan_ok(day):  # план на этот день уже утверждён — срочная задача сразу в отправку
            ex("UPDATE tasks2 SET status='approved' WHERE id=?", cur.lastrowid)
        photo_used = photo_used or bool(photo)
        new_tasks.append(cur.lastrowid)
        t = q1("SELECT * FROM tasks2 WHERE id=?", cur.lastrowid)
        reason = str(it.get("reason") or "").strip()
        await m.answer(("📌 " if t["kind"] == "task" else "") + task_line(t) + (" 📷" if t["photo"] else "")
                       + f"\n💡 Рекомендую: {day_label(day).split(' (')[0]}" + (f" — {reason}" if reason else "")
                       + "\nИли выберите вручную:", reply_markup=day_markup(t["id"], day))
    if new_tasks:   # приоритет у поручения: из новостей такие задачи убираем
        for n in q("SELECT id FROM news WHERE status IN ('draft','approved')"):
            for g in news_strip_dups(n["id"]):
                await m.answer(f"🔁 Из новости убрала задачу — она теперь поручение: {g[:80]}")
    if new_tasks:
        asyncio.create_task(link_twins(m, new_tasks))
    if clar:
        allq = q("SELECT * FROM tasks2 WHERE kind='clarify' AND status IN ('cq','casked') ORDER BY id")
        await m.answer(f"❓ Добавлено в уточнения: {len(clar)}\n"
                       + "\n".join(f"• {c['text']}" + (f" (по поручению «{c['about']}»)" if c["about"] else "")
                                   + (" 📷" if c["photo"] else "") for c in clar)
                       + f"\n\nВсего в очереди: {len(allq)}. Ольга получит их по одному, когда будет на связи.")


@router.callback_query(F.data.regexp(r"^ib:(kb|tk|ask|both):\d+$"))
async def on_inbox_choice(cb: CallbackQuery, bot: Bot):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, action, pid = cb.data.split(":")
    p = kv_get(f"inbox_pending:{pid}")
    if not p:
        return await cb.answer("Уже обработано")
    ex("DELETE FROM kv WHERE k=?", f"inbox_pending:{pid}")
    await cb.message.edit_reply_markup(reply_markup=None)
    await cb.answer()
    chat = main_chat()
    if action in ("kb", "both"):
        cid, mid = (chat["chat_id"] if chat else 0), -now()
        store_msg(cid, mid, "owner", "Екатерина", p["text"], now())
        await cb.message.answer("📚 Добавляю в базу знаний…")
        await bz_extract(bot, cid, mid)
    if action in ("tk", "ask", "both"):
        kind = "question" if action == "ask" else "task"
        items = p["items"] or [{"text": re.sub(r"\s+", " ", p["text"]).strip()[:300], "kind": kind}]
        kv_set("inbox_mode", {"mode": "ask" if action == "ask" else "task", "ts": now()})
        await save_inbox_items(cb.message, chat, items, p.get("photo"))


@router.callback_query(F.data.regexp(r"^td:(ok|ed|rm|all):\d+$"))
async def on_draft_button(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, action, tid = cb.data.split(":")
    if action == "all":
        n = db.execute("UPDATE tasks2 SET status=CASE kind WHEN 'control' THEN 'active' ELSE 'queued' END "
                       "WHERE status='draft'").rowcount
        db.commit()
        await cb.message.edit_text(f"✅ В очереди: {n}. Уйдут Ольге в {TASKS_HOUR}:00 МСК одним списком.")
        return await cb.answer()
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(tid))
    if not t:
        return await cb.answer("Не найдено")
    if action == "ok":
        ex("UPDATE tasks2 SET status=? WHERE id=?", "active" if t["kind"] == "control" else "queued", t["id"])
        await cb.message.edit_text("✅ В очереди: " + task_line(t))
    elif action == "rm":
        ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", t["id"])
        await cb.message.edit_text("🗑 Удалено: " + task_line(t))
    else:
        kv_set("task_edit", t["id"])
        await cb.message.answer("Напишите, как должно быть (текст, срок, что считать готовым) — переделаю.")
    await cb.answer()


PLAN_HOUR = int(os.getenv("PLAN_HOUR", "4"))   # 04:00 МСК = 20:00 по Панаме


def plan_target():
    """Дата плана: сегодня (если ещё до 10:00 и рабочий день) или следующий рабочий день."""
    from datetime import timedelta
    d = datetime.now(TZ)
    if d.hour >= FOCUS_SEND_HOUR or d.weekday() in DAYS_OFF:
        d += timedelta(days=1)
        while d.weekday() in DAYS_OFF:
            d += timedelta(days=1)
    return d


def _fnorm(t: str) -> str:
    return re.sub(r"[^a-zа-яё0-9 ]", "", (t or "").lower().replace("ё", "е")).strip()[:45]


FOCUS_CARRY = os.getenv("FOCUS_CARRY", "0") == "1"   # по решению владелицы фокусы на следующий день НЕ переносим


def carried_focus(key: str, merge: bool = False):
    """Невыполненные фокусы прошлых дней, БЕЗ навыка недели и без тех, что и так есть в фокусах дня key.
    merge=True — такие дубли закрываем (status='merged'), чтобы не висели."""
    chat = main_chat()
    draft = kv_get(f"focus:{chat['chat_id']}:{key}") if chat else None
    today_n = {_fnorm(f) for f in (draft or {}).get("focuses", [])}
    out = []
    for t in q("SELECT * FROM tasks2 WHERE kind='focus' AND status='sent' AND (sent_date IS NULL OR sent_date<?) ORDER BY id", key):
        n = _fnorm(t["text"])
        if not FOCUS_CARRY and "навык недели" not in (t["text"] or "").lower():
            if merge:   # не переносим: невыполненный фокус остаётся невыполненным в своём дне (видно в итоге дня)
                ex("UPDATE tasks2 SET status='missed' WHERE id=?", t["id"])
            continue
        if "навык недели" in (t["text"] or "").lower() or n in today_n:
            if merge:
                ex("UPDATE tasks2 SET status='merged' WHERE id=?", t["id"])
            continue
        out.append(t)
    return out


CL_UID = 100000   # пункты чек-листов задач нумеруем 100000+id задачи: в бизнес-чате Telegram не говорит, какой чек-лист


def cl_task(cid: int, cl_id: int, item_id: int):
    """Задача по пункту чек-листа: сначала по последней отправке, иначе — по карте этого сообщения."""
    t = q1("SELECT * FROM tasks2 WHERE chat_id=? AND cl_msg_id=? AND cl_task_id=?", cid, cl_id, item_id)
    if t:
        return t
    ids = kv_get(f"cl_map:{cl_id}") or []
    if 1 <= item_id <= len(ids):
        return q1("SELECT * FROM tasks2 WHERE id=?", ids[item_id - 1])
    return None


def plan_ok(date: str) -> bool:
    return (kv_get(f"plan:{date}") or {}).get("status") == "approved"


def plan_text(d) -> str:
    """План Ольги на день: фокусы, поручения, вопросы, новости, переносы — с номерами для /edit и /del."""
    key = d.strftime("%Y-%m-%d")
    chat = main_chat()
    num, out, n = {}, [], 0

    def add(kind, ident, line):
        nonlocal n
        n += 1
        num[n] = [kind, ident]
        out.append(f"{n}. {line}")

    st = (kv_get(f"plan:{key}") or {}).get("status")
    out.append(f"📝 План для Ольги на {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}"
               + (" — ✅ утверждён" if st == "approved" else " — ждёт утверждения"))
    draft = kv_get(f"focus:{chat['chat_id']}:{key}") if chat else None
    if draft:
        out.append("\n🎯 Фокусы (10:00):")
        for i, f in enumerate(draft["focuses"]):
            add("f", i, f)
    for t in carried_focus(key):
        add("t", t["id"], f"🔁 {t['text']} (не сделан, переносится)")
    rows = q("""SELECT * FROM tasks2 WHERE status IN ('queued','approved') AND kind IN ('task','question')
                AND (day IS NULL OR day<=?) ORDER BY kind, id""", key)
    carried = q("SELECT * FROM tasks2 WHERE status='sent' AND kind IN ('task','question') ORDER BY sent_date, id")
    if rows:
        out.append(f"\n📋 Поручения ({TASKS_HOUR}:00):")
        for t in rows:
            add("t", t["id"], task_line(t) + (" 📷" if t["photo"] else "")
                + (f" 🔗 «{t['link_text'][:40]}»" if t["link_id"] else ""))
    if carried:
        out.append("\n🔁 Остатки прошлых дней (11:00):")
        for t in carried:
            add("t", t["id"], f"{task_line(t)} [с {t['sent_date'][8:10]}.{t['sent_date'][5:7]}]")
    future = q("""SELECT * FROM tasks2 WHERE status IN ('queued','approved') AND kind IN ('task','question')
                  AND day>? ORDER BY day, id""", key)
    if future:
        out.append("\n📆 На неделю (уйдут в свой день):")
        for t in future:
            add("t", t["id"], f"{day_label(t['day']).split(' (')[0]}: {t['text']}")
    news = q("SELECT * FROM news WHERE status IN ('queued','approved') ORDER BY id")
    if news:
        out.append("\n📰 Новости Codo (15:00):")
        for nw in news:
            tasks = json.loads(nw["tasks"] or "[]")
            add("n", nw["id"], nw["title"] + (" — " + "; ".join(x["text"] for x in tasks[:3]) if tasks else ""))
    if d.weekday() == 0:
        out.append(f"\n🎓 Навык на неделю: {current_skill(d)}\nЗаменить — /skill и свой навык.")
    kv_set("queue_map", num)
    kv_set("queue_date", key)
    kv_set("plan_shown", now())
    out.append("\n✅ Утвердить: /ok или напишите «утверждаю»\n"
               "✏️ Править можно обычным текстом: «убери 5 и 6, в 3 срок до 15:00»\n"
               "(или командами /edit 3 текст, /del 3)")
    return "\n".join(out)


def plan_parts(d) -> list:
    """План по частям: заголовок+фокусы, поручения, новости, контроль, подсказка — отдельными сообщениями."""
    parts = re.split(r"\n(?=\n(?:📋|📰|👁|✅))", plan_text(d))
    return [p.strip() for p in parts if p.strip()]


async def send_plan(send, d, prefix: str = "", photos_bot: Bot | None = None, photos_to: int | None = None):
    """send — корутина-функция отправки текста (m.answer или lambda для bot.send_message)."""
    parts = plan_parts(d)
    if prefix:
        await send(prefix)
    chunks = []
    for p in parts:   # длинный блок (новости) — режем по строкам, а не обрезаем: иначе пропадал хвост с «/ok»
        while len(p) > 3900:
            cut = p.rfind("\n", 0, 3900)
            cut = cut if cut > 1000 else 3900
            chunks.append((p[:cut], False))
            p = p[cut:].lstrip("\n")
        chunks.append((p, p.startswith("📋")))
    for i, (p, ph) in enumerate(chunks):
        last = i == len(chunks) - 1
        try:
            await send(p, reply_markup=plan_kb()) if last else await send(p)
        except TypeError:
            await send(p)
        if ph and photos_bot and photos_to:
            await plan_photos(photos_bot, photos_to)


def plan_kb():
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Утвердить", callback_data="pl:ok"),
        InlineKeyboardButton(text="✏️ Как править", callback_data="pl:help"),
        InlineKeyboardButton(text="👁 Как увидит Ольга", callback_data="pl:pv")]])


@router.callback_query(F.data.regexp(r"^pl:(ok|help|pv)$"))
async def on_plan_btn(cb: CallbackQuery, bot: Bot):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    act = cb.data[3:]
    await cb.answer()
    if act == "ok":
        chat = main_chat()
        key = kv_get("queue_date") or plan_target().strftime("%Y-%m-%d")
        return await cb.message.answer(await approve_plan(bot, chat, key))
    if act == "pv":
        return await show_preview(cb.message, bot)
    kv_set("plan_shown", now())
    await cb.message.answer("✏️ Напишите правку одним сообщением, номера — из плана:\n"
                            "• «убери 3» · «2 замени на: …» · «7 срок пятница»\n"
                            "• «9 в фокусы» · «добавь фокус: …»\n"
                            "Можно несколько сразу или голосом. Потом — ✅ Утвердить.")


async def plan_photos(bot: Bot, chat_id_owner: int):
    num = {int(k): v for k, v in (kv_get("queue_map") or {}).items()}
    for n, (kind, ident) in sorted(num.items()):
        if kind == "t":
            t = q1("SELECT * FROM tasks2 WHERE id=?", ident)
            if t and t["photo"]:
                try:
                    await send_with_photos(bot, chat_id_owner, photo_list(t["photo"]), f"К пункту {n}: {t['text']}")
                except Exception as e:
                    log.warning("Фото плана: %s", e)


async def items_to_plan(chat, key: str, items=None) -> int:
    """Просьбы из переписки без ответа (💬) не висят в списке — становятся поручениями в плане на день key
    и дальше переносятся каждый день, пока Ольга не закроет."""
    if items is None:
        items = q("""SELECT * FROM items WHERE chat_id=? AND status IN ('open','moved') AND asked_ts<?
                     ORDER BY asked_ts""", chat["chat_id"], now() - 3 * 3600)
    n = 0
    for it in items:
        dup = open_task_like(it["question"])
        if dup:
            ex("UPDATE items SET status='tasked', closed_ts=? WHERE id=?", now(), it["id"])
            continue
        await item_to_task(it["id"], key)
        n += 1
    if n:
        log.info("Из переписки в план %s: %s", key, n)
    return n


async def plan_review(bot: Bot, chat, d=None):
    """Собирает план на день и присылает владелице на утверждение."""
    d = d or plan_target()
    key = d.strftime("%Y-%m-%d")
    if not kv_get(f"plan:{key}"):
        kv_set(f"plan:{key}", {"status": "draft"})
    if not kv_get(f"focus:{chat['chat_id']}:{key}"):
        from datetime import timedelta
        try:
            await prepare_focus(bot, chat, key, (d - timedelta(days=1)).strftime("%Y-%m-%d"), send=False)
        except Exception as e:
            log.warning("Фокусы для плана: %s", e)
            await api_error_notify(bot, chat, e)
    draft = kv_get(f"focus:{chat['chat_id']}:{key}")
    prefix = ("🌙 Анализ дня:\n" + "\n".join(f"• {a}" for a in draft["analysis"])) if draft and draft.get("analysis") else ""
    for t in owner_targets(chat):
        try:
            await send_plan(lambda x, _t=t, **kw: bot.send_message(_t, x, **kw), d, prefix, photos_bot=bot, photos_to=t)
        except Exception as e:
            log.warning("План не отправлен: %s", e)


async def plan_nag(bot: Bot, chat, today: str):
    """10:00 МСК: план не утверждён — утверждаем сами и отправляем то, что есть."""
    if not plan_ok(today):
        await notify_owner(bot, chat, await approve_plan(bot, chat, today, auto=True))


@router.message(owner_only, Command("plan", "queue"))
async def cmd_plan(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    chat = main_chat()
    if not chat:
        return await m.answer("Нет подключённого чата.")
    await plan_review(bot, chat)


@router.message(owner_only, Command("focus", "tasks"))
async def cmd_section(m: Message, command: CommandObject, bot: Bot):
    """/focus — только фокусы, /tasks — только поручения и вопросы."""
    if not is_owner(m.from_user.id):
        return
    chat = main_chat()
    d = plan_target()
    key = d.strftime("%Y-%m-%d")
    if command.command == "focus" and not kv_get(f"focus:{chat['chat_id']}:{key}"):
        from datetime import timedelta
        await m.answer("Готовлю фокусы…")
        await prepare_focus(bot, chat, key, (d - timedelta(days=1)).strftime("%Y-%m-%d"), send=False)
    parts = plan_parts(d)
    want = "🎯" if command.command == "focus" else "📋"
    sel = [p for p in parts if ("🎯 Фокусы" in p if want == "🎯" else p.startswith("📋"))]
    await m.answer((sel[0] if sel else ("Фокусов пока нет." if want == "🎯" else "Поручений пока нет."))[:4000]
                   + "\n\nПравить: «убери 2», «в 3 срок до 15:00», «утверждаю».")
    if want == "📋":
        await plan_photos(bot, m.chat.id)


@router.message(owner_only, Command("ok"))
async def cmd_ok(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    chat = main_chat()
    key = kv_get("queue_date") or plan_target().strftime("%Y-%m-%d")
    await m.answer(await approve_plan(bot, chat, key))


async def approve_plan(bot: Bot, chat, key: str, auto: bool = False) -> str:
    """Утвердить план дня key (вручную /ok или автоматически, если владелица не успела)."""
    draft = kv_get(f"focus:{chat['chat_id']}:{key}")
    if draft and draft.get("status") in ("draft", "approved"):
        draft["status"] = "approved"
        kv_set(f"focus:{chat['chat_id']}:{key}", draft)
    db.execute("""UPDATE tasks2 SET status='approved' WHERE status IN ('queued','draft') AND kind IN ('task','question')
                  AND (day IS NULL OR day<=?)""", (key,))
    db.execute("UPDATE news SET status='approved' WHERE status IN ('queued','draft')")
    db.commit()
    nt = q1("SELECT COUNT(*) n FROM tasks2 WHERE status='approved' AND kind IN ('task','question')")["n"]
    nc = q1("SELECT COUNT(*) n FROM tasks2 WHERE status='sent' AND kind IN ('task','question')")["n"]
    nn = q1("SELECT COUNT(*) n FROM news WHERE status='approved'")["n"]
    nf = len(draft["focuses"]) if draft else 0
    ncf = len(carried_focus(key))
    kv_set(f"plan:{key}", {"status": "approved", "ts": now(), "auto": auto})
    d = datetime.strptime(key, "%Y-%m-%d")
    msg = (("🤖 Вы не утвердили план — отправляю Ольге как есть.\n" if auto else "")
           + f"✅ План на {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')} утверждён.\n"
           f"🎯 Фокусов: {nf}" + (f" + 🔁 {ncf} перенесён(о) с прошлых дней" if ncf else "")
           + f"\n📋 Поручений на день: {nt}\n🔁 Остатков поручений с прошлых дней: {nc}\n📰 Новостей: {nn}\n")
    nowm = datetime.now(TZ)
    sent = []
    if key == nowm.strftime("%Y-%m-%d"):  # утвердили в течение дня — отправляем то, что уже должно было уйти
        if nowm.hour >= FOCUS_SEND_HOUR and await send_focus_list(bot, chat, force=True):
            sent.append("фокусы")
        if nowm.hour >= TASKS_HOUR and await send_tasks_list(bot, chat, force=True):
            sent.append("поручения")
    if sent:
        msg += "Отправлено Ольге сразу: " + ", ".join(sent) + "."
    else:
        msg += f"Ольге уйдёт: фокусы в {FOCUS_SEND_HOUR}:00, поручения в {TASKS_HOUR}:00, новости в 15:00 МСК."
        if key == nowm.strftime("%Y-%m-%d") and nowm.hour >= TASKS_HOUR:
            msg = msg.replace(f"Ольге уйдёт: фокусы в {FOCUS_SEND_HOUR}:00, поручения в {TASKS_HOUR}:00, новости в 15:00 МСК.",
                              "Сегодня уже всё отправлено ранее.")
    return msg


PLAN_EDIT_SYSTEM = """Владелица правит план управляющей обычным текстом. Вот план с номерами:
{plan}

Преврати её сообщение в операции. op: "del" (убрать пункт n), "edit" (заменить текст пункта n на text — полностью новый текст пункта,
с учётом её правки; формулируй как поручение управляющей в повелительной форме, сохраняя все её слова и детали:
«9 график утверждён, подработки внесены в карту» → «Утвердить график и внести все возможности подработки в карту возможностей»;
done — чем подтвердить выполнение, только если она сказала, иначе ""), "addf" (добавить фокус на этот день: text — «добавь в фокусы: …»),
"tofocus" (перенести поручение n в фокусы дня: «9 в фокусы», «это не задача, а фокус», «сделай 9 фокусом»;
text — формулировка фокуса, если она её дала, иначе ""),
"ok" (утвердить план целиком, если она пишет «утверждаю», «ок», «всё верно, отправляй»).
Если сообщение не про правку плана (новая задача, вопрос) — {{"ops":[]}}.
Ответь ТОЛЬКО JSON без ```: {{"ops":[{{"op":"del"|"edit"|"addf"|"tofocus"|"ok","n":номер,"text":"...","done":""}}]}}"""

PLAN_EDIT_HINT = re.compile(r"\b\d{1,2}\b|утвержда|всё верно|все верно|отправляй|убер|удали|исправ|замени|поменя|в фокус", re.I)


async def plan_edit_free(bot: Bot, m: Message) -> bool:
    """Правка плана обычным текстом: «убери 5 и 6, в 3 напиши …», «утверждаю»."""
    shown = kv_get("plan_shown") or 0
    fs = kv_get("focus_shown") or 0
    if fs > shown and now() - fs < 3 * 3600 and re.search(r"\d", m.text or ""):
        await focus_cfg_apply(m, m.text)   # последним открыт список «🎯 Фокусы» — номера оттуда
        return True
    if now() - shown > 12 * 3600 or not PLAN_EDIT_HINT.search(m.text or ""):
        return False
    key = kv_get("queue_date")
    plan = plan_text(datetime.strptime(key, "%Y-%m-%d"))
    raw = await ask_claude(max_tokens=1500, system=PLAN_EDIT_SYSTEM.format(plan=plan),
                           messages=[{"role": "user", "content": m.text}])
    ops = parse_json(raw).get("ops", [])
    if not ops:
        return False
    mp = {int(k): v for k, v in (kv_get("queue_map") or {}).items()}
    chat = main_chat()
    done, drop_f = [], []
    approve = False
    for o in ops:
        if o.get("op") == "ok":
            approve = True
            continue
        if o.get("op") == "addf" and o.get("text"):
            draft = kv_get(f"focus:{chat['chat_id']}:{key}") or {"status": "draft", "focuses": [], "analysis": []}
            draft["focuses"].insert(max(0, len(draft["focuses"]) - 1), str(o["text"])[:100])
            kv_set(f"focus:{chat['chat_id']}:{key}", draft)
            done.append(f"🎯 + {o['text'][:60]}")
            continue
        it = mp.get(int(o.get("n") or 0))
        if not it:
            continue
        kind, ident = it
        if o.get("op") == "tofocus" and kind not in ("f", "n"):
            t = q1("SELECT * FROM tasks2 WHERE id=?", ident)
            if t:
                ftxt = str(o.get("text") or t["text"])[:100]
                draft = kv_get(f"focus:{chat['chat_id']}:{key}") or {"status": "draft", "focuses": [], "analysis": []}
                draft["focuses"].insert(max(0, len(draft["focuses"]) - 1), ftxt)   # перед навыком недели
                kv_set(f"focus:{chat['chat_id']}:{key}", draft)
                ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", ident)
                done.append(f"🎯 {o.get('n')} → в фокусы: {ftxt[:70]}")
            continue
        if o.get("op") == "edit" and o.get("text"):
            text = str(o["text"])
            if kind == "f":
                draft = kv_get(f"focus:{chat['chat_id']}:{key}")
                draft["focuses"][ident] = text[:100]
                kv_set(f"focus:{chat['chat_id']}:{key}", draft)
            elif kind == "n":
                ex("UPDATE news SET summary=? WHERE id=?", text, ident)
            else:   # новый текст — старое «готово: …» больше не подходит
                ex("UPDATE tasks2 SET text=?, done_def=? WHERE id=?", text[:200], str(o.get("done") or "")[:120], ident)
            done.append(f"✏️ {o.get('n')}: {text[:80]}")
        elif o.get("op") == "del":
            if kind == "f":
                drop_f.append(ident)
            elif kind == "n":
                ex("UPDATE news SET status='skip' WHERE id=?", ident)
            else:
                t = q1("SELECT * FROM tasks2 WHERE id=?", ident)
                ex("UPDATE tasks2 SET status=? WHERE id=?", "finished" if t["kind"] == "control" else "cancelled", ident)
            done.append(f"🗑 {o.get('n')}")
    if drop_f:
        draft = kv_get(f"focus:{chat['chat_id']}:{key}")
        draft["focuses"] = [f for i, f in enumerate(draft["focuses"]) if i not in drop_f]
        kv_set(f"focus:{chat['chat_id']}:{key}", draft)
    if done:
        await send_plan(m.answer, datetime.strptime(key, "%Y-%m-%d"), "Готово:\n" + "\n".join(done))
    if approve:
        await cmd_ok(m, bot)
    return True


@router.message(owner_only, Command("edit"))
async def cmd_edit(m: Message, command: CommandObject):
    if not is_owner(m.from_user.id):
        return
    mt = re.match(r"\s*(\d+)\s+(.+)", command.args or "", re.S)
    if not mt:
        return await m.answer("Формат: /edit 3 новый текст")
    n, text = int(mt.group(1)), mt.group(2).strip()
    it = {int(k): v for k, v in (kv_get("queue_map") or {}).items()}.get(n)
    if not it:
        return await m.answer("Нет такого номера в последнем плане — отправьте /plan.")
    kind, ident = it
    chat = main_chat()
    key = kv_get("queue_date")
    if kind == "f":
        draft = kv_get(f"focus:{chat['chat_id']}:{key}")
        draft["focuses"][ident] = text[:100]
        kv_set(f"focus:{chat['chat_id']}:{key}", draft)
    elif kind == "n":
        ex("UPDATE news SET summary=? WHERE id=?", text, ident)
    else:
        ex("UPDATE tasks2 SET text=? WHERE id=?", text[:100], ident)
    await send_plan(m.answer, datetime.strptime(key, "%Y-%m-%d"), "✏️ Исправлено.")


@router.message(owner_only, Command("del"))
async def cmd_del(m: Message, command: CommandObject):
    if not is_owner(m.from_user.id):
        return
    nums = [int(x) for x in re.findall(r"\d+", command.args or "")]
    if not nums:
        return await m.answer("Укажите номер из плана: /del 3")
    mp = {int(k): v for k, v in (kv_get("queue_map") or {}).items()}
    chat = main_chat()
    key = kv_get("queue_date")
    done, drop_f = [], []
    for n in nums:
        it = mp.get(n)
        if not it:
            continue
        kind, ident = it
        if kind == "f":
            drop_f.append(ident)
        elif kind == "n":
            nw = q1("SELECT * FROM news WHERE id=?", ident)
            ex("UPDATE news SET status='skip' WHERE id=?", ident)
            done.append(f"📰 {nw['title']}")
        else:
            t = q1("SELECT * FROM tasks2 WHERE id=?", ident)
            ex("UPDATE tasks2 SET status=? WHERE id=?", "finished" if t["kind"] == "control" else "cancelled", ident)
            done.append(task_line(t))
    if drop_f:
        draft = kv_get(f"focus:{chat['chat_id']}:{key}")
        done += [f"🎯 {draft['focuses'][i]}" for i in drop_f]
        draft["focuses"] = [f for i, f in enumerate(draft["focuses"]) if i not in drop_f]
        kv_set(f"focus:{chat['chat_id']}:{key}", draft)
    await send_plan(m.answer, datetime.strptime(key, "%Y-%m-%d"),
                    "🗑 Убрано:\n" + "\n".join(f"• {x}" for x in done) if done else "Ничего не убрано.")


@router.message(owner_only, Command("skill"))
async def cmd_skill(m: Message, command: CommandObject):
    if not is_owner(m.from_user.id):
        return
    from datetime import timedelta
    text = (command.args or "").strip()
    d = datetime.now(TZ)
    if d.weekday() == 6:  # в воскресенье ставим на следующую неделю
        d += timedelta(days=1)
    if not text:
        return await m.answer(f"🎓 Навык недели: «{current_skill(d)}». Заменить: /skill текст")
    kv_set(f"skill:{week_key(d)}", text[:120])
    await m.answer(f"🎓 Навык недели с {week_key(d)[8:10]}.{week_key(d)[5:7]}: «{text[:120]}». Будет в фокусах каждый день.")


@router.message(owner_only, Command("send_now"))
async def cmd_send_now(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    chat = main_chat()
    n = await send_tasks_list(bot, chat, force=True)
    await m.answer(f"Отправлено задач: {n}." if n else "Нечего отправлять.")


TASKS_HOUR = int(os.getenv("TASKS_HOUR", "12"))        # поручения и вопросы владелицы
ANSWER_BY = os.getenv("ANSWER_BY", "15:00")             # до какого времени отвечать на вопросы


def one_task_buttons(t) -> InlineKeyboardMarkup:
    """Кнопки под одним поручением."""
    if t["status"] in ("done", "planned", "cancelled"):
        mark = {"done": "✅ Выполнено", "planned": "📋 Перенесено в чек-лист", "cancelled": "🗑 Снято"}[t["status"]]
        pdd = kv_get(f"pd_date:{t['id']}") if t["status"] == "planned" else None
        if pdd:
            dd = datetime.strptime(pdd, "%Y-%m-%d")
            mark = (f"📋 Перенесено на {WD_SHORT[dd.weekday()]} {dd.strftime('%d.%m')}" if t["sheet_id"]
                    else f"⏳ Ставлю на {WD_SHORT[dd.weekday()]} {dd.strftime('%d.%m')}…")
        return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=mark, callback_data=f"ot:x:{t['id']}")]])
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Выполнено", callback_data=f"ot:d:{t['id']}"),
        InlineKeyboardButton(text="📋 В чек-лист", callback_data=f"ot:p:{t['id']}"),
        InlineKeyboardButton(text="💬 Коммент", callback_data=f"ot:c:{t['id']}")]])


def task_buttons(tasks, common: bool = True) -> InlineKeyboardMarkup:
    """Под списком: для каждого номера — ✅ / 📋 в чек-лист / 💬, внизу — «Всё выполнено» и «Комментарий ко всем»."""
    rows = []
    for i, t in enumerate(tasks[:30], 1):
        if t["status"] in ("done", "planned", "cancelled"):
            mark = {"done": "✅", "planned": "📋", "cancelled": "🗑"}[t["status"]]
            pdd = kv_get(f"pd_date:{t['id']}") if t["status"] == "planned" else None
            if pdd:
                mark = "📋 " + datetime.strptime(pdd, "%Y-%m-%d").strftime("%d.%m")
            rows.append([InlineKeyboardButton(text=f"{i}. {mark} {t['text'][:40]}", callback_data=f"ot:x:{t['id']}")])
        else:
            rows.append([InlineKeyboardButton(text=f"✅ {i}", callback_data=f"ot:d:{t['id']}"),
                         InlineKeyboardButton(text=f"📋 {i} в чек-лист", callback_data=f"ot:p:{t['id']}"),
                         InlineKeyboardButton(text=f"💬 {i}", callback_data=f"ot:c:{t['id']}")])
    if common and any(t["status"] not in ("done", "planned", "cancelled") for t in tasks):
        rows.append([InlineKeyboardButton(text="✅ Всё выполнено", callback_data="ol:all:0"),
                     InlineKeyboardButton(text="💬 Комментарий ко всем", callback_data="ol:com:0")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data.regexp(r"^ol:(all|com):0$"))
async def on_olga_list(cb: CallbackQuery, bot: Bot):
    ids = kv_get(f"cl_tasks:{cb.message.message_id}") or []
    rows = [r for r in (q1("SELECT * FROM tasks2 WHERE id=?", i) for i in ids) if r]
    if not rows:
        return await cb.answer("Список не найден")
    chat = q1("SELECT * FROM chats WHERE chat_id=?", rows[0]["chat_id"])
    if cb.from_user.id != chat["chat_id"] and not is_owner(cb.from_user.id):
        return await cb.answer()
    open_ = [r for r in rows if r["status"] not in ("done", "planned", "cancelled")]
    if cb.data.startswith("ol:all"):
        for r in open_:
            ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), r["id"])
            await sheet_done(r)
        await cb.answer("✅ Всё отмечено выполненным")
        await notify_day(bot, chat, kind='skip', text=f"✅ {chat['title']} отметила всё выполненным ({len(open_)}):\n"
                           + "\n".join(f"• {r['text']}" for r in open_))
        if not is_owner(cb.from_user.id):
            asyncio.create_task(olga_active(bot, chat))
        try:
            await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=chat["chat_id"],
                                                message_id=cb.message.message_id, reply_markup=task_buttons(
                                                    [q1("SELECT * FROM tasks2 WHERE id=?", i) for i in ids]))
        except Exception as e:
            log.warning("Кнопки списка: %s", e)
    else:
        kv_set(f"comment_wait:{chat['chat_id']}", {"ids": [r["id"] for r in open_], "ts": now()})
        await cb.answer()
        await _to_olga(bot, chat, "💬 Напишите один комментарий по всему списку следующим сообщением.")


async def focus_fill_19(bot: Bot, chat, today: str):
    """19:00 МСК: фокусы дня без отметки — просим отметить, списком-чек-листом (галочки засчитываются)."""
    rows = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=? AND status='sent' ORDER BY id""",
             chat["chat_id"], today)
    rows = [r for r in rows if "навык недели" not in (r["text"] or "").lower()]
    if not rows:
        return
    await _to_olga(bot, chat, "🎯 Заполни, пожалуйста, свои фокусы — отметь галочками, что сделано сегодня.\n"
                              "Если что-то не сделано — коротко напиши в чат причину и когда сделаешь.")
    await _send_checklist(bot, chat, f"🎯 Не отмечено ({len(rows)}):", rows, today)
    day_note(f"🎯 19:00: Ольге напомнили отметить фокусы — не было отметок: {len(rows)}")


async def _send_checklist(bot: Bot, chat, title: str, tasks, today: str, buttons: bool = False) -> int:
    from aiogram.types import InputChecklist, InputChecklistTask
    cid = chat["chat_id"]
    items = []
    for i, t in enumerate(tasks[:30], 1):
        line = task_line(t)
        if t["status"] == "sent":
            line = "🔁 " + line
        items.append(InputChecklistTask(id=CL_UID + t["id"], text=line[:100]))   # уникальный id → галочка точно найдёт задачу
    kw = {"reply_markup": task_buttons(tasks)} if buttons else {}
    try:
        msg = await bot.send_checklist(business_connection_id=chat["conn_id"], chat_id=cid,
                                       checklist=InputChecklist(title=title, tasks=items, others_can_mark_tasks_as_done=True), **kw)
    except Exception as e:
        if not kw:
            raise
        log.warning("Кнопки к чек-листу не приняты (%s) — отправляю без кнопок", e)
        msg = await bot.send_checklist(business_connection_id=chat["conn_id"], chat_id=cid,
                                       checklist=InputChecklist(title=title, tasks=items, others_can_mark_tasks_as_done=True))
    for i, t in enumerate(tasks[:30], 1):
        carries = t["carries"] + (1 if t["status"] == "sent" else 0)
        ex("UPDATE tasks2 SET status='sent', sent_date=?, cl_msg_id=?, cl_task_id=?, carries=? WHERE id=?",
           today, msg.message_id, CL_UID + t["id"], carries, t["id"])
        if t["kind"] == "task" and not buttons and not t["sheet_id"] and SHEET_URL:
            sid = "tg:" + str(uuid.uuid4())
            if await sheet_call({"action": "add", "id": sid, "date": today, "text": task_line(t)[:450]}):
                ex("UPDATE tasks2 SET sheet_id=? WHERE id=?", sid, t["id"])
    kv_set(f"cl_map:{msg.message_id}", [t["id"] for t in tasks[:30]])
    if buttons:
        kv_set(f"cl_tasks:{msg.message_id}", [t["id"] for t in tasks[:30]])
    store_msg(cid, msg.message_id, "bot", "bot", title + "\n" + "\n".join(x.text for x in items), now())
    return len(items)



# «💭 Мысль дня» — идеи книг своими словами (не цитаты), каждый день новая, по кругу
IDEAS = [   # (автор, метки проблем, мысль своими словами)
    ("Трейси", "focus,low", "Всё успеть невозможно — и это нормально. Сделай первым одно самое важное дело, и день уже удался."),
    ("Трейси", "focus,carry", "Самая неприятная задача утром весит меньше, чем весь день мыслей о ней. Начни с неё."),
    ("Трейси", "carry", "Большое дело пугает, а маленький шаг — нет. Отрежь от задачи кусочек на 15 минут и начни."),
    ("Аллен", "ctl,plan", "Голова — для решений, а не для хранения дел. Записала — и можно не держать в памяти."),
    ("Аллен", "ctl,slow", "Если дело занимает меньше двух минут — сделай сразу. Откладывать дольше, чем выполнить."),
    ("Аллен", "carry", "У каждой задачи должен быть следующий конкретный шаг. «Разобраться с поставщиком» — туман, «позвонить в 11:00» — план."),
    ("Ньюпорт", "focus,low", "Час без телефона и отвлечений даёт больше, чем полдня урывками. Защити время для главного."),
    ("Ньюпорт", "ctl,carry", "Вечером закрой день: всё сделанное отметь, остальное перенеси на конкретный день. Утром начнёшь спокойно."),
    ("Кови", "focus,plan", "Срочное кричит громче, но важное меняет результат. Найди сегодня полчаса для важного, пока ничего не горит."),
    ("Кови", "plan", "Можно сколько угодно быстро бежать — важно, чтобы лестница стояла у нужной стены. Сначала цель, потом скорость."),
    ("Кови", "low,carry", "Не всё нужно делать самой. Чёткое поручение менеджеру со сроком и проверкой — тоже управление."),
    ("Архангельский", "low,plan", "Планируй не всё подряд, а 3–5 главных дел. Остальное — по возможности."),
    ("Архангельский", "plan", "Отдых — часть работы. Пять минут перерыва между делами возвращают силы на следующее."),
    ("Архангельский", "carry", "Если задача переносится третий день — её надо либо разбить, либо поручить, либо честно убрать."),
    ("Дорофеев", "carry,low", "Откладываем не из-за лени, а когда непонятно, что именно делать. Сформулируй действие глаголом — и станет легче."),
    ("Дорофеев", "focus", "Силы к вечеру заканчиваются у всех. Сложное — утром, рутину — после обеда."),
    ("Дорофеев", "low", "Не ругай себя за несделанное — лучше спроси: какой самый маленький шаг я могу сделать прямо сейчас?"),
    ("Чирилло", "focus,carry", "25 минут на одно дело без отвлечений, 5 минут отдыха. Так даже неприятное делается быстро."),
    ("Аллен", "ctl", "Сделала — отметь сразу. Галочка в моменте честнее и легче, чем вспоминать вечером."),
]


def _prev_workday(d):
    from datetime import timedelta
    d = d - timedelta(days=1)
    while d.weekday() in DAYS_OFF:
        d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def olga_problem(cid, day=None) -> tuple:
    """Что вчера (или в day) пошло не так (без ИИ): метки проблем + короткое объяснение."""
    y = day or _prev_workday(datetime.now(TZ))
    tags, why = [], []
    fx = [f for f in q("SELECT status, text FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=? "
                       "AND status NOT IN ('merged','cancelled')", cid, y) if "навык недели" not in (f["text"] or "").lower()]
    if fx:
        nd = sum(1 for f in fx if f["status"] != "done")
        if nd:
            tags.append("focus")
            why.append(f"вчера не закрыто фокусов: {nd} из {len(fx)}")
    car = q1("SELECT COUNT(*) n, MAX(carries) m FROM tasks2 WHERE chat_id=? AND status='sent' AND carries>=2 "
             "AND kind IN ('task','question')", cid)
    if car["n"]:
        tags.append("carry")
        why.append(f"{car['n']} задач переносятся 2+ раза (дольше всех — {car['m']} дн.)")
    ctl = q1("SELECT COUNT(*) n FROM ctl2_log WHERE day=? AND status IN ('asked','reminded','late')", y)["n"]
    if ctl:
        tags.append("ctl")
        why.append(f"вчера без своевременного «Сделано» по контролю: {ctl}")
    rows = q("SELECT status FROM tasks2 WHERE chat_id=? AND sent_date=? AND kind IN ('task','question')", cid, y)
    if rows:
        pct = round(100 * sum(1 for r in rows if r["status"] == "done") / len(rows))
        if pct < 50:
            tags.append("low")
            why.append(f"вчера выполнено поручений {pct}%")
    return tags, why


def idea_of_day(cid=None) -> str:
    return ""   # утром без мыслей дня, цитат, книг и «над чем поработать» — меньше давления


def _idea_of_day_old(cid=None) -> str:
    tags, why = olga_problem(cid) if cid else ([], [])
    used = kv_get("idea_used") or []
    pool = [i for i, x in enumerate(IDEAS) if (not tags or set(x[1].split(",")) & set(tags[:1] or tags))]
    pool = pool or list(range(len(IDEAS)))
    fresh = [i for i in pool if i not in used] or pool
    i = fresh[0]
    kv_set("idea_used", (used + [i])[-12:])
    who, _, txt = IDEAS[i]
    head = ("🔎 Над чем поработать: " + "; ".join(why[:2]) + ".\n") if why else ""
    # 💪 мотивация + 🎧 книга в дорогу (по кругу, под её проблему)
    j = (kv_get("motiv_idx") or 0)
    kv_set("motiv_idx", j + 1)
    qt, qa, qs = QUOTES[j % len(QUOTES)]
    motiv = f"«{qt}»\n— {qa}, {qs}"
    want = set(tags) or {"plan"}
    bk = [x for x in BOOKS if want & set(x["tags"].split(","))] or BOOKS
    b_ = bk[j % len(bk)]
    from urllib.parse import quote
    listen = "https://www.litres.ru/search/?q=" + quote(b_["title"].split("«")[1].split("»")[0] if "«" in b_["title"] else b_["title"])
    return head.strip()   # цитаты, книги и «мысль дня» выключены — только коротко, над чем поработать



# 💬 Цитата дня: классики (тексты в общественном достоянии), перевод/пересказ на русский. 63 шт. — ~2,5 месяца без повторов.
QUOTES = [
    ("Пока мы откладываем, жизнь проходит.", "Сенека", "Нравственные письма к Луцилию, I"),
    ("Не потому, что трудно, мы не решаемся, а потому трудно, что не решаемся.", "Сенека", "Нравственные письма к Луцилию, CIV"),
    ("Если не знаешь, к какой пристани держишь путь, ни один ветер не будет попутным.", "Сенека", "Нравственные письма к Луцилию, LXXI"),
    ("Мы чаще страдаем в воображении, чем в действительности.", "Сенека", "Нравственные письма к Луцилию, XIII"),
    ("Где бы ни был человек, там есть место для доброго дела.", "Сенека", "О блаженной жизни, 24"),
    ("Не потому мы мало живём, что мало времени нам дано, а потому, что много его теряем.", "Сенека", "О скоротечности жизни, 1"),
    ("Считай каждый день отдельной жизнью.", "Сенека", "Нравственные письма к Луцилию, CI"),
    ("Кто везде — тот нигде.", "Сенека", "Нравственные письма к Луцилию, II"),
    ("Лучшее лекарство от гнева — отсрочка.", "Сенека", "О гневе, II.29"),
    ("Учиться нужно до тех пор, пока чего-то не знаешь, — а значит, всю жизнь.", "Сенека", "Нравственные письма к Луцилию, LXXVI"),
    ("Препятствие на пути становится самим путём.", "Марк Аврелий", "Размышления, V.20"),
    ("Делай каждое дело так, будто оно последнее в твоей жизни: спокойно и всерьёз.", "Марк Аврелий", "Размышления, II.5"),
    ("Наша жизнь — это то, что делают из неё наши мысли.", "Марк Аврелий", "Размышления, IV.3"),
    ("Утром, когда не хочется вставать, скажи себе: я поднимаюсь, чтобы делать дело человека.", "Марк Аврелий", "Размышления, V.1"),
    ("Лучший способ ответить обидчику — не стать на него похожим.", "Марк Аврелий", "Размышления, VI.6"),
    ("Если что-то по силам человеку, считай, что оно по силам и тебе.", "Марк Аврелий", "Размышления, VI.19"),
    ("Нигде человек не находит покоя надёжнее, чем в собственной душе.", "Марк Аврелий", "Размышления, IV.3"),
    ("Сколько времени выигрывает тот, кто не оглядывается на чужие слова и дела, а смотрит за своими.", "Марк Аврелий", "Размышления, IV.18"),
    ("Не живи так, будто впереди у тебя десять тысяч лет.", "Марк Аврелий", "Размышления, IV.17"),
    ("Людей тревожат не сами вещи, а их мнение о вещах.", "Эпиктет", "Энхиридион, 5"),
    ("Одно зависит от нас, другое — нет. Займись тем, что зависит.", "Эпиктет", "Энхиридион, 1"),
    ("Сначала реши, кем ты хочешь быть, а потом делай то, что для этого нужно.", "Эпиктет", "Беседы, III.23"),
    ("Ничто великое не появляется сразу — даже виноград или смоква.", "Эпиктет", "Беседы, I.15"),
    ("Не свободен тот, кто не владеет собой.", "Эпиктет", "Фрагменты"),
    ("Учиться и вовремя повторять выученное — разве это не радость?", "Конфуций", "Лунь юй, 1.1"),
    ("Благородный человек требует с себя, низкий — с других.", "Конфуций", "Лунь юй, 15.21"),
    ("Ошибиться и не исправить — вот это и есть настоящая ошибка.", "Конфуций", "Лунь юй, 15.30"),
    ("Видя достойного человека, думай о том, как сравняться с ним.", "Конфуций", "Лунь юй, 4.17"),
    ("Путь в тысячу ли начинается с первого шага.", "Лао-цзы", "Дао дэ цзин, 64"),
    ("Трудное начинается с лёгкого, великое — с малого.", "Лао-цзы", "Дао дэ цзин, 63"),
    ("Знающий других — умён, знающий себя — мудр.", "Лао-цзы", "Дао дэ цзин, 33"),
    ("Кто знает меру — тот богат.", "Лао-цзы", "Дао дэ цзин, 33"),
    ("Большое дерево вырастает из крошечного ростка.", "Лао-цзы", "Дао дэ цзин, 64"),
    ("Одна ласточка весны не делает — и один день не делает человека.", "Аристотель", "Никомахова этика, I.7"),
    ("Хорошими мы становимся, делая хорошее: навык рождается из повторения.", "Аристотель", "Никомахова этика, II.1"),
    ("Жизнь без размышления о ней не стоит того, чтобы её прожить.", "Сократ (в передаче Платона)", "Апология Сократа, 38a"),
    ("Характер человека — его судьба.", "Гераклит", "Фрагменты, 119"),
    ("Ум — не сосуд, который надо наполнить, а огонь, который надо зажечь.", "Плутарх", "О том, как слушать, 18"),
    ("Плох тот план, который нельзя изменить.", "Публилий Сир", "Сентенции"),
    ("Начал — значит, наполовину сделал. Решись — и начни.", "Гораций", "Послания, I.2"),
    ("Капля точит камень не силой, а частым падением.", "Овидий", "Послания с Понта, IV.10"),
    ("Привычка — вторая натура.", "Цицерон", "О пределах блага и зла, V.25"),
    ("Медленно, но верно — так и выигрывают.", "Эзоп", "Черепаха и заяц"),
    ("Не смеяться, не плакать, не проклинать, а понимать.", "Спиноза", "Политический трактат, I.4"),
    ("Любишь жизнь? Тогда не трать время — из него она и состоит.", "Бенджамин Франклин", "Альманах Бедного Ричарда, 1746"),
    ("Потерянное время уже не найти.", "Бенджамин Франклин", "Альманах Бедного Ричарда, 1748"),
    ("Хорошо сделанное лучше хорошо сказанного.", "Бенджамин Франклин", "Альманах Бедного Ричарда, 1737"),
    ("Есть дело на завтра? Сделай его сегодня.", "Бенджамин Франклин", "Альманах Бедного Ричарда"),
    ("Рано ложиться и рано вставать — здоровье, достаток и ум наживать.", "Бенджамин Франклин", "Альманах Бедного Ричарда, 1735"),
    ("Недостаточно знать — надо применять. Недостаточно хотеть — надо делать.", "Гёте", "Годы странствий Вильгельма Мейстера"),
    ("Относись к людям так, будто они уже такие, какими могут стать, — и поможешь им стать такими.", "Гёте", "Годы учения Вильгельма Мейстера"),
    ("Ничто великое не совершалось без вдохновения.", "Ральф Уолдо Эмерсон", "Эссе «Круги», 1841"),
    ("Если ты построил воздушные замки, труд не пропал. Теперь подведи под них фундамент.", "Генри Дэвид Торо", "Уолден, 1854"),
    ("Делай что должно — и будь что будет.", "Лев Толстой", "Дневник, 1884"),
    ("Самое важное время — сейчас, самый важный человек — тот, кто перед тобой.", "Лев Толстой", "Три вопроса, 1903"),
    ("Нет величия там, где нет простоты, добра и правды.", "Лев Толстой", "Война и мир, т. 4"),
    ("Краткость — сестра таланта.", "Антон Чехов", "Письмо брату Александру, 1889"),
    ("В человеке должно быть всё прекрасно: и лицо, и одежда, и душа, и мысли.", "Антон Чехов", "Дядя Ваня, д. 2"),
    ("Когда в товарищах согласья нет, на лад их дело не пойдёт.", "Иван Крылов", "Лебедь, Рак и Щука"),
    ("Тяжело в учении — легко в бою.", "Александр Суворов", "Наука побеждать"),
    ("Кто хочет — ищет возможности, кто не хочет — ищет причины.", "Народная мудрость", "Пословица"),
    ("Глаза боятся, а руки делают.", "Народная мудрость", "Русская пословица"),
    ("Тише едешь — дальше будешь.", "Народная мудрость", "Русская пословица"),
]

MOTIV = [
    "Сегодня не нужно успеть всё. Нужно сделать главное — и ты это умеешь.",
    "Каждая закрытая задача — минус одна мысль в голове. Начни с первой.",
    "Команда смотрит на тебя: спокойный управляющий — спокойная смена.",
    "Маленький шаг сейчас лучше идеального плана потом.",
    "Ты уже справлялась с днями сложнее. Этот — тоже твой.",
    "Порядок в задачах — это порядок в голове. Пара галочек до обеда — и день пойдёт легче.",
    "Сделано лучше, чем идеально. Закрой и иди дальше.",
    "Хороший день начинается с одного решения: что я делаю первым.",
    "Не торопись — просто не останавливайся.",
    "Ты строишь пиццерию, в которую хочется возвращаться. Это видно в мелочах.",
    "Сильный управляющий не тот, кто всё делает сам, а тот, у кого всё сделано.",
    "Одно дело до 12:00 — и половина дня уже выиграна.",
    "Ответить «принято» — 10 секунд. А доверия от этого — на весь день.",
    "Задача, которую ты закроешь сегодня, завтра не будет висеть над тобой.",
    "Хорошая смена начинается с хорошего утра управляющего.",
    "Неважно, как прошёл вчерашний день. Сегодня — чистый лист.",
    "Ты не обязана быть идеальной. Ты обязана быть последовательной — и у тебя получается.",
]


async def send_focus_list(bot: Bot, chat, force=False) -> int:
    """10:00 — фокусы дня отдельным чек-листом."""
    cid = chat["chat_id"]
    d = datetime.now(TZ)
    today = d.strftime("%Y-%m-%d")
    if not plan_ok(today):
        return 0
    if not force and kv_get(f"focus_sent:{cid}:{today}"):
        return 0
    kv_set(f"focus_sent:{cid}:{today}", 1)
    # невыполненные фокусы прошлых дней идут снова (🔁) — пока не будут сделаны
    draft = kv_get(f"focus:{cid}:{today}")
    if draft and draft.get("status") == "approved":
        for f in draft["focuses"]:
            ex("""INSERT INTO tasks2(chat_id,kind,text,due,done_def,status,created)
                  VALUES(?,'focus',?,?,'','queued',?)""", cid, f[:95], today + " 20:00", now())
        draft["status"] = "sent"
        kv_set(f"focus:{cid}:{today}", draft)
    carried_focus(today, merge=True)  # старый навык недели и дубли сегодняшних фокусов не повторяем
    asyncio.create_task(olga_pin(bot, chat))
    tasks = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND
                 (status='queued' OR (status='sent' AND sent_date<?)) ORDER BY status='sent' DESC, id""", cid, today)
    if not tasks:
        return 0
    try:
        n = await _send_checklist(bot, chat, f"🎯 Фокусы на {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')} — главное сегодня", tasks, today)
        long = [t["text"] for t in tasks if len(task_line(t)) > 100]
        await bot.send_message(cid, "☝️ Это главное на сегодня — начните с фокуса №1. Отмечайте галочкой, что сделано. "
                                    f"Поручения и вопросы придут в {TASKS_HOUR}:00."
                               + ("\n\nПолностью:\n" + "\n".join(f"• {x}" for x in long) if long else "")
                               + (("\n\n" + _idea) if (_idea := idea_of_day(cid)) else ""),
                               business_connection_id=chat["conn_id"])
        await notify_day(bot, chat, text=f"🎯 Фокусы отправлены ({chat['title']}): {n}.")
        return n
    except Exception as e:
        log.warning("Фокусы не отправлены: %s", e)
        await notify_owner(bot, chat, f"Не получилось отправить фокусы: {e}")
        return 0


async def send_tasks_list(bot: Bot, chat, force=False) -> int:
    """12:00 — новые поручения дня (вопросы внутри), каждое отдельным сообщением с кнопками ✅ / 📋 / 💬."""
    cid = chat["chat_id"]
    d = datetime.now(TZ)
    today = d.strftime("%Y-%m-%d")
    if not plan_ok(today):
        return 0
    if not force and kv_get(f"tasks_sent:{cid}:{today}"):
        return 0
    kv_set(f"tasks_sent:{cid}:{today}", 1)
    tasks = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND status='approved'
                 AND (day IS NULL OR day<=?) ORDER BY kind, id""", cid, today)
    # лимит 7: ваши поручения уходят ВСЕГДА в выбранный день; переносятся только задачи из новостей,
    # если вместе с фокусами и вашими поручениями пунктов больше PLAN_LIMIT
    mine = [t for t in tasks if "(новость «" not in (t["text"] or "")]
    newsy = [t for t in tasks if "(новость «" in (t["text"] or "")]
    busy = q1("SELECT COUNT(*) n FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=?", cid, today)["n"] + len(mine)
    slots = max(0, PLAN_LIMIT - busy)
    extra = newsy[slots:]
    tasks = mine + newsy[:slots]
    if extra:
        nd = next_workday()
        for t in extra:
            ex("UPDATE tasks2 SET day=? WHERE id=?", nd, t["id"])
            if t["sheet_id"] and SHEET_URL:
                data = await sheet_json({"action": "move", "id": t["sheet_id"], "date": nd})
                if data and data.get("id"):
                    ex("UPDATE tasks2 SET sheet_id=? WHERE id=?", data["id"], t["id"])
        await notify_owner(bot, chat, f"📥 План {_ddmm(today)} заполнен ({PLAN_LIMIT} пунктов). "
                                      f"Задачи из новостей перенесены на {_ddmm(nd)}: {len(extra)}\n"
                                      + "\n".join(f"• {t['text'][:90]}" for t in extra[:15]))
    sent_n = 0
    if tasks:
        try:
            await bot.send_message(cid, f"📋 Поручения на {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}",
                                   business_connection_id=chat["conn_id"])
            for i, t in enumerate(tasks[:30], 1):
                line = f"{i}. " + task_line(t)
                kb = one_task_buttons(t)
                msg = await send_with_photos(bot, cid, photo_list(t["photo"]), line, kb, chat["conn_id"])
                ex("UPDATE tasks2 SET status='sent', sent_date=?, cl_msg_id=?, cl_task_id=NULL WHERE id=?",
                   today, msg.message_id, t["id"])
                store_msg(cid, msg.message_id, "owner" if t["kind"] == "question" else "bot", "Екатерина", line, now())
                sent_n += 1
        except Exception as e:
            log.warning("Поручения не отправлены: %s", e)
            await notify_owner(bot, chat, f"Не получилось отправить поручения: {e}")
    if sent_n:
        await notify_day(bot, chat, text=f"📨 Поручения отправлены ({chat['title']}): {sent_n}.")
    return sent_n


async def send_task_list_msg(bot: Bot, chat, head: str, rows) -> int:
    """Один список поручений с кнопками по номерам (остатки в 11:00, нерешённое в 18:00)."""
    if not rows:
        return 0
    today = datetime.now(TZ).strftime("%Y-%m-%d")
    lines = [head]
    for i, t in enumerate(rows[:30], 1):
        since = ""
        if t["sent_date"] and t["sent_date"] < today:
            sd = datetime.strptime(t["sent_date"], "%Y-%m-%d")
            since = f" (с {WD_SHORT[sd.weekday()]} {sd.strftime('%d.%m')})"
        lines.append(f"{i}. {task_line(t)}{since}" + (f" · 💬 {t['comment'][-60:]}" if t["comment"] else ""))
    try:
        msg = await bot.send_message(chat["chat_id"], "\n".join(lines)[:4000], reply_markup=task_buttons(rows),
                                     business_connection_id=chat["conn_id"])
        kv_set(f"cl_tasks:{msg.message_id}", [t["id"] for t in rows[:30]])
        store_msg(chat["chat_id"], msg.message_id, "bot", "bot", "\n".join(lines), now())
        return len(rows)
    except Exception as e:
        log.warning("Список не отправлен: %s", e)
        return 0


def stale_sweep(cid, today: str) -> int:
    """Поручения, просроченные больше STALE_DAYS дней, больше не переносим — копим для понедельничного списка."""
    from datetime import timedelta
    lim = (datetime.strptime(today, "%Y-%m-%d") - timedelta(days=STALE_DAYS)).strftime("%Y-%m-%d")
    rows = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND status='sent'
                AND COALESCE(NULLIF(substr(due,1,10),''), day, sent_date) < ?""", cid, lim)
    for t in rows:
        ex("UPDATE tasks2 SET status='stale' WHERE id=?", t["id"])
    return len(rows)


def open_rows(cid, older_than: str | None = None):
    sql = "SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND status='sent'"
    args = [cid]
    if older_than:
        sql += " AND sent_date<?"
        args.append(older_than)
    return q(sql + " ORDER BY sent_date, id", *args)


async def send_leftovers(bot: Bot, chat, today: str):
    """11:00 — остатки прошлых дней одним списком."""
    stale_sweep(chat["chat_id"], today)
    rows = open_rows(chat["chat_id"], today)
    for t in rows:
        ex("UPDATE tasks2 SET carries=carries+1 WHERE id=?", t["id"])
    await send_task_list_msg(bot, chat, "🔁 Не решены с прошлых дней:", open_rows(chat["chat_id"], today))


async def send_unresolved(bot: Bot, chat, today: str):
    """18:00 — всё нерешённое (остатки + сегодняшние) одним списком."""
    await send_task_list_msg(bot, chat, "⏰ Ещё не решено:", open_rows(chat["chat_id"]))


async def self_ask(bot: Bot, chat, today: str):
    """20:30 — задачи, которые Ольга заметила сама."""
    if await _to_olga(bot, chat, "🌙 Задачи, которые вы заметили сами сегодня: что не так в пиццерии, что нужно сделать "
                                 "(люди, продукт, чистота, оборудование)?\nНапишите их здесь и занесите в чек-лист (задачник) "
                                 "на нужные дни."):
        kv_set(f"selfask:{chat['chat_id']}:{today}", now())


def self_found(cid, date: str) -> list:
    t0 = kv_get(f"selfask:{cid}:{date}")
    if not t0:
        return []
    return [r["text"] for r in q("SELECT text FROM msgs WHERE chat_id=? AND who='other' AND ts>=? AND ts<?",
                                 cid, t0, t0 + 6 * 3600)]


# ─────────── ИТОГИ НЕДЕЛИ ───────────
FOCUS_TICKS_FROM = "2026-11-28"


def weekly_text(cid) -> str:
    from datetime import timedelta
    end = datetime.now(TZ)
    start = end - timedelta(days=7)
    s_key, e_key = start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")
    foc = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date>=? AND sent_date<?
               AND status NOT IN ('merged','cancelled')""", cid, s_key, e_key)
    foc = [f for f in foc if (f["sent_date"] or "") >= FOCUS_TICKS_FROM]   # до этой даты галочки не доходили до бота
    foc_ok = [f for f in foc if f["status"] == "done" and f["done_ts"]
              and datetime.fromtimestamp(f["done_ts"], TZ).strftime("%Y-%m-%d") == f["sent_date"]]
    tk = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND created>=?
              AND status IN ('sent','done','planned')""", cid, int(start.timestamp()) - 7 * 86400)
    tk = [t for t in tk if t["sent_date"] and s_key <= t["sent_date"] < e_key]
    same = [t for t in tk if t["status"] in ("done", "planned") or t["comment"]]
    done = [t for t in tk if t["status"] == "done"]
    other = [t for t in tk if t["status"] == "planned" or (t["comment"] and t["status"] != "done")]
    none = [t for t in tk if t not in same]
    days, found = 0, 0
    for i in range(7):
        k = (start + timedelta(days=i)).strftime("%Y-%m-%d")
        f = self_found(cid, k)
        if f:
            days += 1
            found += sum(max(1, len([x for x in re.split(r"[\n;]|\d+[.)]", s) if x.strip()])) for s in f)
    pct = round(100 * len(foc_ok) / len(foc)) if foc else 0
    lines = [f"📊 Итоги недели ({start.strftime('%d.%m')} – {(end - timedelta(days=1)).strftime('%d.%m')})", "",
             (f"🎯 Фокусы: {len(foc_ok)} из {len(foc)} выполнены в тот же день — {pct}%" if foc else
              "🎯 Фокусы: учёт галочек включён с 28.11 — в этих итогах не считаем"),
             f"📋 Поручения: всего {len(tk)}",
             f"   • ✅ выполнено: {len(done)}",
             f"   • 💬 с комментарием / 📋 в чек-лист: {len(other)}",
             f"   • ⏳ без решения: {len(none)}",
             f"🌙 Задачи, найденные самостоятельно: {found} (отвечали {days} дн.)", ""]
    if pct >= 80 and len(none) <= 3:
        lines.append("🏆 Молодец! Фокусы держите отлично, поручения решаются вовремя. Так держать! 💪🔥")
    elif pct >= 60:
        lines.append("👍 Хорошая неделя! Ещё немного — и фокусы будут закрываться на 100%. Начинайте день с фокуса №1 🚀")
    else:
        lines.append("🙂 Давайте держать фокус! Главное — фокус №1 с утра и решение по каждому поручению в тот же день. "
                     "У вас всё получится 💪✨")
    return "\n".join(lines)


def weekly_markup():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Отправить в 13:00", callback_data="wk:ok:0")],
        [InlineKeyboardButton(text="✏️ Изменить текст", callback_data="wk:ed:0"),
         InlineKeyboardButton(text="❌ Не отправлять", callback_data="wk:no:0")]])


async def weekly_sheet_block() -> str:
    """Чек-лист за неделю: обязательные пункты, свои задачи Ольги, переносы."""
    from datetime import timedelta
    if not SHEET_URL:
        return ""
    end = datetime.now(TZ)
    own = ("task", "outbound", "legacy")
    b_all = b_ok = added = closed = moved = 0
    miss, chase, seen = {}, {}, set()
    days = 0
    for i in range(7, 0, -1):
        d = end - timedelta(days=i)
        if d.weekday() in DAYS_OFF:
            continue
        rep_ = await sheet_json({"action": "report", "date": d.strftime("%Y-%m-%d")})
        if not rep_:
            continue
        days += 1
        k = d.strftime("%Y-%m-%d")
        for t in rep_.get("tasks", []):
            if t["kind"] == "base":
                b_all += 1
                if t["status"] == "Выполнено":
                    b_ok += 1
                else:
                    miss[t["text"]] = miss.get(t["text"], 0) + 1
            elif t["kind"] in own:
                if t["author"] == "olga" and (t.get("since") or "") == k:
                    added += 1
                if t["author"] == "olga" and t["status"] == "Выполнено" and t["id"] not in seen:
                    closed += 1
                    seen.add(t["id"])
                if t["status"] == "Перенесено":
                    moved += 1
                if t.get("moves", 0) >= 2 and t["status"] != "Выполнено":
                    chase[t["text"]] = max(chase.get(t["text"], 0), t["moves"])
    if not days:
        return ""
    lines = ["🗂 Чек-лист:"]
    if b_all:
        lines.append(f"   • ❌ обязательные: закрыто {b_ok} из {b_all} — {round(100 * b_ok / b_all)}%")
        top = sorted(miss.items(), key=lambda x: -x[1])[:3]
        if top:
            lines.append("   • чаще всего без галочки: " + "; ".join(f"{a} ({n} р.)" for a, n in top))
    lines.append(f"   • ⚫ свои задачи: поставила {added}, закрыла {closed}")
    lines.append(f"   • 🔁 переносов: {moved}")
    if chase:
        lines.append("   • ⚠️ гоняются 2+ раза: " + "; ".join(f"{a} ({n})" for a, n in list(chase.items())[:5]))
    return "\n".join(lines)


async def weekly_draft(bot: Bot, chat, today: str):
    text = weekly_text(chat["chat_id"])
    try:
        blk = await weekly_sheet_block()
    except Exception as e:
        log.warning("Чек-лист в итогах недели: %s", e)
        blk = ""
    from datetime import timedelta
    since = (datetime.now(TZ) - timedelta(days=7)).strftime("%Y-%m-%d")
    cl = q("""SELECT l.status, c.text FROM ctl2_log l JOIN ctl2 c ON c.id=l.ctl_id WHERE l.day>=?""", since)
    if cl:
        okn = sum(1 for r in cl if r["status"] == "done")
        miss = {}
        for r in cl:
            if r["status"] != "done":
                miss[r["text"]] = miss.get(r["text"], 0) + 1
        blk = (blk + "\n" if blk else "") + f"⏱ Контроль по времени: вовремя {okn} из {len(cl)} — {round(100 * okn / len(cl))}%" + (
            "\n   • срывалось: " + "; ".join(f"{a} ({n})" for a, n in sorted(miss.items(), key=lambda x: -x[1])[:4]) if miss else "")
    if blk:
        head, tail = text.rsplit("\n", 1)
        text = head + "\n" + blk + "\n\n" + tail
    kv_set(f"weekly:{today}", {"text": text, "status": "draft"})
    await notify_owner(bot, chat, "📊 Итоги недели для Ольги — черновик.\nЕсли ничего не нажмёте — уйдут Ольге "
                                  "в Сб 13:00 МСК как есть. ❌ — не отправлять.\n\n" + text, weekly_markup())


async def weekly_send(bot: Bot, chat, today: str):
    w = kv_get(f"weekly:{today}")
    if not w or w.get("status") not in ("approved", "draft"):
        return
    try:   # строку фокусов пересчитываем на момент отправки (черновик мог быть со старым подсчётом)
        fresh = next((l for l in weekly_text(chat["chat_id"]).split("\n") if l.startswith("🎯 Фокусы:")), None)
        if fresh:
            w["text"] = re.sub(r"(?m)^🎯 Фокусы:.*$", lambda _: fresh, w["text"])
    except Exception as e:
        log.warning("Пересчёт фокусов в итогах недели: %s", e)
    if await _to_olga(bot, chat, w["text"]):
        w["status"] = "sent"
        kv_set(f"weekly:{today}", w)
        await notify_owner(bot, chat, "📨 Итоги недели отправлены Ольге:\n\n" + w["text"])


@router.callback_query(F.data.regexp(r"^wk:(ok|ed|no):0$"))
async def on_weekly(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    today = datetime.now(TZ).strftime("%Y-%m-%d")
    w = kv_get(f"weekly:{today}")
    if not w:
        return await cb.answer("Черновик не найден")
    act = cb.data.split(":")[1]
    if act == "ok":
        w["status"] = "approved"
        kv_set(f"weekly:{today}", w)
        await cb.message.edit_text("✅ Итоги уйдут Ольге в 13:00 МСК:\n\n" + w["text"])
    elif act == "no":
        w["status"] = "cancelled"
        kv_set(f"weekly:{today}", w)
        await cb.message.edit_text("❌ Итоги недели не отправляем.")
    else:
        kv_set("weekly_edit", today)
        await cb.message.answer("Пришлите текст итогов целиком одним сообщением — заменю (можно скопировать и поправить).")
    await cb.answer()


async def morning_send(bot: Bot, chat, force=False) -> int:
    return await send_focus_list(bot, chat, force) + await send_tasks_list(bot, chat, force)


def cl_guess(cid: int, tid: int, done: bool, cur_id: int):
    """Telegram в бизнес-чатах не сообщает, в КАКОМ чек-листе поставлена галочка (нет checklist_message).
    Ищем среди чек-листов бота за последние ~3 дня тот, где пункт tid сейчас в другом состоянии
    (для галочки — ещё не выполнен, для снятия — выполнен). Самый свежий — первым."""
    lo = cur_id - 1500
    cands = set()
    for r in q("SELECT DISTINCT cl_msg_id AS i FROM tasks2 WHERE chat_id=? AND cl_msg_id>=? AND cl_task_id IS NOT NULL", cid, lo):
        cands.add(r["i"])
    for r in q("SELECT k FROM kv WHERE k LIKE 'cl_map:%'"):
        try:
            i = int(r["k"].split(":")[1])
            if i >= lo:
                cands.add(i)
        except Exception:
            pass
    for r in q("SELECT DISTINCT msg_id AS i FROM ctl_log WHERE msg_id>=?", lo):
        cands.add(r["i"])
    for r in q("SELECT cl_msg_id AS i FROM news WHERE cl_msg_id>=?", lo):
        cands.add(r["i"])
    for cl in sorted((c for c in cands if c and c < cur_id), reverse=True):
        n = q1("SELECT * FROM news WHERE cl_msg_id=?", cl)
        if n and tid in (1, 2):
            if done and ((tid == 1 and not n["read_ts"]) or (tid == 2 and not n["added_ts"])):
                return cl
            continue
        c = q1("SELECT done FROM ctl_log WHERE msg_id=? AND item_id=?", cl, tid)
        if c:
            if bool(c["done"]) != done:
                return cl
            continue
        t = cl_task(cid, cl, tid)
        if t and t["status"] not in ("merged", "cancelled"):
            if (done and t["status"] != "done") or (not done and t["status"] == "done"):
                return cl
    return None


async def on_checklist_ticks(bot: Bot, m: Message):
    d = m.checklist_tasks_done
    cl_id = d.checklist_message.message_id if d.checklist_message else None
    if not cl_id:   # бизнес-чат: Telegram не говорит, какой чек-лист
        big = [x for x in (d.marked_as_done_task_ids or []) + (d.marked_as_not_done_task_ids or []) if x > CL_UID]
        for tid in big:   # новые чек-листы: id пункта = 100000 + id задачи — находим точно
            t = q1("SELECT * FROM tasks2 WHERE id=? AND chat_id=?", tid - CL_UID, m.chat.id)
            if t and t["cl_msg_id"]:
                log.info("Галочка: пункт %s → задача %s", tid, t["id"])
                if tid in (d.marked_as_done_task_ids or []):
                    await _cl_ticks(bot, m, t["cl_msg_id"], [tid], [])
                else:
                    await _cl_ticks(bot, m, t["cl_msg_id"], [], [tid])
        if big and len(big) == len((d.marked_as_done_task_ids or []) + (d.marked_as_not_done_task_ids or [])):
            return
        # старые чек-листы (пункты 1..N) — угадываем по каждому пункту
        for tid in [x for x in (d.marked_as_done_task_ids or []) if x <= CL_UID]:
            g = cl_guess(m.chat.id, tid, True, m.message_id)
            log.info("Галочка без ссылки на чек-лист: пункт %s → чек-лист %s", tid, g)
            if g:
                await _cl_ticks(bot, m, g, [tid], [])
        for tid in [x for x in (d.marked_as_not_done_task_ids or []) if x <= CL_UID]:
            g = cl_guess(m.chat.id, tid, False, m.message_id)
            log.info("Снята галочка без ссылки: пункт %s → чек-лист %s", tid, g)
            if g:
                await _cl_ticks(bot, m, g, [], [tid])
        return
    await _cl_ticks(bot, m, cl_id, d.marked_as_done_task_ids or [], d.marked_as_not_done_task_ids or [])


async def _cl_ticks(bot: Bot, m: Message, cl_id: int, done_ids, undone_ids):
    for tid in done_ids:
        if await news_checklist_tick(bot, m, cl_id, tid):
            continue
        if q1("SELECT 1 FROM ctl_log WHERE msg_id=? AND item_id=?", cl_id, tid):
            ex("UPDATE ctl_log SET done=1 WHERE msg_id=? AND item_id=?", cl_id, tid)
            continue
        t = cl_task(m.chat.id, cl_id, tid)
        log.info("Галочка (служебное): msg=%s пункт=%s → %s", cl_id, tid, t and t["id"])
        if t and t["status"] not in ("done", "merged", "cancelled"):
            ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), t["id"])
            if t["kind"] == "question":  # отмечен вопрос — снимаем его с контроля напоминаний
                ex("UPDATE items SET status='resolved', closed_ts=? WHERE chat_id=? AND question=? AND status='open'",
                   now(), t["chat_id"], t["text"])
            await sheet_done(t)
            if t["proof"] and NUDGE_ENABLED:
                chat = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
                try:
                    await bot.send_message(m.chat.id, f"🤖 Отмечено ✅ «{t['text']}». Пришлите, пожалуйста, "
                                                      f"{t['done_def'] or 'фото или скрин результата'}.",
                                           business_connection_id=chat["conn_id"])
                except Exception:
                    pass
    for tid in undone_ids:
        ex("UPDATE ctl_log SET done=0 WHERE msg_id=? AND item_id=?", cl_id, tid)
        t = cl_task(m.chat.id, cl_id, tid)
        if t and t["status"] == "done":
            ex("UPDATE tasks2 SET status='sent', done_ts=NULL WHERE id=?", t["id"])


PROMISE = re.compile(r"\b(сделаю|посмотрю|уточню|займусь|отправлю|позвоню|напишу|проверю|закажу|разберусь|доделаю)\b", re.I)
HAS_TIME = re.compile(r"\d{1,2}[:.]\d{2}|\bдо \d|\bк \d|сегодня|завтра|вечер|утр|через|после|\bв (пн|вт|ср|чт|пт|сб|вс)", re.I)
DONE_WORD = re.compile(r"^\s*(готово|сделала|сделано|выполнила|выполнено|отправила)\b", re.I)


async def nudge_check(bot: Bot, m: Message):
    """Дисциплина ответов: обещание без срока → спросить срок; «готово» без факта → попросить фото."""
    try:
        txt = m.text or ""
        chat = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
        k = f"nudge:{m.chat.id}"
        if now() - (kv_get(k, 0) or 0) < 3600:
            return
        reply = None
        if False and PROMISE.search(txt) and not HAS_TIME.search(txt):   # отключено: срок не требуем на обычные ответы
            reply = "🤖 К какому времени? Напишите срок, чтобы задача была принята."
        elif DONE_WORD.search(txt) and len(txt) < 40:
            await asyncio.sleep(180)  # даём время прислать фото следом
            if q1("SELECT 1 FROM msgs WHERE chat_id=? AND who='other' AND media IS NOT NULL AND ts>=?",
                  m.chat.id, int(m.date.timestamp()) - 300):
                return
            reply = "🤖 Отлично! Пришлите, пожалуйста, фото или скрин результата."
        if reply:
            kv_set(k, now())
            sent = await bot.send_message(m.chat.id, reply, business_connection_id=chat["conn_id"],
                                          reply_parameters=ReplyParameters(message_id=m.message_id,
                                                                           allow_sending_without_reply=True))
            store_msg(m.chat.id, sent.message_id, "bot", "bot", reply, now())
    except Exception as e:
        log.warning("nudge: %s", e)


CALL_DAYS = {0, 3}          # созвоны: понедельник и четверг
CHECK_HOUR = int(os.getenv("CHECK_HOUR", "15"))      # сверка статуса


async def send_control_list(bot: Bot, chat, today: str) -> int:
    """Блок 👁 «На контроле за менеджерами» — каждый рабочий день до даты окончания."""
    from aiogram.types import InputChecklist, InputChecklistTask
    cid = chat["chat_id"]
    for t in q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='control' AND status='active' AND substr(due,1,10)<?",
               cid, today):
        ex("UPDATE tasks2 SET status='finished' WHERE id=?", t["id"])
        logs = q("SELECT * FROM ctl_log WHERE task_id=? ORDER BY date", t["id"])
        miss = [l["date"][8:10] + "." + l["date"][5:7] for l in logs if not l["done"]]
        await notify_owner(bot, chat, f"👁 Контроль завершён: {t['text']}\nПроконтролировано {len(logs) - len(miss)} из "
                                      f"{len(logs)} дней" + (f", пропуски: {', '.join(miss)}" if miss else " — без пропусков 👍")
                           + "\nПродлить — напишите боту новый контроль.")
    ctl = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='control' AND status='active' ORDER BY id", cid)
    if not ctl:
        return 0
    d = datetime.now(TZ)
    items = [InputChecklistTask(id=i, text=task_line(t)[2:][:100]) for i, t in enumerate(ctl[:30], 1)]
    try:
        msg = await bot.send_checklist(business_connection_id=chat["conn_id"], chat_id=cid, checklist=InputChecklist(
            title=f"👁 На контроле за менеджерами · {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}", tasks=items,
            others_can_mark_tasks_as_done=True))
        for i, t in enumerate(ctl[:30], 1):
            ex("INSERT OR REPLACE INTO ctl_log(task_id,date,msg_id,item_id,done) VALUES(?,?,?,?,0)",
               t["id"], today, msg.message_id, i)
        store_msg(cid, msg.message_id, "bot", "bot", "👁 Контроль: " + "; ".join(x.text for x in items), now())
        return len(items)
    except Exception as e:
        log.warning("Контроль не отправлен: %s", e)
        return 0


def _today_rows(cid, today):
    focus = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=? ORDER BY id", cid, today)
    tasks = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='task' AND status='sent' ORDER BY id", cid)
    ctl = q("""SELECT t.*, l.done ldone FROM ctl_log l JOIN tasks2 t ON t.id=l.task_id
               WHERE t.chat_id=? AND l.date=? ORDER BY t.id""", cid, today)
    openq = q("SELECT * FROM items WHERE chat_id=? AND status='open' ORDER BY asked_ts", cid)
    return focus, tasks, ctl, openq


async def _to_olga(bot: Bot, chat, text: str):
    try:
        sent = await bot.send_message(chat["chat_id"], text, business_connection_id=chat["conn_id"])
        store_msg(chat["chat_id"], sent.message_id, "bot", "bot", text, now())
        return True
    except Exception as e:
        log.warning("Сообщение Ольге не отправлено: %s", e)
        return False


async def status_check(bot: Bot, chat, today):
    """15:00 — сверка по фокусам + напоминание о вопросах."""
    focus, _, _, openq = _today_rows(chat["chat_id"], today)
    lines = []
    if focus:
        lines.append("🔎 Статус по фокусам:")
        lines += [f"{i}. {f['text']} — {'✅' if f['status'] == 'done' else '?'}" for i, f in enumerate(focus, 1)]
        lines.append("Ответьте по номерам: ✅ сделано / ⏳ на каком этапе / ❗ что мешает.")
    if lines and await _to_olga(bot, chat, "\n".join(lines)):
        kv_set(f"check_asked:{chat['chat_id']}:{today}", now())


async def status_followup(bot: Bot, chat, today):
    """16:00 — если на сверку нет ответа, напомнить и сообщить владелице."""
    t0 = kv_get(f"check_asked:{chat['chat_id']}:{today}")
    if not t0:
        return
    if q1("SELECT 1 FROM msgs WHERE chat_id=? AND who='other' AND ts>?", chat["chat_id"], t0):
        return
    await _to_olga(bot, chat, "🔎 Напоминаю: жду статус по фокусам — по номерам ✅ / ⏳ / ❗.")
    await notify_owner(bot, chat, f"🔎 {chat['title']} не ответила на сверку в {CHECK_HOUR}:00.")


async def report_request(bot: Bot, chat, today):
    """17:30 в дни созвона — отчёт к 18:00."""
    await _to_olga(bot, chat, f"📝 К {CALL_HOUR}:00 — отчёт к созвону: по каждому фокусу и поручению что сделано "
                              f"(фото/цифры), что нет и почему, что нужно от Екатерины. Созвон в {CALL_HOUR}:00.")
    kv_set(f"report_asked:{chat['chat_id']}", now())


async def owner_brief(bot: Bot, chat, today):
    """17:50 в дни созвона — шпаргалка владелице."""
    cid = chat["chat_id"]
    focus, tasks, ctl, openq = _today_rows(cid, today)
    t_check = kv_get(f"check_asked:{cid}:{today}") or 0
    t_rep = kv_get(f"report_asked:{cid}", 0) or 0
    replies = q("SELECT ts, text FROM msgs WHERE chat_id=? AND who='other' AND ts>=? ORDER BY ts", cid, t_check or now())
    rep_txt = [r["text"] for r in replies if t_rep and r["ts"] >= t_rep]
    chk_txt = [r["text"] for r in replies if not t_rep or r["ts"] < t_rep]
    nowk = datetime.now(TZ).strftime("%Y-%m-%d %H:%M")
    lines = [f"📞 Через 10 минут созвон ({chat['title']}).",
             "🎯 Фокусы: " + ("; ".join(f"{f['text'][:45]} {'✅' if f['status'] == 'done' else '⏳'}" for f in focus) or "нет"),
             f"🔎 Ответ на сверку {CHECK_HOUR}:00: " + (" / ".join(chk_txt)[:600] if chk_txt else "НЕТ"),
             "📝 Отчёт к созвону: " + (" / ".join(rep_txt)[:800] if rep_txt else "НЕ ПРИСЛАН")]
    over = [t for t in tasks if t["due"] and t["due"] < nowk]
    if over:
        lines.append("⏰ Просрочено: " + "; ".join(f"{t['text']} (перенос {t['carries']})" for t in over[:8]))
    miss = [c for c in ctl if not c["ldone"]]
    if miss:
        lines.append("👁 Контроль не отмечен: " + "; ".join(c["text"] for c in miss[:8]))
    if openq:
        lines.append(f"❓ Вопросов без ответа: {len(openq)}")
    await notify_owner(bot, chat, "\n".join(lines))


async def control_check(bot: Bot, chat, today):
    """18:00 в дни без созвона — проверка контроля и поручений (только Ольге)."""
    _, tasks, ctl, _ = _today_rows(chat["chat_id"], today)
    miss = [c for c in ctl if not c["ldone"]]
    if not tasks and not miss:
        return
    lines = ["🔍 Проверка на 18:00:"]
    if miss:
        lines.append("👁 Контроль менеджеров не отмечен:")
        lines += [f"• {c['text']}" for c in miss]
    if tasks:
        lines.append("📋 Поручения в работе:")
        lines += [f"• {t['text']}" for t in tasks]
    lines.append("Отметьте галочкой выполненное или напишите статус.")
    await _to_olga(bot, chat, "\n".join(lines))


FU_SYSTEM = """Разбери ответ управляющей по списку задач. Сейчас {now} (МСК).
Для каждой задачи по номеру определи:
- status: "done" (сделано), "not_done" (не сделано), "unknown" (про неё ничего не сказано);
- reason: причина, если не сделано (кратко, до 80 символов);
- new_due: новый срок "YYYY-MM-DD HH:MM" (МСК), если назван. «Завтра» без времени — завтра 20:00; «к обеду» — 13:00; «утром» — 11:00. Если срок не назван — пустая строка.
Ответь ТОЛЬКО JSON без ```: {{"items":[{{"n":1,"status":"...","reason":"...","new_due":"..."}}]}}"""


async def ask_followup(bot: Bot, chat, rows, head: str):
    """Спросить по задачам: сделано? если нет — причина и новый срок. Ответ разберём в fu_tick."""
    if not rows:
        return
    text = head + "\n" + "\n".join(f"{i}. {r['text']}" for i, r in enumerate(rows, 1)) + \
        "\n\nПо каждому номеру: ✅ сделано — или причина и новый срок (день и время)."
    if await _to_olga(bot, chat, text):
        kv_set(f"fu_ask:{chat['chat_id']}", {"ts": now(), "ids": [r["id"] for r in rows], "nudged": 0})
        for r in rows:
            ex("UPDATE tasks2 SET ask_ts=? WHERE id=?", now(), r["id"])


async def fu_tick(bot: Bot, chat):
    """Разбор ответа по срокам + повторный вопрос, когда наступил новый срок."""
    cid = chat["chat_id"]
    nowm = datetime.now(TZ)
    pend = kv_get(f"fu_ask:{cid}")
    if pend:
        replies = q("SELECT * FROM msgs WHERE chat_id=? AND who='other' AND ts>? ORDER BY ts", cid, pend["ts"])
        last = replies[-1]["ts"] if replies else 0
        rows = [q1("SELECT * FROM tasks2 WHERE id=?", i) for i in pend["ids"]]
        rows = [r for r in rows if r and r["status"] != "done"]
        if not rows:
            ex("DELETE FROM kv WHERE k=?", f"fu_ask:{cid}")
        elif replies and now() - last >= 300:  # дождались, пока допишет
            ex("DELETE FROM kv WHERE k=?", f"fu_ask:{cid}")
            listing = "\n".join(f"{i}. {r['text']}" for i, r in enumerate(rows, 1))
            raw = await ask_claude(max_tokens=1500, system=FU_SYSTEM.format(now=nowm.strftime("%A %d.%m.%Y %H:%M")),
                                   messages=[{"role": "user", "content": f"Задачи:\n{listing}\n\nОтвет управляющей:\n"
                                              + "\n".join(r["text"] for r in replies)}])
            res = {int(x.get("n", 0)): x for x in parse_json(raw).get("items", [])}
            no_due, report = [], []
            for i, r in enumerate(rows, 1):
                x = res.get(i, {})
                if x.get("status") == "done":
                    ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), r["id"])
                    await sheet_done(r)
                    report.append(f"✅ {r['text']}")
                elif x.get("status") == "not_done":
                    nd = (x.get("new_due") or "").strip()
                    ex("UPDATE tasks2 SET reason=?, due=COALESCE(NULLIF(?,''), due) WHERE id=?",
                       (x.get("reason") or "")[:200], nd, r["id"])
                    report.append(f"⏳ {r['text']} — {x.get('reason') or 'без причины'}; новый срок: "
                                  f"{fmt_due(nd) if nd else 'НЕ НАЗВАН'}")
                    if not nd:
                        no_due.append(r)
            if report:
                await notify_owner(bot, chat, f"📝 Ответ по срокам ({chat['title']}):\n" + "\n".join(report))
            for r in no_due:   # срок не назвала — до конца следующего рабочего дня, без переспросов
                ex("UPDATE tasks2 SET due=? WHERE id=?", next_workday() + " 21:00", r["id"])
        elif False and not replies and now() - pend["ts"] > 2 * 3600 and not pend.get("nudged"):
            pend["nudged"] = 1
            kv_set(f"fu_ask:{cid}", pend)
            await _to_olga(bot, chat, "🤖 Жду ответ по задачам выше: сделано или причина и новый срок.")
            await notify_owner(bot, chat, f"🔕 {chat['title']} не ответила по срокам задач за 2 часа.")
    # наступил новый срок — спрашиваем снова (только в рабочее время)
    if nowm.weekday() in DAYS_OFF or olga_quiet() or nowm.hour < 10 or kv_get(f"fu_ask:{cid}"):
        return
    nk = nowm.strftime("%Y-%m-%d %H:%M")
    due_rows = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('focus','task') AND status='sent'
                    AND reason IS NOT NULL AND due<>'' AND due<=? AND ask_ts < CAST(strftime('%s', due) AS INTEGER) - 3*3600
                    ORDER BY id""", cid, nk)
    if due_rows:
        await ask_followup(bot, chat, due_rows, "⏰ Наступил срок, который вы назвали:")


async def evening_leftovers(bot: Bot, chat, today):
    """20:30 — только если что-то осталось: вопросы без ответа, контроль, поручения со сроком сегодня."""
    focus, tasks, ctl, openq = _today_rows(chat["chat_id"], today)
    nowk = datetime.now(TZ).strftime("%Y-%m-%d 23:59")
    due = [t for t in tasks if t["due"] and t["due"] <= nowk]
    miss = [c for c in ctl if not c["ldone"]]
    if not (openq or due or miss or q1("SELECT 1 FROM tasks2 WHERE chat_id=? AND kind='focus' AND status='sent'",
                                        chat["chat_id"])):
        return
    open_focus = [f for f in q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND status='sent' ORDER BY id",
                                chat["chat_id"])]
    if openq or miss:
        lines = ["🌙 Осталось на сегодня:"]
        lines += [f"❓ {x['question']} — нет ответа" for x in openq[:8]]
        lines += [f"👁 {c['text']} — не отмечено" for c in miss]
        await _to_olga(bot, chat, "\n".join(lines))
    # фокусы и поручения со сроком сегодня — спрашиваем: сделано? нет — причина и новый срок
    await ask_followup(bot, chat, open_focus + [t for t in due if t["id"] not in {f["id"] for f in open_focus}],
                       "🌙 Фокусы и поручения на сегодня — сделано?")
    kv_set(f"report_asked:{chat['chat_id']}", now())


def day_stats_text(cid, date) -> str:
    rows = q("SELECT * FROM tasks2 WHERE chat_id=? AND sent_date=? AND kind!='question'", cid, date)
    if not rows:
        return "задач через бота сегодня не было"
    done = [r for r in rows if r["status"] == "done"]
    left = [r for r in rows if r["status"] == "sent"]
    rep_ts = kv_get(f"report_asked:{cid}", 0) or 0
    report = q("SELECT text FROM msgs WHERE chat_id=? AND who='other' AND ts>=? ORDER BY ts", cid, rep_ts) if rep_ts else []
    s = f"сделано {len(done)} из {len(rows)}"
    if left:
        s += "; не сделано: " + "; ".join(r["text"] for r in left)
    s += "\nОтчёт управляющей: " + (" / ".join(r["text"] for r in report)[:1500] if report else "НЕ ПРИСЛАН")
    return s


async def weekly_stats(bot: Bot, chat):
    from datetime import timedelta
    cid = chat["chat_id"]
    since = (datetime.now(TZ) - timedelta(days=7)).strftime("%Y-%m-%d")
    rows = q("SELECT * FROM tasks2 WHERE chat_id=? AND sent_date>=? AND kind!='question'", cid, since)
    if not rows:
        return
    done = [r for r in rows if r["status"] == "done"]
    ontime = [r for r in done if r["due"] and r["done_ts"] and
              datetime.fromtimestamp(r["done_ts"], TZ).strftime("%Y-%m-%d %H:%M") <= r["due"]]
    carried = [r for r in rows if r["carries"] >= 2 and r["status"] != "done"]
    pct = round(100 * len(done) / len(rows))
    lines = [f"📊 Неделя {chat['title']}: выполнено {len(done)} из {len(rows)} ({pct}%), в срок — {len(ontime)}."]
    if carried:
        lines.append("🔁 Переносится 2+ раза:")
        lines += [f"• {r['text']} (переносов: {r['carries']})" for r in carried[:10]]
    await notify_owner(bot, chat, "\n".join(lines))


MIDDAY_HOUR = int(os.getenv("MIDDAY_HOUR", "18"))   # промежуточная статистика Ольге (МСК)


async def format_tick(bot: Bot):
    """Расписание (МСК). Ольга: 10 фокусы, 11 остатки, 12 поручения, 15 новости+сверка, 18 нерешённое, 20:30 сама.
    Сб 13:00 — итоги недели (черновик владелице в Сб 04:00 МСК = Пт 20:00 Панама). Ср и Вс — выходные."""
    if is_paused():
        return
    nowm = datetime.now(TZ)
    today = nowm.strftime("%Y-%m-%d")
    hm = (nowm.hour, nowm.minute)
    chats = q("SELECT * FROM chats WHERE conn_id IS NOT NULL")
    steps = [("plan", PLAN_HOUR <= nowm.hour < 20, lambda c: plan_review(bot, c)),
             ("plan_nag", FOCUS_SEND_HOUR <= nowm.hour < 20, lambda c: plan_nag(bot, c, today)),
             ("sch_focus", FOCUS_SEND_HOUR <= nowm.hour < 20, lambda c: send_focus_list(bot, c)),
             ("left11", 11 <= nowm.hour < 20, lambda c: send_leftovers(bot, c, today)),
             ("sch_tasks", TASKS_HOUR <= nowm.hour < 20, lambda c: send_tasks_list(bot, c)),
             ("mgr21", 21 <= nowm.hour < 23, lambda c: mgr_summary21(bot, c, today)),
             ("focus19", 19 <= nowm.hour < 22, lambda c: focus_fill_19(bot, c, today)),
             ("selfask", hm >= (REPORT_HOUR, REPORT_MIN) and nowm.hour < 23, lambda c: self_ask(bot, c, today)),
             ("eve22", 22 <= nowm.hour < 23, lambda c: evening22(bot, c, today))]
    if nowm.weekday() == 0:  # шпаргалка к созвону — только понедельник
        steps.append(("brief", hm >= (CALL_HOUR - 1, 50) and nowm.hour < 21, lambda c: owner_brief(bot, c, today)))
    if nowm.weekday() == 5:  # суббота: черновик итогов (Пт 20:00 Панама) и отправка в 13:00
        steps.append(("wk_draft", PLAN_HOUR <= nowm.hour < 13, lambda c: weekly_draft(bot, c, today)))
        steps.append(("wk_send", 13 <= nowm.hour < 21, lambda c: weekly_send(bot, c, today)))
    if olga_rest():   # Ольга написала про усталость/конфликт — до утра ничего ей не шлём
        return
    for chat in chats:
        try:
            await fu_tick(bot, chat)
        except Exception as e:
            log.exception("fu_tick: %s", e)
    if nowm.weekday() in DAYS_OFF:
        return
    for chat in chats:
        cid = chat["chat_id"]
        for key, cond, fn in steps:
            if cond and not kv_get(f"{key}:{cid}:{today}"):
                kv_set(f"{key}:{cid}:{today}", 1)
                try:
                    await fn(chat)
                except Exception as e:
                    log.exception("Шаг %s: %s", key, e)


async def focus_scheduler(bot: Bot):
    while True:
        try:
            await focus_tick(bot)
            await format_tick(bot)
            await sync_tick(bot)
            await morning_moves(bot)
            await move_retry_tick(bot)
            await rem_tick(bot)
            if kv_get("dedupe_day") != datetime.now(TZ).strftime("%Y-%m-%d"):
                kv_set("dedupe_day", datetime.now(TZ).strftime("%Y-%m-%d"))
                dn = dedupe_all()
                if dn:
                    day_note("🔁 Убраны дубли:\n" + "\n".join(dn[:20]))
            await ctl_tick(bot)
            await urg_tick(bot)
            await pd_retry_tick(bot)
            await queue_sheet_tick(bot)
            await news_auto_tick(bot)
            await mgr_tick(bot)
            await cash_owner_tick(bot)
            await owner_report_tick(bot)
            await stale_monday_tick(bot)
            await agree_sheet_tick(bot)
        except Exception as e:
            log.exception("Ошибка фокусов: %s", e)
        await asyncio.sleep(60)


async def scheduler(bot: Bot):
    while True:
        try:
            await tick(bot)
        except Exception as e:
            log.exception("Ошибка проверки: %s", e)
        await asyncio.sleep(CHECK_EVERY_MIN * 60)


# ─────────── КОМАНДЫ ВЛАДЕЛИЦЫ ───────────
owner_only = F.chat.type == "private"


def status_text() -> str:
    """Список вопросов с номерами 1, 2, 3… — номера действуют для /done до следующего списка."""
    head = "⏸ Напоминания на паузе.\n\n" if is_paused() else ""
    if datetime.now(TZ).weekday() in DAYS_OFF:
        head += "🌙 Сегодня выходной — напоминаний не будет.\n\n"
    base = "SELECT i.*, c.title FROM items i JOIN chats c ON c.chat_id=i.chat_id WHERE i.status=? ORDER BY i.asked_ts"
    rows, rev, mv = q(base, "open"), q(base, "review"), q(base, "moved")
    num, out = {}, [head.rstrip("\n")] if head else []
    n = 0
    if rows:
        out.append("Ждут ответа:")
        for r in rows:
            n += 1; num[n] = r["id"]
            out.append(f"{n}. {r['question']}\n    спросили {fmt_ts(r['asked_ts'])}, напоминаний: {r['reminders']}")
    if rev:
        out.append("\nЖдут вашего решения (ответ голосом/фото):")
        for r in rev:
            n += 1; num[n] = r["id"]
            out.append(f"{n}. {r['question']}")
    if mv:
        out.append("\n📋 Перенесены в таблицу задач:")
        for r in mv:
            n += 1; num[n] = r["id"]
            out.append(f"{n}. {r['question']}")
    kv_set("num_map", num)
    if not n:
        out.append("Открытых вопросов нет 👍")
    else:
        out.append("\n✅ закрыть · 📅 перенести на день · ✏️ исправить · 🗑 удалить\n"
                   "Или текстом: «1 и 4 закрыть, 8–9 на понедельник, 10 в чек-лист субботы, 12 удалить»")
    kv_set("status_shown", now())
    return "\n".join(out).strip()


def status_markup():
    mp = {int(k): v for k, v in (kv_get("num_map") or {}).items()}
    if not mp:
        return None
    kb = [[InlineKeyboardButton(text=f"✅ {n}", callback_data=f"iq:ok:{iid}"),
           InlineKeyboardButton(text=f"📅 {n}", callback_data=f"iq:day:{iid}"),
           InlineKeyboardButton(text=f"✏️ {n}", callback_data=f"iq:ed:{iid}"),
           InlineKeyboardButton(text=f"🗑 {n}", callback_data=f"iq:rm:{iid}")] for n, iid in sorted(mp.items())[:45]]
    return InlineKeyboardMarkup(inline_keyboard=kb)


def item_day_markup(iid):
    days = [(WD_SHORT[i], i) for i in WORKDAYS]
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📋 Поручением Ольге:", callback_data="iq:noop:0")],
        [InlineKeyboardButton(text="⚡ Завтра", callback_data=f"iq:t:{iid}:tm")]
        + [InlineKeyboardButton(text=w, callback_data=f"iq:t:{iid}:{i}") for w, i in days],
        [InlineKeyboardButton(text="🗂 В чек-лист (планировщик) дня:", callback_data="iq:noop:0")],
        [InlineKeyboardButton(text=w, callback_data=f"iq:c:{iid}:{i}") for w, i in days],
        [InlineKeyboardButton(text="↩️ Назад", callback_data=f"iq:back:{iid}")]])


def item_card_text(n: int, it, where: dict | None = None) -> str:
    st = {"review": "\n   ⏳ ждёт вашего решения (ответ голосом/фото)",
          "moved": "\n   📋 в чек-листе"}.get(it["status"], "")
    if it["status"] == "moved" and where:
        if where.get("status") == "not found":
            st = "\n   ⚠️ в таблице НЕ найдено — нажмите 📅, чтобы поставить заново"
        else:
            st = f"\n   📋 в чек-листе: {_ddmm(where.get('date') or '')} · {where.get('status') or '?'}"
    return (f"{n}. {it['question']}\n   спросили {fmt_ts(it['asked_ts'])}, напоминаний: {it['reminders']}" + st)


def item_card_kb(iid: int):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Закрыть", callback_data=f"iq:ok:{iid}"),
         InlineKeyboardButton(text="📅 Перенести", callback_data=f"iq:day:{iid}")],
        [InlineKeyboardButton(text="✏️ Изменить", callback_data=f"iq:ed:{iid}"),
         InlineKeyboardButton(text="🗑 Удалить", callback_data=f"iq:rm:{iid}")]])


async def show_items(m: Message, note: str = "", head: str = ""):
    """Список вопросов: шапка + каждый вопрос отдельным сообщением со своими кнопками."""
    status_text()  # обновляет номера (num_map) для правок текстом
    mp = sorted({int(k): v for k, v in (kv_get("num_map") or {}).items()}.items())
    top = (note + "\n\n" if note else "") + head
    if not mp:
        return await m.answer((top + "Открытых вопросов нет 👍").strip())
    await m.answer((top + f"Ждут ответа: {len(mp)}. Каждый — отдельным сообщением ниже 👇\n"
                    "Можно и текстом: «1 и 4 закрыть, 3 на понедельник, 5 удалить»").strip())
    # где эти вопросы в таблице сейчас (с учётом переносов Ольги)
    rows = [q1("SELECT * FROM items WHERE id=?", iid) for _, iid in mp[:30]]
    sids = [r["sheet_id"] for r in rows if r and r["status"] == "moved" and r["sheet_id"]]
    where = {}
    if sids:
        data = await sheet_json({"action": "get", "ids": sids})
        where = (data or {}).get("items", {})
    for (n, iid), it in zip(mp[:30], rows):
        if not it:
            continue
        w = where.get(it["sheet_id"]) if it["sheet_id"] else None
        if w and w.get("status") == "Выполнено":
            ex("UPDATE items SET status='resolved', closed_ts=? WHERE id=?", now(), iid)
            await m.answer(f"{n}. ✅ {it['question']}\n   закрыто в чек-листе {_ddmm(w.get('date') or '')}")
            continue
        if w and w.get("status") == "not found":
            ex("UPDATE items SET status='open', sheet_id=NULL WHERE id=?", iid)
        await m.answer(item_card_text(n, it, w), reply_markup=item_card_kb(iid))


async def item_to_task(iid: int, day: str) -> str:
    it = q1("SELECT * FROM items WHERE id=?", iid)
    kind = "question" if it["question"].rstrip().endswith("?") else "task"
    db.execute("""INSERT INTO tasks2(chat_id,kind,text,due,done_def,proof,status,created,day)
                  VALUES(?,?,?,?,'',0,?,?,?)""",
               (it["chat_id"], kind, it["question"][:100], day + " 20:00",
                "approved" if plan_ok(day) else "queued", now(), day))
    db.commit()
    ex("UPDATE items SET status='tasked', closed_ts=? WHERE id=?", now(), iid)
    return f"📋 «{it['question'][:60]}» → поручение на {day_label(day)}"


async def item_to_sheet(iid: int, day: str) -> str:
    it = q1("SELECT * FROM items WHERE id=?", iid)
    ok = False
    if SHEET_URL:
        sid = it["sheet_id"] or "tg:" + str(uuid.uuid4())
        ok = await sheet_call({"action": "add", "id": sid, "date": day, "text": it["question"][:200]})
        if ok:
            ex("UPDATE items SET status='moved', sheet_id=?, closed_ts=? WHERE id=?", sid, now(), iid)
    d = datetime.strptime(day, "%Y-%m-%d")
    return (f"🗂 «{it['question'][:60]}» → в чек-лист на {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}" if ok
            else f"⚠️ «{it['question'][:60]}» — таблица недоступна, не перенесено")


def item_close(iid: int, how: str) -> str:
    it = q1("SELECT * FROM items WHERE id=?", iid)
    ex("UPDATE items SET status=?, closed_ts=? WHERE id=?", "resolved" if how == "ok" else "dismissed", now(), iid)
    return ("✅ " if how == "ok" else "🗑 ") + it["question"][:70]


@router.callback_query(F.data.regexp(r"^iq:(ok|day|ed|rm|t|c|back|noop):"))
async def on_item_btn(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    parts = cb.data.split(":")
    act = parts[1]
    if act == "noop":
        return await cb.answer()
    iid = int(parts[2])
    if act == "back":
        await cb.message.edit_reply_markup(reply_markup=item_card_kb(iid))
        return await cb.answer()
    it = q1("SELECT * FROM items WHERE id=?", iid)
    if not it or it["status"] not in ("open", "review", "moved"):
        return await cb.answer("Уже обработано")
    if act == "day":
        await cb.message.edit_reply_markup(reply_markup=item_day_markup(iid))
        return await cb.answer("Выберите день")
    if act == "ed":
        kv_set("item_edit", iid)
        await cb.answer()
        return await cb.message.answer(f"✏️ Напишите новую формулировку вместо:\n«{it['question']}»",
                                       reply_to_message_id=cb.message.message_id)
    if act in ("ok", "rm"):
        note = item_close(iid, act)
    elif act == "t":
        day = urgent_day() if parts[3] == "tm" else resolve_day(WD_SHORT[int(parts[3])])
        note = await item_to_task(iid, day)
    else:
        note = await item_to_sheet(iid, resolve_day(WD_SHORT[int(parts[3])]))
    await cb.message.edit_text(note[:4000])
    await cb.answer()


STATUS_EDIT_SYSTEM = """Владелица управляет списком своих вопросов к управляющей. Список с номерами:
{lst}
Преврати её сообщение в операции по номерам (диапазон «8–10» = 8, 9, 10):
- "ok" — закрыть (ответ получен / решено);
- "rm" — удалить, больше не напоминать;
- "edit" — новая формулировка text;
- "task" — сделать поручением на день day ("завтра" или "Пн","Вт","Чт","Пт","Сб");
- "sheet" — внести в чек-лист (планировщик) дня day ("Пн","Вт","Чт","Пт","Сб" или "завтра").
Если сообщение не про этот список — {{"ops":[]}}.
Ответь ТОЛЬКО JSON без ```: {{"ops":[{{"op":"ok"|"rm"|"edit"|"task"|"sheet","n":номер,"text":"...","day":"..."}}]}}"""


async def status_edit_free(m: Message) -> bool:
    shown = kv_get("status_shown") or 0
    if now() - shown > 6 * 3600 or shown < (kv_get("plan_shown") or 0) or not re.search(r"\d", m.text or ""):
        return False
    mp = {int(k): v for k, v in (kv_get("num_map") or {}).items()}
    if not mp:
        return False
    lst = "\n".join(f"{n}. {(q1('SELECT question FROM items WHERE id=?', iid) or {'question': ''})['question']}"
                    for n, iid in sorted(mp.items()))
    raw = await ask_claude(max_tokens=2000, system=STATUS_EDIT_SYSTEM.format(lst=lst),
                           messages=[{"role": "user", "content": m.text}])
    ops = parse_json(raw).get("ops", [])
    if not ops:
        return False
    notes = []
    for o in ops:
        iid = mp.get(int(o.get("n") or 0))
        it = q1("SELECT * FROM items WHERE id=?", iid) if iid else None
        if not it or it["status"] not in ("open", "review", "moved"):
            continue
        op, day = o.get("op"), str(o.get("day") or "")
        day_v = urgent_day() if day.lower() == "завтра" else resolve_day(day)
        if op in ("ok", "rm"):
            notes.append(item_close(iid, op))
        elif op == "edit" and o.get("text"):
            ex("UPDATE items SET question=? WHERE id=?", str(o["text"])[:300], iid)
            notes.append(f"✏️ {o['text'][:70]}")
        elif op == "task":
            notes.append(await item_to_task(iid, day_v))
        elif op == "sheet":
            notes.append(await item_to_sheet(iid, day_v))
    await show_items(m, "\n".join(notes) if notes else "Ничего не изменено.")
    return True


@router.message(owner_only, Command("start", "help"))
async def cmd_help(m: Message):
    if not is_owner(m.from_user.id):
        return await m.answer("Готово ✅ Сюда будут приходить напоминания о рабочих вопросах, "
                              "если не получится написать в обычный чат. Отвечать нужно в обычном чате.")
    await m.answer("Кнопки внизу: 📝 План · 🎯 Фокусы · ➕ Поручение · ❓ Вопрос Ольге · "
                   "🗑 Почистить поручения · 📰 Новости · 📊 Статус",
                   reply_markup=owner_keyboard())
    await m.answer(
        "Я слежу за вашим чатом и напоминаю, если на ваш вопрос долго нет ответа.\n\n"
        "/status — открытые вопросы\n/check — проверить переписку сейчас\n"
        "/remind — отправить напоминания сейчас\n/done 5 — закрыть вопрос №5 (/done all — все)\n"
        "/pause, /resume — выключить / включить напоминания\n"
        "/export — прислать переписку файлом\n"
        "/plan — план Ольги на утверждение, /ok — утвердить\n"
        "/focus — только фокусы, /tasks — только поручения\n"
        "/news — новости Codo и их статус\n"
        "/queue — что получит Ольга, /edit 3 текст — исправить, /del 2 — убрать\n"
        "/skill текст — навык недели, /send_now — отправить сейчас\n"
        "Фото с подписью сюда = задача с фото; пересланная новость = новость в план\n"
        "/bz — база знаний управляющего, /bz_file — вся база файлом\n"
        "«БЗ: …» сюда или «в базу знаний» в чате с Ольгой — добавить знание\n"
        "Любое сообщение или голосовое сюда = новые задачи для Ольги\n"
        "\n"
        "Чтобы я изучил старую переписку — пришлите файл result.json (экспорт чата из Telegram Desktop).")


@router.message(owner_only, Command("status"))
async def cmd_status(m: Message):
    if is_owner(m.from_user.id):
        await show_items(m)


@router.message(owner_only, Command("check"))
async def cmd_check(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    await m.answer("Проверяю переписку…")
    for chat in q("SELECT * FROM chats"):
        try:
            await analyze_chat(chat["chat_id"], bot=bot)
        except Exception as e:
            await m.answer(f"Ошибка анализа «{chat['title']}»: {e}")
    await show_items(m)


@router.message(owner_only, Command("remind"))
async def cmd_remind(m: Message, bot: Bot):
    if is_owner(m.from_user.id):
        await send_reminders(bot, force=True)
        await m.answer("Напоминания отправлены (если были открытые вопросы).")


@router.message(owner_only, Command("done"))
async def cmd_done(m: Message, command: CommandObject):
    if not is_owner(m.from_user.id):
        return
    arg = (command.args or "").strip().lower()
    if arg == "all":
        ex("UPDATE items SET status='dismissed', closed_ts=? WHERE status IN ('open','review')", now())
        return await m.answer("Все вопросы закрыты.")
    nums = [int(x) for x in re.findall(r"\d+", arg)]
    if not nums:
        return await m.answer("Укажите номер из списка /status: /done 5")
    num_map = {int(k): v for k, v in (kv_get("num_map") or {}).items()}
    closed, unknown = [], []
    for n in nums:
        iid = num_map.get(n)
        if not iid:
            unknown.append(n); continue
        it = q1("SELECT * FROM items WHERE id=?", iid)
        if it and it["status"] in ("open", "review", "moved"):
            ex("UPDATE items SET status='dismissed', closed_ts=? WHERE id=?", now(), iid)
            closed.append(f"• {it['question']}")
    msg = ("Закрыто:\n" + "\n".join(closed)) if closed else "Ничего не закрыто."
    if unknown:
        msg += f"\nНет в последнем списке: {', '.join(map(str, unknown))}."
    await show_items(m, msg)


@router.message(owner_only, Command("export"))
async def cmd_export(m: Message, bot: Bot):
    """Присылает переписку текстовым файлом (для анализа)."""
    if not is_owner(m.from_user.id):
        return
    from aiogram.types import BufferedInputFile
    for chat in q("SELECT * FROM chats"):
        owner, other = owner_name_for(chat), chat["title"]
        rows = q("SELECT * FROM msgs WHERE chat_id=? AND deleted=0 ORDER BY ts", chat["chat_id"])
        if not rows:
            continue
        lines = [f"Переписка: {owner} — {other}, сообщений: {len(rows)}", ""]
        for r in rows:
            who = owner if r["who"] == "owner" else ("БОТ" if r["who"] == "bot" else other)
            lines.append(f"[{datetime.fromtimestamp(r['ts'], TZ).strftime('%d.%m.%Y %H:%M')}] {who}: {r['text']}")
        data = "\n".join(lines).encode("utf-8")
        await bot.send_document(m.chat.id, BufferedInputFile(data, filename=f"perepiska_{other}.txt"),
                                caption=f"Переписка с {other}: {len(rows)} сообщений")


@router.message(owner_only, Command("pause"))
async def cmd_pause(m: Message):
    if is_owner(m.from_user.id):
        ex("INSERT OR REPLACE INTO kv(k,v) VALUES('paused','1')")
        await m.answer("⏸ Напоминания выключены. Включить: /resume")


@router.message(owner_only, Command("resume"))
async def cmd_resume(m: Message):
    if is_owner(m.from_user.id):
        ex("INSERT OR REPLACE INTO kv(k,v) VALUES('paused','0')")
        await m.answer("▶️ Напоминания включены.")


@router.callback_query(F.data.regexp(r"^(ok|re|no):\d+$"))
async def on_button(cb: CallbackQuery, bot: Bot):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    action, iid = cb.data.split(":")
    it = q1("SELECT * FROM items WHERE id=?", int(iid))
    if not it or it["status"] != "review":
        await cb.answer("Уже разобрано")
        return await cb.message.edit_reply_markup(reply_markup=None)
    if action == "ok":
        ex("UPDATE items SET status='resolved', closed_ts=? WHERE id=?", now(), it["id"])
        note = "✅ Отмечено: ответ принят."
    elif action == "no":
        ex("UPDATE items SET status='dismissed', closed_ts=? WHERE id=?", now(), it["id"])
        note = "🗑 Вопрос закрыт как неактуальный."
    else:
        ex("UPDATE items SET status='open', closed_ts=NULL WHERE id=?", it["id"])
        chat = q1("SELECT * FROM chats WHERE chat_id=?", it["chat_id"])
        ok = await remind_items(bot, chat, [q1("SELECT * FROM items WHERE id=?", it["id"])])
        note = "🔔 Напоминание отправлено." if ok else "🔔 Вопрос снова открыт, напомню позже."
    await cb.message.edit_text((cb.message.text or "") + "\n\n" + note)
    await cb.answer()


@router.callback_query(F.data.regexp(r"^(fok|fed|fno):-?\d+:\d{4}-\d{2}-\d{2}$"))
async def on_focus_button(cb: CallbackQuery, bot: Bot):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    action, cid, key = cb.data.split(":", 2)
    k = f"focus:{cid}:{key}"
    draft = kv_get(k)
    if not draft or draft.get("status") == "sent":
        await cb.answer("Уже неактуально")
        return await cb.message.edit_reply_markup(reply_markup=None)
    if action == "fed":
        kv_set("focus_edit", k)
        await cb.answer()
        return await cb.message.answer("Пришлите фокусы одним сообщением — каждый с новой строки. Я заменю список.")
    draft["status"] = "approved" if action == "fok" else "cancelled"
    kv_set(k, draft)
    chat = q1("SELECT * FROM chats WHERE chat_id=?", int(cid))
    today = datetime.now(TZ).strftime("%Y-%m-%d")
    # если утро уже наступило — отправляем сразу
    if action == "fok" and key == today and datetime.now(TZ).hour >= FOCUS_SEND_HOUR and chat:
        await send_focus_list(bot, chat, force=True)
        draft = kv_get(k)
    await cb.message.edit_text(focus_text_owner(draft))
    await cb.answer()


@router.message(owner_only, F.document)
async def on_document(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    if not (m.document.file_name or "").lower().endswith(".json"):
        return await owner_file(m)
    await m.answer("Читаю историю…")
    f = await bot.download(m.document)
    try:
        data = json.loads(f.read().decode("utf-8"))
        imported = import_export(data, m.from_user.id)
    except Exception as e:
        return await m.answer(f"Не получилось прочитать файл: {e}")
    if not imported:
        return await m.answer("В файле не нашлось личных чатов.")
    for cid, title, n in imported:
        await m.answer(f"«{title}»: загружено сообщений — {n}. Анализирую последние {LOOKBACK_DAYS} дн…")
        try:
            await analyze_chat(cid, delay_first=True)
        except Exception as e:
            await m.answer(f"Ошибка анализа: {e}")
    await m.answer(status_text() + f"\n\nЕсли что-то уже неактуально — закройте через /done. "
                   f"Первые напоминания по этим вопросам уйдут не раньше чем через {REMIND_EVERY_H:g} ч.")




# ─────────── КНОПКИ ОЛЬГИ ПОД ПОРУЧЕНИЯМИ ───────────
DUE_IN_TEXT = re.compile(r"\s*—\s*до\s+(?:[А-Яа-я]{2}\s+)?\d{1,2}\.\d{2}(?:\.\d{2,4})?(?:\s+\d{1,2}:\d{2})?")


def line_for_date(t, date: str) -> str:
    """Строка для чек-листа: срок = выбранный день (а не старый срок поручения)."""
    old = (t["due"] or "")
    hm = old[11:16] if len(old) >= 16 else "20:00"
    new_due = f"{date} {hm}"
    ex("UPDATE tasks2 SET due=? WHERE id=?", new_due, t["id"])
    t2 = dict(t)
    t2["due"] = new_due
    t2["text"] = DUE_IN_TEXT.sub("", t["text"] or "").strip()
    return task_line(t2)[:450]


def pd_kb(t) -> InlineKeyboardMarkup:
    """Кнопки выбора дня для «В чек-лист»: ближайшие рабочие дни + день срока поручения."""
    from datetime import timedelta
    today = datetime.now(TZ)
    days, d = [], today
    while len(days) < 6:
        if d.weekday() not in DAYS_OFF:
            days.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    due = (t["due"] or "")[:10]
    if due and due >= today.strftime("%Y-%m-%d"):
        due = shift_workday(due)
        if due not in days:
            days.append(due)
    btns = []
    for k in days:
        dd = datetime.strptime(k, "%Y-%m-%d")
        lab = ("Сегодня" if k == today.strftime("%Y-%m-%d") else f"{WD_SHORT[dd.weekday()]} {dd.strftime('%d.%m')}")
        if k == due:
            lab = "⏰ " + lab + " (срок)"
        btns.append(InlineKeyboardButton(text=lab, callback_data=f"ot:pd:{t['id']}:{k.replace('-', '')}"))
    rows = [btns[i:i + 3] for i in range(0, len(btns), 3)]
    rows.append([InlineKeyboardButton(text="↩️ Назад", callback_data=f"ot:b:{t['id']}")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data.regexp(r"^ot:((d|p|c|x|b):\d+|pd:\d+:\d{8})$"))
async def on_olga_task(cb: CallbackQuery, bot: Bot):
    parts = cb.data.split(":")
    act, tid = parts[1], parts[2]
    pd_date = f"{parts[3][:4]}-{parts[3][4:6]}-{parts[3][6:]}" if act == "pd" else None
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(tid))
    if not t:
        return await cb.answer("Задача не найдена")
    chat = q1("SELECT * FROM chats WHERE chat_id=?", t["chat_id"])
    if cb.from_user.id not in (t["chat_id"],) and not is_owner(cb.from_user.id):
        return await cb.answer()
    who = "Екатерина" if is_owner(cb.from_user.id) else chat["title"]
    if act == "x":
        return await cb.answer("Уже обработано")
    if act in ("p", "pd") and t["status"] in ("planned", "done", "cancelled"):
        return await cb.answer("Уже обработано")
    if act == "d":
        ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), t["id"])
        await sheet_done(t)
        await cb.answer("✅ Отмечено выполненным")
        await notify_day(bot, chat, kind='skip', text=f"✅ {who}: выполнено — «{t['text']}»")
        if t["proof"] and NUDGE_ENABLED:
            await _to_olga(bot, chat, f"🤖 Отмечено ✅ «{t['text']}». Пришлите, пожалуйста, "
                                      f"{t['done_def'] or 'фото или скрин результата'}.")
    elif act == "p":   # на какой день — кнопки прямо под этим же сообщением
        await cb.answer("Выберите день 👇")
        try:
            await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=t["chat_id"],
                                                message_id=cb.message.message_id, reply_markup=pd_kb(t))
        except Exception as e:
            log.warning("Выбор даты для чек-листа: %s", e)
        return
    elif act == "b":   # «назад» из выбора дня
        await cb.answer()
    elif act == "pd":
        date = pd_date
        ok = False
        kv_set(f"pd_date:{t['id']}", date)
        if SHEET_URL:
            sid = "tg:" + str(uuid.uuid4())   # всегда новая строка на выбранный день
            ok = await sheet_call({"action": "add", "id": sid, "date": date, "text": line_for_date(t, date)})
            if ok:
                ex("UPDATE tasks2 SET sheet_id=? WHERE id=?", sid, t["id"])
            else:
                ex("UPDATE tasks2 SET sheet_id=NULL WHERE id=?", t["id"])   # повторит pd_retry_tick
        ex("UPDATE tasks2 SET status='planned' WHERE id=?", t["id"])
        d = datetime.strptime(date, "%Y-%m-%d")
        lab = f"{WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}"
        await cb.answer(f"📋 В чек-лист на {lab}" if ok else f"⏳ Таблица занята — поставлю на {lab} через пару минут")
        await notify_day(bot, chat, kind='skip', text=f"📋 {who} перенесла в чек-лист на {lab}: «{t['text']}»")
    elif act == "c":
        kv_set(f"comment_wait:{t['chat_id']}", {"id": t["id"], "ts": now()})
        await cb.answer()
        await _to_olga(bot, chat, (f"💬 Напишите ответ на вопрос «{t['text']}» следующим сообщением." if t["kind"] == "question"
                                   else f"💬 Напишите комментарий к поручению «{t['text']}» следующим сообщением."))
        return
    if not is_owner(cb.from_user.id):
        asyncio.create_task(olga_active(bot, chat))
    try:  # кнопки под этим поручением меняем на итог
        ids = kv_get(f"cl_tasks:{cb.message.message_id}")
        kb = (task_buttons([r for r in (q1("SELECT * FROM tasks2 WHERE id=?", i) for i in ids) if r]) if ids
              else one_task_buttons(q1("SELECT * FROM tasks2 WHERE id=?", t["id"])))
        await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=t["chat_id"],
                                            message_id=cb.message.message_id, reply_markup=kb)
    except Exception as e:
        log.warning("Кнопки не обновлены: %s", e)


async def olga_comment(bot: Bot, m: Message) -> bool:
    w = kv_get(f"comment_wait:{m.chat.id}")
    if not w or now() - w["ts"] > 1800:
        return False
    ex("DELETE FROM kv WHERE k=?", f"comment_wait:{m.chat.id}")
    if w.get("ids"):  # комментарий ко всему списку
        text = msg_text(m)
        for i in w["ids"]:
            ex("UPDATE tasks2 SET comment=COALESCE(comment||' | ','')||? WHERE id=?", text[:500], i)
        chat = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
        names = [q1("SELECT text FROM tasks2 WHERE id=?", i)["text"] for i in w["ids"]]
        await notify_day(bot, chat, kind='skip', text=f"💬 {chat['title']} по списку ({len(names)}):\n{text}\n\nК задачам:\n"
                           + "\n".join(f"• {x}" for x in names))
        return True
    t = q1("SELECT * FROM tasks2 WHERE id=?", w["id"])
    text = msg_text(m)
    ex("UPDATE tasks2 SET comment=COALESCE(comment||' | ','')||? WHERE id=?", text[:500], w["id"])
    if t and t["kind"] == "question":  # ответ на вопрос закрывает его
        ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), w["id"])
    chat = q1("SELECT * FROM chats WHERE chat_id=?", m.chat.id)
    await notify_day(bot, chat, kind='skip', text=f"💬 {chat['title']} по поручению «{t['text']}»:\n{text}")
    return True



# ─────────── ОТВЕТЫ ОЛЬГИ В ЧАТЕ → ЗАКРЫТИЕ ПОРУЧЕНИЙ ───────────
REPLY_WAIT = int(os.getenv("REPLY_WAIT", "180"))   # ждём 3 минуты тишины и разбираем её сообщения пачкой
_rw_gen: dict = {}

REPLY_SYSTEM = """Управляющая пиццерии пишет в рабочий чат владелице. У неё есть открытые поручения и вопросы владелицы:
{tasks}
Ниже — её новые сообщения. Определи, к каким поручениям они относятся:
- "done" — она прямо сообщает, что поручение ВЫПОЛНЕНО («сделала», «готово», «отправила», «помыли», присылает
  результат или фото результата), либо по существу ОТВЕЧАЕТ на вопрос владелицы (даёт информацию, цифры, решение);
- "comment" — пишет по поручению, но оно не выполнено («сделаю завтра», «не успела», «нет поставки», уточняет).
Сообщения не про эти поручения пропусти. Если не уверена, к какому поручению относится, — пропусти.
ОЧЕНЬ ВАЖНО: перед её сообщениями дан блок «Владелица только что писала в чате». Если её сообщение (в т.ч. фото)
отвечает на ЭТИ слова владелицы, а не на поручение из списка — ПРОПУСТИ его, не привязывай ни к чему.
Привязывай только когда совпадает тема: те же предмет, человек, документ, цифра. Похожее слово — не повод.
Фото без подписи привязывай только если сразу перед ним она написала про это поручение или нажала «Ответить» на него.
Пометка «(ответ на N)» значит, что она нажала «Ответить» на сообщение с поручением N.
Сообщения пронумерованы [1], [2]… В "m" перечисли номера ЕЁ сообщений, которые относятся к поручению
(включая фото и цифры). Фото без подписи сразу после текста про поручение — тоже к нему.
note — коротко её словами, о чём сообщение (до 100 символов).
Ответь ТОЛЬКО JSON без ```: {{"res":[{{"n":номер,"st":"done"|"comment","m":[1,2],"note":"..."}}]}}"""


def reply_watch(bot: Bot, m: Message):
    """Каждое сообщение Ольги откладываем; через 3 минуты тишины разбираем все новые разом."""
    cid = m.chat.id
    asyncio.create_task(ctl_olga_msg(bot, m))
    w = kv_get(f"rw:{cid}") or {"ids": [], "rt": {}}
    w.setdefault("ph", {})
    w["ids"].append(m.message_id)
    if m.photo:
        w["ph"][str(m.message_id)] = m.photo[-1].file_id
    elif m.document and (m.document.mime_type or "").startswith("image/"):
        w["ph"][str(m.message_id)] = m.document.file_id
    r = m.reply_to_message
    if r:
        t = q1("SELECT id FROM tasks2 WHERE chat_id=? AND cl_msg_id=? AND cl_task_id IS NULL", cid, r.message_id)
        if t:
            w["rt"][str(m.message_id)] = t["id"]
    kv_set(f"rw:{cid}", w)
    _rw_gen[cid] = _rw_gen.get(cid, 0) + 1
    asyncio.create_task(_reply_later(bot, cid, _rw_gen[cid]))


async def _reply_later(bot: Bot, cid: int, gen: int):
    await asyncio.sleep(REPLY_WAIT)
    if _rw_gen.get(cid) != gen:
        return  # она написала ещё — разберёт следующий запуск
    for _ in range(8):  # голосовые ещё расшифровываются — подождём
        if not q1("SELECT 1 FROM msgs WHERE chat_id=? AND pending=1 AND ts>?", cid, now() - 900):
            break
        await asyncio.sleep(30)
    try:
        await reply_batch(bot, cid)
    except Exception as e:
        log.warning("Разбор ответов Ольги: %s", e)


async def reply_batch(bot: Bot, cid: int):
    w = kv_get(f"rw:{cid}") or {}
    ex("DELETE FROM kv WHERE k=?", f"rw:{cid}")
    ids = w.get("ids") or []
    ph = w.get("ph") or {}
    rt_map = w.get("rt") or {}
    today = datetime.now(TZ).strftime("%Y-%m-%d")
    # открытые + выполненные за последние 6 часов (фото-подтверждение часто приходит после ✅)
    open_ = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question')
                 AND (status='sent' OR (status='done' AND done_ts>?)) ORDER BY sent_date, id""", cid, now() - 6 * 3600)
    msgs_ = []
    for mid in ids:
        r = q1("SELECT text FROM msgs WHERE chat_id=? AND msg_id=? AND deleted=0", cid, mid)
        txt = ((r["text"] if r else "") or "").strip()
        if len(txt) >= 2 or str(mid) in ph:
            msgs_.append((mid, txt))
    if not msgs_:
        return

    def ev_add(tid, mid, txt):
        clean = re.sub(r"^\[фото\]\s*(подпись:\s*)?", "", txt).strip()
        if not clean and str(mid) not in ph:
            return
        if q1("SELECT 1 FROM ev WHERE chat_id=? AND msg_id=? AND COALESCE(task_id,0)=?", cid, mid, tid or 0):
            return
        ex("INSERT INTO ev(chat_id,task_id,msg_id,text,file_id,day,ts) VALUES(?,?,?,?,?,?,?)",
           cid, tid, mid, clean[:1000], ph.get(str(mid)), today, now())

    if not open_:  # поручений нет — фото сохраним «без привязки», ИИ не вызываем
        for mid, txt in msgs_:
            if str(mid) in ph:
                ev_add(None, mid, txt)
        return
    num = {t["id"]: i for i, t in enumerate(open_, 1)}
    lines = []
    for j, (mid, txt) in enumerate(msgs_, 1):
        rt = rt_map.get(str(mid))
        lines.append(f"[{j}] " + (f"(ответ на {num[rt]}) " if rt in num else "") + (txt[:800] or "[фото]"))
    tasks = "\n".join(f"{i}. {'Вопрос' if t['kind'] == 'question' else 'Поручение'}: {t['text']}"
                      + (" (уже отмечено выполненным — её сообщение может быть подтверждением/фото)"
                         if t["status"] == "done" else "")
                      for i, t in enumerate(open_, 1))
    t_first = q1("SELECT MIN(ts) t FROM msgs WHERE chat_id=? AND msg_id IN (%s)" % ",".join("?" * len(ids)), cid, *ids)["t"] or now()
    own = q("SELECT text FROM msgs WHERE chat_id=? AND who='owner' AND ts>=? AND ts<=? ORDER BY ts DESC LIMIT 6",
            cid, t_first - 3600, now())
    ctx = ("Владелица только что писала в чате (последний час):\n" + "\n".join(f"— {r['text'][:300]}" for r in reversed(own))
           + "\n\nЕё (управляющей) новые сообщения:\n") if own else ""
    raw = await ask_claude(max_tokens=800, system=REPLY_SYSTEM.format(tasks=tasks),
                           messages=[{"role": "user", "content": ctx + "\n---\n".join(lines)}])
    res = parse_json(raw).get("res", [])
    chat = q1("SELECT * FROM chats WHERE chat_id=?", cid)
    done, notes = [], []
    seen, used = set(), set()
    for x in res:
        try:
            n = int(x.get("n") or 0)
        except (TypeError, ValueError):
            continue
        if not 1 <= n <= len(open_) or n in seen:
            continue
        seen.add(n)
        t = open_[n - 1]
        for j in x.get("m") or []:
            try:
                mid, txt = msgs_[int(j) - 1]
            except (ValueError, IndexError, TypeError):
                continue
            ev_add(t["id"], mid, txt)
            used.add(mid)
        for mid, txt in msgs_:  # «Ответить» на поручение — точная привязка
            if rt_map.get(str(mid)) == t["id"] and mid not in used:
                ev_add(t["id"], mid, txt)
                used.add(mid)
        note = str(x.get("note") or "")[:150]
        if t["status"] == "done":
            continue  # уже закрыто — только сохранили подтверждение
        if note:
            ex("UPDATE tasks2 SET comment=COALESCE(comment||' | ','')||? WHERE id=?", note, t["id"])
        if x.get("st") == "done":
            ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), t["id"])
            if t["kind"] == "question":
                ex("UPDATE items SET status='resolved', closed_ts=? WHERE chat_id=? AND question=? AND status='open'",
                   now(), cid, t["text"])
            kv_set(f"rw_done:{t['id']}", now())
            await sheet_done(t)
            await _task_buttons_refresh(bot, chat, t["id"])
            done.append(t)
            notes.append(f"✅ «{t['text'][:80]}»\n   💬 {note}")
        else:
            notes.append(f"💬 «{t['text'][:80]}» — не закрыто\n   {note}")
    for mid, txt in msgs_:  # фото, которые не удалось привязать
        if mid not in used and str(mid) in ph:
            ev_add(None, mid, txt)
    if not notes:
        return
    kb = None
    if done:
        kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
            text=f"↩️ Не закрыто: {t['text'][:30]}", callback_data=f"rw:undo:{t['id']}")] for t in done[:10]])
    if QUIET_DAY:
        return  # её ответы и фото придут в итоге 22:00 карточками с кнопками 👍 / ✏️ / ↩️
    await notify_owner(bot, chat, f"🤖 {chat['title']} ответила в чате:\n\n" + "\n\n".join(notes)
                       + ("\n\nЗакрыто по её словам. Если ошибка — нажмите кнопку ниже." if done else ""), kb)


async def _task_buttons_refresh(bot: Bot, chat, tid: int):
    """Кнопки под отдельным сообщением с поручением — показать итог."""
    t = q1("SELECT * FROM tasks2 WHERE id=?", tid)
    if not t or not t["cl_msg_id"] or t["cl_task_id"] is not None:
        return
    try:
        await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=t["chat_id"],
                                            message_id=t["cl_msg_id"], reply_markup=one_task_buttons(t))
    except Exception as e:
        log.warning("Кнопки поручения: %s", e)


@router.callback_query(F.data.regexp(r"^rw:undo:\d+$"))
async def on_reply_undo(cb: CallbackQuery, bot: Bot):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(cb.data.split(":")[2]))
    if not t or t["status"] != "done":
        return await cb.answer("Уже изменено")
    ex("UPDATE tasks2 SET status='sent', done_ts=NULL WHERE id=?", t["id"])
    for x in (t["sheet_id"], t["link_id"]):
        if x and ":base:" not in x:
            await sheet_call({"action": "status", "id": x, "status": "В работе"})
    chat = q1("SELECT * FROM chats WHERE chat_id=?", t["chat_id"])
    await _task_buttons_refresh(bot, chat, t["id"])
    await cb.answer("↩️ Вернул в открытые")
    await cb.message.answer(f"↩️ «{t['text']}» снова открыто — будет в остатках и в 18:00.")


# ─────────── НАПОМИНАНИЯ ДЛЯ ВЛАДЕЛИЦЫ ───────────
OWNER_TZ = ZoneInfo(os.getenv("OWNER_TIMEZONE", "America/Panama"))
REM_RE = re.compile(r"^\W*напомн", re.I)
REM_NOT = re.compile(r"^\W*напомн\w*\s+(ольг|ей\b|управ)", re.I)   # «напомни Ольге…» — это поручение
REM_NAG_EVERY, REM_NAG_MAX = 2 * 3600, 3
REM_REPEAT = {"none": "", "daily": "каждый день", "weekdays": "по будням", "weekly": "каждую неделю",
              "monthly": "каждый месяц"}

REM_SYSTEM = """Владелица просит напомнить ЕЙ САМОЙ о деле. Сейчас у неё (Панама): {now}.
Определи:
- text — что сделать, коротко, с большой буквы, без слов «напомни мне»;
- when — дата и время первого напоминания "ГГГГ-ММ-ДД ЧЧ:ММ" по ЕЁ времени (Панама).
  Если сказано «по Москве / МСК» — переведи: Панама = Москва минус 8 часов.
  Время не указано — 09:00. День не указан: если время ещё не прошло — сегодня, иначе завтра.
  «через 2 часа», «через 30 минут» — считай от текущего времени.
- repeat — "none" | "daily" | "weekdays" (Пн–Пт) | "weekly" (каждую неделю в этот день) | "monthly" (каждый месяц этого числа).
- has_date — true, если она назвала день/дату («завтра», «в пятницу», «5-го», «через 2 часа»), иначе false;
- has_time — true, если назвала время, иначе false.
Ответь ТОЛЬКО JSON без ```: {{"text":"...","when":"ГГГГ-ММ-ДД ЧЧ:ММ","repeat":"none","has_date":true,"has_time":true}}"""


def rem_fmt(ts: int) -> str:
    d = datetime.fromtimestamp(ts, OWNER_TZ)
    return f"{WD_SHORT[d.weekday()]} {d.strftime('%d.%m, %H:%M')}"


def rem_next(ts: int, repeat: str, mday: int = 0) -> int:
    """Следующее срабатывание повторяющегося напоминания (после текущего момента)."""
    from datetime import timedelta
    d = datetime.fromtimestamp(ts, OWNER_TZ)
    while True:
        if repeat == "daily":
            d += timedelta(days=1)
        elif repeat == "weekdays":
            d += timedelta(days=1)
            while d.weekday() >= 5:
                d += timedelta(days=1)
        elif repeat == "weekly":
            d += timedelta(days=7)
        elif repeat == "monthly":
            import calendar
            y, mth = (d.year + 1, 1) if d.month == 12 else (d.year, d.month + 1)
            day = min(mday or d.day, calendar.monthrange(y, mth)[1])
            d = d.replace(year=y, month=mth, day=day)
        else:
            return 0
        if d.timestamp() > now():
            return int(d.timestamp())


async def rem_create(m: Message, text: str, edit_id: int | None = None, task: bool = False):
    raw = await ask_claude(max_tokens=400, system=REM_SYSTEM.format(
        now=datetime.now(OWNER_TZ).strftime("%A %d.%m.%Y %H:%M")), messages=[{"role": "user", "content": text}])
    d = parse_json(raw)
    try:
        when = datetime.strptime(d["when"], "%Y-%m-%d %H:%M").replace(tzinfo=OWNER_TZ)
        what = str(d["text"]).strip()[:200]
    except Exception:
        return await m.answer("Не понял, когда напомнить. Напишите, например: «Напомни завтра в 10 оплатить аренду».")
    timed = 1 if d.get("has_time", True) else 0
    if task and not edit_id and not d.get("has_date"):   # дату не назвала — даём выбрать кнопками
        kv_set("rem_pending", {"text": what, "hm": when.strftime("%H:%M") if timed else "", "ts": now()})
        return await m.answer(f"📅 Когда? «{what}»" + (f" (в {when.strftime('%H:%M')})" if timed else ""),
                              reply_markup=rem_days_kb("rd:new"))
    rpt = d.get("repeat") if d.get("repeat") in REM_REPEAT else "none"
    ts = int(when.timestamp())
    mday = when.day if rpt == "monthly" else 0
    if ts <= now() and rpt != "none":
        ts = rem_next(ts, rpt, mday)
    if ts <= now():
        ts = now() + 60
    if edit_id:
        ex("UPDATE rem SET text=?, next_ts=?, repeat=?, mday=?, timed=?, status='active', nags=0 WHERE id=?",
           what, ts, rpt, mday, timed, edit_id)
        rid = edit_id
    else:
        cur = db.execute("INSERT INTO rem(text,next_ts,repeat,mday,timed,created) VALUES(?,?,?,?,?,?)",
                         (what, ts, rpt, mday, timed, now()))
        db.commit()
        rid = cur.lastrowid
    cal = await rem_cal_sync(rid)
    await m.answer(rem_card(rid) + cal, reply_markup=rem_item_kb(rid))


def rem_card(rid: int) -> str:
    r = q1("SELECT * FROM rem WHERE id=?", rid)
    when = rem_fmt(r["next_ts"]) if r["timed"] else rem_fmt(r["next_ts"]).split(",")[0] + " (весь день)"
    return (f"⏰ {when} (Панама)" + (f", {REM_REPEAT[r['repeat']]}" if r["repeat"] != "none" else "") + f"\n{r['text']}")


def rem_item_kb(rid: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✏️ Изменить", callback_data=f"rm:ed:{rid}"),
        InlineKeyboardButton(text="📅 Другая дата", callback_data=f"rm:dt:{rid}"),
        InlineKeyboardButton(text="🗑 Удалить", callback_data=f"rm:del:{rid}")]])


def rem_days_kb(prefix: str):
    from datetime import timedelta
    t = datetime.now(OWNER_TZ)
    btn = [InlineKeyboardButton(text="Сегодня", callback_data=f"{prefix}:0"),
           InlineKeyboardButton(text="Завтра", callback_data=f"{prefix}:1")]
    more = [InlineKeyboardButton(text=f"{WD_SHORT[(t + timedelta(days=i)).weekday()]} {(t + timedelta(days=i)).strftime('%d.%m')}",
                                 callback_data=f"{prefix}:{i}") for i in range(2, 8)]
    return InlineKeyboardMarkup(inline_keyboard=[btn, more[:3], more[3:]])


async def rem_cal_sync(rid: int) -> str:
    """Событие в Google Календаре «🍕 Пиццерия»: создать / обновить / удалить по состоянию напоминания."""
    if not SHEET_URL:
        return ""
    r = q1("SELECT * FROM rem WHERE id=?", rid)
    if not r:
        return ""
    if r["status"] == "deleted":
        if r["cal_id"]:
            await sheet_json({"action": "cal", "op": "delete", "event_id": r["cal_id"]})
        return ""
    title = ("✅ " if r["status"] == "done" else "") + "🍕 " + r["text"]
    start = r["next_ts"]
    if not r["timed"]:   # весь день: полдень по Панаме, чтобы дата не съехала
        d = datetime.fromtimestamp(start, OWNER_TZ)
        start = int(d.replace(hour=12, minute=0).timestamp())
    res = await sheet_json({"action": "cal", "op": "update" if r["cal_id"] else "add", "event_id": r["cal_id"] or "",
                            "title": title, "start": start * 1000, "all_day": not r["timed"]})
    if res and res.get("event_id"):
        if res["event_id"] != r["cal_id"]:
            ex("UPDATE rem SET cal_id=? WHERE id=?", res["event_id"], rid)
        return "\n📅 В календаре «🍕 Пиццерия»"
    return "\n⚠️ В календарь не попало (проверьте Bot.gs)"


def rem_kb(rid: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Сделано", callback_data=f"rm:ok:{rid}"),
        InlineKeyboardButton(text="⏰ Через 1 час", callback_data=f"rm:h1:{rid}"),
        InlineKeyboardButton(text="📅 Завтра", callback_data=f"rm:tm:{rid}")]])


async def rem_send_owner(bot: Bot, text: str, markup=None):
    chat = main_chat()
    targets = owner_targets(chat) if chat else list(OWNER_IDS)
    for t in targets:
        try:
            await bot.send_message(t, text, reply_markup=markup)
        except Exception as e:
            log.warning("Напоминание не отправлено: %s", e)


async def rem_tick(bot: Bot):
    t = now()
    if SHEET_URL and t - (kv_get("cal_backfill_try") or 0) > 3600 and not kv_get("cal_backfill"):
        kv_set("cal_backfill_try", t)   # старые напоминания тоже в календарь (пробуем раз в час, пока не получится)
        ok = True
        for r in q("SELECT id FROM rem WHERE status IN ('active','sent') AND cal_id IS NULL"):
            ok = "📅" in (await rem_cal_sync(r["id"])) and ok
        if ok:
            kv_set("cal_backfill", t)
    for r in q("SELECT * FROM rem WHERE status='active' AND next_ts<=?", t):
        ex("UPDATE rem SET status='sent', last_sent=?, nags=0 WHERE id=?", t, r["id"])
        await rem_send_owner(bot, f"⏰ {r['text']}", rem_kb(r["id"]))
    for r in q("SELECT * FROM rem WHERE status='sent' AND nags<? AND ?-last_sent>=?", REM_NAG_MAX, t, REM_NAG_EVERY):
        ex("UPDATE rem SET last_sent=?, nags=nags+1 WHERE id=?", t, r["id"])
        await rem_send_owner(bot, f"⏰ Напоминаю ещё раз: {r['text']}", rem_kb(r["id"]))


def rem_after_done(r) -> str:
    if r["repeat"] != "none":
        nxt = rem_next(r["next_ts"], r["repeat"], r["mday"] or 0)
        ex("UPDATE rem SET status='active', next_ts=?, nags=0 WHERE id=?", nxt, r["id"])
        return f"✅ {r['text']}\nСледующее: {rem_fmt(nxt)}"
    ex("UPDATE rem SET status='done', nags=0 WHERE id=?", r["id"])
    return f"✅ {r['text']} — сделано"


def rem_list_text() -> str:
    rows = q("SELECT * FROM rem WHERE status IN ('active','sent') ORDER BY next_ts")
    if not rows:
        return ("⏰ Напоминаний нет.\n\nЧтобы поставить, напишите или наговорите: "
                "«Напомни завтра в 10 оплатить аренду» или «Напомни каждое 5-е число оплатить роялти».")
    out = ["⏰ Ваши напоминания (время Панамы):"]
    for i, r in enumerate(rows, 1):
        out.append(f"{i}. {rem_fmt(r['next_ts'])} — {r['text']}"
                   + (f" 🔁 {REM_REPEAT[r['repeat']]}" if r["repeat"] != "none" else "")
                   + (" · ⏳ ждёт ✅" if r["status"] == "sent" else ""))
    return "\n".join(out)


def rem_list_kb():
    rows = q("SELECT * FROM rem WHERE status IN ('active','sent') ORDER BY next_ts")
    kb = [[InlineKeyboardButton(text=f"✏️ {i}", callback_data=f"rm:ed:{r['id']}"),
           InlineKeyboardButton(text=f"📅 {i}", callback_data=f"rm:dt:{r['id']}"),
           InlineKeyboardButton(text=f"🗑 {i}", callback_data=f"rm:del:{r['id']}")] for i, r in enumerate(rows[:40], 1)]
    kb.append([InlineKeyboardButton(text="➕ Задача себе", callback_data="rm:add:0")])
    return InlineKeyboardMarkup(inline_keyboard=kb)


@router.callback_query(F.data.regexp(r"^rd:(new|\d+):\d$"))
async def on_rem_day(cb: CallbackQuery):
    """Выбор даты кнопкой: rd:new:N — новая задача из ожидания, rd:<id>:N — перенос существующей."""
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    from datetime import timedelta
    _, who, off = cb.data.split(":")
    day = datetime.now(OWNER_TZ) + timedelta(days=int(off))
    if who == "new":
        p = kv_get("rem_pending")
        if not p:
            return await cb.answer("Задача не найдена — напишите её ещё раз")
        ex("DELETE FROM kv WHERE k='rem_pending'")
        hm = p.get("hm") or "09:00"
        hh, mm = map(int, hm.split(":"))
        ts = int(day.replace(hour=hh, minute=mm, second=0, microsecond=0).timestamp())
        cur = db.execute("INSERT INTO rem(text,next_ts,repeat,mday,timed,created) VALUES(?,?,'none',0,?,?)",
                         (p["text"], max(ts, now() + 60), 1 if p.get("hm") else 0, now()))
        db.commit()
        rid = cur.lastrowid
    else:
        rid = int(who)
        r = q1("SELECT * FROM rem WHERE id=?", rid)
        if not r:
            return await cb.answer("Не найдено")
        old = datetime.fromtimestamp(r["next_ts"], OWNER_TZ)
        ts = int(day.replace(hour=old.hour, minute=old.minute, second=0, microsecond=0).timestamp())
        ex("UPDATE rem SET next_ts=?, status='active', nags=0 WHERE id=?", max(ts, now() + 60), rid)
    await cb.answer()
    cal = await rem_cal_sync(rid)
    await cb.message.edit_text(rem_card(rid) + cal, reply_markup=rem_item_kb(rid))


@router.callback_query(F.data.regexp(r"^rm:(ok|h1|tm|ed|del|dt|add):\d+$"))
async def on_rem_btn(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, act, rid = cb.data.split(":")
    if act == "add":
        kv_set("rem_task_wait", now())
        await cb.answer()
        return await cb.message.answer("➕ Напишите или наговорите задачу себе. Можно сразу с датой и временем "
                                       "(«в пятницу в 18:00 закрыть ВДВ») — или без даты, тогда выберете кнопкой.")
    r = q1("SELECT * FROM rem WHERE id=?", int(rid))
    if act == "dt" and r:
        await cb.answer()
        return await cb.message.answer(f"📅 На какой день перенести «{r['text']}»?", reply_markup=rem_days_kb(f"rd:{r['id']}"))
    if not r or r["status"] in ("done", "deleted"):
        return await cb.answer("Уже обработано")
    if act == "ok":
        note = rem_after_done(r)
    elif act == "h1":
        ex("UPDATE rem SET status='active', next_ts=?, nags=0 WHERE id=?", now() + 3600, r["id"])
        note = f"⏰ Напомню через час: {r['text']}"
    elif act == "tm":
        from datetime import timedelta
        orig = datetime.fromtimestamp(r["next_ts"], OWNER_TZ)
        tmr = datetime.now(OWNER_TZ) + timedelta(days=1)
        nxt = int(tmr.replace(hour=orig.hour, minute=orig.minute, second=0, microsecond=0).timestamp())
        ex("UPDATE rem SET status='active', next_ts=?, nags=0 WHERE id=?", nxt, r["id"])
        note = f"📅 Напомню {rem_fmt(nxt)}: {r['text']}"
    elif act == "del":
        ex("UPDATE rem SET status='deleted' WHERE id=?", r["id"])
        await cb.answer("🗑 Удалено")
        await rem_cal_sync(r["id"])
        return await cb.message.edit_text(rem_list_text(), reply_markup=rem_list_kb())
    else:
        kv_set("rem_edit", {"id": r["id"], "ts": now()})
        await cb.answer()
        return await cb.message.answer(f"✏️ Напишите или наговорите заново, когда и что напомнить вместо:\n"
                                       f"«{r['text']}» — {rem_fmt(r['next_ts'])}")
    await cb.answer()
    await rem_cal_sync(r["id"])
    try:
        await cb.message.edit_text(note)
    except Exception:
        await cb.message.answer(note)


# ─────────── ⏱ ЗАДАЧИ НА КОНТРОЛЬ (регламент по времени, МСК) ───────────
CTL_BEFORE_MIN, CTL_OWNER_AFTER_MIN = 30, 60
CTL_PROOF = {"": "просто подтвердить", "photo": "фото/скрин", "number": "цифра", "text": "короткий отчёт"}

CTL_SYSTEM = """Владелица ставит управляющей задачу на регулярный контроль по времени (время — московское).
Сегодня: {today}. Определи:
- text — что сделать, коротко, повелительно («Заказ ЕВС», «Замер тёплого теста»);
- days — дни недели номерами 0=Пн … 6=Вс («ежедневно» = все; «по будням» = 0-4; конкретная дата — её день недели);
- hm — до какого времени "ЧЧ:ММ" по Москве (если сказано «по Панаме» — прибавь 8 часов; не указано — "12:00");
- proof — чем подтвердить: "photo" (фото/скрин), "number" (цифра/замер/сумма), "text" (отчёт словами), "" (просто отметить).
Ответь ТОЛЬКО JSON без ```: {{"text":"...","days":[0,1],"hm":"12:00","proof":"photo"}}"""


def ctl_days_txt(days: str) -> str:
    ds = [int(x) for x in (days or "").split(",") if x != ""]
    if sorted(ds) == list(range(7)):
        return "ежедневно"
    return ", ".join(WD_SHORT[d] for d in sorted(ds))


def ctl_line(c) -> str:
    return (f"⏱ {c['text']}\n   {ctl_days_txt(c['days'])} · до {c['hm']} МСК"
            + (f" · подтверждение: {CTL_PROOF.get(c['proof'], c['proof'])}" if c["proof"] else ""))


def ctl_card_kb(cid_: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✏️ Изменить", callback_data=f"cx:ed:{cid_}"),
        InlineKeyboardButton(text="🗑 Удалить", callback_data=f"cx:del:{cid_}")]])


async def ctl_show(m: Message):
    rows = q("SELECT * FROM ctl2 WHERE active=1 ORDER BY hm, id")
    add_kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Добавить задачу на контроль", callback_data="cx:add:0")],
        [InlineKeyboardButton(text="☑️ Контроль галочки в чек-листе менеджера", callback_data="cx:addc:0")]])
    rules = q("SELECT * FROM mgr_rules WHERE active=1 ORDER BY hm, id")
    if rules:
        await m.answer(f"☑️ Контроль галочек в чек-листах менеджеров: {len(rules)} 👇\n"
                       "Через 30 минут после срока, если галочки нет, — Ольге «обратите внимание на работу менеджера».")
        for r in rules:
            await m.answer(mrule_line(r), reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text="🗑 Удалить", callback_data=f"cx:delc:{r['id']}")]]))
    head = ("⏱ Задачи на контроль — бот следит, чтобы Ольга делала их вовремя:\n"
            f"• за {CTL_BEFORE_MIN} мин до срока напоминает ей;\n• в срок спрашивает «сделано?» и просит подтверждение;\n"
            f"• через {CTL_OWNER_AFTER_MIN} мин после срока без ответа — сразу пишет вам;\n• итог — в отчёте дня и недели.")
    if not rows:
        return await m.answer(head + "\n\nПока задач нет. Нажмите ➕ и напишите или наговорите, например:\n"
                              "«Каждый вторник, четверг и субботу до 12:00 заказ ЕВС, подтверждение — скрин»",
                              reply_markup=add_kb)
    await m.answer(head + f"\n\nЗадач: {len(rows)} 👇")
    for c in rows:
        await m.answer(ctl_line(c), reply_markup=ctl_card_kb(c["id"]))
    await m.answer("Добавить ещё:", reply_markup=add_kb)


async def ctl_parse(m: Message, text: str, edit_id=None):
    raw = await ask_claude(max_tokens=400, system=CTL_SYSTEM.format(
        today=datetime.now(TZ).strftime("%A %d.%m.%Y")), messages=[{"role": "user", "content": text}])
    d = parse_json(raw)
    try:
        days = sorted({int(x) for x in d["days"] if 0 <= int(x) <= 6})
        hm = datetime.strptime(str(d["hm"]), "%H:%M").strftime("%H:%M")
        what = str(d["text"]).strip()[:150]
        assert days and what
    except Exception:
        return await m.answer("Не понял. Пример: «Каждый понедельник до 14:00 недельная ревизия, подтверждение — цифра недостачи».")
    proof = d.get("proof") if d.get("proof") in CTL_PROOF else ""
    if edit_id:
        ex("UPDATE ctl2 SET text=?, days=?, hm=?, proof=? WHERE id=?", what, ",".join(map(str, days)), hm, proof, int(edit_id))
        cid_ = int(edit_id)
    else:
        cur = db.execute("INSERT INTO ctl2(text,days,hm,proof,created) VALUES(?,?,?,?,?)",
                         (what, ",".join(map(str, days)), hm, proof, now()))
        db.commit()
        cid_ = cur.lastrowid
    c = q1("SELECT * FROM ctl2 WHERE id=?", cid_)
    off = [WD_SHORT[x] for x in days if x in DAYS_OFF]
    await m.answer("✅ Сохранено:\n" + ctl_line(c)
                   + (f"\n(в её выходные — {', '.join(off)} — не проверяю)" if off else ""), reply_markup=ctl_card_kb(cid_))


@router.callback_query(F.data.regexp(r"^cx:(add|ed|del|addc|delc):\d+$"))
async def on_ctl_owner(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, act, i = cb.data.split(":")
    await cb.answer()
    if act == "addc":
        kv_set("ctlc_wait", {"ts": now()})
        return await cb.message.answer(
            "☑️ Напишите или наговорите: какой пункт, в каком чек-листе (утро / вечер), до какого времени (МСК) и по каким дням.\n"
            "Например: «МС Утро, подписать контур логистик, до 18:00, вт чт сб»\n"
            "или «информация о сертификатах в группу — за 30 минут до конца смены, в обоих чек-листах».\n"
            "«до 18:00» — проверю в 18:30; «за 30 мин до конца смены» — утро 16:30, вечер 23:30.")
    if act == "delc":
        ex("UPDATE mgr_rules SET active=0 WHERE id=?", int(i))
        return await cb.message.edit_text("🗑 Контроль галочки удалён.")
    if act == "add":
        kv_set("ctl_wait", {"ts": now()})
        return await cb.message.answer("Напишите или наговорите задачу на контроль: что, по каким дням, до какого времени "
                                       "(МСК) и чем подтвердить. Например:\n«Пн и Пт до 11:00 заказ Салатерии, скрин заказа»")
    c = q1("SELECT * FROM ctl2 WHERE id=?", int(i))
    if not c:
        return
    if act == "del":
        ex("UPDATE ctl2 SET active=0 WHERE id=?", c["id"])
        return await cb.message.edit_text(f"🗑 Удалено: {c['text']}")
    kv_set("ctl_wait", {"ts": now(), "id": c["id"]})
    await cb.message.answer(f"✏️ Напишите заново, как должно быть, вместо:\n{ctl_line(c)}")


def ctl_olga_kb(lid: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Сделано", callback_data=f"ck:d:{lid}"),
        InlineKeyboardButton(text="⏰ +30 мин", callback_data=f"ck:p:{lid}"),
        InlineKeyboardButton(text="💬 Причина", callback_data=f"ck:r:{lid}")]])


async def _ctl_send(bot: Bot, chat, text: str, lid: int):
    try:
        msg = await bot.send_message(chat["chat_id"], text, reply_markup=ctl_olga_kb(lid),
                                     business_connection_id=chat["conn_id"])
        store_msg(chat["chat_id"], msg.message_id, "bot", "bot", text, now())
        return msg.message_id
    except Exception as e:
        log.warning("Контроль: не отправлено: %s", e)
        return None


PLAN_LIMIT = 999        # лимит плана выключен: всё уходит в выбранный день
STALE_DAYS = 3          # просрочено больше — не переносим, по понедельникам список владелице
CTL_REPEAT_MIN = 30     # повтор «Сделано?» по контролю, пока не нажмёт
CTL_REPEAT_UNTIL = 0    # повторы «Сделано?» выключены: одно до срока и одно после


async def ctl_tick(bot: Bot):
    nowm = datetime.now(TZ)
    if nowm.weekday() in DAYS_OFF or is_paused() or olga_quiet():
        return
    chat = main_chat()
    if not chat or not chat["conn_id"]:
        return
    today = nowm.strftime("%Y-%m-%d")
    for c in q("SELECT * FROM ctl2 WHERE active=1"):
        if str(nowm.weekday()) not in (c["days"] or "").split(","):
            continue
        hh, mm = map(int, c["hm"].split(":"))
        due = nowm.replace(hour=hh, minute=mm, second=0, microsecond=0)
        lg = q1("SELECT * FROM ctl2_log WHERE ctl_id=? AND day=?", c["id"], today)
        if not lg:
            if nowm > due + timedelta_min(CTL_OWNER_AFTER_MIN):
                continue  # задачу добавили уже после срока — сегодня не проверяем
            ex("INSERT OR IGNORE INTO ctl2_log(ctl_id,day) VALUES(?,?)", c["id"], today)
            lg = q1("SELECT * FROM ctl2_log WHERE ctl_id=? AND day=?", c["id"], today)
        if lg["status"] in ("done", "late", "reason"):
            continue
        pr = f"\nПодтверждение: {CTL_PROOF[c['proof']]}." if c["proof"] else ""
        snooze = kv_get(f"ctl_snooze:{lg['id']}") or 0
        if lg["status"] == "wait" and nowm >= due - timedelta_min(CTL_BEFORE_MIN) and nowm < due:
            mid = await _ctl_send(bot, chat, f"⏰ Через {int((due - nowm).seconds / 60) + 1} мин срок: {c['text']} — до {c['hm']}.{pr}", lg["id"])
            ex("UPDATE ctl2_log SET status='reminded', rem_msg=? WHERE id=?", mid, lg["id"])
        elif lg["status"] in ("wait", "reminded") and nowm >= due and now() >= snooze:
            mid = await _ctl_send(bot, chat, f"⏱ Срок {c['hm']}: {c['text']} — сделано?{pr}", lg["id"])
            ex("UPDATE ctl2_log SET status='asked', ask_msg=? WHERE id=?", mid, lg["id"])
            kv_set(f"ctl_lastask:{lg['id']}", now())
        elif lg["status"] == "asked" and now() >= snooze and nowm.hour < CTL_REPEAT_UNTIL \
                and now() - (kv_get(f"ctl_lastask:{lg['id']}") or 0) >= CTL_REPEAT_MIN * 60:
            # не нажала «Сделано» — повторяем каждые 30 мин до конца дня
            mid = await _ctl_send(bot, chat, f"🔁 Напоминаю: {c['text']} — срок был {c['hm']}. Сделано?{pr}", lg["id"])
            ex("UPDATE ctl2_log SET ask_msg=? WHERE id=?", mid, lg["id"])
            kv_set(f"ctl_lastask:{lg['id']}", now())
        elif lg["status"] == "asked" and now() >= snooze and nowm >= due + timedelta_min(CTL_OWNER_AFTER_MIN) \
                and not lg["owner_told"]:
            ex("UPDATE ctl2_log SET owner_told=1 WHERE id=?", lg["id"])
            await notify_owner(bot, chat, f"⏱ {chat['title']} не подтвердила вовремя:\n{c['text']} — срок был {c['hm']} МСК.")


def timedelta_min(n: int):
    from datetime import timedelta
    return timedelta(minutes=n)


def ctl_mark(lid: int, note: str = "", status: str | None = None):
    lg = q1("SELECT * FROM ctl2_log WHERE id=?", lid)
    c = q1("SELECT * FROM ctl2 WHERE id=?", lg["ctl_id"]) if lg else None
    if not lg or not c:
        return None, None
    if not status:
        hh, mm = map(int, c["hm"].split(":"))
        due = datetime.strptime(lg["day"], "%Y-%m-%d").replace(hour=hh, minute=mm, tzinfo=TZ)
        status = "done" if datetime.now(TZ) <= due else "late"
    ex("UPDATE ctl2_log SET status=?, done_ts=?, note=CASE WHEN ?<>'' THEN ? ELSE note END WHERE id=?",
       status, now(), note, note[:500], lid)
    return c, status


@router.callback_query(F.data.regexp(r"^ck:(d|p|r):\d+$"))
async def on_ctl_olga(cb: CallbackQuery, bot: Bot):
    _, act, lid = cb.data.split(":")
    lg = q1("SELECT * FROM ctl2_log WHERE id=?", int(lid))
    chat = main_chat()
    if not lg or not chat:
        return await cb.answer()
    if lg["status"] in ("done", "late"):
        return await cb.answer("✅ Уже отмечено, спасибо!", show_alert=True)
    c = q1("SELECT * FROM ctl2 WHERE id=?", lg["ctl_id"])

    async def set_kb(label):
        try:
            await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=chat["chat_id"],
                                                message_id=cb.message.message_id,
                                                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                                                    InlineKeyboardButton(text=label, callback_data=f"ck:x:{lid}")]]))
        except Exception as e:
            log.warning("Контроль, кнопки: %s", e)

    if act == "d":
        c, st = ctl_mark(int(lid))
        asyncio.create_task(set_kb("✅ Сделано" + (" (после срока)" if st == "late" else "")))
        if c["proof"]:
            kv_set(f"ctl_proof:{chat['chat_id']}", {"id": int(lid), "ts": now()})
            return await cb.answer(f"Спасибо! Пришлите следующим сообщением: {CTL_PROOF[c['proof']]}", show_alert=True)
        return await cb.answer("Спасибо! ✅", show_alert=True)
    if act == "p":
        kv_set(f"ctl_snooze:{lid}", now() + 1800)
        ex("UPDATE ctl2_log SET status='reminded', owner_told=0 WHERE id=?", int(lid))
        asyncio.create_task(set_kb("⏰ Спрошу через 30 минут"))
        return await cb.answer("Хорошо, спрошу через 30 минут ⏰", show_alert=True)
    kv_set(f"ctl_reason:{chat['chat_id']}", {"id": int(lid), "ts": now()})
    asyncio.create_task(set_kb("💬 Жду причину и новый срок 👇"))
    await cb.answer("Напишите причину и когда сделаете — следующим сообщением 👇", show_alert=True)


@router.callback_query(F.data.regexp(r"^ck:x:\d+$"))
async def on_ctl_noop(cb: CallbackQuery):
    await cb.answer()


async def ctl_olga_msg(bot: Bot, m: Message):
    """Сообщение Ольги: подтверждение (фото/цифра), причина, или «Ответить» на напоминание по контролю."""
    cid = m.chat.id
    txt = (m.text or m.caption or "").strip() or ("[фото]" if m.photo else "")
    mw = kv_get(f"mg_cmt:{cid}")
    if mw and now() - mw.get("ts", 0) < 3600:
        ex("DELETE FROM kv WHERE k=?", f"mg_cmt:{cid}")
        ex("UPDATE mgr_log SET status='comment', note=? WHERE id=?", (txt or "[голос]")[:500], int(mw["id"]))
        return
    for key, kind in ((f"ctl_proof:{cid}", "proof"), (f"ctl_reason:{cid}", "reason")):
        w = kv_get(key)
        if w and now() - w.get("ts", 0) < 3600:
            ex("DELETE FROM kv WHERE k=?", key)
            if m.photo:
                ex("INSERT INTO ev(chat_id,task_id,msg_id,text,file_id,day,ts) VALUES(?,?,?,?,?,?,?)",
                   cid, -int(w["id"]), m.message_id, txt, m.photo[-1].file_id, datetime.now(TZ).strftime("%Y-%m-%d"), now())
            if kind == "reason":
                c, _ = ctl_mark(int(w["id"]), txt or "[голос]", status="reason")
                if c:
                    day_note(f"⏱ {c['text']}: причина — {txt[:200]}")
            else:
                ex("UPDATE ctl2_log SET note=? WHERE id=?", txt[:500], int(w["id"]))
            return
    r = m.reply_to_message
    if r:
        lg = q1("SELECT * FROM ctl2_log WHERE rem_msg=? OR ask_msg=?", r.message_id, r.message_id)
        if lg and lg["status"] not in ("done", "late"):
            ctl_mark(lg["id"], txt)


def ctl_day_line(day: str) -> str:
    rows = q("""SELECT l.*, c.text, c.hm FROM ctl2_log l JOIN ctl2 c ON c.id=l.ctl_id WHERE l.day=? ORDER BY c.hm""", day)
    if not rows:
        return ""
    ok = [r for r in rows if r["status"] == "done"]
    late = [r for r in rows if r["status"] == "late"]
    reason = [r for r in rows if r["status"] == "reason"]
    miss = [r for r in rows if r["status"] not in ("done", "late", "reason")]
    out = [f"⏱ Контроль: вовремя {len(ok)} из {len(rows)}"]
    out += [f"   🟡 после срока: {r['text']} (до {r['hm']}, отметила {datetime.fromtimestamp(r['done_ts'], TZ).strftime('%H:%M')})"
            for r in late]
    out += [f"   💬 {r['text']}: {r['note'][:120]}" for r in reason]
    out += [f"   ❌ не подтвердила: {r['text']} (до {r['hm']})" for r in miss]
    out += [f"   ✅ {r['text']}" + (f" — «{r['note'][:80]}»" if r["note"] else "") for r in ok]
    return "\n".join(out)


# ─────────── 👀 ЧЕК-ЛИСТЫ МЕНЕДЖЕРОВ СМЕНЫ (таблица, МСК) ───────────
MGR_TEMP_DAYS = 7
MGR_SKIP = re.compile(r"влажн", re.I)   # влажность не проверяем (по решению владелицы)
MGR_TITLES = {"temp": "🌡 Журнал температур", "pos": "👥 Позиции на смене", "kln_day": "📝 КЛН за день",
              "kontur": "📦 Контур логистик (ВЗ)", "kln_eve": "📝 КЛН за вечер"}


def _num(v: str):
    v = (v or "").strip().replace(",", ".").replace("−", "-")
    if v.startswith(".") and v[1:2].isdigit():
        v = "-" + v[1:]   # «.16.7» — так иногда пишут минус
    m_ = re.match(r"^[+-]?\d+(\.\d+)?", v)
    return float(m_.group(0)) if m_ else None


def _norm(n: str):
    """(lo, hi, freezer) из «+2…+6 ºС», «-15…-18 ºС»."""
    xs = [float(x.replace(",", ".").replace("−", "-")) for x in re.findall(r"[+\-−]?\d+(?:[.,]\d+)?", n or "")]
    if len(xs) < 2:
        return None
    a, b = xs[0], xs[1]
    if a < 0 and b < 0:
        return (min(a, b), max(a, b), True)   # морозилка: плохо только «теплее нормы»
    return (min(a, b), max(a, b), False)


async def mgr_values(*ranges):
    data = await sheet_json({"action": "values", "ranges": list(ranges)})
    return (data or {}).get("values") if data else None


async def mgr_check_temp(day: str):
    v = await mgr_values("'Ж11 · ТВР'!A3:CS24")
    rows = (v or {}).get("'Ж11 · ТВР'!A3:CS24")
    if not rows:
        return None
    d = datetime.strptime(day, "%Y-%m-%d")
    hdr_day = rows[0]
    names = rows[1] if len(rows) > 1 else []
    col0 = {}   # день месяца → первая колонка
    for j, x in enumerate(hdr_day):
        if (x or "").strip().isdigit():
            col0[int(x)] = j
    days = [dd for dd in range(max(1, d.day - MGR_TEMP_DAYS + 1), d.day + 1) if dd in col0]
    mgr = (names[col0[d.day]] if d.day in col0 and col0[d.day] < len(names) else "").strip()
    found = []
    for r in rows[3:]:
        if len(r) < 3 or not r[0].strip() or MGR_SKIP.search(r[0]):
            continue
        nm = _norm(r[1])
        if not nm:
            continue
        lo, hi, frz = nm
        seq = []
        for dd in days:
            for k in range(3):
                j = col0[dd] + k
                if dd == d.day and k == 2:
                    continue   # замер 22:00 сегодня ещё не наступил
                x = _num(r[j]) if j < len(r) else None
                if x is not None:
                    bad = x > hi if frz else (x < lo or x > hi)
                    seq.append((x, bad))
        reds = [x for x, b in seq if b]
        streak = 0
        for x, b in reversed(seq):
            if not b:
                break
            streak += 1
        if streak >= 3 or len(reds) >= 3:
            rz = lambda n: "раза" if n % 10 in (2, 3, 4) and n % 100 not in (12, 13, 14) else "раз"
            why = f"{streak} {rz(streak)} подряд" if streak >= 3 else f"{len(reds)} {rz(len(reds))} за {len(days)} дн."
            last = ", ".join(f"{x:g}" for x in reds[-4:])
            found.append(f"• {r[0].strip()}: {last} (норма {r[1].strip()}) — {why}")
    if not found:
        return ""
    return f"🌡 Журнал температур: в красной зоне часто или подряд (менеджер {mgr or '—'}):\n" + "\n".join(found[:12])


async def mgr_check_pos(day: str):
    rng = "'👥 Позиции на смене'!A1:D40"
    rows = ((await mgr_values(rng)) or {}).get(rng)
    if not rows:
        return None
    ddmm = datetime.strptime(day, "%Y-%m-%d").strftime("%d.%m.%Y")
    a2 = " ".join(rows[1]) if len(rows) > 1 else ""
    mgr = re.sub(r"^.*Менеджер вечера:\s*", "", rows[1][1]) if len(rows) > 1 and len(rows[1]) > 1 else ""
    probs = []
    if ddmm not in a2:
        probs.append(f"расстановка не на сегодня ({rows[1][0] if rows and len(rows) > 1 else '—'})")
    m_ = re.search(r"заполнена:\s*(\d+)\s*из\s*(\d+)", a2)
    if m_ and int(m_.group(1)) < int(m_.group(2)):
        probs.append(f"расстановка заполнена {m_.group(1)} из {m_.group(2)}")
    ready = next((r for r in rows if r and r[0].strip().startswith("Вечерняя расстановка готова")), None)
    if ready and len(ready) > 1 and ready[1].strip().upper() != "TRUE":
        probs.append("вечерняя расстановка не подтверждена")
    if not probs:
        return ""
    return f"👥 Позиции на смене (менеджер {mgr.strip() or '—'}): " + "; ".join(probs)


async def mgr_check_kln(day: str, evening: bool):
    rng = "'📝 КЛН проверка'!A1:J80"
    rows = ((await mgr_values(rng)) or {}).get(rng)
    if not rows:
        return None
    mgr = rows[1][2].strip() if len(rows) > 1 and len(rows[1]) > 2 else ""
    d = datetime.strptime(day, "%Y-%m-%d")
    since = d.replace(hour=21 if evening else 0)
    miss = []
    for r in rows[4:]:
        if not r or not r[0].strip():
            continue
        on = (r[1] if len(r) > 1 else "").strip().lower()
        if on in ("", "в", "о", "нет"):
            continue
        filled = (r[6] if len(r) > 6 else "").strip().lower() == "да"
        try:
            t = datetime.strptime((r[7] if len(r) > 7 else "").strip()[:16], "%d.%m.%Y %H:%M")
        except ValueError:
            t = None
        if not filled or not t or t < since or t.date() != d.date():
            miss.append(r[0].strip())
    if not miss:
        return ""
    return (f"📝 КЛН {'за вечер' if evening else 'за день'} не выставлен (менеджер {mgr or '—'}):\n"
            + "\n".join(f"• {x}" for x in miss[:25]))


async def mgr_check_kontur(day: str):
    rng = "'☀️ МС Утро'!A1:H120"
    rows = ((await mgr_values(rng)) or {}).get(rng)
    if not rows:
        return None
    mgr = rows[0][6].strip() if rows and len(rows[0]) > 6 else ""
    ddmm = datetime.strptime(day, "%Y-%m-%d").strftime("%d.%m.%Y")
    row = next((r for r in rows if len(r) > 1 and "контур" in r[1].lower()), None)
    if rows and rows[0] and rows[0][0].strip() != ddmm:
        return f"📦 Чек-лист «МС Утро» не на сегодня ({rows[0][0]}) — не видно, подписаны ли накладные ВЗ (контур логистик). Менеджер {mgr or '—'}."
    if not row or row[0].strip().upper() == "TRUE":
        return ""
    return f"📦 Не отмечено «{row[1].strip()}» — накладные Восток-Запад не подписаны (менеджер {mgr or '—'})."


MRULE_SHEETS = {"утро": "☀️ МС Утро", "вечер": "🌙 МС Вечер"}
MRULE_SYSTEM = """Владелица ставит на контроль галочку в чек-листе менеджера смены. Время — московское.
Смены: утренняя (чек-лист «МС Утро») заканчивается в 17:00, вечерняя («МС Вечер») — в 00:00.
Определи:
- sheets — ["утро"], ["вечер"] или ["утро","вечер"]. Если чек-лист не назван или сказано «в обоих / дневном и вечернем» — оба;
- query — текст пункта чек-листа, как она его назвала (без слов про время, дни, смену и кому писать);
- check — во сколько ПРОВЕРЯТЬ галочку, по каждому чек-листу: {{"утро":"ЧЧ:ММ","вечер":"ЧЧ:ММ"}}.
  «до 18:00» → проверка через 30 минут: "18:30». «проверять в 22:00» → "22:00». «за 30 мин до конца смены» → утро "16:30",
  вечер "23:30». Время не сказано → тоже за 30 минут до конца смены. По Панаме → прибавь 8 часов;
- days — дни недели 0=Пн … 6=Вс (не сказано или «каждый день» — все).
Ответь ТОЛЬКО JSON без ```: {{"sheets":["утро","вечер"],"query":"...","check":{{"утро":"16:30","вечер":"23:30"}},"days":[0,1,2,3,4,5,6]}}"""


def _words(t: str):
    return {w for w in re.findall(r"[a-zа-яё0-9]{3,}", (t or "").lower().replace("ё", "е"))}


def mrule_find(rows, query: str, exact: str = ""):
    """Строка чек-листа с галочкой (TRUE/FALSE в колонке A), лучше всего совпадающая с запросом."""
    best, sc = None, 0
    qw = _words(query)
    for r in rows:
        if len(r) < 2 or r[0].strip().upper() not in ("TRUE", "FALSE"):
            continue
        if exact and r[1].strip() == exact:
            return r
        s_ = len(qw & _words(r[1]))
        if s_ > sc:
            best, sc = r, s_
    return best if sc else None


def mrule_line(r) -> str:
    return f"☑️ {r['text'][:120]}\n   {r['sheet']} · проверка в {r['hm']} МСК · {ctl_days_txt(r['days'])}"


async def mrule_parse(m: Message, text: str):
    wait = await m.answer("⏳ Ищу этот пункт в чек-листе…")
    try:
        d = parse_json(await ask_claude(max_tokens=300, system=MRULE_SYSTEM.format(), messages=[{"role": "user", "content": text}]))
        keys = [str(x).lower() for x in (d.get("sheets") or ["утро", "вечер"]) if str(x).lower() in MRULE_SHEETS]
        chk = d.get("check") or {}
        hms = {k: datetime.strptime(str(chk.get(k) or ("16:30" if k == "утро" else "23:30")).replace(".", ":"),
                                    "%H:%M").strftime("%H:%M") for k in keys}
        sheets = [MRULE_SHEETS[k] for k in keys]
        days = sorted({int(x) for x in (d.get("days") or range(7)) if 0 <= int(x) <= 6})
        query = str(d["query"]).strip()
        assert sheets and days and query
    except Exception as e:
        log.warning("Контроль галочки, разбор: %s", e)
        return await wait.edit_text("Не поняла. Пример: «МС Утро, подписать контур логистик, до 18:00, вт чт сб».")
    out = []
    for k, sheet in zip(keys, sheets):
        hm = hms[k]
        rng = f"'{sheet}'!A1:H200"
        rows = ((await mgr_values(rng)) or {}).get(rng)
        if not rows:
            out.append(f"⚠️ {sheet}: не получилось прочитать таблицу — проверьте, что новый Bot.gs вставлен и развёрнут.")
            continue
        row = mrule_find(rows, query)
        if not row:
            out.append(f"❓ {sheet}: не нашла пункт с галочкой похожий на «{query}». Напишите точнее, словами из чек-листа.")
            continue
        cur = db.execute("INSERT INTO mgr_rules(sheet,text,hm,days,created) VALUES(?,?,?,?,?)",
                         (sheet, row[1].strip(), hm, ",".join(map(str, days)), now()))
        db.commit()
        out.append("✅ " + mrule_line(q1("SELECT * FROM mgr_rules WHERE id=?", cur.lastrowid)))
    await wait.edit_text("☑️ Контроль галочки:\n\n" + "\n\n".join(out)
                         + ("\n\nВ указанное время проверю галочку. Нет — напишу Ольге, чтобы спросила с менеджера. Список и 🗑 — в «⏱ Задачи на контроль»."
                            if any(x.startswith("✅") for x in out) else ""))


async def mrule_check(r, day: str):
    rng = f"'{r['sheet']}'!A1:H200"
    rows = ((await mgr_values(rng)) or {}).get(rng)
    if not rows:
        return None
    mgr = rows[0][6].strip() if rows and len(rows[0]) > 6 else ""
    ddmm = datetime.strptime(day, "%Y-%m-%d").strftime("%d.%m.%Y")
    if rows[0] and rows[0][0].strip() != ddmm:
        return f"☑️ Чек-лист «{r['sheet']}» не на сегодня ({rows[0][0]}) — не видно пункт «{r['text'][:80]}». Менеджер {mgr or '—'}."
    row = mrule_find(rows, r["text"], exact=r["text"])
    if not row:
        return f"☑️ В «{r['sheet']}» не нашла пункт «{r['text'][:80]}» — возможно, его переименовали."
    if row[0].strip().upper() == "TRUE":
        return ""
    return f"☑️ На {r['hm']} не отмечено: «{row[1].strip()[:150]}» ({r['sheet']}, менеджер {mgr or '—'}). Спросите с менеджера."


# ─────────── 🧾 ПРОВЕРКА КАССЫ (Кассовый файл К1) ───────────
CASH_HOUR = (11, 0)      # МСК, рабочие дни Ольги: проверяем вчерашние (и пропущенные) дни
CASH_BIG = int(os.getenv("CASH_BIG", "500"))   # от этой суммы ± помечаем ❗


def _rub(v: str):
    v = (v or "").replace("\xa0", "").replace(" ", "").replace(",", ".").replace("−", "-")
    try:
        return float(v)
    except ValueError:
        return None


async def cash_rows(d: datetime):
    data = await sheet_json({"action": "cash", "month": d.month, "year": d.year})
    if not data:
        return None
    return {r[0].strip(): r for r in (data.get("values") or []) if r and re.match(r"\d\d\.\d\d\.\d{4}", r[0].strip())}


CASH_OWNER_HM = (20, 30)   # по Панаме


async def cash_owner_tick(bot: Bot):
    """20:30 Панамы (= 04:30 МСК): касса за закрывшийся день + все примечания/комментарии — только владелице."""
    if not SHEET_URL:
        return
    p = datetime.now(OWNER_TZ)
    if (p.hour, p.minute) < CASH_OWNER_HM:
        return
    key = p.strftime("%Y-%m-%d")   # = рабочий день МСК, который только что закончился
    if kv_get(f"cash_owner:{key}"):
        return
    kv_set(f"cash_owner:{key}", now())
    d = datetime.strptime(key, "%Y-%m-%d")
    data = await sheet_json({"action": "cash", "month": d.month, "year": d.year})
    chat = main_chat()
    if not chat:
        return
    if not data:
        return await notify_owner(bot, chat, "🧾 Касса: не удалось прочитать кассовый файл (проверьте Bot.gs).")
    vals, notes = data.get("values") or [], data.get("notes") or []
    hdr = vals[1] if len(vals) > 1 else []
    ddmm = d.strftime("%d.%m.%Y")
    idx = next((i for i, r in enumerate(vals) if r and r[0].strip() == ddmm), None)
    lines = [f"🧾 Касса за {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')} ({data.get('sheet', '')})"]
    row = vals[idx] if idx is not None else None
    lines.append(cash_line(d, row).lstrip("• "))
    if row and len(row) > 6 and row[6].strip() not in ("", "0", "-"):
        has_reason = idx < len(notes) and len(notes[idx]) > 6 and notes[idx][6].strip()
        if not has_reason:
            lines.append("   ❗ причина сертификатов не указана")
    # все примечания в строке дня (любая колонка)
    if idx is not None and idx < len(notes):
        for j, n in enumerate(notes[idx]):
            if n and n.strip():
                col = (hdr[j] if j < len(hdr) else "").strip() or f"колонка {chr(65 + j)}"
                lines.append(f"   📝 {col[:40]}: {n.strip()[:300]}")
    # комментарии с автором за последние сутки
    cutoff = datetime.now(TZ).timestamp() - 26 * 3600
    for c in data.get("comments") or []:
        try:
            ts = datetime.fromisoformat(str(c.get("time", "")).replace("Z", "+00:00")).timestamp()
        except ValueError:
            ts = 0
        if ts < cutoff:
            continue
        q_ = f" (к «{c['quote'][:40]}»)" if c.get("quote") else ""
        lines.append(f"   💬 {c.get('author') or '?'}{q_}: {str(c.get('text', ''))[:300]}"
                     + ("".join(f"\n      ↳ {r[:200]}" for r in c.get("replies") or [])))
    await notify_owner(bot, chat, "\n".join(lines)[:4000])


def cash_line(day: datetime, r) -> str:
    lbl = f"{WD_SHORT[day.weekday()]} {day.strftime('%d.%m')}"
    if not r or not (r[1] if len(r) > 1 else "").strip():
        return f"⚠️ {lbl}: строка не заполнена"
    mgr = r[1].strip().capitalize()
    s_ = _rub(r[18] if len(r) > 18 else "")
    cert = (r[6] if len(r) > 6 else "").strip()
    parts = []
    if s_ is None or abs(s_) < 1:
        parts.append("касса сошлась")
    elif s_ < 0:
        parts.append(f"{'❗' if abs(s_) >= CASH_BIG else ''}МИНУС {abs(s_):,.0f} ₽".replace(",", " "))
    else:
        parts.append(f"{'❗' if s_ >= CASH_BIG else ''}плюс {s_:,.0f} ₽".replace(",", " "))
    if cert and cert not in ("0", "-"):
        parts.append(f"сертификатов выдано: {cert}")
    return f"• {lbl} ({mgr}): " + " · ".join(parts)


async def cash_tick(bot: Bot):
    from datetime import timedelta
    if not SHEET_URL or is_paused():
        return
    nowm = datetime.now(TZ)
    if nowm.weekday() in DAYS_OFF or (nowm.hour, nowm.minute) < CASH_HOUR or nowm.hour >= 22:
        return
    day = nowm.strftime("%Y-%m-%d")
    if kv_get(f"cash_done:{day}"):
        return
    kv_set(f"cash_done:{day}", now())
    last = kv_get("cash_last")   # последний проверенный день
    start = max(datetime.strptime(last, "%Y-%m-%d").replace(tzinfo=TZ) + timedelta(days=1) if last else nowm - timedelta(days=1),
                nowm - timedelta(days=7))
    days, d = [], start
    while d.date() < nowm.date():
        days.append(d)
        d += timedelta(days=1)
    if not days:
        return
    cache, lines = {}, []
    for d in days:
        k = (d.year, d.month)
        if k not in cache:
            cache[k] = await cash_rows(d)
        if cache[k] is None:
            day_note("⚠️ 🧾 Касса: не удалось прочитать кассовый файл")
            return
        lines.append(cash_line(d, cache[k].get(d.strftime("%d.%m.%Y"))))
    kv_set("cash_last", days[-1].strftime("%Y-%m-%d"))
    need = [x for x in lines if "МИНУС" in x or "плюс" in x or "сертификатов" in x or "⚠️" in x]
    chat = main_chat()
    text = "🧾 Проверка кассы:\n" + "\n".join(lines)
    if not need:
        ex("INSERT OR IGNORE INTO mgr_log(day,kind,text,status,ts) VALUES(?,?,?,'ok',?)", day, "cash", "", now())
        return day_note(text + "\nВсё сошлось 👍")
    text += ("\n\nПроверь, пожалуйста, и напиши в комментарии:\n"
             "• причина минуса / плюса;\n• за что выданы сертификаты;\n• удержание с менеджера — да / нет?")
    cur = db.execute("INSERT OR IGNORE INTO mgr_log(day,kind,text,ts) VALUES(?,?,?,?)", (day, "cash", text, now()))
    db.commit()
    lid = cur.lastrowid
    try:
        msg = await bot.send_message(chat["chat_id"], text[:4000], reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Проверила", callback_data=f"mg:ok:{lid}"),
            InlineKeyboardButton(text="💬 Комментарий", callback_data=f"mg:c:{lid}")]]),
            business_connection_id=chat["conn_id"])
        store_msg(chat["chat_id"], msg.message_id, "bot", "bot", text, now())
    except Exception as e:
        log.warning("Проверка кассы не отправлена: %s", e)


MGR_STEPS = [  # (kind, ЧЧ:ММ МСК, дни недели или None, проверка)
    ("temp", (16, 30), None, lambda d: mgr_check_temp(d)),
    ("pos", (17, 30), None, lambda d: mgr_check_pos(d)),
    ("kln_day", (17, 30), None, lambda d: mgr_check_kln(d, False)),
    ("kontur", (18, 0), (1, 3, 5), lambda d: mgr_check_kontur(d)),
    ("kln_eve", (22, 30), None, lambda d: mgr_check_kln(d, True)),
]


def mgr_kb(lid: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Разобралась", callback_data=f"mg:ok:{lid}"),
        InlineKeyboardButton(text="💬 Комментарий", callback_data=f"mg:c:{lid}")]])


async def mgr_summary21(bot: Bot, chat, today: str):
    """21:00 МСК — одна сводка Ольге по чек-листам менеджеров за день (вместо сообщений в течение дня)."""
    rows = q("SELECT * FROM mgr_log WHERE day=? AND status='queued' ORDER BY ts", today)
    if not rows:
        return
    text = "👀 Чек-листы менеджеров за день — на что обратить внимание:\n\n" + "\n\n".join(
        f"{MGR_TITLES.get(r['kind'], '☑️ Чек-лист менеджера')}\n{r['text']}" for r in rows)
    try:
        msg = await bot.send_message(chat["chat_id"], text[:4000], reply_markup=mgr_kb(rows[-1]["id"]),
                                     business_connection_id=chat["conn_id"])
        store_msg(chat["chat_id"], msg.message_id, "bot", "bot", text, now())
        for r in rows:
            ex("UPDATE mgr_log SET status='sent' WHERE id=?", r["id"])
    except Exception as e:
        log.warning("Сводка по менеджерам: %s", e)


async def mgr_tick(bot: Bot):
    if not SHEET_URL or is_paused():
        return
    nowm = datetime.now(TZ)
    day = nowm.strftime("%Y-%m-%d")
    chat = main_chat()
    if not chat or not chat["conn_id"]:
        return
    steps = list(MGR_STEPS)
    for r in q("SELECT * FROM mgr_rules WHERE active=1"):
        hh, mm = map(int, r["hm"].split(":"))
        wds = tuple(int(x) for x in (r["days"] or "").split(",") if x != "")
        steps.append((f"r{r['id']}", (hh, mm), wds,
                      (lambda rr: (lambda d: mrule_check(rr, d)))(r)))
    for kind, hm, wds, fn in steps:
        if (nowm.hour, nowm.minute) < hm or (nowm.hour >= 23 and not kind.startswith("r")) \
                or (wds and nowm.weekday() not in wds):
            continue
        if kv_get(f"mgr:{day}:{kind}"):
            continue
        kv_set(f"mgr:{day}:{kind}", now())
        try:
            res = await fn(day)
        except Exception as e:
            log.exception("Проверка менеджера %s: %s", kind, e)
            res = None
        if res is None:
            day_note(f"⚠️ {MGR_TITLES.get(kind, '☑️ Чек-лист менеджера')}: не удалось прочитать таблицу")
            continue
        if not res:
            ex("INSERT OR IGNORE INTO mgr_log(day,kind,text,status,ts) VALUES(?,?,?,'ok',?)", day, kind, "", now())
            continue
        cur = db.execute("INSERT OR IGNORE INTO mgr_log(day,kind,text,ts) VALUES(?,?,?,?)", (day, kind, res, now()))
        db.commit()
        lid = cur.lastrowid
        if nowm.weekday() in DAYS_OFF:   # у Ольги выходной — только вам в итог
            ex("UPDATE mgr_log SET status='dayoff' WHERE id=?", lid)
            continue
        ex("UPDATE mgr_log SET status='queued' WHERE id=?", lid)   # Ольге — одной сводкой в 21:00


@router.callback_query(F.data.regexp(r"^mg:(ok|c|x):\d+$"))
async def on_mgr_btn(cb: CallbackQuery, bot: Bot):
    _, act, lid = cb.data.split(":")
    chat = main_chat()
    lg = q1("SELECT * FROM mgr_log WHERE id=?", int(lid))
    if not lg or not chat or act == "x":
        return await cb.answer()

    async def set_kb(label):
        try:
            await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=chat["chat_id"],
                                                message_id=cb.message.message_id,
                                                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                                                    InlineKeyboardButton(text=label, callback_data=f"mg:x:{lid}")]]))
        except Exception as e:
            log.warning("Проверка менеджера, кнопки: %s", e)

    if act == "ok":
        ex("UPDATE mgr_log SET status='ok_olga' WHERE id=?", int(lid))
        asyncio.create_task(set_kb("✅ Разобралась"))
        return await cb.answer("Спасибо! ✅", show_alert=True)
    kv_set(f"mg_cmt:{chat['chat_id']}", {"id": int(lid), "ts": now()})
    asyncio.create_task(set_kb("💬 Жду комментарий 👇"))
    await cb.answer("Напишите комментарий следующим сообщением 👇", show_alert=True)


def mgr_day_line(day: str) -> str:
    rows = q("SELECT * FROM mgr_log WHERE day=? ORDER BY id", day)
    if not rows:
        return ""
    bad = [r for r in rows if r["text"]]
    out = [f"👀 Чек-листы менеджеров: проверок {len(rows)}, замечаний {len(bad)}"]
    st = {"sent": "❗ Ольга не отреагировала", "ok_olga": "✅ Ольга разобралась", "dayoff": "🌙 у Ольги выходной"}
    for r in bad:
        first = (r["text"].split("\n\nПроверь")[0].replace("\n", "\n      ")[:700] if r["kind"] == "cash"
                 else r["text"].split("\n")[0][:150])
        out.append(f"   • {first} — " + (f"💬 {r['note'][:120]}" if r["status"] == "comment" else st.get(r["status"], "")))
    return "\n".join(out)


# ─────────── ПРЕДПРОСМОТР «КАК УВИДИТ ОЛЬГА» ───────────
PV = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="✅ Выполнено", callback_data="pv:0"),
                                            InlineKeyboardButton(text="📋 В чек-лист", callback_data="pv:0"),
                                            InlineKeyboardButton(text="💬 Коммент", callback_data="pv:0")]])


@router.callback_query(F.data == "pv:0")
async def on_pv(cb: CallbackQuery):
    await cb.answer("Это предпросмотр — у Ольги кнопки будут рабочими")


async def show_preview(m: Message, bot: Bot):
    chat = main_chat()
    if not chat:
        return await m.answer("Нет подключённого чата.")
    d = plan_target()
    key = d.strftime("%Y-%m-%d")
    lbl = f"{WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}"
    await m.answer(f"👁 Так Ольга увидит {lbl}. Это только копия — ей ничего не отправлено.\n"
                   + ("✅ План утверждён." if plan_ok(key) else "⚠️ План ещё не утверждён — без «утверждаю» ей ничего не уйдёт."))
    draft = kv_get(f"focus:{chat['chat_id']}:{key}")
    carried_f = carried_focus(key)
    if draft or carried_f:
        lines = [f"10:00 · 🎯 Фокусы на {lbl} — главное сегодня"]
        lines += [f"☐ 🔁 {t['text']}" for t in carried_f]
        lines += [f"☐ {f}" for f in (draft or {}).get("focuses", [])]
        await m.answer("\n".join(lines))
    old = q("SELECT * FROM tasks2 WHERE kind IN ('task','question') AND status='sent' ORDER BY sent_date, id")
    if old:
        kb = [[InlineKeyboardButton(text=f"✅ {i}", callback_data="pv:0"),
               InlineKeyboardButton(text=f"📋 {i} в чек-лист", callback_data="pv:0"),
               InlineKeyboardButton(text=f"💬 {i}", callback_data="pv:0")] for i in range(1, len(old[:30]) + 1)]
        kb.append([InlineKeyboardButton(text="✅ Всё выполнено", callback_data="pv:0"),
                   InlineKeyboardButton(text="💬 Комментарий ко всем", callback_data="pv:0")])
        await m.answer("11:00 · 🔁 Не решены с прошлых дней:\n" + "\n".join(
            f"{i}. {task_line(t)}" for i, t in enumerate(old, 1)), reply_markup=InlineKeyboardMarkup(inline_keyboard=kb))
    rows = q("""SELECT * FROM tasks2 WHERE status IN ('queued','approved') AND kind IN ('task','question')
                AND (day IS NULL OR day<=?) ORDER BY kind, id""", key)
    if rows:
        await m.answer(f"12:00 · 📋 Поручения на {lbl}")
        for i, t in enumerate(rows, 1):
            line = f"{i}. {task_line(t)}"
            if t["photo"]:
                await send_with_photos(bot, m.chat.id, photo_list(t["photo"]), line, PV)
            else:
                await m.answer(line, reply_markup=PV)
    for n in q("SELECT * FROM news WHERE status IN ('queued','approved') ORDER BY id"):
        await m.answer(f"15:00 · 📰 Новость сети: {n['title']}\n{n['summary']}" + ("" if n["status"] == "approved"
                       else "\n(⚠️ ещё не утверждена — без ✅ не уйдёт)"),
                       reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                           text="👍 Приняла к действию", callback_data="pv:0")]]))
    if not (draft or carried_f or old or rows):
        await m.answer("На этот день Ольге пока нечего отправлять.")



# ─────────── УПРАВЛЕНИЕ ПОСТОЯННЫМИ ФОКУСАМИ ───────────
BTN_FOCUS = "🎯 Фокусы"
FOCUS_CFG_SYSTEM = """Владелица управляет постоянными фокусами управляющей. Текущий список (номер: текст — дни):
{lst}
Рабочие дни управляющей: Пн, Вт, Чт, Пт, Сб («каждый день» = все они).
Преврати её сообщение в операции:
- "add": новый фокус, text, days — список из "Пн","Вт","Чт","Пт","Сб";
- "edit": изменить фокус n — text (новый полный текст, если меняется) и/или days (если меняются дни);
- "del": удалить фокус n.
Ответь ТОЛЬКО JSON без ```: {{"ops":[{{"op":"add"|"edit"|"del","n":номер,"text":"...","days":["Пн"]}}]}}"""


def focus_list_text() -> str:
    cfg = focus_cfg()
    num, out, n = {}, ["🎯 Фокусы Ольги"], 0
    every = [f for f in cfg if sorted(f["days"]) == WORKDAYS]
    if every:
        out.append("\nКаждый день:")
        for f in every:
            n += 1
            num[n] = f["id"]
            out.append(f"{n}. {f['text']}")
    for wd in WORKDAYS:
        items = [f for f in cfg if wd in f["days"] and sorted(f["days"]) != WORKDAYS]
        if items:
            out.append(f"\n{WD_SHORT[wd]}:")
            for f in items:
                if f["id"] in num.values():
                    k = [kk for kk, v in num.items() if v == f["id"]][0]
                    out.append(f"{k}. {f['text']} (см. выше)")
                    continue
                n += 1
                num[n] = f["id"]
                out.append(f"{n}. {f['text']}" + (f"  [{', '.join(WD_SHORT[x] for x in sorted(f['days']))}]"
                                                   if len(f["days"]) > 1 else ""))
    out.append(f"\n🎓 Навык недели: {current_skill(datetime.now(TZ))}")
    kv_set("focus_map", num)
    return "\n".join(out)[:4000]


def focus_markup():
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="➕ Добавить", callback_data="fc:add"),
        InlineKeyboardButton(text="✏️ Изменить", callback_data="fc:ed"),
        InlineKeyboardButton(text="🗑 Удалить", callback_data="fc:rm")]])


def focus_rm_markup():
    sel = set(kv_get("focus_rm") or [])
    mp = {int(k): v for k, v in (kv_get("focus_map") or {}).items()}
    cfg = {f["id"]: f for f in focus_cfg()}
    kb = [[InlineKeyboardButton(text=("☑️ " if fid in sel else "⬜ ") + f"{n}. {cfg[fid]['text'][:45]}",
                                callback_data=f"fx:{fid}")] for n, fid in sorted(mp.items()) if fid in cfg]
    kb.append([InlineKeyboardButton(text=f"🗑 Удалить отмеченные ({len(sel)})", callback_data="fx:go"),
               InlineKeyboardButton(text="↩️ Назад", callback_data="fx:back")])
    return InlineKeyboardMarkup(inline_keyboard=kb)


async def show_focuses(m: Message):
    kv_set("focus_shown", now())
    await m.answer(focus_list_text(), reply_markup=focus_markup())


@router.callback_query(F.data.regexp(r"^fc:(add|ed|rm)$"))
async def on_focus_cfg(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    act = cb.data.split(":")[1]
    await cb.answer()
    if act == "rm":
        kv_set("focus_rm", [])
        return await cb.message.edit_reply_markup(reply_markup=focus_rm_markup())
    kv_set("focus_edit_cfg", act)
    await cb.message.answer("➕ Напишите фокус и дни, например: «каждый день: замер тёплого теста» или «по пятницам: проверка стажёров»."
                            if act == "add" else
                            "✏️ Напишите, что поменять: «5 замени на: заказ ВЗ до 11:00», «1 перенеси на Пн и Чт».")


@router.callback_query(F.data.regexp(r"^fx:(\d+|go|back)$"))
async def on_focus_rm(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    act = cb.data.split(":")[1]
    if act.isdigit():
        sel = set(kv_get("focus_rm") or [])
        i = int(act)
        sel = sel - {i} if i in sel else sel | {i}
        kv_set("focus_rm", sorted(sel))
        await cb.message.edit_reply_markup(reply_markup=focus_rm_markup())
        return await cb.answer()
    if act == "go":
        sel = set(kv_get("focus_rm") or [])
        kv_set("focus_cfg", [f for f in focus_cfg() if f["id"] not in sel])
    ex("DELETE FROM kv WHERE k='focus_rm'")
    await cb.message.edit_text(focus_list_text() + ("\n\n🗑 Удалено. Изменения — со следующего плана." if act == "go" else ""),
                               reply_markup=focus_markup())
    await cb.answer()


async def focus_cfg_apply(m: Message, text: str):
    cfg = focus_cfg()
    mp = {int(k): v for k, v in (kv_get("focus_map") or {}).items()}
    byid = {f["id"]: f for f in cfg}
    lst = "\n".join(f"{n}: {byid[fid]['text']} — {', '.join(WD_SHORT[x] for x in sorted(byid[fid]['days']))}"
                    for n, fid in sorted(mp.items()) if fid in byid)
    raw = await ask_claude(max_tokens=1500, system=FOCUS_CFG_SYSTEM.format(lst=lst),
                           messages=[{"role": "user", "content": text}])
    nxt = max([f["id"] for f in cfg] + [0]) + 1

    def days_of(x):
        ds = sorted({DAY_IDX[d] for d in (x or []) if d in DAY_IDX and DAY_IDX[d] in WORKDAYS})
        return ds or WORKDAYS

    for o in parse_json(raw).get("ops", []):
        if o.get("op") == "add" and o.get("text"):
            cfg.append({"id": nxt, "text": str(o["text"])[:100], "days": days_of(o.get("days"))})
            nxt += 1
            continue
        fid = mp.get(int(o.get("n") or 0))
        f = next((x for x in cfg if x["id"] == fid), None)
        if not f:
            continue
        if o.get("op") == "del":
            cfg = [x for x in cfg if x["id"] != fid]
        elif o.get("op") == "edit":
            if o.get("text"):
                old_n, old_t = _fnorm(f["text"]), f["text"]
                f["text"] = str(o["text"])[:100]
                ch = main_chat()   # тот же фокус в ещё не отправленном плане — тоже поправим
                key = kv_get("queue_date")
                dr = kv_get(f"focus:{ch['chat_id']}:{key}") if ch and key else None
                if dr and dr.get("status") in ("draft", "approved"):
                    ow = _words(old_t)

                    def same(x):   # тот же фокус, даже если в плане он дописан («🔴 СРОЧНО! …»)
                        xw = _words(x)
                        return _fnorm(x) == old_n or (ow and len(ow & xw) >= max(2, (len(ow) + 1) // 2))
                    hit = next((i for i, x in enumerate(dr.get("focuses", [])) if same(x)), None)
                    if hit is not None:
                        dr["focuses"][hit] = f["text"]
                    kv_set(f"focus:{ch['chat_id']}:{key}", dr)
            if o.get("days"):
                f["days"] = days_of(o["days"])
    kv_set("focus_cfg", cfg)
    kv_set("focus_shown", now())
    await m.answer("✅ Готово. Исправленный фокус уже стоит в плане на завтра; добавления и удаления — со следующего плана.\n\n"
                   + focus_list_text(), reply_markup=focus_markup())



# ─────────── ФОТО ───────────
def photo_list(p) -> list:
    return [x for x in (p or "").split("|") if x]


async def send_with_photos(bot: Bot, chat_id: int, photos, text: str, kb=None, conn: str | None = None):
    """0 фото — текст; 1 — фото с подписью и кнопками; 2+ — альбом, затем текст с кнопками.
    Если фото не ушло — сообщаем владелице и отправляем текст."""
    from aiogram.types import InputMediaPhoto
    kw = {"business_connection_id": conn} if conn else {}
    photos = list(photos or [])
    docs = [p[4:] for p in photos if p.startswith("doc:")]
    photos = [p for p in photos if not p.startswith("doc:")]
    for d in docs[:10]:  # файлы (PDF и др.) — отдельными сообщениями перед текстом
        try:
            await bot.send_document(chat_id, d, **kw)
        except Exception as e:
            log.warning("Файл не отправлен: %s", e)
            c = q1("SELECT * FROM chats WHERE chat_id=?", chat_id) if conn else None
            if c:
                await notify_owner(bot, c, f"⚠️ Не получилось отправить файл к «{text[:80]}»: {e}")
    if docs:
        text = "📎 " + text
    try:
        if len(photos) == 1:
            return await bot.send_photo(chat_id, photos[0], caption=("📷 " + text)[:1000], reply_markup=kb, **kw)
        if len(photos) > 1:
            await bot.send_media_group(chat_id, [InputMediaPhoto(media=p) for p in photos[:10]], **kw)
            text = "📷 " + text
    except Exception as e:
        log.warning("Фото не отправлено: %s", e)
        c = q1("SELECT * FROM chats WHERE chat_id=?", chat_id) if conn else None
        if c:
            await notify_owner(bot, c, f"⚠️ Не получилось отправить фото к «{text[:80]}»: {e}")
    return await bot.send_message(chat_id, text[:4000], reply_markup=kb, **kw)


# ─────────── 🔥 СРОЧНОЕ: доставка, когда Ольга появилась ───────────
URG_REACT_MIN = 30     # без реакции дольше — повтор и сигнал владелице
URG_NOSHOW_MIN = 120   # не появлялась 2 ч в рабочее время — спросить владелицу
WORK_FROM, WORK_TO = 10, 22


def _work_now() -> bool:
    n = datetime.now(TZ)
    return n.weekday() not in DAYS_OFF and WORK_FROM <= n.hour < WORK_TO


def _hm(ts) -> str:
    return datetime.fromtimestamp(ts, TZ).strftime("%H:%M") if ts else "—"


def _mins(a, b) -> int:
    return max(0, int(((b or now()) - (a or now())) / 60))


def urg_kb(tid: int):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Сделано", callback_data=f"ur:d:{tid}"),
         InlineKeyboardButton(text="💬 Ответить", callback_data=f"ur:r:{tid}")],
        [InlineKeyboardButton(text="⏳ Сделаю к …", callback_data=f"ur:l:{tid}")]])


def urg_owner_kb(tid: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="📤 Отправить сейчас", callback_data=f"ur:now:{tid}"),
        InlineKeyboardButton(text="🗑 Отменить", callback_data=f"ur:x:{tid}")]])


async def urg_create(bot: Bot, m: Message, text: str):
    chat = main_chat()
    if not chat:
        return await m.answer("Чат с Ольгой не найден.")
    text = re.sub(r"\s+", " ", text).strip()[:900]
    ex("INSERT INTO tasks2(chat_id,kind,text,status,created,sent_date) VALUES(?,?,?,?,?,?)",
       chat["chat_id"], "urgent", text, "uhold", now(), datetime.now(TZ).strftime("%Y-%m-%d"))
    tid = q1("SELECT MAX(id) AS i FROM tasks2")["i"]
    seen = kv_get(f"olga_seen:{chat['chat_id']}") or 0
    if now() - seen < 120:   # она прямо сейчас в чате
        await urg_deliver(bot, chat, q1("SELECT * FROM tasks2 WHERE id=?", tid))
        return await m.answer(f"🔥 Ольга сейчас в чате — отправила сразу:\n«{text}»")
    await m.answer(f"🔥 Принято. Отправлю Ольге, как только она появится в чате:\n«{text}»",
                   reply_markup=urg_owner_kb(tid))


async def urg_deliver(bot: Bot, chat, t):
    txt = f"🔥🔥🔥 СРОЧНО 🔥🔥🔥\n❗️❗️ {t['text']}\n\nОтветь прямо сейчас 👇"
    try:
        msg = await bot.send_message(chat["chat_id"], txt, reply_markup=urg_kb(t["id"]),
                                     business_connection_id=chat["conn_id"])
    except Exception as e:
        log.warning("Срочное не отправлено: %s", e)
        return
    store_msg(chat["chat_id"], msg.message_id, "bot", "bot", txt, now())
    ex("UPDATE tasks2 SET status='usent', ask_ts=?, cl_msg_id=? WHERE id=?", now(), msg.message_id, t["id"])
    kv_set(f"urg_last:{t['id']}", now())
    await notify_owner(bot, chat, f"🔥 Срочное доставлено Ольге в {datetime.now(TZ).strftime('%H:%M')} МСК:\n«{t['text'][:200]}»")


async def urg_on_active(bot: Bot, chat):
    """Ольга что-то сделала в чате — отдаём ей отложенные срочные."""
    for t in q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='urgent' AND status='uhold' ORDER BY id", chat["chat_id"]):
        await urg_deliver(bot, chat, t)


async def urg_on_olga_msg(bot: Bot, chat, m: Message) -> bool:
    """Её сообщение после срочного = ответ на него (первое — фиксируем время реакции и пересылаем владелице)."""
    w = kv_get(f"urg_reply:{chat['chat_id']}")
    t = None
    explicit = False
    if w and now() - w.get("ts", 0) < 3600:
        t = q1("SELECT * FROM tasks2 WHERE id=?", w["id"])
        ex("DELETE FROM kv WHERE k=?", f"urg_reply:{chat['chat_id']}")
        explicit = True
    if not t:
        t = q1("""SELECT * FROM tasks2 WHERE chat_id=? AND kind='urgent' AND status='usent' AND ask_ts<=?
                  AND COALESCE(reason,'')='' ORDER BY ask_ts DESC LIMIT 1""", chat["chat_id"], now() - 2)
    if not t or t["status"] not in ("usent",):
        return False
    body = (m.text or m.caption or ("[голосовое]" if m.voice else "[фото]" if m.photo else "[сообщение]"))[:600]
    first = not (t["reason"] or "")
    ex("UPDATE tasks2 SET reason=COALESCE(reason,'')||? WHERE id=?", f"{now()}|{body}\n", t["id"])
    if first or explicit:
        await notify_owner(bot, chat, f"💬 Ольга ответила на срочное через {_mins(t['ask_ts'], now())} мин:\n"
                                      f"🔥 «{t['text'][:150]}»\n💬 «{body}»", urg_done_owner_kb(t["id"]))
    if explicit:
        try:
            await bot.send_message(chat["chat_id"], "✅ Спасибо, передала Кате.", business_connection_id=chat["conn_id"])
        except Exception:
            pass
    return explicit   # ответ по кнопке «Ответить» — дальше не разбираем


def urg_done_owner_kb(tid):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Закрыть срочное", callback_data=f"ur:od:{tid}")]])


@router.callback_query(F.data.regexp(r"^ur:(d|r|l|now|x|od):\d+$"))
async def on_urg_btn(cb: CallbackQuery, bot: Bot):
    _, act, tid = cb.data.split(":")
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(tid))
    chat = main_chat()
    if not t or not chat:
        return await cb.answer()
    if act in ("now", "x", "od"):
        if not is_owner(cb.from_user.id):
            return await cb.answer()
        if act == "x":
            ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", t["id"])
            await cb.answer("Отменено")
            return await cb.message.edit_reply_markup(reply_markup=None)
        if act == "od":
            ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), t["id"])
            await cb.answer("✅ Закрыто")
            return await cb.message.edit_reply_markup(reply_markup=None)
        if t["status"] != "uhold":
            return await cb.answer("Уже отправлено")
        await cb.answer("Отправляю")
        await cb.message.edit_reply_markup(reply_markup=None)
        return await urg_deliver(bot, chat, t)
    # кнопки Ольги
    if t["status"] in ("done", "cancelled"):
        return await cb.answer("✅ Уже закрыто, спасибо!")

    async def set_kb(label):
        try:
            await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=chat["chat_id"],
                                                message_id=cb.message.message_id,
                                                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                                                    InlineKeyboardButton(text=label, callback_data=f"ur:od:{tid}")]]))
        except Exception:
            pass
    if not (t["reason"] or ""):   # первая реакция
        ex("UPDATE tasks2 SET reason=? WHERE id=?", f"{now()}|кнопка\n", t["id"])
    if act == "d":
        ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), t["id"])
        asyncio.create_task(set_kb("✅ Сделано"))
        await cb.answer("Спасибо! ✅", show_alert=True)
        return await notify_owner(bot, chat, f"✅ Срочное сделано через {_mins(t['ask_ts'], now())} мин:\n«{t['text'][:200]}»")
    kv_set(f"urg_reply:{chat['chat_id']}", {"id": t["id"], "ts": now()})
    if act == "r":
        asyncio.create_task(set_kb("💬 Жду ответ 👇"))
        return await cb.answer("Напиши ответ следующим сообщением 👇", show_alert=True)
    asyncio.create_task(set_kb("⏳ Жду, к какому времени 👇"))
    return await cb.answer("Напиши, к какому времени сделаешь — следующим сообщением 👇", show_alert=True)


async def news_auto_tick(bot: Bot):
    """Новости: «Утвердить» → Ольге через 15 мин; не подтвердили → сами через 3 ч. Только в её рабочее время 10–21 МСК."""
    chat = main_chat()
    if not chat or not chat["conn_id"] or is_paused():
        return
    for n in q("SELECT id, created FROM news WHERE status='draft' AND created<? AND created>?",
               now() - NEWS_SELF_H * 3600, now() - 2 * 86400):   # совсем старые черновики не трогаем
        ex("UPDATE news SET status='approved' WHERE id=?", n["id"])
        kv_set(f"news_ok:{n['id']}", now() - NEWS_AUTO_MIN * 60)
    ready = False
    for n in q("SELECT id FROM news WHERE status='approved'"):
        ok = kv_get(f"news_ok:{n['id']}")
        if not ok:   # утвердили другим путём — отсчёт 15 мин с этого момента
            kv_set(f"news_ok:{n['id']}", now())
        elif now() - ok >= NEWS_AUTO_MIN * 60:
            ready = True
    nowm = datetime.now(TZ)
    if not ready or nowm.weekday() in DAYS_OFF or not (10 <= nowm.hour < 21) or olga_rest():
        return
    today = nowm.strftime("%Y-%m-%d")
    if await send_news(bot, chat, today) and nowm.hour >= TASKS_HOUR:
        await send_tasks_list(bot, chat, force=True)   # задачи из новости — сразу следом, отдельными поручениями


async def queue_sheet_tick(bot: Bot):
    """Поручение в очереди сразу появляется в таблице на свой день (до отправки Ольге)."""
    if not SHEET_URL or now() - (kv_get("qs_ts") or 0) < 180:
        return
    kv_set("qs_ts", now())
    today = datetime.now(TZ).strftime("%Y-%m-%d")
    for t in q("""SELECT * FROM tasks2 WHERE kind='task' AND status IN ('queued','approved')
                  AND COALESCE(sheet_id,'')='' ORDER BY id LIMIT 10"""):
        day = t["day"] if t["day"] and t["day"] >= today else plan_target().strftime("%Y-%m-%d")
        day = shift_workday(day)
        sid = "tg:" + str(uuid.uuid4())
        if await sheet_call({"action": "add", "id": sid, "date": day, "text": task_line(t)[:450]}):
            ex("UPDATE tasks2 SET sheet_id=? WHERE id=?", sid, t["id"])
            log.info("Очередь → таблица: задача %s на %s", t["id"], day)
        await asyncio.sleep(2)
    for t in q("""SELECT * FROM tasks2 WHERE status='cancelled' AND COALESCE(sheet_id,'')!='' AND kind='task'
                  ORDER BY id DESC LIMIT 20"""):   # удалили из очереди — снимаем и в таблице
        if kv_get(f"qs_del:{t['id']}"):
            continue
        kv_set(f"qs_del:{t['id']}", 1)
        await sheet_call({"action": "status", "id": t["sheet_id"], "status": "Удалено"})


async def pd_retry_tick(bot: Bot):
    """«📋 В чек-лист» не дошло до таблицы (была занята) — повторяем, пока не встанет."""
    if not SHEET_URL or now() - (kv_get("pd_retry_ts") or 0) < 180:
        return
    kv_set("pd_retry_ts", now())
    from datetime import timedelta
    since = (datetime.now(TZ) - timedelta(days=4)).strftime("%Y-%m-%d")
    for t in q("""SELECT * FROM tasks2 WHERE status='planned' AND COALESCE(sheet_id,'')='' AND kind IN ('task','question')
                  AND COALESCE(sent_date,'')>=? ORDER BY id LIMIT 10""", since):
        date = kv_get(f"pd_date:{t['id']}") or datetime.now(TZ).strftime("%Y-%m-%d")
        if date < datetime.now(TZ).strftime("%Y-%m-%d"):
            date = datetime.now(TZ).strftime("%Y-%m-%d")
        date = shift_workday(date)
        sid = "tg:" + str(uuid.uuid4())
        if await sheet_call({"action": "add", "id": sid, "date": date, "text": line_for_date(t, date)}):
            ex("UPDATE tasks2 SET sheet_id=? WHERE id=?", sid, t["id"])
            log.info("Повтор «В чек-лист»: задача %s → %s", t["id"], date)
        await asyncio.sleep(2)


async def urg_tick(bot: Bot):
    chat = main_chat()
    if not chat or not chat["conn_id"] or is_paused():
        return
    for t in q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='urgent' AND status='usent'", chat["chat_id"]):
        if (t["reason"] or "") or not _work_now():
            continue
        last = kv_get(f"urg_last:{t['id']}") or t["ask_ts"] or now()
        if now() - last >= URG_REACT_MIN * 60:
            txt = f"🔥🔥 Срочное ждёт ответа!\n❗️ {t['text']}"
            try:
                msg = await bot.send_message(chat["chat_id"], txt, reply_markup=urg_kb(t["id"]),
                                             business_connection_id=chat["conn_id"])
                store_msg(chat["chat_id"], msg.message_id, "bot", "bot", txt, now())
            except Exception as e:
                log.warning("Повтор срочного: %s", e)
            kv_set(f"urg_last:{t['id']}", now())
            if not kv_get(f"urg_told:{t['id']}"):
                kv_set(f"urg_told:{t['id']}", 1)
                await notify_owner(bot, chat, f"⚠️ Срочное без ответа {URG_REACT_MIN}+ мин:\n«{t['text'][:200]}»",
                                   urg_done_owner_kb(t["id"]))
    for t in q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='urgent' AND status='uhold'", chat["chat_id"]):
        if _work_now() and now() - (t["created"] or now()) >= URG_NOSHOW_MIN * 60 and not kv_get(f"urg_noshow:{t['id']}"):
            kv_set(f"urg_noshow:{t['id']}", 1)
            await notify_owner(bot, chat, f"🔥 Ольга ещё не появлялась — срочное не доставлено:\n«{t['text'][:200]}»",
                               urg_owner_kb(t["id"]))


# ─────────── 🔎 ПОИСК ПО ПЕРЕПИСКЕ И ЗАДАЧАМ ───────────
def _stem(w: str) -> str:
    w = w.lower().replace("ё", "е")
    return w[:max(4, len(w) - 2)] if len(w) > 5 else w


def _terms(qs: str):
    words = [w for w in re.findall(r"[\wёЁ]+", qs) if len(w) >= 3]
    terms = {_stem(w) for w in words}
    joined = "".join(words).lower()           # «ист вест» → «иствест»
    if len(words) > 1 and len(joined) >= 5:
        terms.add(joined[:max(5, len(joined) - 2)])
    return terms


def _hit(text: str, terms) -> int:
    t = (text or "").lower().replace("ё", "е")
    t2 = re.sub(r"[\s\-]+", "", t)
    return sum(1 for x in terms if x in t or x in t2)


async def search_run(bot: Bot, m: Message, qs: str):
    terms = _terms(qs)
    if not terms:
        return await m.answer("Напишите, что искать (хотя бы одно слово от 3 букв).")
    await m.answer(f"🔎 Ищу «{qs}»…")
    need = 1 if len(terms) == 1 else 2 if len(terms) <= 3 else max(2, len(terms) // 2)
    # 1) задачи
    rows = [r for r in q("SELECT * FROM tasks2 WHERE kind IN ('task','question','focus','urgent','clarify') ORDER BY id DESC LIMIT 3000")
            if _hit(r["text"], terms) >= min(need, len(terms))]
    its = [r for r in q("SELECT * FROM items ORDER BY id DESC LIMIT 2000") if _hit(r["question"], terms) >= min(need, len(terms))]
    st = {"sent": "⏳ у Ольги", "done": "✅ выполнено", "planned": "📋 в чек-листе", "queued": "🕓 в очереди",
          "approved": "🕓 в плане", "draft": "📝 черновик", "missed": "❌ не сделано", "cancelled": "🗑 удалено",
          "merged": "🔗 объединено", "usent": "🔥 срочное, ждёт", "uhold": "🔥 ждёт отправки", "cq": "❓ в очереди",
          "casked": "❓ задан", "cans": "💬 ответила"}
    out = [f"🔎 «{qs}»"]
    if rows or its:
        out.append("\n📌 ГДЕ ЗАДАЧА СЕЙЧАС:")
        for r in rows[:12]:
            where = f" · {_ddmm(r['sent_date'])}" if r["sent_date"] else ""
            out.append(f"• {st.get(r['status'], r['status'])}{where}"
                       + (f" · переносов {r['carries']}" if r["carries"] else "") + f"\n  {r['text'][:160]}")
        for r in its[:6]:
            ist = {"open": "💬 без ответа", "moved": "📋 в таблице", "review": "👀 на проверке", "tasked": "📋 стало поручением",
                   "done": "✅ закрыто", "closed": "✅ закрыто"}.get(r["status"], r["status"])
            out.append(f"• {ist} · из переписки\n  {r['question'][:160]}")
    else:
        out.append("\n📌 Задач с такими словами не нашла.")
    # 2) переписка
    chat = main_chat()
    msgs = []
    if chat:
        msgs = [r for r in q("SELECT * FROM msgs WHERE chat_id=? AND COALESCE(deleted,0)=0 ORDER BY ts", chat["chat_id"])
                if r["who"] != "bot" and _hit(r["text"], terms) >= min(need, len(terms))]
        # плюс ответы Ольги сразу после найденных сообщений (в течение 2 ч)
        extra = []
        for r in msgs[-15:]:
            if r["who"] == "owner":
                a = q1("SELECT * FROM msgs WHERE chat_id=? AND who='other' AND ts>? AND ts<? ORDER BY ts LIMIT 1",
                       chat["chat_id"], r["ts"], r["ts"] + 7200)
                if a and a not in msgs:
                    extra.append(a)
        seen, allm = set(), []
        for r in sorted(msgs + extra, key=lambda x: x["ts"]):
            if r["msg_id"] not in seen:
                seen.add(r["msg_id"])
                allm.append(r)
        msgs = allm
    if msgs:
        out.append(f"\n💬 В ПЕРЕПИСКЕ ({len(msgs)}):")
        for r in msgs[-25:]:
            who = "Вы" if r["who"] == "owner" else "Ольга"
            out.append(f"{datetime.fromtimestamp(r['ts'], TZ).strftime('%d.%m %H:%M')} {who}: «{(r['text'] or '')[:220]}»")
    else:
        out.append("\n💬 В переписке не нашла.")
    # 3) новости сети (Кодо): заголовок, краткое и полный исходный текст
    nws = [r for r in q("SELECT * FROM news ORDER BY id DESC LIMIT 1500")
           if _hit(f"{r['title']} {r['summary']} {r['src'] or ''}", terms) >= min(need, len(terms))]
    if nws:
        out.append(f"\n📰 В НОВОСТЯХ СЕТИ ({len(nws)}):")
        for r in nws[:8]:
            d = datetime.fromtimestamp(r["created"] or now(), TZ).strftime("%d.%m")
            lk = news_links(r)
            out.append(f"• {d} {r['title'][:120]}\n  {(r['summary'] or '')[:400]}" + (f"\n  🔗 {lk[0]}" if lk else ""))
    else:
        out.append("\n📰 В новостях сети не нашла.")
    text = "\n".join(out)
    for i in range(0, len(text), 3900):
        await m.answer(text[i:i + 3900])
    for r in [r for r in rows if r["status"] in ("sent", "usent", "uhold") and r["kind"] in ("task", "question", "urgent")][:5]:
        await m.answer(f"📋 {r['text'][:300]}", reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Закрыть", callback_data=f"sr:d:{r['id']}"),
            InlineKeyboardButton(text="🗑 Удалить", callback_data=f"sr:x:{r['id']}")]]))
    for r in [r for r in its if r["status"] in ("open", "moved", "review")][:5]:
        await m.answer(f"💬 {r['question'][:300]}", reply_markup=item_card_kb(r["id"]))
    # 3) кратко от ИИ
    if rows or its or msgs:
        try:
            brief = await ask_claude(max_tokens=2500, system=(
                "Ты помощник владелицы пиццерии. По найденным задачам и переписке с управляющей Ольгой ответь "
                "2–3 короткими строками по-русски: что владелица просила, что ответила/сделала Ольга, где задача сейчас и что "
                "осталось. Только факты из данных, без выдумок."),
                messages=[{"role": "user", "content": f"Запрос: {qs}\n\n{text[:9000]}"}])
            await m.answer("🧠 Кратко: " + brief[:1500])
        except Exception as e:
            log.warning("Поиск, ИИ: %s", e)


@router.callback_query(F.data.regexp(r"^sr:(d|x):\d+$"))
async def on_search_btn(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, act, tid = cb.data.split(":")
    if act == "d":
        ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), int(tid))
    else:
        ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", int(tid))
    await cb.answer("✅ Закрыто" if act == "d" else "🗑 Удалено")
    await cb.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Закрыто" if act == "d" else "🗑 Удалено", callback_data="noop")]]))


# ─────────── 📊 «МОЙ АНАЛИЗ» ДЛЯ ОЛЬГИ ───────────
def _workdays_back(n: int):
    from datetime import timedelta
    d, out = datetime.now(TZ), []
    while len(out) < n:
        if d.weekday() not in DAYS_OFF:
            out.append(d.strftime("%Y-%m-%d"))
        d -= timedelta(days=1)
    return list(reversed(out))


def _in_work(ts) -> bool:
    d = datetime.fromtimestamp(ts, TZ)
    return d.weekday() not in DAYS_OFF and WORK_FROM <= d.hour < WORK_TO


def _day_pct(cid, day):
    rows = q("""SELECT status, kind, text FROM tasks2 WHERE chat_id=? AND sent_date=? AND kind IN ('task','question','focus','urgent')
                AND status NOT IN ('merged','cancelled','draft','queued','approved')""", cid, day)
    rows = [r for r in rows if "навык недели" not in (r["text"] or "").lower()]
    ok = sum(1 for r in rows if r["status"] == "done")
    return ok, len(rows)


async def olga_analysis_text(chat) -> str:
    from datetime import timedelta
    cid = chat["chat_id"]
    nowd = datetime.now(TZ)
    today = nowd.strftime("%Y-%m-%d")
    out = [f"📊 Мой анализ · {WD_SHORT[nowd.weekday()]} {nowd.strftime('%d.%m')}"]
    # сегодня
    rep = await sheet_json({"action": "report", "date": today})
    c = day_counts(chat, today, (rep or {}).get("tasks", []))
    if c["total"]:
        out.append(f"\n📈 СЕГОДНЯ: выполнено {c['done']} из {c['total']} ({round(100 * c['done'] / c['total'])}%)\n"
                   f"   🎯 фокусы {c['fx'][0]}/{c['fx'][1]} · 📋 задачи {c['tasks'][0]}/{c['tasks'][1]} · "
                   f"☑️ обязательные {c['base'][0]}/{c['base'][1]}")
    # 5 рабочих дней
    days = _workdays_back(5)
    pcts = []
    lines = []
    for d in days:
        ok, tot = _day_pct(cid, d)
        p = round(100 * ok / tot) if tot else None
        pcts.append(p)
        dd = datetime.strptime(d, "%Y-%m-%d")
        lines.append(f"   {WD_SHORT[dd.weekday()]} {dd.strftime('%d.%m')}: " + (f"{ok}/{tot} — {p}%" if tot else "—"))
    vals = [p for p in pcts if p is not None]
    trend = ""
    if len(vals) >= 2:
        a, b = sum(vals[:len(vals) // 2]) / max(1, len(vals) // 2), sum(vals[len(vals) // 2:]) / (len(vals) - len(vals) // 2)
        trend = " ↑ лучше" if b - a >= 5 else " ↓ хуже" if a - b >= 5 else " → ровно"
    out.append(f"\n📅 ПОСЛЕДНИЕ 5 РАБОЧИХ ДНЕЙ (фокусы и поручения через бота){trend}:\n" + "\n".join(lines))
    # контроль по времени
    lg = q("SELECT l.*, c.text AS ctext, c.hm FROM ctl2_log l JOIN ctl2 c ON c.id=l.ctl_id WHERE l.day>=?", days[0])
    if lg:
        ok = [x for x in lg if x["status"] == "done"]
        bad = [x for x in lg if x["status"] not in ("done", "wait")]
        out.append(f"\n⏰ КОНТРОЛЬ ПО ВРЕМЕНИ: вовремя {len(ok)} из {len(lg)}")
        for x in bad[-5:]:
            how = {"late": "после срока", "reason": "с причиной", "asked": "не нажала «Сделано»",
                   "reminded": "не нажала «Сделано»"}.get(x["status"], x["status"])
            out.append(f"   • {_ddmm(x['day'])} {x['hm']} {x['ctext'][:50]} — {how}")
    # срочные
    ur = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='urgent' AND created>=? AND status!='cancelled'", cid, t0)
    if ur:
        rx = [_mins(u["ask_ts"], int((u["reason"] or "0|").split("|")[0] or 0)) for u in ur if u["ask_ts"] and (u["reason"] or "")]
        late = sum(1 for x in rx if x > URG_REACT_MIN) + sum(1 for u in ur if u["status"] == "usent" and not (u["reason"] or ""))
        out.append(f"\n🔥 СРОЧНЫЕ: {len(ur)} · средняя реакция "
                   + (f"{round(sum(rx) / len(rx))} мин" if rx else "—") + f" · без ответа {URG_REACT_MIN}+ мин: {late}")
    # объём
    def vol(n_days):
        since = (nowd - timedelta(days=n_days)).strftime("%Y-%m-%d")
        r = q("""SELECT status, sent_date, done_ts FROM tasks2 WHERE chat_id=? AND kind IN ('task','question','urgent')
                 AND sent_date>? AND status NOT IN ('merged','cancelled','draft','queued','approved')""", cid, since)
        done = [x for x in r if x["status"] == "done"]
        pl = [x for x in r if x["status"] == "planned"]
        same = [x for x in done if x["done_ts"] and datetime.fromtimestamp(x["done_ts"], TZ).strftime("%Y-%m-%d") == x["sent_date"]]
        wd = len({x["sent_date"] for x in r}) or 1
        return len(r), len(done), len(same), wd, len(pl)
    a7, d7, s7, w7, p7 = vol(7)
    a30, d30, s30, w30, p30 = vol(30)
    if a30:
        out.append(f"\n📦 ПОРУЧЕНИЯ (выполнено = отмечено ✅):\n   за неделю: получила {a7}, выполнила {d7}"
                   + (f" ({round(100 * d7 / a7)}%)" if a7 else "") + f", в тот же день {s7}, отложила в чек-лист {p7}"
                   + f"\n   за месяц: получила {a30}, выполнила {d30} ({round(100 * d30 / a30)}%), в чек-листе висит {p30}"
                   + f"\n   в среднем в день: получаешь {round(a30 / w30, 1)}, выполняешь {round(d30 / w30, 1)}")
    car = q("""SELECT text, carries FROM tasks2 WHERE chat_id=? AND carries>=2 AND status='sent' AND kind IN ('task','question')
               ORDER BY carries DESC LIMIT 5""", cid)
    if car:
        out.append("\n🔁 ГОНЯЮТСЯ 2+ РАЗА:\n" + "\n".join(f"   • {x['text'][:80]} ({x['carries']})" for x in car))
    return "\n".join(out)



# ─────────── БАЗА ПРОВЕРЕННЫХ МЕТОДИК (для совета в «📊 Мой анализ») ───────────
# метки: focus — фокусы не закрываются; low — низкий % выполнения; carry — задачи гоняются; slow — долго отвечает;
#        ctl — не жмёт «Сделано» по контролю; plan — нет плана/хаос; urgent — срочное
TIPS = [
    {"name": "«Съешь лягушку» (Брайан Трейси)", "tags": "focus,carry,low",
     "how": "Самую важную и неприятную задачу дня (фокус №1) сделать первой, до 12:00, до звонков и мелочей.",
     "src": "https://todoist.com/productivity-methods/eat-the-frog"},
    {"name": "Правило 2 минут (Дэвид Аллен, GTD)", "tags": "slow,ctl,low",
     "how": "Если дело занимает меньше 2 минут — ответить, нажать «Сделано», подписать — сделать сразу, не откладывать.",
     "src": "https://www.todoist.com/inspiration/two-minute-rule"},
    {"name": "Матрица Эйзенхауэра", "tags": "plan,urgent,low",
     "how": "Разложить задачи: срочно+важно — сама сейчас; важно, не срочно — поставить время; срочно, не важно — поручить менеджеру; ни то ни другое — убрать.",
     "src": "https://www.todoist.com/productivity-methods/eisenhower-matrix"},
    {"name": "Блоки времени (Кэл Ньюпорт)", "tags": "plan,focus,carry",
     "how": "Вечером расписать завтрашний день блоками: 10:00–11:00 заказы, 11:00–12:00 фокус №1, 15:00–16:00 документы. В блок — только эта работа.",
     "src": "https://www.todoist.com/productivity-methods/time-blocking"},
    {"name": "Помидор (Франческо Чирилло)", "tags": "focus,carry",
     "how": "25 минут без отвлечений на одну задачу (телефон экраном вниз), 5 минут перерыв. Для документов, графика, ревизии.",
     "src": "https://todoist.com/productivity-methods/pomodoro-technique"},
    {"name": "Метод Айви Ли: 6 задач на завтра", "tags": "plan,low,carry",
     "how": "В конце дня записать 6 главных дел на завтра по важности. Утром делать по порядку, не переходить к следующему, пока не закрыто текущее.",
     "src": "https://jamesclear.com/ivy-lee"},
    {"name": "Ритуал завершения дня (Кэл Ньюпорт)", "tags": "plan,carry,ctl",
     "how": "За 10 минут до ухода: пройтись по списку, всё сделанное отметить ✅, остальное — перенести на конкретный день, а не «потом».",
     "src": "https://www.penguinrandomhouse.com/books/647239/the-time-block-planner-by-cal-newport"},
    {"name": "Пачки однотипных дел", "tags": "slow,plan",
     "how": "Все звонки поставщикам — подряд, все ответы в чате — в 3 окна (11:00, 15:00, 19:00), а не урывками весь день.",
     "src": "https://www.todoist.com/productivity-methods/time-blocking"},
    {"name": "Делегирование менеджерам смены", "tags": "low,carry,ctl",
     "how": "Задачу, которую может сделать менеджер, — поручить с понятным сроком и проверкой (фото/галочка), а не делать самой.",
     "src": "https://www.7shifts.com/blog/restaurant-managment-tips/"},
    {"name": "Чек-лист смены вместо памяти", "tags": "ctl,low",
     "how": "Повторяющиеся дела (накладные, Контур, фото генералок) — только по чек-листу: сделала — сразу галочка, не в конце дня.",
     "src": "https://pos.toasttab.com/resources/restaurant-manager-duties-checklist"},
    {"name": "Нарезать большую задачу", "tags": "carry,focus",
     "how": "Задачу, которая гоняется 2+ дня, разбить на шаги по 15–30 минут и сделать первый шаг сегодня (Трейси: «нарежь салями»).",
     "src": "https://zapier.com/blog/eat-that-frog/"},
    {"name": "Окно ответа", "tags": "slow,urgent",
     "how": "Договориться с собой: сообщения от руководителя — ответ в течение 30 минут хотя бы «принято, сделаю к …». Срочное 🔥 — сразу.",
     "src": "https://www.todoist.com/inspiration/two-minute-rule"},
]



# книги к методикам: idea — спокойно, одной-двумя фразами, какую мысль книга хочет донести
BOOKS = [
    {"tags": "focus,carry,low", "title": "Брайан Трейси «Выйди из зоны комфорта» (раньше — «Оставьте брезгливость, съешьте лягушку!»)",
     "idea": "Всё успеть невозможно, и это нормально. Важно каждый день первым делом сделать одно самое значимое дело — остальное подтянется.",
     "url": "https://www.labirint.ru/books/830816/"},
    {"tags": "slow,ctl,plan", "title": "Дэвид Аллен «Как привести дела в порядок»",
     "idea": "Голова — для идей, а не для хранения дел. Когда всё записано и у каждой задачи есть следующий шаг, уходит тревога и появляется спокойствие.",
     "url": "https://secrets.tbank.ru/knigi-dlya-biznesa/kak-privesti-dela-v-poryadok/"},
    {"tags": "focus,plan", "title": "Кэл Ньюпорт «В работу с головой»",
     "idea": "Час без отвлечений даёт больше, чем полдня урывками. Защити время для главного — и сделаешь его быстрее и лучше.",
     "url": "https://www.labirint.ru/books/568287/"},
    {"tags": "plan,urgent,low", "title": "Стивен Кови «7 навыков высокоэффективных людей»",
     "idea": "Срочное кричит громче, но жизнь меняет важное. Если заранее находить время для важного, срочных пожаров становится меньше.",
     "url": "https://secrets.tbank.ru/knigi-dlya-biznesa/7-navykov/"},
    {"tags": "plan,carry,low", "title": "Глеб Архангельский «Тайм-драйв»",
     "idea": "Время можно не только тратить, но и планировать спокойно и по-человечески: с отдыхом, приоритетами и простыми правилами на каждый день.",
     "url": "https://www.labirint.ru/books/321833"},
    {"tags": "carry,ctl,slow", "title": "Максим Дорофеев «Джедайские техники»",
     "idea": "Мы откладываем не из-за лени, а потому что задача сформулирована туманно и мозг устал. Чёткая формулировка «что сделать» и бережное отношение к своим силам решают половину проблемы.",
     "url": "https://www.chitai-gorod.ru/product/dzhedayskie-tehniki-kak-vospitat-svoyu-obezyanu-opustoshit-inboks-i-sberech-mysletoplivo-poketbuk-nov-2903057"},
]


def books_for(want) -> str:
    picked = [x for x in BOOKS if want & set(x["tags"].split(","))][:3] or BOOKS[:2]
    return "\n".join(f"- {x['title']}: {x['idea']} ({x['url']})" for x in picked)


def tips_for(text: str) -> str:
    """Подбираем методики по слабым местам из анализа (без ИИ) — ИИ потом выбирает 1–2 и объясняет."""
    tl = text.lower()
    want = set()
    if "фокусы 0/" in tl or re.search(r"фокусы (\d+)/(\d+)", tl) and any(int(a) < int(b) for a, b in re.findall(r"фокусы (\d+)/(\d+)", tl)):
        want.add("focus")
    if "гоняются" in tl:
        want.add("carry")
    if "дольше 30 мин" in tl and not re.search(r"дольше 30 мин или без ответа: 0 раз", tl):
        want.add("slow")
    if "не нажала «сделано»" in tl:
        want.add("ctl")
    m = re.search(r"выполнила \d+ \((\d+)%\)", tl)
    if m and int(m.group(1)) < 70:
        want.add("low")
    want = want or {"plan"}
    picked = [t for t in TIPS if want & set(t["tags"].split(","))][:6]
    return ("\n".join(f"- {t['name']}: {t['how']} (источник: {t['src']})" for t in picked)
            + "\n\nКНИГИ:\n" + books_for(want))


async def olga_analysis(bot: Bot, chat):
    kw = {"business_connection_id": chat["conn_id"]}
    try:
        text = await olga_analysis_text(chat)
    except Exception as e:
        log.exception("Анализ: %s", e)
        return await bot.send_message(chat["chat_id"], "📊 Не получилось собрать анализ, попробуй позже.", **kw)
    await bot.send_message(chat["chat_id"], text[:4000], **kw)
    try:
        tip = await ask_claude(max_tokens=3000, system=(
            "Ты наставник управляющей пиццерии Ольги. Ниже её статистика и список проверенных методик тайм-менеджмента. "
            "Выбери 1–2 методики ИЗ СПИСКА, которые лучше всего закроют её слабые места по цифрам. Для каждой: название, "
            "почему именно ей (одной фразой со ссылкой на её цифры) и как применить завтра в пиццерии — 1–2 конкретных шага. "
            "По-русски, на «ты», доброжелательно, коротко. В конце каждой методики — ссылка-источник из списка. "
            "В самом конце отдельной строкой «📚 Почитать:» — ОДНА книга из списка КНИГИ, подходящая к выбранной методике: "
            "название, затем спокойно, 1–2 фразами, какую мысль книга хочет донести (можно своими словами по описанию), и ссылка. "
            "Без заголовков."),
            messages=[{"role": "user", "content": f"СТАТИСТИКА:\n{text[:5000]}\n\nМЕТОДИКИ:\n{tips_for(text)}"}])
        await bot.send_message(chat["chat_id"], "💡 Как работать завтра:\n" + tip[:1800], **kw)
    except Exception as e:
        log.warning("Анализ, совет ИИ: %s", e)
        try:   # ИИ не ответил — даём совет из базы без ИИ, чтобы совет был всегда
            first = tips_for(text).split("\n")[0].lstrip("- ")
            bk = books_for({"focus", "carry", "low"}).split("\n")[0].lstrip("- ")
            await bot.send_message(chat["chat_id"], f"💡 Как работать завтра:\n{first}\n\n📚 Почитать: {bk}", **kw)
        except Exception as e2:
            log.warning("Анализ, запасной совет: %s", e2)


# ─────────── 📋 «ЧТО ЖДЁТ МОЕГО ОТВЕТА» — СПИСОК ДЛЯ ОЛЬГИ ───────────
OLGA_LIST_RE = re.compile(r"^(/?список|📋.*|что (осталось|висит|ждёт|ждет).*|мои задачи|хвосты)[.!?]?$", re.I)


def olga_list_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔥 Срочно", callback_data="ol:u"),
         InlineKeyboardButton(text="🎯 Фокусы", callback_data="ol:f")],
        [InlineKeyboardButton(text="📋 Поручения", callback_data="ol:t"),
         InlineKeyboardButton(text="📊 Мой анализ", callback_data="ol:a")],
        [InlineKeyboardButton(text="📋 Всё, что ждёт ответа", callback_data="ol:list")],
        [InlineKeyboardButton(text="📌 Договорённости", callback_data="ol:g")]])


async def olga_pin(bot: Bot, chat):
    """Закреплённое сообщение у Ольги с кнопкой списка — ставим один раз (и раз в 7 дней обновляем)."""
    p = kv_get("olga_pin3") or {}   # новая версия кнопок — закрепим заново
    if now() - p.get("ts", 0) < 7 * 86400:
        return
    try:
        msg = await bot.send_message(chat["chat_id"], "📋 Потерялась в сообщениях? Выбери, что показать — пришлю "
                                     "с кнопками. Или напиши слово «список».",
                                     reply_markup=olga_list_kb(), business_connection_id=chat["conn_id"])
        await bot.pin_chat_message(chat["chat_id"], msg.message_id, business_connection_id=chat["conn_id"],
                                   disable_notification=True)
        kv_set("olga_pin3", {"ts": now(), "msg": msg.message_id})
    except Exception as e:
        log.warning("Закреп у Ольги: %s", e)
        kv_set("olga_pin3", {"ts": now() - 6 * 86400})   # повторим завтра


async def olga_pending_list(bot: Bot, chat, cat: str = "all"):
    """cat: all / f (фокусы) / t (поручения) / u (срочно: срок сегодня или прошёл + вопросы) / n (новости)."""
    cid, conn = chat["chat_id"], chat["conn_id"]
    tasks = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND status='sent'
                 ORDER BY sent_date, id""", cid)
    focus = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND status='sent' AND sent_date=?",
              cid, datetime.now(TZ).strftime("%Y-%m-%d"))
    focus = [f for f in focus if "навык недели" not in (f["text"] or "").lower()]
    cl = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='clarify' AND status IN ('casked','cq') ORDER BY id", cid)
    news = q("SELECT * FROM news WHERE status='sent' AND read_ts IS NULL AND added_ts IS NULL AND sent_date>=? ORDER BY id",
             (datetime.now(TZ).replace(day=1)).strftime("%Y-%m-%d"))
    today_ = datetime.now(TZ).strftime("%Y-%m-%d")
    urg = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='urgent' AND status='usent' ORDER BY id", cid)
    ctl = [] if cat in ("f", "n") else q(
        """SELECT l.id AS lid, c.text, c.hm FROM ctl2_log l JOIN ctl2 c ON c.id=l.ctl_id
           WHERE l.day=? AND l.status IN ('asked','reminded') ORDER BY c.hm""", today_)
    if cat == "u":
        end = today_ + " 23:59"
        tasks = [t for t in tasks if t["due"] and t["due"] <= end]
        focus, news = [], []
    elif cat == "f":
        tasks, cl, news = [], [], []
    elif cat == "t":
        focus, cl, news = [], [], []
    elif cat == "n":
        tasks, focus, cl = [], [], []
    if cat not in ("u", "all"):
        urg = []
    total = len(tasks) + len(focus) + len(cl) + len(news) + len(urg) + len(ctl)
    kw = {"business_connection_id": conn}
    if not total:
        what = {"f": "Все фокусы отмечены", "t": "Поручений без ответа нет", "u": "Срочного нет",
                "n": "Новостей без ответа нет"}.get(cat, "Всё закрыто — ничего не ждёт твоего ответа")
        return await bot.send_message(cid, f"👍 {what}.", reply_markup=olga_list_kb(), **kw)
    head = (f"📋 Ждёт твоего ответа: {total}\n"
            + (f"🔥 срочные: {len(urg)}\n" if urg else "")
            + (f"⏰ контроль, не нажата «Сделано»: {len(ctl)}\n" if ctl else "")
            + (f"🎯 фокусы без отметки: {len(focus)}\n" if focus else "")
            + (f"📋 поручения: {len(tasks)}\n" if tasks else "")
            + (f"❓ вопросы: {len(cl)}\n" if cl else "")
            + (f"📰 новости: {len(news)}\n" if news else "")
            + "Ниже — каждое отдельно, с кнопками 👇")
    await bot.send_message(cid, head, **kw)
    for u in urg:
        await bot.send_message(cid, f"🔥🔥 СРОЧНО: {u['text']}", reply_markup=urg_kb(u["id"]), **kw)
    for c_ in ctl:
        await bot.send_message(cid, f"⏰ {c_['text']} — срок {c_['hm']}. Сделано?", reply_markup=ctl_olga_kb(c_["lid"]), **kw)
    if focus:
        await _send_checklist(bot, chat, "🎯 Фокусы сегодня — отметь сделанное:", focus, datetime.now(TZ).strftime("%Y-%m-%d"))
    for t in tasks[:20]:
        due = f" — до {fmt_due(t['due'])}" if t["due"] else ""
        await bot.send_message(cid, f"📋 {t['text']}{due}", reply_markup=one_task_buttons(t), **kw)
    for t in cl[:10]:
        await bot.send_message(cid, f"❓ {t['text']}", reply_markup=clarify_kb(t["id"]), **kw)
    for n in news[:10]:
        await bot.send_message(cid, f"📰 {n['title']}", reply_markup=news_accept_markup(n["id"]), **kw)
    if len(tasks) > 20:
        await bot.send_message(cid, f"…и ещё {len(tasks) - 20} поручений.", **kw)


@router.callback_query(F.data.regexp(r"^ol:(list|f|t|u|n|a|g)$"))
async def on_olga_pending_btn(cb: CallbackQuery, bot: Bot):
    chat = main_chat()
    if not chat:
        return await cb.answer()
    await cb.answer("Собираю 👇")
    act = cb.data[3:]
    if act == "a":
        return asyncio.create_task(olga_analysis(bot, chat))
    if act == "g":
        return asyncio.create_task(_to_olga(bot, chat, agree_text()[:4000]))
    asyncio.create_task(olga_pending_list(bot, chat, "all" if act == "list" else act))


# ─────────── УТОЧНЕНИЯ «ПОКА ОЛЬГА НА СВЯЗИ» ───────────
CLARIFY_GAP = 1800   # дольше 30 мин без активности = «ушла»; при возвращении вопрос задаётся снова


def clarify_kb(tid):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="💬 Ответить", callback_data=f"cl:ans:{tid}"),
        InlineKeyboardButton(text="⏰ Отвечу позже", callback_data=f"cl:later:{tid}")]])


async def clarify_send(bot: Bot, chat, t, again: bool = False):
    head = "❓ Напоминаю вопрос от Кати" if again else "❓ Пока вы на связи — уточните, пожалуйста, для Кати"
    text = (head + (f" (по поручению «{t['about']}»)" if t["about"] else "") + f":\n{t['text']}\n\n"
            "Ответ — 1–2 предложения, просто напишите следующим сообщением.")
    try:
        msg = await send_with_photos(bot, chat["chat_id"], [] if again else photo_list(t["photo"]), text,
                                     clarify_kb(t["id"]), chat["conn_id"])
    except Exception as e:
        log.warning("Уточнение не отправлено: %s", e)
        return
    ex("UPDATE tasks2 SET status='casked', ask_ts=?, cl_msg_id=? WHERE id=?", now(), msg.message_id, t["id"])
    kv_set(f"clarify_wait:{chat['chat_id']}", {"id": t["id"], "ts": now(), "msg": msg.message_id})
    store_msg(chat["chat_id"], msg.message_id, "bot", "bot", text, now())


async def clarify_next(bot: Bot, chat):
    t = q1("""SELECT * FROM tasks2 WHERE chat_id=? AND kind='clarify' AND status='cq' AND COALESCE(snooze,0)<=?
              ORDER BY id LIMIT 1""", chat["chat_id"], now())
    if t:
        await clarify_send(bot, chat, t)


async def olga_active(bot: Bot, chat):
    """Ольга на связи (написала, нажала кнопку): задаём следующее уточнение или повторяем неотвеченное."""
    try:
        cid = chat["chat_id"]
        prev = kv_get(f"olga_seen:{cid}") or 0
        kv_set(f"olga_seen:{cid}", now())
        await urg_on_active(bot, chat)   # 🔥 отложенные срочные — в момент, когда она появилась
        asyncio.create_task(olga_pin(bot, chat))   # закреп с кнопками (обновляется сам, если устарел)
        nowm = datetime.now(TZ)
        if is_paused() or nowm.weekday() in DAYS_OFF or olga_quiet():
            return
        w = kv_get(f"clarify_wait:{cid}")
        if w:
            t = q1("SELECT * FROM tasks2 WHERE id=?", w["id"])
            if not t or t["status"] != "casked":
                ex("DELETE FROM kv WHERE k=?", f"clarify_wait:{cid}")
            elif now() - prev > CLARIFY_GAP:  # пропадала и снова появилась — повторяем вопрос
                await clarify_send(bot, chat, t, again=True)
            return
        await clarify_next(bot, chat)
    except Exception as e:
        log.warning("olga_active: %s", e)


async def clarify_answer(bot: Bot, m: Message) -> bool:
    """Следующее сообщение Ольги после вопроса (или ответ-реплай на него) = ответ на уточнение."""
    cid = m.chat.id
    w = kv_get(f"clarify_wait:{cid}")
    if not w:
        return False
    is_reply = bool(m.reply_to_message and m.reply_to_message.message_id == w.get("msg"))
    if not is_reply and now() - w["ts"] > CLARIFY_GAP:
        return False
    if not (m.text or m.caption or m.voice or m.video_note):
        return False
    if (m.text or "").startswith("/"):
        return False
    ex("DELETE FROM kv WHERE k=?", f"clarify_wait:{cid}")
    kv_set(f"olga_seen:{cid}", now())
    asyncio.create_task(clarify_finish(bot, cid, w["id"], m))
    return True


def clarify_owner_kb(tid):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Принято", callback_data=f"ca:ok:{tid}"),
        InlineKeyboardButton(text="↩️ Не принято", callback_data=f"ca:no:{tid}")],
        [InlineKeyboardButton(text="💬 Ответить Ольге", callback_data=f"or:{tid}")]])


async def clarify_finish(bot: Bot, cid: int, tid: int, m: Message):
    try:
        text = m.text or m.caption or ""
        if m.voice or m.video_note:
            text = "[голосовое — расшифровка не готова, послушайте в чате]"
            for _ in range(40):
                r = q1("SELECT text, pending FROM msgs WHERE chat_id=? AND msg_id=?", cid, m.message_id)
                if r and not r["pending"]:
                    text = "🎙 " + (r["text"] or "")
                    break
                await asyncio.sleep(3)
        ex("UPDATE tasks2 SET status='cans', comment=?, done_ts=? WHERE id=?", text[:1500], now(), tid)
        t = q1("SELECT * FROM tasks2 WHERE id=?", tid)
        chat = q1("SELECT * FROM chats WHERE chat_id=?", cid)
        if not QUIET_DAY:
            await notify_owner(bot, chat, f"💬 {chat['title']} ответила на уточнение:\n❓ {t['text']}\n\n💬 {text}"[:4000],
                               clarify_owner_kb(tid))
        await clarify_next(bot, chat)
    except Exception as e:
        log.warning("clarify_finish: %s", e)


@router.callback_query(F.data.regexp(r"^cl:(ans|later|x|w):\d+$"))
async def on_clarify_olga(cb: CallbackQuery, bot: Bot):
    _, act, tid = cb.data.split(":")
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(tid))
    if not t:
        return await cb.answer("Вопрос не найден", show_alert=True)
    chat = q1("SELECT * FROM chats WHERE chat_id=?", t["chat_id"])
    if cb.from_user.id != t["chat_id"] and not is_owner(cb.from_user.id):
        return await cb.answer()

    async def set_kb(label: str, cbd: str):
        try:
            await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=t["chat_id"],
                                                message_id=cb.message.message_id,
                                                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                                                    InlineKeyboardButton(text=label, callback_data=cbd)]]))
        except Exception as e:
            log.warning("Кнопки уточнения: %s", e)

    if t["status"] not in ("casked", "cq"):
        asyncio.create_task(set_kb("✅ Ответ получен", f"cl:x:{t['id']}"))
        return await cb.answer("✅ Ответ на этот вопрос уже получен, спасибо!", show_alert=True)
    if act in ("x", "w"):
        return await cb.answer("Напишите или наговорите ответ следующим сообщением 👇", show_alert=True)
    if act == "ans":
        ex("UPDATE tasks2 SET status='casked', snooze=0 WHERE id=?", t["id"])
        kv_set(f"clarify_wait:{t['chat_id']}", {"id": t["id"], "ts": now(), "msg": cb.message.message_id})
        asyncio.create_task(set_kb("✍️ Жду ответ — напишите или наговорите 👇", f"cl:w:{t['id']}"))
        return await cb.answer("Напишите или наговорите ответ следующим сообщением 👇", show_alert=True)
    ex("UPDATE tasks2 SET status='cq', snooze=? WHERE id=?", now() + 7200, t["id"])
    ex("DELETE FROM kv WHERE k=?", f"clarify_wait:{t['chat_id']}")
    asyncio.create_task(set_kb("⏰ Спрошу через 2 часа · 💬 ответить сейчас", f"cl:ans:{t['id']}"))
    await cb.answer("Хорошо, спрошу через 2 часа ⏰", show_alert=True)


@router.callback_query(F.data.regexp(r"^ca:(ok|no):\d+$"))
async def on_clarify_owner(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, act, tid = cb.data.split(":")
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(tid))
    if not t or t["status"] != "cans":
        return await cb.answer("Уже обработано")
    if act == "ok":
        ex("UPDATE tasks2 SET status='cok' WHERE id=?", t["id"])
        await cb.message.edit_text(cb.message.text + "\n\n✅ Принято")
        return await cb.answer("Принято")
    kv_set("clarify_reject", t["id"])
    await cb.message.edit_reply_markup(reply_markup=None)
    await cb.answer()
    await cb.message.answer("↩️ Напишите или наговорите комментарий — задам его Ольге, когда она будет на связи.")


async def clarify_reject_apply(m: Message, text: str) -> bool:
    rid = kv_get("clarify_reject")
    if not rid:
        return False
    ex("DELETE FROM kv WHERE k='clarify_reject'")
    old = q1("SELECT * FROM tasks2 WHERE id=?", int(rid))
    if not old:
        return False
    ex("UPDATE tasks2 SET status='cno' WHERE id=?", old["id"])
    about = old["about"] or old["text"][:60]
    db.execute("""INSERT INTO tasks2(chat_id,kind,text,due,done_def,proof,status,created,about)
                  VALUES(?,'clarify',?,'','',0,'cq',?,?)""", (old["chat_id"], text.strip()[:300], now(), about))
    db.commit()
    await m.answer(f"↩️ Добавлено в уточнения: «{text.strip()[:150]}»\nОльга получит, когда будет на связи.")
    return True



# ─────────── СВЯЗЬ С ЧЕК-ЛИСТОМ: «ВЫПОЛНЕНО» В ОБЕ СТОРОНЫ, ДВОЙНИКИ ───────────
async def sheet_done(t):
    """Поставить «Выполнено» в таблице самой задаче и её двойнику.
    Обязательные задачи дня (id с ':base:') бот не трогает — их галочку ставит Ольга."""
    keys = t.keys() if hasattr(t, "keys") else []
    for x in (t["sheet_id"], t["link_id"] if "link_id" in keys else None):
        if x and ":base:" not in x:
            await sheet_call({"action": "status", "id": x, "status": "Выполнено"})


TWIN_SYSTEM = """Есть новые поручения владелицы и задачи чек-листа управляющей на те же дни.
Найди ДВОЙНИКОВ: поручение и задачу чек-листа, где выполнение одной по сути означает выполнение другой
(например «Прислать скрин таблицы метрик» и «Заполнить таблицу метрик»). Не связывай задачи, которые просто на одну
тему, но требуют разных действий. Каждое поручение — максимум один двойник.
Поручения:
{tasks}
Задачи чек-листа:
{sheet}
Ответь ТОЛЬКО JSON без ```: {{"links":[{{"task":номер_поручения,"check":номер_задачи_чек-листа}}]}}"""


def unlink_kb(tid):
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="✂️ Это разные — отвязать",
                                                                       callback_data=f"lk:{tid}")]])


async def link_twins(m, ids):
    """После постановки поручений: ищем им двойников в чек-листе на тот же день и связываем."""
    try:
        rows = [r for r in (q1("SELECT * FROM tasks2 WHERE id=?", i) for i in ids) if r and r["kind"] == "task" and r["day"]]
        if not rows or not SHEET_URL:
            return
        days = sorted({r["day"] for r in rows})
        data = await sheet_json({"action": "list", "dates": days})
        if not data:
            return
        sheet = []
        for dkey in days:
            for x in (data.get("days", {}).get(dkey) or {}).get("tasks", []):
                xid = str(x.get("id") or "")
                if not xid or x.get("status") == "Выполнено":
                    continue
                if x.get("kind") == "base" and ":base:" not in xid:
                    continue  # строка шаблона, а не задача конкретного дня
                sheet.append((dkey, xid, x.get("text", "")))
        if not sheet:
            return
        tl = "\n".join(f"{i}. {r['text']} ({day_label(r['day']).split(' (')[0]})" for i, r in enumerate(rows, 1))
        sl = "\n".join(f"{i}. {t} ({day_label(dk).split(' (')[0]})" for i, (dk, _, t) in enumerate(sheet, 1))
        raw = await ask_claude(max_tokens=800, system=TWIN_SYSTEM.format(tasks=tl, sheet=sl),
                               messages=[{"role": "user", "content": "Найди двойников."}])
        for ln in parse_json(raw).get("links", []):
            ti, ci = int(ln.get("task") or 0), int(ln.get("check") or 0)
            if not (1 <= ti <= len(rows) and 1 <= ci <= len(sheet)):
                continue
            r, (dk, xid, xt) = rows[ti - 1], sheet[ci - 1]
            if rows[ti - 1]["day"] != dk:
                continue
            ex("UPDATE tasks2 SET link_id=?, link_text=? WHERE id=?", xid, xt[:150], r["id"])
            await m.answer(f"🔗 «{r['text']}» связано с задачей чек-листа «{xt}» ({day_label(dk).split(' (')[0]}) — "
                           f"закроются вместе: Ольга отметит одну, вторая закроется сама.", reply_markup=unlink_kb(r["id"]))
    except Exception as e:
        log.warning("Двойники: %s", e)


@router.callback_query(F.data.regexp(r"^lk:\d+$"))
async def on_unlink(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    tid = int(cb.data.split(":")[1])
    ex("UPDATE tasks2 SET link_id=NULL, link_text=NULL WHERE id=?", tid)
    await cb.message.edit_text(cb.message.text + "\n\n✂️ Отвязано — это разные задачи.")
    await cb.answer("Отвязано")


async def sync_tick(bot: Bot):
    """Раз в 15 минут: что Ольга закрыла в таблице — закрываем в боте (и двойника — в таблице)."""
    if not SHEET_URL or now() - (kv_get("sync_last") or 0) < 900:
        return
    kv_set("sync_last", now())
    if not (9 <= datetime.now(TZ).hour < 23):
        return
    rows = q("""SELECT * FROM tasks2 WHERE status IN ('sent','planned','approved','queued')
                AND (COALESCE(sheet_id,'')<>'' OR COALESCE(link_id,'')<>'')""")
    ids = sorted({x for r in rows for x in (r["sheet_id"], r["link_id"]) if x})
    if not ids:
        return
    data = await sheet_json({"action": "get", "ids": ids[:300]})
    if not data:
        return
    items = data.get("items", {})
    chat = main_chat()
    for r in rows:
        st = {col: items.get(r[col]) or {} for col in ("sheet_id", "link_id") if r[col]}
        for col, v in st.items():  # задачу перенесли в таблице — запоминаем новый id
            if v.get("id") and v["id"] != r[col]:
                ex(f"UPDATE tasks2 SET {col}=? WHERE id=?", v["id"], r["id"])
        if not any(v.get("status") == "Выполнено" for v in st.values()):
            continue
        was = r["status"]
        ex("UPDATE tasks2 SET status='done', done_ts=? WHERE id=?", now(), r["id"])
        for col, v in st.items():  # двойник ещё не закрыт — закрываем
            if v.get("status") not in ("Выполнено", "not found") and ":base:" not in (v.get("id") or ""):
                await sheet_call({"action": "status", "id": v.get("id") or r[col], "status": "Выполнено"})
        if was == "sent" and r["cl_msg_id"] and chat:
            try:
                ids_ = kv_get(f"cl_tasks:{r['cl_msg_id']}")
                kb = (task_buttons([x for x in (q1("SELECT * FROM tasks2 WHERE id=?", i) for i in ids_) if x]) if ids_
                      else one_task_buttons(q1("SELECT * FROM tasks2 WHERE id=?", r["id"])))
                await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=r["chat_id"],
                                                    message_id=r["cl_msg_id"], reply_markup=kb)
            except Exception as e:
                log.warning("Кнопки после чек-листа: %s", e)
        if chat:
            msg = f"✅ {chat['title']} закрыла в чек-листе: «{r['link_text'] or r['text']}»"
            if r["link_id"]:
                msg += f"\n🔗 «{r['text']}» тоже закрыто"
            await notify_day(bot, chat, kind="skip", text=msg)


# ─────────── 22:00: ИТОГ ДНЯ ВЛАДЕЛИЦЕ И ПЕРЕНОСЫ ОЛЬГЕ ───────────
def _ddmm(k: str) -> str:
    try:
        d = datetime.strptime(k[:10], "%Y-%m-%d")
        return f"{WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}"
    except Exception:
        return k


def _days_since(k: str, today: str) -> int:
    try:
        return (datetime.strptime(today, "%Y-%m-%d") - datetime.strptime(k[:10], "%Y-%m-%d")).days
    except Exception:
        return 0


async def day_report(bot: Bot, chat, today: str):
    rep = await sheet_json({"action": "report", "date": today})
    tasks = (rep or {}).get("tasks", [])
    lines = [f"📊 Итог дня · {_ddmm(today)}"]
    if rep is None:
        lines.append("⚠️ Таблица не ответила — итог только по поручениям из бота.")
    own_kinds = ("task", "outbound", "legacy")
    bot_rows = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND sent_date=?
                    AND status IN ('sent','done','planned')""", chat["chat_id"], today)
    bot_sheet_ids = {r["sheet_id"] for r in bot_rows if r["sheet_id"]}
    chase = []
    red = []
    cards = []
    for i, r in enumerate(bot_rows, 1):
        mark = {"done": "✅", "planned": "📋 в чек-лист", "sent": "⏳"}[r["status"]]
        line = f"{i}. {mark} {r['text']}"
        if r["status"] == "sent" and r["carries"]:
            line += f" (висит {r['carries'] + 1} дн.)"
        evs = q("SELECT * FROM ev WHERE task_id=? ORDER BY msg_id", r["id"])
        quotes = [e["text"] for e in evs if e["text"]]
        nph = sum(1 for e in evs if e["file_id"])
        if quotes:
            line += "\n   🗨 «" + " / ".join(quotes)[:300] + "»"
        elif r["comment"]:
            line += f"\n   💬 {r['comment'][-120:]}"
        if nph:
            line += f"\n   📷 {nph} фото — ниже"
        red.append(line)
        if evs or r["comment"]:
            cards.append((i, r, evs))
        if r["carries"] >= 2 and r["status"] == "sent":
            chase.append(f"{r['text']} — переносов: {r['carries']}")
    for t in tasks:
        if t["author"] != "owner" or t["kind"] not in own_kinds or t["id"] in bot_sheet_ids:
            continue
        hang = _days_since(t.get("since") or today, today)
        if t["status"] == "Выполнено":
            red.append(f"✅ {t['text']}")
        elif t["status"] == "Перенесено":
            red.append(f"🔁 {t['text']} → {_ddmm(t.get('moved_to') or '')}" + (f" (перенос {t['moves'] + 1})" if t["moves"] else ""))
        else:
            red.append(f"⏳ {t['text']}" + (f" (висит {hang} дн.)" if hang else ""))
        if t["moves"] >= 2 and t["status"] != "Выполнено":
            chase.append(f"{t['text']} — переносов: {t['moves']}, висит {hang} дн.")
    lines.append("\n🔴 Ваши поручения:" + ("\n" + "\n".join(red) if red else " нет"))
    olga = [t for t in tasks if t["author"] == "olga" and t["kind"] in own_kinds]
    added = [t for t in olga if (t.get("since") or "") == today]
    closed = [t for t in olga if t["status"] == "Выполнено"]
    lines.append(f"\n⚫ Задачи Ольги: добавила {len(added)}, закрыла {len(closed)}, в работе "
                 f"{sum(1 for t in olga if t['status'] == 'В работе')}")
    lines += [("✅" if t["status"] == "Выполнено" else "＋") + f" {t['text']}" for t in added[:10]]
    lines += [f"✅ {t['text']}" for t in closed[:10] if t not in added]
    base_left = [t for t in tasks if t["kind"] == "base" and t["status"] != "Выполнено"]
    base_all = [t for t in tasks if t["kind"] == "base"]
    if base_all:
        lines.append(f"\n❌ Обязательные без галочки: {len(base_left)} из {len(base_all)}"
                     + ("".join(f"\n• {t['text']}" for t in base_left[:15]) if base_left else " 👍"))
    t0 = int(datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=TZ).timestamp())
    ans = q1("SELECT COUNT(*) n FROM tasks2 WHERE kind='clarify' AND status IN ('cans','cok','cno') AND done_ts>=?", t0)["n"]
    wait = q1("SELECT COUNT(*) n FROM tasks2 WHERE kind='clarify' AND status IN ('cq','casked')")["n"]
    openq = q1("SELECT COUNT(*) n FROM items WHERE chat_id=? AND status='open'", chat["chat_id"])["n"]
    lines.append(f"\n💬 Уточнения: ответила сегодня {ans}, ждут {wait} · вопросов в чате без ответа: {openq}")
    if chase:
        lines.append("\n⚠️ Гоняются (перенос 2+ раза):\n" + "\n".join(f"• {c}" for c in chase[:15]))
    fx = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=? AND status NOT IN ('merged','cancelled') ORDER BY id",
           chat["chat_id"], today)
    fx = [f for f in fx if "навык недели" not in (f["text"] or "").lower()]
    if fx:
        fdone = [f for f in fx if f["status"] == "done"]
        lines.append(f"\n🎯 Фокусы: выполнено {len(fdone)} из {len(fx)}"
                     + "".join(f"\n   {'✅' if f['status'] == 'done' else '❌'} {f['text'][:100]}" for f in fx))
    cl = ctl_day_line(today)
    if cl:
        lines.append("\n" + cl)
    a_ts = kv_get(f"dayan:{chat['chat_id']}:{today}")
    if a_ts:   # её разбор дня (ответ на «🧠 Проанализируй свой день» в 22:00)
        an = [r["text"] for r in q("SELECT text FROM msgs WHERE chat_id=? AND who='other' AND ts>=? ORDER BY ts",
                                    chat["chat_id"], a_ts) if r["text"] and r["text"] != "[сообщение]"]
        lines.append("\n🧠 Её разбор дня: " + ("«" + " / ".join(an)[:800] + "»" if an else "не написала"))
    ml = mgr_day_line(today)
    if ml:
        lines.append("\n" + ml)
    loose = q("SELECT * FROM ev WHERE chat_id=? AND task_id IS NULL AND day=? AND file_id IS NOT NULL", chat["chat_id"], today)
    lines.append("\nВ 22:00 МСК Ольге ушли вопросы, на какой день перенести задачи «В работе».")
    if cards:
        lines.append("\n👇 Ниже — её ответы по каждому поручению с кнопками оценки.")
    await notify_owner(bot, chat, "\n".join(lines)[:4000])
    for i, r, evs in cards:
        await review_card(bot, chat, i, r, evs)
    if loose:
        for t in owner_targets(chat):
            await send_with_photos(bot, t, [e["file_id"] for e in loose[:10]],
                                   "📷 Фото без привязки к поручению за сегодня" +
                                   "".join(f"\n• {e['text'][:100]}" for e in loose if e["text"]))
    return tasks


def review_kb(tid: int, status: str):
    row = [InlineKeyboardButton(text="👍 Принято", callback_data=f"rv:ok:{tid}"),
           InlineKeyboardButton(text="✏️ Доработать", callback_data=f"rv:fix:{tid}")]
    if status == "done":
        row.append(InlineKeyboardButton(text="↩️ Не выполнено", callback_data=f"rw:undo:{tid}"))
    return InlineKeyboardMarkup(inline_keyboard=[row, [
        InlineKeyboardButton(text="💬 Ответить Ольге", callback_data=f"or:{tid}"),
        InlineKeyboardButton(text="🔗 Ответ не к этому", callback_data=f"rv:unl:{tid}")]])


@router.callback_query(F.data.regexp(r"^or:\d+$"))
async def on_owner_reply_btn(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(cb.data[3:]))
    if not t:
        return await cb.answer("Не найдено")
    kv_set("owner_reply", {"id": t["id"], "ts": now()})
    await cb.answer()
    await cb.message.answer(f"💬 Напишите или наговорите ответ Ольге по «{t['text'][:80]}».\n"
                            "Отправлю ей в чат от вашего имени, как есть.")


async def owner_reply_apply(bot: Bot, m: Message, text: str):
    w = kv_get("owner_reply")
    ex("DELETE FROM kv WHERE k='owner_reply'")
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(w["id"]))
    chat = q1("SELECT * FROM chats WHERE chat_id=?", t["chat_id"]) if t else None
    if not chat:
        return await m.answer("Чат не найден.")
    msg = f"По «{t['text'][:100]}»:\n{text.strip()}"
    ok = await _to_olga(bot, chat, msg)
    await m.answer("✅ Отправлено Ольге:\n" + msg if ok else "⚠️ Не получилось отправить — Telegram не пустил. Напишите ей в чат сами.")


async def review_card(bot: Bot, chat, i: int, r, evs):
    mark = {"done": "✅", "planned": "📋", "sent": "⏳"}.get(r["status"], "")
    txt = [f"🗨 п.{i} {mark} {r['text']}", ""]
    quotes = [e["text"] for e in evs if e["text"]]
    if quotes:
        txt += [f"«{q_}»" for q_ in quotes]
    elif r["comment"]:
        txt.append(f"💬 {r['comment']}")
    txt.append("\nСоответствует ожиданиям?")
    photos = [e["file_id"] for e in evs if e["file_id"]][:10]
    for t in owner_targets(chat):
        try:
            await send_with_photos(bot, t, photos, "\n".join(txt)[:1000 if photos else 4000],
                                   review_kb(r["id"], r["status"]))
        except Exception as e:
            log.warning("Карточка ответа: %s", e)


@router.callback_query(F.data.regexp(r"^rv:unl:\d+$"))
async def on_review_unlink(cb: CallbackQuery, bot: Bot):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(cb.data.split(":")[2]))
    if not t:
        return await cb.answer("Не найдено")
    ex("UPDATE ev SET task_id=NULL WHERE task_id=?", t["id"])
    note = "🔗 Ответ отвязан от поручения."
    if t["status"] == "done" and kv_get(f"rw_done:{t['id']}") and not kv_get(f"rv_ok:{t['id']}"):
        ex("UPDATE tasks2 SET status='sent', done_ts=NULL WHERE id=?", t["id"])
        for x in (t["sheet_id"], t["link_id"]):
            if x and ":base:" not in x:
                await sheet_call({"action": "status", "id": x, "status": "В работе"})
        note += " Поручение снова открыто — будет в остатках и в 18:00."
    await cb.answer("🔗 Отвязано")
    await cb.message.answer(f"{note}\n«{t['text'][:100]}»")


@router.callback_query(F.data.regexp(r"^rv:(ok|fix):\d+$"))
async def on_review(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, act, tid = cb.data.split(":")
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(tid))
    if not t:
        return await cb.answer("Не найдено")
    if act == "ok":
        kv_set(f"rv_ok:{t['id']}", now())
        await cb.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="👍 Принято", callback_data="rv:x")]]))
        return await cb.answer("👍 Принято")
    kv_set("rv_fix", {"id": t["id"], "ts": now()})
    await cb.answer()
    await cb.message.answer(f"✏️ Что доработать по «{t['text'][:80]}»?\n"
                            "Напишите или наговорите — сделаю новое поручение Ольге и предложу день.")


@router.callback_query(F.data == "rv:x")
async def on_review_noop(cb: CallbackQuery):
    await cb.answer()


async def review_fix_apply(m: Message, text: str):
    fx = kv_get("rv_fix")
    ex("DELETE FROM kv WHERE k='rv_fix'")
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(fx["id"]))
    if not t:
        return await m.answer("Поручение не найдено.")
    day = urgent_day()
    new = f"Доработать «{t['text'][:80]}»: {text.strip()[:300]}"
    cur = db.execute("""INSERT INTO tasks2(chat_id,kind,text,due,done_def,proof,status,created,day)
                        VALUES(?,'task',?,?,'',0,?,?,?)""",
                     (t["chat_id"], new, day + " 20:00", "approved" if plan_ok(day) else "queued", now(), day))
    db.commit()
    await m.answer(f"📋 Новое поручение: {new}\n💡 Рекомендую: {day_label(day)}", reply_markup=day_markup(cur.lastrowid, day))


def move_options(today: str):
    from datetime import timedelta
    d0 = datetime.strptime(today, "%Y-%m-%d")
    out = []
    for i in range(1, 8):
        d = d0 + timedelta(days=i)
        if d.weekday() not in DAYS_OFF:
            out.append(d.strftime("%Y-%m-%d"))
    return out


def move_kb(n: int, today: str):
    opts = move_options(today)
    btns = []
    for k in opts:
        last = k == opts[-1] and datetime.strptime(k, "%Y-%m-%d").weekday() == datetime.strptime(today, "%Y-%m-%d").weekday()
        btns.append(InlineKeyboardButton(text=(f"📅 {_ddmm(k)} — до след. недели" if last else _ddmm(k)),
                                         callback_data=f"mv:{n}:{k.replace('-', '')}"))
    head = btns[:-1]
    rows = [head[i:i + 3] for i in range(0, len(head), 3)]
    if btns:
        rows.append([btns[-1]])
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def evening_moves(bot: Bot, chat, today: str, tasks=None, silent=False):
    from datetime import timedelta
    if tasks is None:
        rep = await sheet_json({"action": "report", "date": today})
        tasks = (rep or {}).get("tasks", [])
    work = [t for t in tasks if t["kind"] in ("task", "outbound", "legacy") and t["status"] == "В работе"]
    lim = (datetime.strptime(today, "%Y-%m-%d") - timedelta(days=STALE_DAYS)).strftime("%Y-%m-%d")
    day_ids = []
    for t in work[:25]:
        n = (kv_get("mvq_seq") or 0) + 1
        kv_set("mvq_seq", n)
        since = t.get("since") or today
        if since < lim:   # висит дольше 3 дней — не переносим, в понедельник список владелице
            st = kv_get("stale_sheet") or {}
            st[t["id"]] = {"sid": t["id"], "text": t["text"], "since": since}
            kv_set("stale_sheet", st)
            continue
        if silent:   # без карточек «Когда сделаете?» — в 9:00 перенос на следующий рабочий день сам
            kv_set(f"mvq:{n}", {"sid": t["id"], "text": t["text"], "src": today, "msg": 0,
                                "chosen": None, "author": t["author"], "moves": t["moves"]})
            day_ids.append(n)
            continue
        text = f"📌 «{t['text']}» — в работе с {_ddmm(since)}. Когда сделаете?"
        try:
            msg = await bot.send_message(chat["chat_id"], text, reply_markup=move_kb(n, today),
                                         business_connection_id=chat["conn_id"])
            store_msg(chat["chat_id"], msg.message_id, "bot", "bot", text, now())
        except Exception as e:
            log.warning("Вопрос о переносе не отправлен: %s", e)
            continue
        kv_set(f"mvq:{n}", {"sid": t["id"], "text": t["text"], "src": today, "msg": msg.message_id,
                            "chosen": None, "author": t["author"], "moves": t["moves"]})
        day_ids.append(n)
    kv_set(f"mvq_day:{today}", day_ids)


async def do_move(n: int, key: str) -> dict | None:
    e = kv_get(f"mvq:{n}")
    if not e:
        return None
    data = await sheet_json({"action": "move", "id": e["sid"], "date": key})
    if not data:
        return None
    new_id = data.get("id") or e["sid"]
    ex("UPDATE tasks2 SET sheet_id=?, day=? WHERE sheet_id=?", new_id, key, e["sid"])
    ex("UPDATE tasks2 SET link_id=? WHERE link_id=?", new_id, e["sid"])
    e.update({"chosen": key, "new_id": new_id, "done": bool(data.get("done"))})
    kv_set(f"mvq:{n}", e)
    return e


@router.callback_query(F.data.regexp(r"^mv:\d+:\d{8}$"))
async def on_move_btn(cb: CallbackQuery, bot: Bot):
    _, n, k = cb.data.split(":")
    key = f"{k[:4]}-{k[4:6]}-{k[6:]}"
    e = kv_get(f"mvq:{n}")
    chat = main_chat()
    if not e or not chat:
        return await cb.answer("Не найдено")
    if cb.from_user.id != chat["chat_id"] and not is_owner(cb.from_user.id):
        return await cb.answer()
    if e.get("chosen"):
        return await cb.answer(f"Уже перенесено на {_ddmm(e['chosen'])}")
    await cb.answer("Переношу…")
    e = await do_move(int(n), key)
    label = (f"✅ Задача уже выполнена" if e and e.get("done") else
             f"📅 Перенесено на {_ddmm(key)}" if e else "⚠️ Таблица занята — нажмите ещё раз через минуту")
    try:
        await bot.edit_message_reply_markup(business_connection_id=chat["conn_id"], chat_id=chat["chat_id"],
                                            message_id=cb.message.message_id,
                                            reply_markup=(InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                                                text=label, callback_data="mv:x")]]) if e else move_kb(int(n), e_src(n))))
    except Exception as ex_:
        log.warning("Кнопки переноса: %s", ex_)


def e_src(n) -> str:
    return (kv_get(f"mvq:{n}") or {}).get("src") or datetime.now(TZ).strftime("%Y-%m-%d")


async def morning_moves(bot: Bot):
    """09:00 МСК: что Ольга не выбрала вечером — на её следующий рабочий день; владелице — сводка переносов."""
    from datetime import timedelta
    nowm = datetime.now(TZ)
    today = nowm.strftime("%Y-%m-%d")
    if nowm.hour < 9 or kv_get(f"mvq_morning:{today}"):
        return
    kv_set(f"mvq_morning:{today}", 1)
    chat = main_chat()
    if not chat:
        return
    chosen, auto, failed = [], [], []
    for k, v in list(q("SELECT k, v FROM kv WHERE k LIKE 'mvq_day:%'")):
        src = k.split(":", 1)[1]
        if src >= today:
            continue
        for n in json.loads(v) or []:
            e = kv_get(f"mvq:{n}")
            if not e:
                continue
            if e.get("chosen"):
                chosen.append(e)
                continue
            d = datetime.strptime(src, "%Y-%m-%d") + timedelta(days=1)
            while d.weekday() in DAYS_OFF:
                d += timedelta(days=1)
            key = max(d.strftime("%Y-%m-%d"), today if nowm.weekday() not in DAYS_OFF else next_workday())
            res = await do_move(int(n), key)
            if res:
                auto.append(res)
                try:
                    await bot.edit_message_reply_markup(
                        business_connection_id=chat["conn_id"], chat_id=chat["chat_id"], message_id=e["msg"],
                        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                            text=f"⏩ Не выбрано — перенесено на {_ddmm(key)}", callback_data="mv:x")]]))
                except Exception:
                    pass
            else:
                failed.append(e)
                rq = kv_get("mv_retry") or {}
                rq[str(n)] = key
                kv_set("mv_retry", rq)
            await asyncio.sleep(3)   # не душим таблицу: переносы по одному с паузой
        ex("DELETE FROM kv WHERE k=?", k)
    if not (chosen or auto or failed):
        return
    kv_set("mvq_summary", {"date": today, "chosen": len(chosen), "auto": len(auto), "failed": len(failed)})
    lines = ["🌅 Переносы задач после вечера:"]
    if chosen:
        lines.append("Ольга выбрала:")
        lines += [("✅ " if e.get("done") else "") + f"{'🔴' if e['author'] == 'owner' else '⚫'} {e['text']} → {_ddmm(e['chosen'])}"
                  + (f" (перенос {e['moves'] + 1}-й)" if e.get("moves") else "") for e in chosen]
    if auto:
        lines.append("Не выбрала день — перенесено на её следующий рабочий день:")
        lines += [f"{'🔴' if e['author'] == 'owner' else '⚫'} {e['text']} → {_ddmm(e['chosen'])}" for e in auto]
    if failed:
        lines.append("⏳ Таблица была занята, повторяю каждые 10 мин до 21:00 МСК (итог пришлю): "
                     + "; ".join(e["text"] for e in failed))
    await notify_day(bot, chat, text="\n".join(lines)[:3000])


async def move_retry_tick(bot: Bot):
    """Переносы, на которых таблица была занята, — повтор каждые 10 мин до 21:00 МСК, потом итог владелице."""
    rq = kv_get("mv_retry") or {}
    if not kv_get("mv_retry_seeded"):   # хвосты до этой версии: не выбранные и не перенесённые с 14.12
        kv_set("mv_retry_seeded", 1)
        live = set()
        for _, v in q("SELECT k, v FROM kv WHERE k LIKE 'mvq_day:%'"):
            live |= {str(x) for x in (json.loads(v) or [])}
        nd = datetime.now(TZ).strftime("%Y-%m-%d") if datetime.now(TZ).weekday() not in DAYS_OFF else next_workday()
        for r in q("SELECT k, v FROM kv WHERE k LIKE 'mvq:%'"):
            n = r["k"].split(":", 1)[1]
            e = json.loads(r["v"]) or {}
            if n not in live and not e.get("chosen") and (e.get("src") or "") >= "2026-12-14":
                rq[n] = nd
        kv_set("mv_retry", rq)
    if not rq or now() - (kv_get("mv_retry_ts") or 0) < 600:
        return
    kv_set("mv_retry_ts", now())
    chat = main_chat()
    ok, left = [], {}
    for n, key in rq.items():
        e = await do_move(int(n), key)
        if e:
            ok.append(e)
        else:
            left[n] = key
        await asyncio.sleep(3)
    last = datetime.now(TZ).hour >= 21
    if ok and chat:
        await notify_owner(bot, chat, "✅ Перенесено после повтора:\n" + "\n".join(
            ("✅ уже выполнено: " if e.get("done") else "") + f"{e['text'][:120]} → {_ddmm(e['chosen'])}" for e in ok))
    if left and last and chat:
        err = kv_get("sheet_last_err") or "нет ответа"
        await notify_owner(bot, chat, "⚠️ Так и не перенеслось за день (ответ таблицы: " + err + "):\n"
                           + "\n".join(f"• {(kv_get(f'mvq:{n}') or {}).get('text', '')[:120]}" for n in left)
                           + "\nЗавтра повторю снова.")
        kv_set("mv_retry_ts", now() + 10 * 3600)   # следующая попытка — утром
    kv_set("mv_retry", left)


OWNER_REPORT_HOUR = int(os.getenv("OWNER_REPORT_HOUR", "16"))   # по времени владелицы (Панама)


def stale_kb(kind: str, sid) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🗑 Отменить", callback_data=f"st:c:{kind}:{sid}"),
        InlineKeyboardButton(text="👥 Передать", callback_data=f"st:p:{kind}:{sid}"),
        InlineKeyboardButton(text="📅 Новая дата", callback_data=f"st:d:{kind}:{sid}")]])


async def stale_monday_tick(bot: Bot):
    """Понедельник 10:00 МСК: поручения, просроченные больше 3 дней, — владелице списком с решениями."""
    nowm = datetime.now(TZ)
    today = nowm.strftime("%Y-%m-%d")
    if nowm.weekday() != 0 or nowm.hour < 10 or kv_get(f"stale_mon:{today}"):
        return
    kv_set(f"stale_mon:{today}", 1)
    chat = main_chat()
    if not chat:
        return
    stale_sweep(chat["chat_id"], today)
    rows = q("SELECT * FROM tasks2 WHERE status='stale' ORDER BY id")
    sh = list((kv_get("stale_sheet") or {}).values())
    if not rows and not sh:
        return
    await notify_owner(bot, chat, f"🗂 Просрочено больше {STALE_DAYS} дней — Ольге больше не переношу. "
                                  f"Решите по каждому: отменить / передать / новая дата ({len(rows) + len(sh)}).")
    for r in rows[:30]:
        d = (r["due"] or r["day"] or r["sent_date"] or "")[:10]
        await notify_owner(bot, chat, f"• {r['text'][:300]}" + (f"\n(срок {_ddmm(d)})" if d else ""), stale_kb("t", r["id"]))
    for i, x in enumerate(sh[:30]):
        k = f"{abs(hash(x['sid'])) % 10**9}"
        kv_set(f"stale_s:{k}", x)
        await notify_owner(bot, chat, f"• {x['text'][:300]}\n(в работе с {_ddmm(x['since'])}, из таблицы)", stale_kb("s", k))


@router.callback_query(F.data.regexp(r"^st:(c|p|d):(t|s):\d+$"))
async def on_stale_btn(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, act, kind, sid = cb.data.split(":")
    if kind == "t":
        t = q1("SELECT * FROM tasks2 WHERE id=?", int(sid))
        text, sheet_id = (t["text"] if t else ""), (t["sheet_id"] if t else "")
    else:
        x = kv_get(f"stale_s:{sid}")
        t, text, sheet_id = x, (x or {}).get("text", ""), (x or {}).get("sid", "")
    if not t:
        return await cb.answer("Уже решено")
    if act == "d":
        await cb.answer()
        opts = move_options(datetime.now(TZ).strftime("%Y-%m-%d"))[:5]
        return await cb.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text=_ddmm(k), callback_data=f"sn:{kind}:{sid}:{k.replace('-', '')}") for k in opts]]))
    if kind == "t":
        ex("UPDATE tasks2 SET status='cancelled', reason=? WHERE id=?", "передано" if act == "p" else "отменено", int(sid))
    else:
        st = kv_get("stale_sheet") or {}
        st.pop(sheet_id, None)
        kv_set("stale_sheet", st)
        ex("DELETE FROM kv WHERE k=?", f"stale_s:{sid}")
    if sheet_id and SHEET_URL:
        await sheet_call({"action": "status", "id": sheet_id, "status": "Удалено"})
    await cb.answer("Готово")
    label = "🗑 Отменено" if act == "c" else "👥 Передано — перешлите это сообщение исполнителю"
    try:
        await cb.message.edit_text(f"{cb.message.text}\n\n{label}", reply_markup=None)
    except Exception:
        pass


@router.callback_query(F.data.regexp(r"^sn:(t|s):\d+:\d{8}$"))
async def on_stale_date(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, kind, sid, ds = cb.data.split(":")
    day = f"{ds[:4]}-{ds[4:6]}-{ds[6:]}"
    if kind == "t":
        t = q1("SELECT * FROM tasks2 WHERE id=?", int(sid))
        if not t:
            return await cb.answer("Уже решено")
        ex("UPDATE tasks2 SET status='approved', day=?, due='', carries=0, sent_date=NULL WHERE id=?", day, t["id"])
        sheet_id = t["sheet_id"]
    else:
        x = kv_get(f"stale_s:{sid}")
        if not x:
            return await cb.answer("Уже решено")
        sheet_id = x["sid"]
        st = kv_get("stale_sheet") or {}
        st.pop(sheet_id, None)
        kv_set("stale_sheet", st)
        ex("DELETE FROM kv WHERE k=?", f"stale_s:{sid}")
    if sheet_id and SHEET_URL:
        data = await sheet_json({"action": "move", "id": sheet_id, "date": day})
        if kind == "t" and data and data.get("id"):
            ex("UPDATE tasks2 SET sheet_id=? WHERE id=?", data["id"], int(sid))
    await cb.answer(f"📅 На {_ddmm(day)}")
    try:
        await cb.message.edit_text(f"{cb.message.text}\n\n📅 Новая дата: {_ddmm(day)}", reply_markup=None)
    except Exception:
        pass


async def owner_open_requests(bot: Bot, chat):
    """Раз в день владелице: ваши запросы из переписки, на которые Ольга не ответила (вместо «дотягивания» ей)."""
    rows = q("SELECT * FROM items WHERE chat_id=? AND status='open' ORDER BY asked_ts", chat["chat_id"])
    if not rows:
        return
    lines = [f"💬 Без ответа Ольги ({len(rows)}):"]
    for r in rows[:25]:
        d = datetime.fromtimestamp(r["asked_ts"] or r["created"] or now(), TZ).strftime("%d.%m")
        lines.append(f"• {d} — {(r['question'] or '')[:140]}")
    lines.append("\nНапомнить сами или закрыть — кнопка «🗑 Почистить поручения».")
    await notify_owner(bot, chat, "\n".join(lines)[:4000])


async def owner_report_tick(bot: Bot):
    """Раз в день в 16:00 Панамы (= 00:00 МСК): итог дня Ольги, её ответы, уточнения и сводка — одним заходом."""
    p = datetime.now(OWNER_TZ)
    key = p.strftime("%Y-%m-%d")   # 16:00 Панамы дня D = полночь МСК после рабочего дня D
    if p.hour < OWNER_REPORT_HOUR or kv_get(f"owner_rep:{key}"):
        return
    kv_set(f"owner_rep:{key}", now())
    workday = datetime.strptime(key, "%Y-%m-%d").weekday() not in DAYS_OFF
    for chat in q("SELECT * FROM chats WHERE conn_id IS NOT NULL"):
        try:
            if workday:
                await day_report(bot, chat, key)
            await owner_open_requests(bot, chat)
            for t in q("SELECT * FROM tasks2 WHERE chat_id=? AND status='cans' ORDER BY id", chat["chat_id"]):
                if kv_get(f"cans_shown:{t['id']}"):
                    continue
                kv_set(f"cans_shown:{t['id']}", 1)
                await notify_owner(bot, chat, f"💬 {chat['title']} ответила на уточнение:\n❓ {t['text']}\n\n💬 {t['comment']}"[:4000],
                                   clarify_owner_kb(t["id"]))
            dg = kv_get(f"digest:{key}") or []
            if dg:
                await notify_owner(bot, chat, ("📬 Ещё за день:\n" + "\n".join(f"• {x}" for x in dg))[:4000])
                ex("DELETE FROM kv WHERE k=?", f"digest:{key}")
        except Exception as e:
            log.exception("Итог дня владелице: %s", e)


def day_counts(chat, today: str, tasks) -> dict:
    """Сколько у Ольги задач за день и сколько закрыто: фокусы + поручения + её задачи в таблице + обязательные."""
    cid = chat["chat_id"]
    own = ("task", "outbound", "legacy")
    base = [t for t in tasks if t.get("kind") == "base"]
    rows = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND sent_date=?
                AND status IN ('sent','done','planned')""", cid, today)
    sids = {r["sheet_id"] for r in rows if r["sheet_id"]}
    sheet_t = [t for t in tasks if t.get("kind") in own and t.get("id") not in sids]
    fx = [f for f in q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=?
                          AND status NOT IN ('merged','cancelled')""", cid, today)
          if "навык недели" not in (f["text"] or "").lower()]
    c = {"fx": (sum(1 for f in fx if f["status"] == "done"), len(fx)),
         "base": (sum(1 for t in base if t.get("status") == "Выполнено"), len(base)),
         "tasks": (sum(1 for r in rows if r["status"] == "done")
                   + sum(1 for t in sheet_t if t.get("status") == "Выполнено"), len(rows) + len(sheet_t))}
    c["done"] = sum(v[0] for v in c.values())
    c["total"] = sum(v[1] for k, v in c.items() if k != "done")
    return c


def day_counts_line(c: dict) -> str:
    if not c["total"]:
        return "📈 Сегодня задач пока нет."
    pct = round(100 * c["done"] / c["total"])
    return (f"📈 Сейчас: выполнено {c['done']} из {c['total']} ({pct}%)\n"
            f"   🎯 фокусы {c['fx'][0]}/{c['fx'][1]} · 📋 поручения и задачи {c['tasks'][0]}/{c['tasks'][1]}"
            f" · ☑️ обязательные {c['base'][0]}/{c['base'][1]}")


async def olga_day_review22(bot: Bot, chat, today: str, tasks):
    """22:00 — сначала 2–3 конкретных дела, что получилось, потом не больше 3 проблем. Без счёта «27 из 51»."""
    cid = chat["chat_id"]
    done = [r["text"] for r in q("""SELECT text FROM tasks2 WHERE chat_id=? AND status='done' AND done_ts>=?""",
                                 cid, int(datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=TZ).timestamp()))]
    done += [t.get("text", "") for t in tasks if t.get("status") == "Выполнено"]
    left = [r["text"] for r in q("""SELECT text FROM tasks2 WHERE chat_id=? AND status='sent' AND kind IN ('task','question','focus')
                                    AND sent_date<=?""", cid, today)]
    left += [t.get("text", "") for t in tasks if t.get("status") == "В работе"]
    if not done and not left:
        return
    t0 = int(datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=TZ).timestamp())
    talk = "\n".join(f"{'Катя' if r['who'] == 'owner' else 'Ольга'}: {(r['text'] or '')[:200]}"
                     for r in q("SELECT who, text FROM msgs WHERE chat_id=? AND ts>=? AND who IN ('owner','other') ORDER BY ts",
                                cid, t0) if (r["text"] or "").strip() not in ("", "[сообщение]"))[-5000:]
    d = datetime.strptime(today, "%Y-%m-%d")
    try:
        txt = await ask_claude(max_tokens=2000, system=(
            "Ты помогаешь управляющей пиццерии Ольге подвести день. Тон спокойный, уважительный, на «ты», без давления. "
            "Формат строго:\n✅ Получилось сегодня:\n• 2–3 конкретных дела (что именно сделала и чем это полезно)\n\n"
            "🔧 На завтра обрати внимание:\n• не больше 3 пунктов, самое важное, конкретно и коротко\n\n"
            "Никаких цифр вида «N из M», процентов, сравнений, мотивационных цитат и нравоучений. Только факты из данных."),
            messages=[{"role": "user", "content": f"СДЕЛАНО:\n" + "\n".join(done[:40]) + "\n\nНЕ ЗАКРЫТО:\n"
                                                  + "\n".join(left[:40]) + f"\n\nПЕРЕПИСКА:\n{talk}"}])
    except Exception as e:
        log.warning("Разбор 22:00, ИИ: %s", e)
        txt = ("✅ Получилось сегодня:\n" + "\n".join(f"• {x[:90]}" for x in done[:3])
               + ("\n\n🔧 На завтра обрати внимание:\n" + "\n".join(f"• {x[:90]}" for x in left[:3]) if left else ""))
    await _to_olga(bot, chat, f"🌙 {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}\n\n" + txt[:3500])


async def olga_day_summary(bot: Bot, chat, today: str, tasks):
    """22:00 МСК: Ольге — сколько сделано / не сделано за день и просьба коротко проанализировать день."""
    cid = chat["chat_id"]
    own = ("task", "outbound", "legacy")
    base = [t for t in tasks if t.get("kind") == "base"]
    base_ok = [t for t in base if t.get("status") == "Выполнено"]
    rows = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND sent_date=?
                AND status IN ('sent','done','planned')""", cid, today)
    sids = {r["sheet_id"] for r in rows if r["sheet_id"]}
    sheet_t = [t for t in tasks if t.get("kind") in own and t.get("id") not in sids]
    fx = [f for f in q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=?
                          AND status NOT IN ('merged','cancelled')""", cid, today)
          if "навык недели" not in (f["text"] or "").lower()]
    done_n = len(base_ok) + sum(1 for r in rows if r["status"] == "done") \
        + sum(1 for t in sheet_t if t.get("status") == "Выполнено") + sum(1 for f in fx if f["status"] == "done")
    total = len(base) + len(rows) + len(sheet_t) + len(fx)
    if not total:
        return
    left = [f"🎯 {f['text']}" for f in fx if f["status"] != "done"]
    left += [f"• {r['text']}" for r in rows if r["status"] in ("sent", "planned")]
    left += [f"• {t['text']}" for t in sheet_t if t.get("status") != "Выполнено"]
    left += [f"☑️ {t['text']}" for t in base if t.get("status") != "Выполнено"]
    d = datetime.strptime(today, "%Y-%m-%d")
    lines = [f"🌙 Итог дня · {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}",
             f"✅ Выполнено: {done_n} из {total}",
             f"⏳ Не выполнено: {total - done_n}"]
    if fx:
        lines.append(f"   🎯 фокусы: {sum(1 for f in fx if f['status'] == 'done')} из {len(fx)}")
    if base:
        lines.append(f"   ☑️ обязательные: {len(base_ok)} из {len(base)}")
    if left:
        lines.append("\nНе сделано:\n" + "\n".join(x[:110] for x in left[:12]) + (f"\n…и ещё {len(left) - 12}" if len(left) > 12 else ""))
    await _to_olga(bot, chat, "\n".join(lines)[:4000])
    try:
        await olga_evening_review(bot, chat, today, "\n".join(lines))
    except Exception as e:
        log.warning("Вечерний разбор ответов: %s", e)


async def olga_evening_review(bot: Bot, chat, today: str, summary: str):
    """22:00: разбор её ответов за день (ИИ) + что почитать + мотивирующая фраза."""
    cid = chat["chat_id"]
    t0 = int(datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=TZ).timestamp())
    conv = q("SELECT ts, who, text FROM msgs WHERE chat_id=? AND ts>=? AND who IN ('owner','other') ORDER BY ts", cid, t0)
    conv = [r for r in conv if (r["text"] or "").strip() not in ("", "[сообщение]")]
    talk = "\n".join(f"{datetime.fromtimestamp(r['ts'], TZ).strftime('%H:%M')} {'Катя' if r['who'] == 'owner' else 'Ольга'}: "
                     f"{(r['text'] or '')[:300]}" for r in conv[-80:])
    tags, why = olga_problem(cid, today)
    want = set(tags) or {"plan"}
    tip = await ask_claude(max_tokens=3000, system=(
        "Ты наставник управляющей пиццерии Ольги. По итогу дня и её переписке с владелицей Катей напиши коротко, по-русски, на «ты», "
        "спокойно и доброжелательно, ровно три блока без заголовков-решёток:\n"
        "🧠 Разбор дня: 2–3 строки — как она отвечала (быстро/медленно, по делу/расплывчато), что закрыла, что осталось без ответа. "
        "Только факты из переписки и итога, без выдумок.\n"
        "📚 Почитать: ОДНА книга из списка — название, одной-двумя фразами её мысль своими словами (не цитата) и ссылка.\n"
        "💪 Одна короткая мотивирующая фраза на завтра, своими словами, связанная с её днём."),
        messages=[{"role": "user", "content": f"ИТОГ ДНЯ:\n{summary[:3000]}\n\nПРОБЛЕМЫ: {'; '.join(why) or 'нет'}\n\n"
                                              f"ПЕРЕПИСКА ЗА ДЕНЬ:\n{talk[:7000] or 'не было'}\n\nКНИГИ:\n{books_for(want)}"}])
    await _to_olga(bot, chat, tip[:3500])


async def olga_midday(bot: Bot, chat, today: str):
    """Днём (по умолчанию 18:00 МСК): Ольге — промежуточная статистика и что ещё не закрыто."""
    rep_ = await sheet_json({"action": "report", "date": today})
    if rep_ is None:
        return
    tasks = rep_.get("tasks", [])
    c = day_counts(chat, today, tasks)
    if not c["total"]:
        return
    cid = chat["chat_id"]
    own = ("task", "outbound", "legacy")
    rows = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND sent_date=? AND status='sent'""", cid, today)
    sids = {r["sheet_id"] for r in rows if r["sheet_id"]}
    fx = [f for f in q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=? AND status='sent'", cid, today)
          if "навык недели" not in (f["text"] or "").lower()]
    left = [f"🎯 {f['text']}" for f in fx] + [f"• {r['text']}" for r in rows]
    left += [f"• {t['text']}" for t in tasks if t.get("kind") in own and t.get("status") == "В работе" and t.get("id") not in sids]
    left += [f"☑️ {t['text']}" for t in tasks if t.get("kind") == "base" and t.get("status") != "Выполнено"]
    pct = round(100 * c["done"] / c["total"])
    msg = (f"📈 Как идёт день: выполнено {c['done']} из {c['total']} ({pct}%)\n"
           f"🎯 фокусы {c['fx'][0]}/{c['fx'][1]} · 📋 задачи {c['tasks'][0]}/{c['tasks'][1]} · ☑️ обязательные {c['base'][0]}/{c['base'][1]}")
    if left:
        msg += "\n\nЕщё открыто:\n" + "\n".join(x[:110] for x in left[:10]) + (f"\n…и ещё {len(left) - 10}" if len(left) > 10 else "")
        msg += "\n\nОтмечай выполненное — итог дня в 22:00 💪"
    else:
        msg += "\n\nВсё закрыто — отлично! 🔥"
    await _to_olga(bot, chat, msg[:4000])


async def evening22(bot: Bot, chat, today: str):
    rep_ = await sheet_json({"action": "report", "date": today})
    tasks = (rep_ or {}).get("tasks", [])
    try:
        await olga_day_review22(bot, chat, today, tasks)
    except Exception as e:
        log.exception("Разбор дня Ольге: %s", e)
    # карточки «Когда сделаете?» выключены: незакрытое бот сам переносит на следующий рабочий день в 9:00
    await evening_moves(bot, chat, today, tasks, silent=True)


# ─────────── ЧИСТКА «ХВОСТОВ» И КНОПКИ ───────────
BTN_PLAN, BTN_CLEAN, BTN_NEWS, BTN_BZ = "📝 План", "🗑 Почистить поручения", "📰 Новости", "📚 База знаний"
BTN_OLD, BTN_DELOLD = "📂 Старые поручения", "🗑 Удалить все старые"
BTN_PREVIEW = "👁 Как увидит Ольга"
BTN_TASK_DAY, BTN_TASK_URGENT, BTN_STATUS = "➕ Задача на свой день", "⚡ Срочная задача", "📊 Статус"
BTN_TASK, BTN_ASK = "➕ Поручение", "❓ Вопрос Ольге"
BTN_CHECK = "🔍 Проверить переписку"
BTN_REM = "⏰ Мои напоминания"
BTN_CTL = "⏱ Задачи на контроль"
BTN_URG, BTN_SEARCH = "🔥 Срочно", "🔎 Поиск"
BTN_AGR = "📌 Договорённость"


def owner_keyboard():
    from aiogram.types import ReplyKeyboardMarkup, KeyboardButton
    return ReplyKeyboardMarkup(resize_keyboard=True, is_persistent=False, keyboard=[
        [KeyboardButton(text=BTN_PLAN), KeyboardButton(text=BTN_FOCUS)],
        [KeyboardButton(text=BTN_TASK), KeyboardButton(text=BTN_ASK)],
        [KeyboardButton(text=BTN_CLEAN), KeyboardButton(text=BTN_NEWS)],
        [KeyboardButton(text=BTN_STATUS), KeyboardButton(text=BTN_CHECK)],
        [KeyboardButton(text=BTN_REM), KeyboardButton(text=BTN_CTL)],
        [KeyboardButton(text=BTN_URG), KeyboardButton(text=BTN_SEARCH)],
        [KeyboardButton(text=BTN_AGR)]])


def clean_rows():
    """Всё, что висит без закрытия: поручения/вопросы у Ольги и в очереди, вопросы без ответа из переписки."""
    rows = [("t", r["id"], ("❓ " if r["kind"] in ("question", "clarify") else "") + r["text"]
             + (f" [перенос {r['carries']}]" if r["carries"] else ""))
            for r in q("""SELECT * FROM tasks2 WHERE kind IN ('task','question','clarify')
                          AND status IN ('queued','approved','sent','draft','cq','casked') ORDER BY id""")]
    rows += [("i", r["id"], "💬 " + r["question"])
             for r in q("SELECT * FROM items WHERE status IN ('open','moved','review') ORDER BY asked_ts")]
    return rows[:45]


def clean_markup():
    sel = set(map(tuple, kv_get("clean_sel") or []))
    kb = [[InlineKeyboardButton(text=("☑️ " if (k, i) in sel else "⬜ ") + t[:55], callback_data=f"cl:{k}:{i}")]
          for k, i, t in clean_rows()]
    kb.append([InlineKeyboardButton(text=f"🗑 Удалить отмеченные ({len(sel)})", callback_data="cl:del:0")])
    kb.append([InlineKeyboardButton(text="☑️ Отметить все", callback_data="cl:all:0"),
               InlineKeyboardButton(text="✖️ Отмена", callback_data="cl:no:0")])
    return InlineKeyboardMarkup(inline_keyboard=kb)


async def show_clean(m: Message):
    kv_set("clean_sel", [])
    if not clean_rows():
        return await m.answer("Хвостов нет — все поручения и вопросы закрыты 👍")
    await m.answer("🗑 Висят без закрытия. Отметьте, что удалить (Ольга больше не получит и бот не будет напоминать):",
                   reply_markup=clean_markup())


@router.callback_query(F.data.regexp(r"^cl:(t|i|del|all|no):\d+$"))
async def on_clean(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    _, k, i = cb.data.split(":")
    sel = [tuple(x) for x in (kv_get("clean_sel") or [])]
    if k in ("t", "i"):
        key = (k, int(i))
        sel = [x for x in sel if x != key] if key in sel else sel + [key]
        kv_set("clean_sel", sel)
        await cb.message.edit_reply_markup(reply_markup=clean_markup())
        return await cb.answer()
    if k == "all":
        kv_set("clean_sel", [(a, b) for a, b, _ in clean_rows()])
        await cb.message.edit_reply_markup(reply_markup=clean_markup())
        return await cb.answer()
    if k == "no":
        kv_set("clean_sel", [])
        await cb.message.edit_text("Отменено, ничего не удалено.")
        return await cb.answer()
    n = 0
    for a, b in sel:
        if a == "t":
            t = q1("SELECT * FROM tasks2 WHERE id=?", b)
            ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", b)
            if t and t["sheet_id"]:
                await sheet_call({"action": "status", "id": t["sheet_id"], "status": "Удалено"})
            if t and t["kind"] == "question":
                ex("UPDATE items SET status='dismissed', closed_ts=? WHERE question=? AND status='open'", now(), t["text"])
        else:
            ex("UPDATE items SET status='dismissed', closed_ts=? WHERE id=?", now(), b)
        n += 1
    kv_set("clean_sel", [])
    await cb.message.edit_text(f"🗑 Удалено: {n}. Ольга их больше не получит, напоминаний не будет.")
    await cb.answer()


@router.message(owner_only, Command("clean"))
async def cmd_clean(m: Message):
    if is_owner(m.from_user.id):
        await show_clean(m)


def old_rows():
    return q("""SELECT * FROM tasks2 WHERE kind IN ('task','question') AND status='sent' AND sent_date<?
                ORDER BY sent_date, id""", datetime.now(TZ).strftime("%Y-%m-%d"))


@router.callback_query(F.data.regexp(r"^od:(ask|yes|no|pick):0$"))
async def on_old(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    act = cb.data.split(":")[1]
    rows = old_rows()
    if act == "pick":
        await cb.answer()
        return await show_clean(cb.message)
    if act == "ask":
        await cb.answer()
        return await cb.message.answer(f"Удалить все старые поручения без решения ({len(rows)})?",
                                       reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                                           InlineKeyboardButton(text="✅ Да, удалить все", callback_data="od:yes:0"),
                                           InlineKeyboardButton(text="✖️ Отмена", callback_data="od:no:0")]]))
    if act == "no":
        await cb.message.edit_text("Отменено, ничего не удалено.")
        return await cb.answer()
    for t in rows:
        ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", t["id"])
        if t["sheet_id"]:
            await sheet_call({"action": "status", "id": t["sheet_id"], "status": "Удалено"})
    await cb.message.edit_text(f"🗑 Удалено старых поручений: {len(rows)}. Напоминаний по ним не будет.")
    await cb.answer()


async def show_old(m: Message):
    rows = old_rows()
    if not rows:
        return await m.answer("📂 Старых поручений без решения нет 👍")
    today = datetime.now(TZ).date()
    lines = [f"📂 Старые поручения без решения — {len(rows)}:"]
    for i, t in enumerate(rows, 1):
        sd = datetime.strptime(t["sent_date"], "%Y-%m-%d")
        lines.append(f"{i}. {t['text']} — с {WD_SHORT[sd.weekday()]} {sd.strftime('%d.%m')} "
                     f"(висит {(today - sd.date()).days} дн.)" + (" 📷" if t["photo"] else "")
                     + (f" · 💬 «{t['comment'][-60:]}»" if t["comment"] else ""))
    await m.answer("\n".join(lines)[:4000], reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🗑 Удалить все старые", callback_data="od:ask:0"),
        InlineKeyboardButton(text="🗑 Выбрать, что удалить", callback_data="od:pick:0")]]))


@router.message(owner_only, Command("preview"))
async def cmd_preview(m: Message, bot: Bot):
    if is_owner(m.from_user.id):
        await show_preview(m, bot)


async def checklist_status_text() -> str:
    """Блок 1 статуса: работа по чек-листу (таблица) на сегодня."""
    d = datetime.now(TZ)
    today = d.strftime("%Y-%m-%d")
    head = f"🗂 1. ЧЕК-ЛИСТ · {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}"
    if d.weekday() in DAYS_OFF:
        return head + "\n🌙 Сегодня выходной."
    if not SHEET_URL:
        return head + "\n⚠️ Таблица не подключена."
    rep = await sheet_json({"action": "report", "date": today})
    if rep is None:
        return head + "\n⚠️ Таблица не ответила, попробуйте позже."
    tasks = rep.get("tasks", [])
    try:
        ch = main_chat()
        if ch:
            head = day_counts_line(day_counts(ch, today, tasks)) + "\n\n" + head
    except Exception as e:
        log.warning("Счётчик дня: %s", e)
    own = ("task", "outbound", "legacy")
    base = [t for t in tasks if t["kind"] == "base"]
    base_left = [t for t in base if t["status"] != "Выполнено"]
    work = [t for t in tasks if t["kind"] in own and t["status"] == "В работе"]
    done = [t for t in tasks if t["kind"] in own and t["status"] == "Выполнено"]
    moved = [t for t in tasks if t["kind"] in own and t["status"] == "Перенесено"]
    lines = [head]
    if base:
        lines.append(f"\n❌ Обязательные без галочки: {len(base_left)} из {len(base)}"
                     + ("".join(f"\n• {t['text']}" for t in base_left[:20]) if base_left else " 👍"))
    lines.append(f"\n⏳ В работе: {len(work)}" + (" 👍" if not work else ""))
    for t in work[:25]:
        hang = _days_since(t.get("since") or today, today)
        lines.append(f"{'🔴' if t['author'] == 'owner' else '⚫'} {t['text']}"
                     + (f" (висит {hang} дн.)" if hang else "")
                     + (f" · переносов {t['moves']}" if t.get("moves") else ""))
    if done:
        lines.append(f"\n✅ Выполнено: {len(done)}")
        lines += [f"{'🔴' if t['author'] == 'owner' else '⚫'} {t['text']}" for t in done[:15]]
    if moved:
        lines.append(f"\n🔁 Перенесено на другие дни: {len(moved)}")
        lines += [f"• {t['text']} → {_ddmm(t.get('moved_to') or '')}" for t in moved[:10]]
    lines.append("\n🔴 ваши задачи · ⚫ задачи Ольги. В 22:00 МСК Ольга выберет день для того, что «В работе».")
    return "\n".join(lines)


def moves_status_line() -> str:
    """Переносы задач чек-листа через Telegram: вечерний выбор Ольги."""
    pend, ch = 0, 0
    for r in q("SELECT v FROM kv WHERE k LIKE 'mvq_day:%'"):
        for n in json.loads(r["v"]) or []:
            e = kv_get(f"mvq:{n}")
            if e:
                ch += 1 if e.get("chosen") else 0
                pend += 0 if e.get("chosen") else 1
    if ch or pend:
        return f"🔁 Переносы чек-листа (вчера в 22:00): выбрала день {ch}, ещё не выбрала {pend} (в 9:00 — авто на след. рабочий)"
    sm = kv_get("mvq_summary") or {}
    if sm.get("date") == datetime.now(TZ).strftime("%Y-%m-%d"):
        return (f"🔁 Переносы чек-листа сегодня утром: выбрала сама {sm['chosen']}, авто {sm['auto']}"
                + (f", не удалось {sm['failed']}" if sm.get("failed") else ""))
    return "🔁 Переносов чек-листа нет"


def olga_status_text() -> str:
    chat = main_chat()
    if not chat:
        return "Нет подключённого чата."
    cid = chat["chat_id"]
    d = datetime.now(TZ)
    today = d.strftime("%Y-%m-%d")
    lines = [f"📋 2. ПОРУЧЕНИЯ И ПЕРЕНОСЫ (Telegram) · {chat['title']} · {WD_SHORT[d.weekday()]} {d.strftime('%d.%m')}"]
    if d.weekday() in DAYS_OFF:
        lines.append("🌙 Сегодня выходной.")
    foc = q("SELECT * FROM tasks2 WHERE chat_id=? AND kind='focus' AND sent_date=?", cid, today)
    lines.append(f"🎯 Фокусы: {sum(f['status'] == 'done' for f in foc)} из {len(foc)} ✅" if foc else "🎯 Фокусы сегодня ещё не отправлены")
    tk = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND sent_date=?
              AND status IN ('sent','done','planned')""", cid, today)
    if tk:
        done = sum(t["status"] == "done" for t in tk)
        plan = sum(t["status"] == "planned" for t in tk)
        com = sum(1 for t in tk if t["comment"] and t["status"] == "sent")
        wait = sum(1 for t in tk if t["status"] == "sent" and not t["comment"])
        lines.append(f"📋 Поручения сегодня: {len(tk)} — ✅ {done} · 📋 {plan} · 💬 {com} · ⏳ {wait}")
    else:
        lines.append("📋 Поручений сегодня нет")
    old = q("""SELECT * FROM tasks2 WHERE chat_id=? AND kind IN ('task','question') AND status='sent' AND sent_date<?
               ORDER BY sent_date""", cid, today)
    if old:
        sd = datetime.strptime(old[0]["sent_date"], "%Y-%m-%d")
        lines.append(f"🔁 Остатки прошлых дней: {len(old)} (самое старое — с {WD_SHORT[sd.weekday()]} {sd.strftime('%d.%m')})")
    else:
        lines.append("🔁 Остатков прошлых дней нет 👍")
    lines.append(moves_status_line())
    nw = q("SELECT * FROM news WHERE status='sent' AND sent_date=?", today)
    if nw:
        lines.append(f"📰 Новости: {sum(1 for n in nw if n['read_ts'])} из {len(nw)} «приняла к действию»")
    sf = self_found(cid, today)
    if kv_get(f"selfask:{cid}:{today}"):
        lines.append("🌙 Анализ дня: " + ("прислан — " + " / ".join(sf)[:300] if sf else "ещё не прислан"))
    cq = q1("SELECT COUNT(*) n FROM tasks2 WHERE kind='clarify' AND status IN ('cq','casked')")["n"]
    ca = q1("SELECT COUNT(*) n FROM tasks2 WHERE kind='clarify' AND status='cans'")["n"]
    if cq or ca:
        lines.append(f"❓ Уточнения: в очереди {cq}" + (f" · ждут вашей оценки {ca}" if ca else ""))
    queued = q1("SELECT COUNT(*) n FROM tasks2 WHERE status IN ('queued','approved') AND kind IN ('task','question')")["n"]
    lines.append(f"\n📥 В очереди на следующие дни: {queued}" + (" · план утверждён ✅" if plan_ok(plan_target().strftime("%Y-%m-%d")) else ""))
    return "\n".join(lines)


@router.message(owner_only, F.text.in_({BTN_PLAN, BTN_CLEAN, BTN_NEWS, BTN_BZ, BTN_OLD, BTN_DELOLD, BTN_PREVIEW,
                                        BTN_TASK_DAY, BTN_TASK_URGENT, BTN_STATUS, BTN_CHECK, BTN_FOCUS,
                                        BTN_TASK, BTN_ASK, BTN_REM, BTN_CTL, BTN_URG, BTN_SEARCH, BTN_AGR}))
async def on_owner_button(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    # любая кнопка меню сбрасывает прошлое ожидание (правка фокуса, напоминание, контроль, срочное, поиск…)
    ex("""DELETE FROM kv WHERE k IN ('urg_wait','srch_wait','focus_edit_cfg','focus_edit','rem_task_wait',
                                    'ctlc_wait','ctl_wait','rem_edit','inbox_mode','agr_wait')""")
    if m.text == BTN_AGR:
        kv_set("agr_wait", now())
        return await m.answer("📌 Напишите, наговорите или перешлите договорённость (например: «в вс закрывают 2 человека»).\n"
                              "Запишу правилом в лист «📌 Договорённости» и отправлю Ольге.",
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                                  InlineKeyboardButton(text="📋 Все договорённости", callback_data="ag:list")]]))
    if m.text == BTN_URG:
        kv_set("urg_wait", now())
        return await m.answer("🔥 Напишите или наговорите срочную задачу для Ольги.\n"
                              "Отправлю ей с огоньками в момент, когда она появится в чате.")
    if m.text == BTN_SEARCH:
        kv_set("srch_wait", now())
        return await m.answer("🔎 Что найти? Напишите или наговорите 1–3 слова (например: «ИстВест», «нож круглый»).")
    if m.text == BTN_FOCUS:
        return await show_focuses(m)
    if m.text == BTN_STATUS:
        wait = await m.answer("🗂 Смотрю чек-лист в таблице…")
        try:
            await wait.edit_text((await checklist_status_text())[:4000])
        except Exception as e:
            log.warning("Статус чек-листа: %s", e)
            await wait.edit_text("🗂 Чек-лист: таблица не ответила, попробуйте позже.")
        await m.answer(olga_status_text())
        if q1("SELECT 1 FROM items WHERE status IN ('open','review','moved')"):
            await show_items(m, head="💬 3. ИЗ ПЕРЕПИСКИ (написано Ольге мимо бота)\n")
        return
    if m.text == BTN_CHECK:
        return await cmd_check(m, bot)
    if m.text == BTN_REM:
        return await m.answer(rem_list_text(), reply_markup=rem_list_kb())
    if m.text == BTN_CTL:
        return await ctl_show(m)
    if m.text in (BTN_TASK, BTN_TASK_DAY, BTN_TASK_URGENT):
        kv_set("inbox_mode", {"mode": "task", "ts": now()})
        return await m.answer("➕ Напишите или наговорите поручение (можно несколько) — порекомендую день, "
                              "или выберете вручную.")
    if m.text == BTN_ASK:
        kv_set("inbox_mode", {"mode": "ask", "ts": now()})
        return await m.answer("❓ Напишите или наговорите вопрос(ы) для Ольги — короткие, с ответом в 1–2 предложения.\n"
                              "Задам их по одному, когда она будет на связи.")
    if m.text == BTN_PREVIEW:
        return await show_preview(m, bot)
    if m.text == BTN_OLD:
        return await show_old(m)
    if m.text == BTN_DELOLD:
        n = len(old_rows())
        if not n:
            return await m.answer("Старых поручений без решения нет 👍")
        return await m.answer(f"Удалить все старые поручения без решения ({n})?\n"
                              + "\n".join(f"• {t['text']}" for t in old_rows()[:15]),
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                                  InlineKeyboardButton(text="✅ Да, удалить все", callback_data="od:yes:0"),
                                  InlineKeyboardButton(text="✖️ Отмена", callback_data="od:no:0")]]))
    if m.text == BTN_CLEAN:
        return await show_clean(m)
    if m.text == BTN_NEWS:
        return await cmd_news(m)
    if m.text == BTN_BZ:
        return await cmd_bz(m)
    chat = main_chat()
    if chat:
        await plan_review(bot, chat)


@router.edited_message(owner_only, F.text | F.caption)
async def on_owner_edit(m: Message, bot: Bot):
    """Владелица отредактировала своё сообщение боту — пересобираем задачи из нового текста."""
    if not is_owner(m.from_user.id):
        return
    old = q("SELECT * FROM tasks2 WHERE src_msg=? AND status IN ('draft','queued','approved','active')", m.message_id)
    sent = q("SELECT * FROM tasks2 WHERE src_msg=? AND status='sent'", m.message_id)
    if not old and not sent:
        return
    for t in old:
        ex("UPDATE tasks2 SET status='cancelled' WHERE id=?", t["id"])
    note = f"\n(уже у Ольги и не изменены: {', '.join(t['text'] for t in sent)})" if sent else ""
    await m.answer("✏️ Сообщение изменено — пересобираю задачи." + note)
    photo = old[0]["photo"] if old and old[0]["photo"] else None
    await inbox_process(bot, m, m.text or m.caption, photo=photo, force_tasks=True)


async def owner_file(m: Message):
    """Файл (PDF и т.п.) — прикрепляем к следующей задаче или, по кнопке, к только что поставленной."""
    fid = "doc:" + m.document.file_id
    pp = kv_get("pending_photos") or {}
    if now() - pp.get("ts", 0) > 600:
        pp = {"ids": []}
    pp["ids"] = (pp.get("ids") or []) + [fid]
    pp["ts"] = now()
    kv_set("pending_photos", pp)
    last = q1("""SELECT * FROM tasks2 WHERE kind IN ('task','question','clarify') AND created>?
                 AND status IN ('draft','queued','approved','cq') ORDER BY id DESC LIMIT 1""", now() - 1800)
    kb = None
    if last:
        kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
            text=f"📎 Прикрепить к «{last['text'][:35]}»", callback_data=f"fa:{last['id']}")]])
    await m.answer("📎 Файл сохранён. Напишите или наговорите задачу в течение 10 минут — прикреплю файл к ней."
                   + ("\nИли прикрепите к последнему поручению кнопкой ниже." if last else ""), reply_markup=kb)


@router.callback_query(F.data.regexp(r"^fa:\d+$"))
async def on_file_attach(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    t = q1("SELECT * FROM tasks2 WHERE id=?", int(cb.data[3:]))
    pp = kv_get("pending_photos") or {}
    if not t or not pp.get("ids"):
        return await cb.answer("Файл или задача не найдены")
    ex("UPDATE tasks2 SET photo=? WHERE id=?", "|".join(photo_list(t["photo"]) + pp["ids"]), t["id"])
    ex("DELETE FROM kv WHERE k='pending_photos'")
    await cb.message.edit_text(f"📎 Прикреплено к «{t['text']}» — Ольга получит вместе с поручением.")
    await cb.answer()


@router.message(owner_only, F.photo)
async def on_owner_photo(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    if m.forward_origin and len((m.caption or "").strip()) >= 40:   # пост с текстом — новость; просто фото — вложение
        await m.answer("📰 Разбираю новость…")
        return await news_ingest(bot, m, from_owner=True)
    fid = m.photo[-1].file_id
    if not (m.caption or "").strip():
        pp = kv_get("pending_photos") or {}
        if now() - pp.get("ts", 0) > 600:
            pp = {"ids": []}
        pp["ids"] = (pp.get("ids") or []) + [fid]
        pp["ts"] = now()
        kv_set("pending_photos", pp)
        if m.media_group_id:
            if kv_get(f"mg_note:{m.media_group_id}"):
                return
            kv_set(f"mg_note:{m.media_group_id}", 1)
        return await m.answer("📷 Фото сохранено. Напишите или наговорите задачу в течение 10 минут — прикреплю фото к ней.")
    ids = [fid]
    if m.media_group_id:  # альбом: остальные фото приходят отдельными сообщениями без подписи
        await asyncio.sleep(2)
        pp = kv_get("pending_photos") or {}
        ids += [x for x in pp.get("ids", []) if x != fid]
        ex("DELETE FROM kv WHERE k='pending_photos'")
    await m.answer("Разбираю задачу с фото…")
    await inbox_process(bot, m, m.caption, photo="|".join(ids))


STATS_RE = re.compile(r"^(статистика|стат|сколько выполнила|сколько сделала)[.!?]?$", re.I)


AGREE_SYSTEM = ("Владелица пиццерии договорилась с управляющей. Сформулируй из текста ОДНО короткое правило "
                 "(до 20 слов), понятное без контекста: кто, что, когда. Например: «По воскресеньям закрывают смену 2 человека». "
                 "Ответь только текстом правила, без кавычек и пояснений.")


def agree_rows():
    return q("SELECT * FROM agreements WHERE active=1 ORDER BY id")


def agree_text() -> str:
    rows = agree_rows()
    if not rows:
        return "📌 Договорённостей пока нет."
    return "📌 Договорённости:\n" + "\n".join(
        f"{i}. {r['text']} ({datetime.fromtimestamp(r['created'], TZ).strftime('%d.%m')})" for i, r in enumerate(rows, 1))


async def agree_create(bot: Bot, m: Message, src: str):
    try:
        rule = (await ask_claude(max_tokens=200, system=AGREE_SYSTEM,
                                 messages=[{"role": "user", "content": src[:1500]}])).strip().strip("«»\"")
    except Exception as e:
        log.warning("Договорённость, ИИ: %s", e)
        rule = ""
    rule = (rule or src)[:300]
    ex("INSERT INTO agreements(text,src,created) VALUES(?,?,?)", rule, src[:1500], now())
    kv_set("agree_dirty", 1)
    chat = main_chat()
    sent = False
    if chat and chat["conn_id"]:
        try:
            txt = f"📌 Новая договорённость:\n{rule}\n\nВсе договорённости — кнопка «📌 Договорённости» в закрепе."
            msg = await bot.send_message(chat["chat_id"], txt, business_connection_id=chat["conn_id"])
            store_msg(chat["chat_id"], msg.message_id, "bot", "bot", txt, now())
            sent = True
        except Exception as e:
            log.warning("Договорённость Ольге: %s", e)
    await m.answer(f"📌 Записала: {rule}\n" + ("✅ Отправлено Ольге, в таблицу — в течение минуты." if sent
                                               else "⚠️ Ольге не ушло — проверьте подключение чата."),
                   reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                       InlineKeyboardButton(text="📋 Все договорённости", callback_data="ag:list")]]))


async def agree_sheet_tick(bot: Bot):
    """Лист «📌 Договорённости» в таблице перерисовывается после каждого изменения."""
    if not SHEET_URL or not kv_get("agree_dirty"):
        return
    items = [[i, datetime.fromtimestamp(r["created"], TZ).strftime("%d.%m.%Y"), r["text"], "Действует"]
             for i, r in enumerate(agree_rows(), 1)]
    if await sheet_json({"action": "agree", "items": items}) is not None:
        ex("DELETE FROM kv WHERE k='agree_dirty'")


@router.callback_query(F.data == "ag:list")
async def on_agree_list(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    await cb.answer()
    rows = agree_rows()
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
        text=f"🗑 {i}. {r['text'][:40]}", callback_data=f"ag:x:{r['id']}")] for i, r in enumerate(rows[:30], 1)]) if rows else None
    await cb.message.answer(agree_text()[:4000], reply_markup=kb)


@router.callback_query(F.data.regexp(r"^ag:x:\d+$"))
async def on_agree_del(cb: CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer()
    ex("UPDATE agreements SET active=0 WHERE id=?", int(cb.data.split(":")[2]))
    kv_set("agree_dirty", 1)
    await cb.answer("Удалено")
    try:
        await cb.message.edit_text(agree_text()[:4000])
    except Exception:
        pass


async def owner_special_waits(bot: Bot, m: Message, t: str) -> bool:
    """🔥 Срочно / 🔎 Поиск — ждём текст после кнопки; «статистика» — счётчик дня."""
    t = (t or "").strip()
    aw = kv_get("agr_wait")
    if aw and now() - aw < 1800 and t:
        ex("DELETE FROM kv WHERE k='agr_wait'")
        await agree_create(bot, m, t)
        return True
    uw = kv_get("urg_wait")
    if uw and now() - uw < 1800 and t:
        ex("DELETE FROM kv WHERE k='urg_wait'")
        await urg_create(bot, m, t)
        return True
    sw = kv_get("srch_wait")
    if sw and now() - sw < 1800 and t:
        ex("DELETE FROM kv WHERE k='srch_wait'")
        await search_run(bot, m, t)
        return True
    if STATS_RE.match(t):
        chat = main_chat()
        today = datetime.now(TZ).strftime("%Y-%m-%d")
        rep = await sheet_json({"action": "report", "date": today}) if chat else None
        if not chat:
            await m.answer("Чат с Ольгой не найден.")
        else:
            await m.answer(day_counts_line(day_counts(chat, today, (rep or {}).get("tasks", []))))
        return True
    return False


@router.message(owner_only, F.voice)
async def on_owner_voice(m: Message, bot: Bot):
    if not is_owner(m.from_user.id):
        return
    await m.answer("Расшифровываю…")
    async with _media_lock:
        t = await transcribe(bot, m.voice.file_id)
    if not t:
        return await m.answer("Не удалось расшифровать голосовое.")
    await m.answer(f"🎙 {t[:500]}")
    if await clarify_reject_apply(m, t):
        return
    if await owner_special_waits(bot, m, t):
        return
    rme = kv_get("rem_edit")
    if rme and now() - rme.get("ts", 0) < 1800:
        ex("DELETE FROM kv WHERE k='rem_edit'")
        return await rem_create(m, t, edit_id=int(rme["id"]))
    rtw = kv_get("rem_task_wait")
    if rtw and now() - rtw < 1800:
        ex("DELETE FROM kv WHERE k='rem_task_wait'")
        return await rem_create(m, t, task=True)
    rvf = kv_get("rv_fix")
    if rvf and now() - rvf.get("ts", 0) < 1800:
        return await review_fix_apply(m, t)
    cw = kv_get("ctl_wait")
    if cw and now() - cw.get("ts", 0) < 1800:
        ex("DELETE FROM kv WHERE k='ctl_wait'")
        return await ctl_parse(m, t, cw.get("id"))
    orw = kv_get("owner_reply")
    if orw and now() - orw.get("ts", 0) < 1800:
        return await owner_reply_apply(bot, m, t)
    ccw = kv_get("ctlc_wait")
    if ccw and now() - ccw.get("ts", 0) < 1800:
        ex("DELETE FROM kv WHERE k='ctlc_wait'")
        return await mrule_parse(m, t)
    await inbox_process(bot, m, t)


@router.message(owner_only, F.text)
async def on_owner_text(m: Message, bot: Bot):
    if not is_owner(m.from_user.id) or m.text.startswith("/"):
        return
    we = kv_get("weekly_edit")
    if we:
        ex("DELETE FROM kv WHERE k='weekly_edit'")
        w = kv_get(f"weekly:{we}") or {}
        w.update({"text": m.text.strip(), "status": "draft"})
        kv_set(f"weekly:{we}", w)
        return await m.answer("✏️ Итоги исправлены:\n\n" + w["text"], reply_markup=weekly_markup())
    if await clarify_reject_apply(m, m.text):
        return
    ie = kv_get("item_edit")
    if ie:
        ex("DELETE FROM kv WHERE k='item_edit'")
        ex("UPDATE items SET question=? WHERE id=?", m.text.strip()[:300], int(ie))
        it = q1("SELECT * FROM items WHERE id=?", int(ie))
        mp = {v: int(k) for k, v in (kv_get("num_map") or {}).items()}
        return await m.answer("✏️ Исправлено:\n" + item_card_text(mp.get(int(ie), 0), it),
                              reply_markup=item_card_kb(int(ie)))
    if await owner_special_waits(bot, m, m.text):
        return
    rme = kv_get("rem_edit")
    if rme and now() - rme.get("ts", 0) < 1800:
        ex("DELETE FROM kv WHERE k='rem_edit'")
        return await rem_create(m, m.text, edit_id=int(rme["id"]))
    rtw = kv_get("rem_task_wait")
    if rtw and now() - rtw < 1800:
        ex("DELETE FROM kv WHERE k='rem_task_wait'")
        return await rem_create(m, m.text, task=True)
    rvf = kv_get("rv_fix")
    if rvf and now() - rvf.get("ts", 0) < 1800:
        return await review_fix_apply(m, m.text)
    cw = kv_get("ctl_wait")
    if cw and now() - cw.get("ts", 0) < 1800:
        ex("DELETE FROM kv WHERE k='ctl_wait'")
        return await ctl_parse(m, m.text, cw.get("id"))
    orw = kv_get("owner_reply")
    if orw and now() - orw.get("ts", 0) < 1800:
        return await owner_reply_apply(bot, m, m.text)
    ccw = kv_get("ctlc_wait")
    if ccw and now() - ccw.get("ts", 0) < 1800:
        ex("DELETE FROM kv WHERE k='ctlc_wait'")
        return await mrule_parse(m, m.text)
    bza = kv_get("bz_append")
    if bza:
        ex("DELETE FROM kv WHERE k='bz_append'")
        return await bz_propose_append(bot, main_chat(), int(bza), m.text)
    fce = kv_get("focus_edit_cfg")
    if fce:
        ex("DELETE FROM kv WHERE k='focus_edit_cfg'")
        return await focus_cfg_apply(m, m.text)
    nte = kv_get("news_task_edit")
    if nte:
        ex("DELETE FROM kv WHERE k='news_task_edit'")
        instr = ("Добавь задачу: " if nte["mode"] == "add" else "") + m.text
        n = await news_tasks_apply(int(nte["id"]), instr)
        return await m.answer("✏️ Задачи обновлены:\n\n" + news_text(n)[:3800], reply_markup=news_markup(n["id"]))
    ne = kv_get("news_edit")
    if ne:
        ex("DELETE FROM kv WHERE k='news_edit'")
        ex("UPDATE news SET summary=? WHERE id=?", m.text.strip(), int(ne))
        n = q1("SELECT * FROM news WHERE id=?", int(ne))
        return await m.answer("✏️ Новость исправлена:\n\n" + news_text(n), reply_markup=news_markup(n["id"]))
    be = kv_get("bz_edit")
    if be:
        ex("DELETE FROM kv WHERE k='bz_edit'")
        ex("UPDATE bz SET text=?, status='ok' WHERE id=?", m.text.strip(), int(be))
        return await m.answer("✅ Карточка исправлена и принята в базу.")
    bzn = kv_get("bz_next")
    if bzn and now() - bzn < 600:
        ex("DELETE FROM kv WHERE k='bz_next'")
        m_text = "БЗ: " + m.text
    else:
        m_text = m.text
    if re.match(r"^\s*#?(бз|баз[аеуы] знани\w*|в базу( знаний)?|в карточку|дополни карточку)(\s|[:\-—.,!«\"])", m_text, re.I):
        chat = main_chat()
        cid, mid = (chat["chat_id"] if chat else 0), -now()
        store_msg(cid, mid, "owner", "Екатерина", m_text, now())
        await m.answer("📚 Добавляю в базу знаний…")
        return await bz_extract(bot, cid, mid)
    te = kv_get("task_edit")
    if te:
        ex("DELETE FROM kv WHERE k='task_edit'")
        return await inbox_process(bot, m, m.text, replace_id=int(te))
    k = kv_get("focus_edit")
    if not k and await status_edit_free(m):
        return
    if not k and await plan_edit_free(bot, m):
        return
    if not k:
        await m.answer("Разбираю на задачи…")
        return await inbox_process(bot, m, m.text)
    draft = kv_get(k)
    ex("DELETE FROM kv WHERE k='focus_edit'")
    if not draft:
        return await m.answer("Черновик не найден.")
    items = [re.sub(r"^\s*(\d+[.)]|[-•*])\s*", "", ln).strip() for ln in m.text.splitlines()]
    draft["focuses"] = [i for i in items if i][:10]
    draft["status"] = "draft"
    kv_set(k, draft)
    _, cid, key = k.split(":", 2)
    await m.answer(focus_text_owner(draft), reply_markup=focus_markup(key, int(cid)))


# ─────────── ЗАПУСК ───────────
async def main():
    bot = Bot(BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)
    asyncio.create_task(scheduler(bot))
    asyncio.create_task(focus_scheduler(bot))
    log.info("Бот запущен. Модель: %s", MODEL)
    for c in q("SELECT DISTINCT user_chat_id FROM conn WHERE enabled=1"):
        try:
            await bot.send_message(c["user_chat_id"], "🔄 Бот перезапущен — обновление установлено.",
                                   reply_markup=owner_keyboard())
        except Exception:
            pass
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


if __name__ == "__main__":
    asyncio.run(main())
