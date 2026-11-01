"""
МУЛЬТИПЛАТФОРМЕННЫЙ БОТ: УПРАВЛЕНИЕ И ГОЛОСОВЫЕ В TELEGRAM -> ПУБЛИКАЦИЯ В MAX И TG (БЕЗ VPN!)
==============================================================================================
Исправлена привязка Telegram-каналов (все 4 способа теперь работают безотказно):
1. Добавлен `allowed_updates: ["message", "channel_post", "callback_query", "my_chat_member"]` в `getUpdates`.
   (Без этого после старого вебхука Telegram вообще не присылал боту посты `channel_post` из каналов!).
2. Автопривязка (`my_chat_member`): как только ты добавляешь бота админом в ТГ-канал (или меняешь ему галочку прав),
   бот сам ловит это событие и привязывает канал к тебе!
3. Команда `/bind` или `/bind_tg` прямо внутри канала: бот ловит пост, привязывает канал, сам удаляет
   техническое сообщение `/bind` из канала и пишет тебе в личку ТГ!
4. Умный разбор ссылок в личке (`/bind ссылка` и пересылка поста):
   - Поддерживает новое поле Telegram API `forward_origin` (при пересылке поста из канала в бота).
   - Поддерживает ссылки на пост из ЗАКРЫТОГО канала вида `https://t.me/c/1234567890/5` (сам вычисляет ID `-1001234567890`).
   - Поддерживает публичные ссылки `https://t.me/mychannel` и `https://t.me/mychannel/10`.
"""

import asyncio
import logging
import re
from typing import Any, Dict, List, Optional

import aiohttp
import asyncpg
from maxapi import Bot as MaxBot, Dispatcher as MaxDispatcher
from maxapi.types import BotAdded, Command as MaxCommand, MessageCreated as MaxMessageCreated

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("tg_to_max_bot")

# =====================================================================
# 1. НАСТРОЙКИ (Твои актуальные токены и ссылки уже подставлены)
# =====================================================================
TG_BOT_TOKEN: str = ""

MAX_BOT_TOKEN: str = ""
MAX_API_BASE: str = "https://platform-api2.max.ru"

PG_USER: str = "postgres"
PG_PASSWORD: str = ""
PG_HOST: str = "localhost"
PG_PORT: int = 5432
PG_DATABASE: str = "postgres"

GEMINI_API_KEY: str = ""
GEMINI_MODELS_FALLBACK = [
    "gemini-3.6-flash",
    "gemini-flash-lite-latest",
    "gemini-flash-latest",
]

GEMINI_PROXY_URL: str = (
    ""
)

max_bot = MaxBot(token=MAX_BOT_TOKEN)
max_dp = MaxDispatcher()
db_pool: Optional[asyncpg.Pool] = None


# =====================================================================
# 2. БАЗА ДАННЫХ POSTGRESQL (Единый профиль для Telegram + MAX)
# =====================================================================
async def init_db() -> None:
    """Создаёт и автоматически обновляет таблицы в PostgreSQL."""
    global db_pool
    db_pool = await asyncpg.create_pool(
        user=PG_USER,
        password=PG_PASSWORD,
        host=PG_HOST,
        port=PG_PORT,
        database=PG_DATABASE,
    )
    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id BIGINT PRIMARY KEY,
                tg_user_id BIGINT UNIQUE,
                input_mode TEXT NOT NULL DEFAULT 'voice',
                platform TEXT NOT NULL DEFAULT 'max',
                state TEXT NOT NULL DEFAULT 'idle',
                selected_chat_id BIGINT NOT NULL DEFAULT 0,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS tg_user_id BIGINT UNIQUE;")
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS selected_chat_id BIGINT NOT NULL DEFAULT 0;")
        await conn.execute("ALTER TABLE users ALTER COLUMN user_id TYPE BIGINT;")
        await conn.execute("ALTER TABLE users ALTER COLUMN selected_chat_id TYPE BIGINT;")

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS user_channels (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                platform TEXT NOT NULL DEFAULT 'max',
                chat_id BIGINT NOT NULL,
                title TEXT NOT NULL DEFAULT 'Моя группа/канал',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(user_id, chat_id)
            );
            """
        )
        await conn.execute("ALTER TABLE user_channels ADD COLUMN IF NOT EXISTS platform TEXT NOT NULL DEFAULT 'max';")
        await conn.execute("ALTER TABLE user_channels ALTER COLUMN user_id TYPE BIGINT;")
        await conn.execute("ALTER TABLE user_channels ALTER COLUMN chat_id TYPE BIGINT;")

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS posts (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                input_mode TEXT NOT NULL,
                raw_source TEXT NOT NULL,
                generated_text TEXT NOT NULL,
                version INT NOT NULL DEFAULT 1,
                status TEXT NOT NULL DEFAULT 'draft',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        await conn.execute("ALTER TABLE posts ALTER COLUMN user_id TYPE BIGINT;")

    logger.info("✅ PostgreSQL готов! Единая база для Telegram и MAX подключена.")


async def crud_get_or_create_user_by_tg(tg_user_id: int) -> Dict[str, Any]:
    if db_pool is None:
        return {"user_id": tg_user_id, "tg_user_id": tg_user_id, "input_mode": "voice", "state": "idle", "selected_chat_id": 0}

    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM users WHERE tg_user_id = $1::BIGINT", int(tg_user_id))
        if row:
            return dict(row)

        existing_unlinked = await conn.fetchrow(
            "SELECT * FROM users WHERE tg_user_id IS NULL ORDER BY updated_at DESC LIMIT 1;"
        )
        if existing_unlinked:
            uid = int(existing_unlinked["user_id"])
            await conn.execute(
                "UPDATE users SET tg_user_id = $1::BIGINT, updated_at = CURRENT_TIMESTAMP WHERE user_id = $2::BIGINT;",
                int(tg_user_id),
                uid,
            )
            updated = await conn.fetchrow("SELECT * FROM users WHERE user_id = $1::BIGINT", uid)
            logger.info("🔗 Твой профиль MAX (user_id=%s) автоматически связан с твоим Telegram (tg_id=%s)!", uid, tg_user_id)
            return dict(updated)

        await conn.execute(
            """
            INSERT INTO users (user_id, tg_user_id, state, input_mode, platform, selected_chat_id)
            VALUES ($1::BIGINT, $1::BIGINT, 'idle', 'voice', 'max', 0)
            ON CONFLICT (user_id) DO UPDATE SET tg_user_id = EXCLUDED.tg_user_id;
            """,
            int(tg_user_id),
        )
        new_row = await conn.fetchrow("SELECT * FROM users WHERE user_id = $1::BIGINT", int(tg_user_id))
        return dict(new_row)


async def crud_set_user_state(
    user_id: int,
    state: str,
    input_mode: Optional[str] = None,
    platform: Optional[str] = None,
    selected_chat_id: Optional[int] = None,
) -> None:
    if db_pool is None:
        return
    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE users SET
                state = $2::TEXT,
                input_mode = COALESCE($3::TEXT, input_mode),
                platform = COALESCE($4::TEXT, platform),
                selected_chat_id = COALESCE($5::BIGINT, selected_chat_id),
                updated_at = CURRENT_TIMESTAMP
            WHERE user_id = $1::BIGINT;
            """,
            int(user_id),
            state,
            input_mode,
            platform,
            int(selected_chat_id) if selected_chat_id is not None else None,
        )


async def crud_get_last_active_user() -> Optional[Dict[str, Any]]:
    """Возвращает последнего активного пользователя (с приоритетом того, у кого привязан Telegram)."""
    if db_pool is None:
        return None
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM users ORDER BY (tg_user_id IS NOT NULL) DESC, updated_at DESC LIMIT 1;"
        )
        return dict(row) if row else None


async def crud_get_last_active_user_id() -> Optional[int]:
    u = await crud_get_last_active_user()
    return int(u["user_id"]) if u else None


async def crud_bind_channel(user_id: int, chat_id: int, title: str, platform: str = "max") -> None:
    if db_pool is None:
        return
    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO users (user_id, state) VALUES ($1::BIGINT, 'idle')
            ON CONFLICT (user_id) DO NOTHING;
            """,
            int(user_id),
        )
        await conn.execute(
            """
            INSERT INTO user_channels (user_id, platform, chat_id, title)
            VALUES ($1::BIGINT, $2::TEXT, $3::BIGINT, $4::TEXT)
            ON CONFLICT (user_id, chat_id) DO UPDATE SET
                title = EXCLUDED.title,
                platform = EXCLUDED.platform;
            """,
            int(user_id),
            platform,
            int(chat_id),
            title,
        )


async def crud_get_user_channels(user_id: int, platform: Optional[str] = None) -> List[Dict[str, Any]]:
    if db_pool is None:
        return []
    async with db_pool.acquire() as conn:
        if platform:
            rows = await conn.fetch(
                "SELECT chat_id, title, platform FROM user_channels WHERE user_id = $1::BIGINT AND platform = $2::TEXT ORDER BY id ASC;",
                int(user_id),
                platform,
            )
        else:
            rows = await conn.fetch(
                "SELECT chat_id, title, platform FROM user_channels WHERE user_id = $1::BIGINT ORDER BY id ASC;",
                int(user_id),
            )
        return [dict(r) for r in rows]


async def crud_unbind_channel(user_id: int, chat_id: int) -> None:
    if db_pool is None:
        return
    async with db_pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM user_channels WHERE user_id = $1::BIGINT AND chat_id = $2::BIGINT;",
            int(user_id),
            int(chat_id),
        )


async def crud_create_draft(user_id: int, input_mode: str, raw_source: str, generated_text: str) -> int:
    if db_pool is None:
        return 0
    async with db_pool.acquire() as conn:
        await conn.execute(
            "UPDATE posts SET status = 'archived' WHERE user_id = $1::BIGINT AND status = 'draft'",
            int(user_id),
        )
        post_id = await conn.fetchval(
            """
            INSERT INTO posts (user_id, input_mode, raw_source, generated_text, version, status)
            VALUES ($1::BIGINT, $2::TEXT, $3::TEXT, $4::TEXT, 1, 'draft')
            RETURNING id;
            """,
            int(user_id),
            input_mode,
            raw_source,
            generated_text,
        )
        return int(post_id)


async def crud_get_active_draft(user_id: int) -> Optional[Dict[str, Any]]:
    if db_pool is None:
        return None
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM posts WHERE user_id = $1::BIGINT AND status = 'draft' ORDER BY id DESC LIMIT 1;",
            int(user_id),
        )
        return dict(row) if row else None


async def crud_update_draft_variant(post_id: int, new_text: str) -> int:
    if db_pool is None:
        return 1
    async with db_pool.acquire() as conn:
        new_version = await conn.fetchval(
            "UPDATE posts SET generated_text = $1::TEXT, version = version + 1 WHERE id = $2 RETURNING version;",
            new_text,
            int(post_id),
        )
        return int(new_version or 1)


async def crud_mark_draft_published(post_id: int) -> None:
    if db_pool is None:
        return
    async with db_pool.acquire() as conn:
        await conn.execute("UPDATE posts SET status = 'published' WHERE id = $1", int(post_id))


async def crud_delete_draft(post_id: int) -> None:
    if db_pool is None:
        return
    async with db_pool.acquire() as conn:
        await conn.execute("DELETE FROM posts WHERE id = $1", int(post_id))


# =====================================================================
# 3. РАБОТА С TELEGRAM API И GEMINI ЧЕРЕЗ МОСТ GOOGLE APPS SCRIPT (БЕЗ VPN!)
# =====================================================================
async def tg_api_call(method: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Вызывает любой метод Telegram Bot API через твой незаблокированный мост script.google.com."""
    wrapper = {
        "action": "tg_api",
        "tgToken": TG_BOT_TOKEN.strip(),
        "method": method,
        "params": params or {},
    }
    async with aiohttp.ClientSession() as session:
        async with session.post(
            GEMINI_PROXY_URL.strip(),
            json=wrapper,
            allow_redirects=True,
            ssl=False,
            timeout=aiohttp.ClientTimeout(total=45),
        ) as resp:
            return await resp.json(content_type=None)


async def tg_send_message(
    chat_id: int,
    text: str,
    inline_keyboard: Optional[List[List[Dict[str, str]]]] = None,
) -> Dict[str, Any]:
    params: Dict[str, Any] = {"chat_id": chat_id, "text": text}
    if inline_keyboard is not None:
        params["reply_markup"] = {"inline_keyboard": inline_keyboard}
    return await tg_api_call("sendMessage", params)


async def tg_edit_message(
    chat_id: int,
    message_id: int,
    text: str,
    inline_keyboard: Optional[List[List[Dict[str, str]]]] = None,
) -> Dict[str, Any]:
    params: Dict[str, Any] = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text,
    }
    if inline_keyboard is not None:
        params["reply_markup"] = {"inline_keyboard": inline_keyboard}
    return await tg_api_call("editMessageText", params)


async def tg_answer_callback(callback_query_id: str, text: Optional[str] = None, show_alert: bool = False) -> None:
    params: Dict[str, Any] = {"callback_query_id": callback_query_id, "show_alert": show_alert}
    if text:
        params["text"] = text
    await tg_api_call("answerCallbackQuery", params)


async def gemini_generate_from_tg_voice(file_id: str) -> str:
    prompt = (
        "Внимательно прослушай это голосовое сообщение автора. "
        "Убери слова-паразиты, паузы и оговорки и напиши на основе этой речи "
        "готовый, живой, структурированный пост для канала с абзацами и уместными эмодзи. "
        "Верни ТОЛЬКО готовый текст поста без фраз вроде 'Вот ваш пост'."
    )
    last_error = ""
    async with aiohttp.ClientSession() as session:
        for attempt, model_name in enumerate(GEMINI_MODELS_FALLBACK):
            wrapper = {
                "action": "tg_voice_to_gemini",
                "tgToken": TG_BOT_TOKEN.strip(),
                "fileId": file_id,
                "apiKey": GEMINI_API_KEY,
                "model": model_name,
                "prompt": prompt,
            }
            try:
                logger.info("Голосовое из ТГ -> Gemini внутри США (модель: %s, попытка %s)...", model_name, attempt + 1)
                async with session.post(
                    GEMINI_PROXY_URL.strip(),
                    json=wrapper,
                    allow_redirects=True,
                    ssl=False,
                    timeout=aiohttp.ClientTimeout(total=60),
                ) as resp:
                    data = await resp.json(content_type=None)

                if "error" in data:
                    last_error = str(data["error"])
                    logger.warning("Модель %s вернула ошибку: %s", model_name, last_error)
                    await asyncio.sleep(2 * (attempt + 1))
                    continue

                candidates = data.get("candidates") or []
                if candidates:
                    return candidates[0]["content"]["parts"][0]["text"].strip()
            except Exception as exc:
                last_error = str(exc)
                logger.warning("Ошибка попытки %s: %s", attempt + 1, exc)
                await asyncio.sleep(2 * (attempt + 1))

    raise RuntimeError(f"Не удалось обработать голосовое в Gemini: {last_error}")


async def gemini_generate_post_from_text(raw_text: str, is_another_variant: bool = False) -> str:
    if is_another_variant:
        prompt = (
            "Перепиши этот пост для канала совершенно в другом стиле и с другой подачей "
            "(измени заход, структуру абзацев и формулировки, но сохрани все факты и суть). "
            "Верни ТОЛЬКО готовый текст поста без лишних вступлений:\n\n"
            f"{raw_text}"
        )
    else:
        prompt = (
            "Ты — профессиональный автор и редактор каналов. "
            "Сделай из этих черновых мыслей увлекательный, чистый, легко читаемый пост "
            "с абзацами и уместными эмодзи. Верни ТОЛЬКО готовый текст поста без собственных комментариев:\n\n"
            f"{raw_text}"
        )

    gemini_payload = {"contents": [{"parts": [{"text": prompt}]}]}
    last_error = ""

    async with aiohttp.ClientSession() as session:
        for attempt, model_name in enumerate(GEMINI_MODELS_FALLBACK):
            wrapper = {
                "action": "gemini",
                "apiKey": GEMINI_API_KEY,
                "model": model_name,
                "payload": gemini_payload,
            }
            try:
                async with session.post(
                    GEMINI_PROXY_URL.strip(),
                    json=wrapper,
                    allow_redirects=True,
                    ssl=False,
                    timeout=aiohttp.ClientTimeout(total=60),
                ) as resp:
                    data = await resp.json(content_type=None)

                if "error" in data:
                    last_error = str(data["error"])
                    await asyncio.sleep(2 * (attempt + 1))
                    continue

                candidates = data.get("candidates") or []
                if candidates:
                    return candidates[0]["content"]["parts"][0]["text"].strip()
            except Exception as exc:
                last_error = str(exc)
                await asyncio.sleep(2 * (attempt + 1))

    raise RuntimeError(f"Ошибка Gemini: {last_error}")


# =====================================================================
# 4. КЛАВИАТУРЫ В TELEGRAM
# =====================================================================
def tg_kb_main_menu() -> List[List[Dict[str, str]]]:
    return [
        [
            {"text": "✍️ Написать пост", "callback_data": "mode_text"},
            {"text": "🎙 Сказать пост", "callback_data": "mode_voice"},
        ],
        [
            {"text": "📱 Мои каналы MAX", "callback_data": "my_channels_max"},
            {"text": "✈️ Мои каналы Telegram", "callback_data": "my_channels_tg"},
        ],
    ]


def tg_kb_choose_platform() -> List[List[Dict[str, str]]]:
    return [
        [{"text": "📱 Опубликовать в MAX", "callback_data": "plat_max"}],
        [{"text": "✈️ Опубликовать в Telegram", "callback_data": "plat_tg"}],
        [{"text": "🚀 Опубликовать ВЕЗДЕ (MAX + TG)", "callback_data": "plat_both"}],
        [
            {"text": "📘 ВК (Скоро)", "callback_data": "plat_stub"},
            {"text": "📰 Дзен (Скоро)", "callback_data": "plat_stub"},
        ],
        [{"text": "⬅️ Назад в главное меню", "callback_data": "go_main"}],
    ]


def tg_kb_choose_channel(channels: List[Dict[str, Any]], platform: str = "max") -> List[List[Dict[str, str]]]:
    rows = []
    plat_icon = "📱" if platform == "max" else "✈️"
    for ch in channels:
        rows.append([{"text": f"{plat_icon} {str(ch['title'])[:30]}", "callback_data": f"pick_chat:{ch['chat_id']}"}])
    if len(channels) > 1:
        rows.append([{"text": f"🚀 Во ВСЕ каналы {platform.upper()} ({len(channels)} шт.)", "callback_data": "pick_chat:0"}])
    rows.append([{"text": "⬅️ Назад в главное меню", "callback_data": "go_main"}])
    return rows


def tg_kb_manage_channels(channels: List[Dict[str, Any]]) -> List[List[Dict[str, str]]]:
    rows = []
    for ch in channels:
        p_icon = "📱" if ch.get("platform") == "max" else "✈️"
        rows.append([{"text": f"❌ Отвязать: {p_icon} {str(ch['title'])[:24]}", "callback_data": f"unbind_chat:{ch['chat_id']}"}])
    rows.append([{"text": "⬅️ Назад в главное меню", "callback_data": "go_main"}])
    return rows


def tg_kb_cancel() -> List[List[Dict[str, str]]]:
    return [[{"text": "⬅️ Отмена (в главное меню)", "callback_data": "go_main"}]]


def tg_kb_review_draft(platform: str = "max") -> List[List[Dict[str, str]]]:
    plat_label = "MAX" if platform == "max" else ("Telegram" if platform == "tg" else "MAX + TG")
    return [
        [{"text": f"✅ Подтвердить (в {plat_label})", "callback_data": "draft_confirm"}],
        [
            {"text": "🔄 Другой вариант", "callback_data": "draft_another"},
            {"text": "✏️ Переделать", "callback_data": "draft_redo"},
        ],
    ]


# =====================================================================
# 5. ОБРАБОТКА СОБЫТИЙ В TELEGRAM (Привязка каналов + Голосовые + Меню)
# =====================================================================
def parse_tg_target_identifier(raw_input: str) -> Optional[Any]:
    """
    Превращает любую ссылку или юзернейм Telegram-канала в понятный для getChat идентификатор:
    - https://t.me/c/2134567890/15 -> -1002134567890 (закрытый канал по ссылке на пост!)
    - https://t.me/my_channel/42 -> @my_channel (отрезает номер поста)
    - https://t.me/my_channel -> @my_channel
    - -100123456789 -> -100123456789
    - https://t.me/+AbCdEf (пригласительная ссылка с +) -> возвращает "INVITE_LINK"
    """
    s = raw_input.strip()
    if not s:
        return None

    # 1. Ссылка на пост в закрытом канале: https://t.me/c/1234567890/12
    priv_match = re.search(r"t\.me/c/(\d+)", s)
    if priv_match:
        return int(f"-100{priv_match.group(1)}")

    # 2. Пригласительная ссылка закрытого канала: https://t.me/+... или t.me/joinchat/...
    if "t.me/+" in s or "joinchat/" in s or s.startswith("+"):
        return "INVITE_LINK"

    # 3. Числовой ID канала: -100123456789
    if s.startswith("-") and s[1:].isdigit():
        return int(s)

    # 4. Публичная ссылка https://t.me/channel_name или https://t.me/channel_name/123
    if "t.me/" in s:
        after = s.split("t.me/", 1)[1].strip("/")
        channel_slug = after.split("/")[0].split("?")[0]
        if channel_slug:
            return "@" + channel_slug.lstrip("@")

    # 5. Обычный @username или username
    clean_user = s.split("/")[0].split("?")[0].lstrip("@")
    return "@" + clean_user


async def handle_tg_update(upd: Dict[str, Any]) -> None:
    # --- 0. АВТОПРИВЯЗКА ПРИ ДОБАВЛЕНИИ БОТА АДМИНОМ В КАНАЛ ИЛИ ГРУППУ (my_chat_member) ---
    if "my_chat_member" in upd:
        mcm = upd["my_chat_member"]
        chat_obj = mcm.get("chat", {})
        from_user = mcm.get("from", {})
        new_status = mcm.get("new_chat_member", {}).get("status", "")

        if chat_obj.get("type") in ("channel", "supergroup", "group") and from_user.get("id"):
            ch_id = int(chat_obj["id"])
            ch_title = str(chat_obj.get("title") or f"Канал Telegram #{ch_id}")
            tg_uid = int(from_user["id"])
            user = await crud_get_or_create_user_by_tg(tg_uid)
            internal_uid = int(user["user_id"])

            if new_status in ("administrator", "member"):
                await crud_bind_channel(user_id=internal_uid, chat_id=ch_id, title=ch_title, platform="tg")
                logger.info("🔗 Автопривязка (my_chat_member): ТГ-канал '%s' (%s) -> user_id=%s", ch_title, ch_id, internal_uid)
                await tg_send_message(
                    chat_id=tg_uid,
                    text=f"🎉 Канал/группа Telegram «{ch_title}» (ID: {ch_id}) автоматически привязана к твоему профилю!",
                    inline_keyboard=tg_kb_main_menu(),
                )
        return

    # --- 1. ЕСЛИ НАПИСАЛИ /bind ИЛИ /bind_tg ПРЯМО ВНУТРИ КАНАЛА (channel_post) ---
    if "channel_post" in upd or "edited_channel_post" in upd:
        post = upd.get("channel_post") or upd.get("edited_channel_post") or {}
        chat_obj = post.get("chat", {})
        chat_id = int(chat_obj.get("id", 0))
        msg_id = post.get("message_id")
        text_str = (post.get("text") or post.get("caption") or "").strip()
        title = str(chat_obj.get("title") or f"Канал Telegram #{chat_id}")

        logger.info("Получен пост из ТГ-канала '%s' (%s): %s", title, chat_id, text_str[:50])

        if text_str.startswith("/bind") or text_str.startswith("/start"):
            active_user = await crud_get_last_active_user()
            if active_user:
                owner_uid = int(active_user["user_id"])
                tg_notify_id = active_user.get("tg_user_id")
                await crud_bind_channel(user_id=owner_uid, chat_id=chat_id, title=title, platform="tg")
                logger.info("✅ Канал Telegram '%s' (%s) привязан по команде в канале к user_id=%s!", title, chat_id, owner_uid)

                # Удаляем технический пост /bind из канала, чтобы подписчики его не видели
                if msg_id:
                    await tg_api_call("deleteMessage", {"chat_id": chat_id, "message_id": int(msg_id)})

                # Отправляем подтверждение владельцу в личку Telegram!
                if tg_notify_id:
                    await tg_send_message(
                        chat_id=int(tg_notify_id),
                        text=f"🎉 Канал Telegram «{title}» (ID: {chat_id}) успешно привязан к твоему профилю!",
                        inline_keyboard=tg_kb_main_menu(),
                    )
        return

    # --- 2. ОБЫЧНОЕ СООБЩЕНИЕ В TELEGRAM ---
    if "message" in upd:
        msg = upd["message"]
        chat_id = int(msg["chat"]["id"])

        # Если написали /bind внутри ГРУППЫ или СУПЕРГРУППЫ:
        if chat_id < 0:
            text_str = (msg.get("text") or msg.get("caption") or "").strip()
            if text_str.startswith("/bind"):
                title = str(msg["chat"].get("title") or f"Группа TG #{chat_id}")
                from_tg_id = msg.get("from", {}).get("id")
                if from_tg_id:
                    user = await crud_get_or_create_user_by_tg(int(from_tg_id))
                    owner_uid = int(user["user_id"])
                else:
                    owner_uid = await crud_get_last_active_user_id() or 0
                if owner_uid:
                    await crud_bind_channel(user_id=owner_uid, chat_id=chat_id, title=title, platform="tg")
                    logger.info("✅ Группа Telegram '%s' (%s) привязана к профилю %s!", title, chat_id, owner_uid)
                    await tg_send_message(chat_id=chat_id, text=f"✅ Группа «{title}» успешно привязана к боту!")
            return

        tg_uid = int(msg["from"]["id"])
        user = await crud_get_or_create_user_by_tg(tg_uid)
        internal_uid = int(user["user_id"])
        text = (msg.get("text") or msg.get("caption") or "").strip()

        # А) Проверка ПЕРЕСЛАННОГО сообщения из канала (поддержка и нового forward_origin, и старого forward_from_chat!)
        forwarded_chat = None
        if "forward_origin" in msg and isinstance(msg["forward_origin"], dict):
            fo = msg["forward_origin"]
            if fo.get("type") == "channel" and "chat" in fo:
                forwarded_chat = fo["chat"]
            elif "sender_chat" in fo:
                forwarded_chat = fo["sender_chat"]
        if not forwarded_chat and "forward_from_chat" in msg:
            forwarded_chat = msg["forward_from_chat"]

        if forwarded_chat and forwarded_chat.get("type") in ("channel", "supergroup", "group"):
            f_chat_id = int(forwarded_chat["id"])
            f_title = str(forwarded_chat.get("title") or f"Канал Telegram #{f_chat_id}")
            await crud_bind_channel(user_id=internal_uid, chat_id=f_chat_id, title=f_title, platform="tg")
            logger.info("✅ Канал Telegram '%s' (%s) привязан через пересылку поста!", f_title, f_chat_id)
            await tg_send_message(
                chat_id=chat_id,
                text=f"🎉 Канал/группа Telegram «{f_title}» (ID: {f_chat_id}) успешно привязана к твоему профилю!",
                inline_keyboard=tg_kb_main_menu(),
            )
            return

        # Б) Если пользователь просто скинул ссылку вида https://t.me/c/1234567890/5 или написал /bind <ссылка>
        if text.startswith("/bind") or "t.me/c/" in text:
            raw_arg = text.split(maxsplit=1)[1] if text.startswith("/bind") and len(text.split()) > 1 else (
                text if "t.me/c/" in text else ""
            )
            parsed_target = parse_tg_target_identifier(raw_arg)

            if parsed_target == "INVITE_LINK":
                await tg_send_message(
                    chat_id=chat_id,
                    text=(
                        "⚠️ Ты скинул закрытую пригласительную ссылку с «+» (`t.me/+...`).\n"
                        "Telegram API не разрешает ботам узнавать ID канала по ссылке-приглашению.\n\n"
                        "Для ЗАКРЫТОГО канала сделай любое из 3 простых действий:\n"
                        "1️⃣ Просто **перешли мне сюда ЛЮБОЙ пост** из этого канала!\n"
                        "2️⃣ Или скопируй в канале **ссылку на любой пост** (вида `https://t.me/c/123456789/2`) и пришли мне.\n"
                        "3️⃣ Или напиши прямо внутри самого канала команду `/bind`!"
                    ),
                    inline_keyboard=tg_kb_main_menu(),
                )
                return

            if parsed_target is not None:
                chat_info = await tg_api_call("getChat", {"chat_id": parsed_target})
                if chat_info.get("ok"):
                    res_chat = chat_info["result"]
                    target_tg_chat_id = int(res_chat["id"])
                    title = str(res_chat.get("title") or parsed_target)
                    await crud_bind_channel(user_id=internal_uid, chat_id=target_tg_chat_id, title=title, platform="tg")
                    await tg_send_message(
                        chat_id=chat_id,
                        text=f"🎉 Канал Telegram «{title}» (ID: {target_tg_chat_id}) успешно привязан!",
                        inline_keyboard=tg_kb_main_menu(),
                    )
                    return
                else:
                    err_desc = chat_info.get("description", "Канал не найден")
                    await tg_send_message(
                        chat_id=chat_id,
                        text=(
                            f"❌ Не удалось найти канал ({parsed_target}): {err_desc}\n\n"
                            "Убедись, что ты уже добавил этого бота в администраторы канала, "
                            "или просто **перешли мне сюда любой пост из своего канала**!"
                        ),
                        inline_keyboard=tg_kb_main_menu(),
                    )
                    return

            await tg_send_message(
                chat_id=chat_id,
                text=(
                    "📌 Как привязать твой Telegram-канал за 5 секунд (выбери любой способ):\n\n"
                    "1️⃣ Просто **перешли мне сюда любой пост** из своего канала (работает и для закрытых каналов!).\n"
                    "2️⃣ Или напиши прямо внутри своего канала команду `/bind`.\n"
                    "3️⃣ Или напиши здесь `/bind @ник_канала` (для открытых) или `/bind https://t.me/c/...` (ссылка на пост из закрытого канала)."
                ),
                inline_keyboard=tg_kb_main_menu(),
            )
            return

        if text.startswith("/start"):
            await crud_set_user_state(user_id=internal_uid, state="idle")
            max_channels = await crud_get_user_channels(internal_uid, platform="max")
            tg_channels = await crud_get_user_channels(internal_uid, platform="tg")
            ch_info = f"Привязано каналов: MAX — {len(max_channels)} шт., TG — {len(tg_channels)} шт."
            await tg_send_message(
                chat_id=chat_id,
                text=(
                    f"🏠 Главное меню (Мультиплатформенный бот публикации)\n"
                    f"📌 {ch_info}\n\n"
                    f"Выбери, как ты хочешь создать новый пост:"
                ),
                inline_keyboard=tg_kb_main_menu(),
            )
            return

        state = user.get("state", "idle")
        if state not in ("waiting_text", "waiting_voice"):
            await tg_send_message(
                chat_id=chat_id,
                text="👆 Выбери действие в Главном меню:",
                inline_keyboard=tg_kb_main_menu(),
            )
            return

        # 1. Если ждём ГОЛОСОВОЕ сообщение
        voice_obj = msg.get("voice") or msg.get("audio") or msg.get("video_note")
        if state == "waiting_voice":
            if not voice_obj:
                await tg_send_message(
                    chat_id=chat_id,
                    text="🎙 Зажми кнопку микрофона в Telegram и запиши голосовое сообщение (или нажми Отмена)!",
                    inline_keyboard=tg_kb_cancel(),
                )
                return

            file_id = str(voice_obj["file_id"])
            await tg_send_message(chat_id=chat_id, text="⏳ Слушаю твоё голосовое и готовлю пост через Gemini...")
            try:
                generated = await gemini_generate_from_tg_voice(file_id)
                await crud_create_draft(
                    user_id=internal_uid,
                    input_mode="voice",
                    raw_source=file_id,
                    generated_text=generated,
                )
                await crud_set_user_state(user_id=internal_uid, state="reviewing_draft")
                platform = user.get("platform", "max")
                await tg_send_message(
                    chat_id=chat_id,
                    text=f"✨ Готовый пост для публикации:\n\n{generated}",
                    inline_keyboard=tg_kb_review_draft(platform),
                )
            except Exception as exc:
                logger.exception("Ошибка обработки голосового из ТГ: %s", exc)
                await tg_send_message(
                    chat_id=chat_id,
                    text=f"❌ Ошибка при обработке голосового:\n{exc}",
                    inline_keyboard=tg_kb_cancel(),
                )
            return

        # 2. Если ждём ТЕКСТОВОЕ сообщение
        if state == "waiting_text":
            if not text:
                await tg_send_message(
                    chat_id=chat_id,
                    text="✍️ Отправь мне черновой текст сообщения (или нажми Отмена).",
                    inline_keyboard=tg_kb_cancel(),
                )
                return

            await tg_send_message(chat_id=chat_id, text="⏳ Оформляю твой текст через Gemini...")
            try:
                generated = await gemini_generate_post_from_text(text, is_another_variant=False)
                await crud_create_draft(
                    user_id=internal_uid,
                    input_mode="text",
                    raw_source=text,
                    generated_text=generated,
                )
                await crud_set_user_state(user_id=internal_uid, state="reviewing_draft")
                platform = user.get("platform", "max")
                await tg_send_message(
                    chat_id=chat_id,
                    text=f"✨ Готовый пост для публикации:\n\n{generated}",
                    inline_keyboard=tg_kb_review_draft(platform),
                )
            except Exception as exc:
                logger.exception("Ошибка обработки текста: %s", exc)
                await tg_send_message(
                    chat_id=chat_id,
                    text=f"❌ Ошибка при обработке текста:\n{exc}",
                    inline_keyboard=tg_kb_cancel(),
                )
            return

    # --- 3. НАЖАТИЕ ИНЛАЙН-КНОПКИ В TELEGRAM ---
    elif "callback_query" in upd:
        cb = upd["callback_query"]
        cb_id = str(cb["id"])
        data = str(cb.get("data", ""))
        msg = cb.get("message", {})
        chat_id = int(msg["chat"]["id"])
        message_id = int(msg["message_id"])
        tg_uid = int(cb["from"]["id"])

        user = await crud_get_or_create_user_by_tg(tg_uid)
        internal_uid = int(user["user_id"])

        if data == "go_main":
            await tg_answer_callback(cb_id)
            await crud_set_user_state(user_id=internal_uid, state="idle")
            await tg_edit_message(
                chat_id=chat_id,
                message_id=message_id,
                text="🏠 Главное меню\n\nВыбери, как ты хочешь создать новый пост:",
                inline_keyboard=tg_kb_main_menu(),
            )
            return

        if data in ("mode_text", "mode_voice"):
            await tg_answer_callback(cb_id)
            mode = "voice" if data == "mode_voice" else "text"
            await crud_set_user_state(user_id=internal_uid, state="choosing_platform", input_mode=mode)
            mode_label = "🎙 Сказать пост голосом" if mode == "voice" else "✍️ Написать пост текстом"
            await tg_edit_message(
                chat_id=chat_id,
                message_id=message_id,
                text=f"Выбран режим: {mode_label}\n\nКуда будем публиковать?",
                inline_keyboard=tg_kb_choose_platform(),
            )
            return

        if data == "plat_stub":
            await tg_answer_callback(cb_id, text="🚧 Эта площадка пока находится в разработке!", show_alert=True)
            return

        if data in ("my_channels_max", "my_channels_tg"):
            await tg_answer_callback(cb_id)
            target_platform = "max" if data == "my_channels_max" else "tg"
            channels = await crud_get_user_channels(internal_uid, platform=target_platform)
            plat_name = "MAX" if target_platform == "max" else "Telegram"

            if not channels:
                if target_platform == "max":
                    text = (
                        "📢 У тебя пока нет привязанных каналов в MAX.\n\n"
                        "Как привязать:\n"
                        "1️⃣ Добавь бота @se14728025_bot в свой канал или группу в MAX и дай права администратора.\n"
                        "2️⃣ Напиши в самом канале в MAX команду /bind — он сразу появится здесь!"
                    )
                else:
                    text = (
                        "📢 У тебя пока нет привязанных каналов в Telegram.\n\n"
                        "Как привязать (любой из 3 способов):\n"
                        "1️⃣ Добавь этого бота администратором в свой Telegram-канал (он привяжется сам!).\n"
                        "2️⃣ Или перешли боту сюда ЛЮБОЙ пост из своего Telegram-канала.\n"
                        "3️⃣ Или напиши прямо внутри самого канала команду /bind!"
                    )
            else:
                lines = [f"• {c['title']} (ID: {c['chat_id']})" for c in channels]
                text = f"📢 Твои привязанные каналы и группы в {plat_name}:\n\n" + "\n".join(lines)

            await tg_edit_message(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                inline_keyboard=tg_kb_manage_channels(channels),
            )
            return

        if data.startswith("unbind_chat:"):
            ch_id = int(data.split(":", 1)[1])
            await crud_unbind_channel(internal_uid, ch_id)
            await tg_answer_callback(cb_id, text="🗑 Канал отвязан!")
            channels = await crud_get_user_channels(internal_uid)
            lines = [f"• {c['title']} ({c.get('platform', 'max').upper()} ID: {c['chat_id']})" for c in channels]
            text = (
                "📢 Твои оставшиеся привязанные каналы:\n\n" + "\n".join(lines)
                if channels
                else "📢 Все каналы отвязаны."
            )
            await tg_edit_message(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                inline_keyboard=tg_kb_manage_channels(channels),
            )
            return

        if data in ("plat_max", "plat_tg", "plat_both"):
            await tg_answer_callback(cb_id)
            chosen_plat = "max" if data == "plat_max" else ("tg" if data == "plat_tg" else "both")

            if chosen_plat == "max":
                channels = await crud_get_user_channels(internal_uid, platform="max")
                if not channels:
                    await tg_edit_message(
                        chat_id=chat_id,
                        message_id=message_id,
                        text=(
                            "⚠️ У тебя ещё не привязан канал в MAX!\n\n"
                            "Добавь @se14728025_bot админом в свой канал в MAX и напиши там /bind, "
                            "а затем снова нажми «📱 Опубликовать в MAX»."
                        ),
                        inline_keyboard=tg_kb_choose_platform(),
                    )
                    return
                if len(channels) == 1:
                    only = channels[0]
                    await prompt_tg_input(chat_id, message_id, internal_uid, "max", int(only["chat_id"]), str(only["title"]))
                    return
                await crud_set_user_state(user_id=internal_uid, state="choosing_channel", platform="max")
                await tg_edit_message(
                    chat_id=chat_id,
                    message_id=message_id,
                    text="📢 У тебя несколько каналов в MAX.\nВыбери, куда отправить этот пост:",
                    inline_keyboard=tg_kb_choose_channel(channels, platform="max"),
                )
                return

            elif chosen_plat == "tg":
                channels = await crud_get_user_channels(internal_uid, platform="tg")
                if not channels:
                    await tg_edit_message(
                        chat_id=chat_id,
                        message_id=message_id,
                        text=(
                            "⚠️ У тебя ещё не привязан канал в Telegram!\n\n"
                            "1️⃣ Добавь этого бота админом в свой Telegram-канал.\n"
                            "2️⃣ Перешли мне сюда любое сообщение из того канала (или напиши внутри канала /bind)."
                        ),
                        inline_keyboard=tg_kb_choose_platform(),
                    )
                    return
                if len(channels) == 1:
                    only = channels[0]
                    await prompt_tg_input(chat_id, message_id, internal_uid, "tg", int(only["chat_id"]), str(only["title"]))
                    return
                await crud_set_user_state(user_id=internal_uid, state="choosing_channel", platform="tg")
                await tg_edit_message(
                    chat_id=chat_id,
                    message_id=message_id,
                    text="✈️ У тебя несколько каналов в Telegram.\nВыбери, куда отправить этот пост:",
                    inline_keyboard=tg_kb_choose_channel(channels, platform="tg"),
                )
                return

            elif chosen_plat == "both":
                max_channels = await crud_get_user_channels(internal_uid, platform="max")
                tg_channels = await crud_get_user_channels(internal_uid, platform="tg")
                if not max_channels and not tg_channels:
                    await tg_edit_message(
                        chat_id=chat_id,
                        message_id=message_id,
                        text="⚠️ У тебя не привязано ни одного канала ни в MAX, ни в Telegram!",
                        inline_keyboard=tg_kb_choose_platform(),
                    )
                    return
                await prompt_tg_input(chat_id, message_id, internal_uid, "both", 0, "Все привязанные каналы (MAX + TG)")
                return

        if data.startswith("pick_chat:"):
            await tg_answer_callback(cb_id)
            picked_id = int(data.split(":", 1)[1])
            plat = user.get("platform", "max")
            channels = await crud_get_user_channels(internal_uid, platform=plat if plat != "both" else None)
            if picked_id == 0:
                label = f"Во ВСЕ привязанные каналы ({len(channels)} шт.)"
            else:
                label = str(next((c["title"] for c in channels if int(c["chat_id"]) == picked_id), f"ID {picked_id}"))
            await prompt_tg_input(chat_id, message_id, internal_uid, plat, picked_id, label)
            return

        if data == "draft_confirm":
            draft = await crud_get_active_draft(internal_uid)
            if not draft:
                await tg_answer_callback(cb_id, text="⚠️ Черновик не найден!", show_alert=True)
                return

            await tg_answer_callback(cb_id, text="🚀 Публикую пост...")
            user_fresh = await crud_get_or_create_user_by_tg(tg_uid)
            target_platform = user_fresh.get("platform", "max")
            selected_chat_id = int(user_fresh.get("selected_chat_id", 0))

            sent_titles = []
            errors = []

            if target_platform in ("max", "both"):
                max_channels = await crud_get_user_channels(internal_uid, platform="max")
                max_targets = (
                    max_channels
                    if selected_chat_id == 0 or target_platform == "both"
                    else ([c for c in max_channels if int(c["chat_id"]) == selected_chat_id] or max_channels)
                )
                for target in max_targets:
                    try:
                        await max_bot.send_message(
                            chat_id=int(target["chat_id"]),
                            text=draft["generated_text"],
                        )
                        sent_titles.append(f"📱 MAX: «{target['title']}»")
                    except Exception as exc:
                        logger.error("Ошибка отправки в канал MAX %s: %s", target["chat_id"], exc)
                        errors.append(f"📱 MAX: «{target['title']}»")

            if target_platform in ("tg", "both"):
                tg_channels = await crud_get_user_channels(internal_uid, platform="tg")
                tg_targets = (
                    tg_channels
                    if selected_chat_id == 0 or target_platform == "both"
                    else ([c for c in tg_channels if int(c["chat_id"]) == selected_chat_id] or tg_channels)
                )
                for target in tg_targets:
                    try:
                        res = await tg_send_message(
                            chat_id=int(target["chat_id"]),
                            text=draft["generated_text"],
                        )
                        if res.get("ok"):
                            sent_titles.append(f"✈️ TG: «{target['title']}»")
                        else:
                            logger.error("Ошибка отправки в Telegram %s: %s", target["chat_id"], res)
                            errors.append(f"✈️ TG: «{target['title']}» ({res.get('description', 'ошибка')})")
                    except Exception as exc:
                        logger.error("Ошибка отправки в канал TG %s: %s", target["chat_id"], exc)
                        errors.append(f"✈️ TG: «{target['title']}»")

            await crud_mark_draft_published(draft["id"])
            await crud_set_user_state(user_id=internal_uid, state="idle")

            summary = "🎉 Пост успешно опубликован:\n" + "\n".join([f"✅ {t}" for t in sent_titles]) if sent_titles else ""
            if errors:
                summary += "\n\n⚠️ Ошибки при отправке:\n" + "\n".join([f"❌ {e}" for e in errors])

            if not summary:
                summary = "⚠️ Нет привязанных каналов для отправки!"

            await tg_edit_message(
                chat_id=chat_id,
                message_id=message_id,
                text=f"{summary}\n\n🏠 Главное меню — что делаем дальше?",
                inline_keyboard=tg_kb_main_menu(),
            )
            return

        if data == "draft_another":
            draft = await crud_get_active_draft(internal_uid)
            if not draft:
                await tg_answer_callback(cb_id, text="⚠️ Черновик не найден!", show_alert=True)
                return

            await tg_answer_callback(cb_id)
            await tg_edit_message(
                chat_id=chat_id,
                message_id=message_id,
                text="⏳ Генерирую другой вариант этого же поста в Gemini...",
            )
            try:
                new_text = await gemini_generate_post_from_text(draft["generated_text"], is_another_variant=True)
                new_ver = await crud_update_draft_variant(draft["id"], new_text)
                plat = user.get("platform", "max")
                await tg_edit_message(
                    chat_id=chat_id,
                    message_id=message_id,
                    text=f"✨ Вариант #{new_ver} для публикации:\n\n{new_text}",
                    inline_keyboard=tg_kb_review_draft(plat),
                )
            except Exception as exc:
                plat = user.get("platform", "max")
                await tg_edit_message(
                    chat_id=chat_id,
                    message_id=message_id,
                    text=f"❌ Ошибка Gemini: {exc}\n\nТекущий вариант:\n{draft['generated_text']}",
                    inline_keyboard=tg_kb_review_draft(plat),
                )
            return

        if data == "draft_redo":
            await tg_answer_callback(cb_id)
            draft = await crud_get_active_draft(internal_uid)
            if draft:
                await crud_delete_draft(draft["id"])

            user_fresh = await crud_get_or_create_user_by_tg(tg_uid)
            mode = user_fresh.get("input_mode", "voice")
            if mode == "voice":
                await crud_set_user_state(user_id=internal_uid, state="waiting_voice")
                await tg_edit_message(
                    chat_id=chat_id,
                    message_id=message_id,
                    text="🔄 Давай переделаем! Зажми микрофон в Telegram и запиши новое голосовое сообщение:",
                    inline_keyboard=tg_kb_cancel(),
                )
            else:
                await crud_set_user_state(user_id=internal_uid, state="waiting_text")
                await tg_edit_message(
                    chat_id=chat_id,
                    message_id=message_id,
                    text="🔄 Давай переделаем! Отправь мне новый черновой текст:",
                    inline_keyboard=tg_kb_cancel(),
                )
            return


async def prompt_tg_input(chat_id: int, message_id: int, internal_uid: int, platform: str, selected_chat_id: int, label: str) -> None:
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT input_mode FROM users WHERE user_id = $1::BIGINT", internal_uid)
        mode = row["input_mode"] if row else "voice"

    plat_name = "MAX" if platform == "max" else ("Telegram" if platform == "tg" else "ВЕЗДЕ (MAX + TG)")

    if mode == "voice":
        await crud_set_user_state(
            user_id=internal_uid,
            state="waiting_voice",
            platform=platform,
            selected_chat_id=selected_chat_id,
        )
        await tg_edit_message(
            chat_id=chat_id,
            message_id=message_id,
            text=(
                f"📢 Публикуем в {plat_name}: {label}\n"
                f"🎙 Режим: Голосовой пост\n\n"
                f"Зажми обычный микрофон прямо здесь в Telegram и наговори свои мысли для поста!"
            ),
            inline_keyboard=tg_kb_cancel(),
        )
    else:
        await crud_set_user_state(
            user_id=internal_uid,
            state="waiting_text",
            platform=platform,
            selected_chat_id=selected_chat_id,
        )
        await tg_edit_message(
            chat_id=chat_id,
            message_id=message_id,
            text=(
                f"📢 Публикуем в {plat_name}: {label}\n"
                f"✍️ Режим: Текстовый пост\n\n"
                f"Отправь мне черновой текст для поста!"
            ),
            inline_keyboard=tg_kb_cancel(),
        )


async def tg_polling_loop() -> None:
    """Опрашивает Telegram через мост script.google.com с явным разрешением channel_post и my_chat_member!"""
    if TG_BOT_TOKEN == "ВСТАВЬ_СЮДА_ТОКЕН_БОТА_ИЗ_BOTFATHER":
        logger.warning("⚠️ Вставь токен Telegram-бота от @BotFather в переменную TG_BOT_TOKEN!")
        return

    # 1. Сбрасываем вебхук, чтобы работал getUpdates
    del_wh = await tg_api_call("deleteWebhook", {"drop_pending_updates": False})
    logger.info("🧹 Проверка/сброс вебхука Telegram: %s", del_wh)

    offset = 0
    # ВАЖНО: Явно передаём allowed_updates, иначе Telegram после старого вебхука не присылает channel_post!
    allowed_updates = [
        "message",
        "edited_message",
        "channel_post",
        "edited_channel_post",
        "callback_query",
        "my_chat_member",
    ]
    logger.info("✈️ Polling для Telegram-бота запущен (принимаем личку + посты каналов + автопривязку админа)!")

    while True:
        try:
            data = await tg_api_call(
                "getUpdates",
                {
                    "offset": offset,
                    "timeout": 20,
                    "allowed_updates": allowed_updates,
                },
            )
            if not data.get("ok"):
                if data.get("error_code") == 409:
                    await tg_api_call("deleteWebhook", {"drop_pending_updates": False})
                logger.warning("Ответ getUpdates от моста ТГ: %s", data)
                await asyncio.sleep(3)
                continue

            for upd in data.get("result", []):
                offset = int(upd["update_id"]) + 1
                await handle_tg_update(upd)

        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Ошибка опроса Telegram через мост: %s (повтор через 3 сек)", exc)
            await asyncio.sleep(3)


# =====================================================================
# 6. БОТ В MAX (Служит для автопривязки каналов по /bind и публикации)
# =====================================================================
async def fetch_max_chat_info(chat_id: int) -> Dict[str, Any]:
    url = f"{MAX_API_BASE}/chats/{chat_id}"
    headers = {"Authorization": MAX_BOT_TOKEN}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers, ssl=False, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    return await resp.json()
    except Exception:
        pass
    return {"chat_id": chat_id, "title": f"Канал MAX #{chat_id}", "type": "channel"}


@max_dp.bot_added()
async def handle_max_bot_added(event: BotAdded):
    chat_id = event.chat_id
    owner_uid = await crud_get_last_active_user_id() or event.user.user_id
    chat_info = await fetch_max_chat_info(chat_id)
    title = str(chat_info.get("title") or f"Канал MAX #{chat_id}")
    await crud_bind_channel(user_id=owner_uid, chat_id=chat_id, title=title, platform="max")
    logger.info("🔗 Канал MAX '%s' (%s) автоматически привязан к профилю %s!", title, chat_id, owner_uid)


@max_dp.message_created(MaxCommand("bind"))
async def handle_max_bind(event: MaxMessageCreated):
    chat_id = event.message.recipient.chat_id
    if chat_id > 0:
        return
    chat_info = await fetch_max_chat_info(chat_id)
    title = str(chat_info.get("title") or f"Канал MAX #{chat_id}")
    owner_uid = await crud_get_last_active_user_id()
    if owner_uid:
        await crud_bind_channel(user_id=owner_uid, chat_id=chat_id, title=title, platform="max")
        logger.info("✅ По команде /bind канал MAX '%s' (%s) привязан к профилю %s!", title, chat_id, owner_uid)


# =====================================================================
# 7. ЗАПУСК ОБОИХ БОТОВ ОДНОВРЕМЕННО (Telegram + MAX)
# =====================================================================
async def main():
    await init_db()
    await max_bot.delete_webhook()
    logger.info("🚀 Запускаем связку: приём голосовых в Telegram -> публикация в каналы MAX и Telegram!")
    await asyncio.gather(
        tg_polling_loop(),
        max_dp.start_polling(max_bot),
    )


if __name__ == "__main__":
    asyncio.run(main())