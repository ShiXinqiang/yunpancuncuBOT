import os
import logging
import secrets
import re
import asyncio
import functools
import html
import json
import hashlib
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlparse
from typing import List, Optional, Tuple
from dotenv import load_dotenv

import psycopg2
from psycopg2 import pool

from telegram import Update, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton
from telegram.constants import ChatMemberStatus, ChatType
from telegram.error import TimedOut, BadRequest, Forbidden, NetworkError, RetryAfter
from telegram.ext import (
    Application,
    ApplicationHandlerStop,
    ContextTypes,
    CommandHandler,
    MessageHandler,
    filters,
    CallbackQueryHandler,
    TypeHandler,
)
from telegram.request import HTTPXRequest

# 加载 .env 文件中的环境变量
load_dotenv()

# --- 环境变量读取 ---
BOT_TOKEN = os.getenv("BOT_TOKEN")
PRIVATE_CHANNEL_ID = os.getenv("PRIVATE_CHANNEL_ID")
DATABASE_URL = os.getenv("DATABASE_URL")
REQUIRED_GROUP_ID = os.getenv("REQUIRED_GROUP_ID")
GROUP_INVITE_LINK = os.getenv("GROUP_INVITE_LINK")
PROXY_URL = os.getenv("PROXY_URL")
ADMIN_IDS_RAW = os.getenv("ADMIN_IDS", "")

# --- 日志记录配置 ---
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s', level=logging.INFO
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("apscheduler.executors.default").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

# --- 常量 ---
UPLOAD_BUTTON_TEXT = "📤 上传文件"
FINISH_UPLOAD_BUTTON_TEXT = "✅ 完成上传"
MENU_RECOMMEND_TEXT = "⌘ 推荐"
MENU_SEARCH_TEXT = "🔍 搜索"
MENU_FAVORITES_TEXT = "♡ 收藏"
MENU_HISTORY_TEXT = "📺 看过"
FILES_PER_PAGE = 10
MAX_AD_TEXT_LENGTH = 800
AD_SLOTS = {
    "home": "首页欢迎页",
    "file_view": "文件查看页",
    "upload_done": "上传完成页",
}
MEMBERSHIP_SETTING_KEY = "membership_required"
CONTENT_PROTECTION_SETTING_KEY = "protect_content"
RESOURCE_TTL_SETTING_KEY = "resource_message_ttl"
SEND_ALL_AT_ONCE_SETTING_KEY = "send_all_at_once"
RESOURCE_TTL_OPTIONS = {0: "关闭", 1800: "30 分钟", 3600: "1 小时", 7200: "2 小时"}
ANALYTICS_TZ = timezone(timedelta(hours=8))
LIVE_DASHBOARD_DEBOUNCE_SECONDS = 3
LIVE_DASHBOARD_POLL_SECONDS = 60
LIVE_DASHBOARD_JOB_NAME = "refresh_live_analytics_dashboards_debounced"
LIVE_DASHBOARD_PERIODIC_JOB_NAME = "refresh_live_analytics_dashboards_periodic"
BOT_CONCURRENT_UPDATES = 64
HTTP_CONNECTION_POOL_SIZE = 64
SETTINGS_CACHE_TTL_SECONDS = 30.0
AD_CACHE_TTL_SECONDS = 30.0
TRACK_USER_CACHE_TTL_SECONDS = 600.0
TRACK_USER_CACHE_MAX_SIZE = 20000

_settings_cache: dict[str, Tuple[float, Optional[str]]] = {}
_ad_cache: dict[str, Tuple[float, Optional[Tuple]]] = {}
_tracked_users_cache: dict[int, Tuple[float, Optional[str], Optional[str]]] = {}
_membership_cache: dict[int, float] = {}
MEMBERSHIP_CACHE_TTL_SECONDS = 120.0


def invalidate_setting_cache(key: Optional[str] = None) -> None:
    if key is None:
        _settings_cache.clear()
    else:
        _settings_cache.pop(key, None)


def invalidate_ad_cache(slot: Optional[str] = None) -> None:
    if slot is None:
        _ad_cache.clear()
    else:
        _ad_cache.pop(slot, None)


def clear_runtime_caches() -> None:
    _settings_cache.clear()
    _ad_cache.clear()
    _tracked_users_cache.clear()
    _membership_cache.clear()


def parse_admin_ids(raw_value: str) -> set[int]:
    """解析英文逗号分隔的 Telegram 用户 ID。"""
    admin_ids = set()
    for value in raw_value.split(","):
        value = value.strip()
        if not value:
            continue
        if not value.isdigit():
            raise ValueError(f"ADMIN_IDS 中包含无效 Telegram 用户 ID: {value}")
        admin_ids.add(int(value))
    return admin_ids


ADMIN_IDS = parse_admin_ids(ADMIN_IDS_RAW)
DYNAMIC_ADMIN_IDS: set[int] = set()

# --- 适配数据库 SSL 连接 ---
if DATABASE_URL and 'sslmode' not in DATABASE_URL and 'localhost' not in DATABASE_URL:
    if '?' in DATABASE_URL:
        DATABASE_URL += '&sslmode=require'
    else:
        DATABASE_URL += '?sslmode=require'

db_pool: Optional[pool.ThreadedConnectionPool] = None


def validate_config() -> None:
    required = {
        "BOT_TOKEN": BOT_TOKEN,
        "PRIVATE_CHANNEL_ID": PRIVATE_CHANNEL_ID,
        "DATABASE_URL": DATABASE_URL,
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        raise ValueError(f"缺少必需的环境变量: {', '.join(missing)}")


def init_database_pool() -> None:
    global db_pool
    try:
        # execute_db 会在线程池中运行，必须使用线程安全的连接池。
        db_pool = pool.ThreadedConnectionPool(
            2, 30,
            dsn=DATABASE_URL,
            connect_timeout=10,
        )
        logger.info("数据库连接池初始化成功。")
    except psycopg2.OperationalError as e:
        logger.error(f"无法连接到数据库: {e}")
        raise

# ============================================================================
# ★★★ 核心修复：异步数据库操作包装器 ★★★
# 将同步的 psycopg2 操作放入线程池运行，防止阻塞 Telegram 的异步事件循环
# ============================================================================
async def execute_db(query, params=None, fetch_one=False, fetch_all=False, commit=False):
    def _run():
        if db_pool is None:
            raise RuntimeError("数据库连接池尚未初始化。")
        conn = None
        res = None
        try:
            conn = db_pool.getconn()
            with conn.cursor() as cursor:
                cursor.execute(query, params)

                if fetch_one:
                    res = cursor.fetchone()
                elif fetch_all:
                    res = cursor.fetchall()

                if commit:
                    conn.commit()
            return res
        except Exception as e:
            logger.error(f"DB Error: {e}")
            if conn: conn.rollback()
            raise e
        finally:
            if conn: db_pool.putconn(conn)

    return await asyncio.to_thread(_run)

# --- 数据库初始化函数 ---
def setup_database():
    if db_pool is None:
        raise RuntimeError("数据库连接池尚未初始化。")
    conn = None
    try:
        conn = db_pool.getconn()
        cursor = conn.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS files (
                share_id TEXT PRIMARY KEY, message_id TEXT NOT NULL,
                uploader_id BIGINT NOT NULL, timestamp TIMESTAMPTZ DEFAULT NOW()
            )
        ''')
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS ad_slots (
                slot VARCHAR(32) PRIMARY KEY,
                enabled BOOLEAN NOT NULL DEFAULT FALSE,
                ad_text TEXT NOT NULL DEFAULT '',
                ad_text_html TEXT NOT NULL DEFAULT '',
                button_text VARCHAR(64) NOT NULL DEFAULT '查看详情',
                button_url TEXT NOT NULL DEFAULT '',
                updated_by BIGINT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        ''')
        cursor.execute("ALTER TABLE ad_slots ADD COLUMN IF NOT EXISTS buttons JSONB NOT NULL DEFAULT '[]'::jsonb")
        cursor.execute("CREATE TABLE IF NOT EXISTS ad_popups (id TEXT PRIMARY KEY, body TEXT NOT NULL)")
        cursor.execute("SELECT 1 FROM information_schema.columns WHERE table_name='ad_slots' AND column_name='ad_text_html'")
        if cursor.fetchone() is None:
            cursor.execute("ALTER TABLE ad_slots ADD COLUMN ad_text_html TEXT NOT NULL DEFAULT ''")
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS bot_users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                full_name TEXT,
                is_blocked BOOLEAN NOT NULL DEFAULT FALSE,
                first_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        ''')
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS broadcasts (
                id BIGSERIAL PRIMARY KEY,
                admin_id BIGINT NOT NULL,
                source_chat_id BIGINT NOT NULL,
                source_message_id BIGINT NOT NULL,
                total_count INTEGER NOT NULL DEFAULT 0,
                success_count INTEGER NOT NULL DEFAULT 0,
                blocked_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                status VARCHAR(20) NOT NULL DEFAULT 'running',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                finished_at TIMESTAMPTZ
            )
        ''')
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS bot_settings (
                setting_key VARCHAR(64) PRIMARY KEY,
                setting_value TEXT NOT NULL,
                updated_by BIGINT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        ''')
        cursor.execute(
            '''
            INSERT INTO bot_settings (setting_key, setting_value)
            VALUES (%s, 'false')
            ON CONFLICT (setting_key) DO NOTHING
            ''',
            (MEMBERSHIP_SETTING_KEY,),
        )
        cursor.execute(
            "INSERT INTO bot_settings (setting_key, setting_value) VALUES (%s, 'false') "
            "ON CONFLICT (setting_key) DO NOTHING",
            (CONTENT_PROTECTION_SETTING_KEY,),
        )
        cursor.execute(
            "INSERT INTO bot_settings (setting_key, setting_value) VALUES (%s, '3600') "
            "ON CONFLICT (setting_key) DO NOTHING",
            (RESOURCE_TTL_SETTING_KEY,),
        )
        cursor.execute(
            "INSERT INTO bot_settings (setting_key, setting_value) VALUES (%s, 'true') "
            "ON CONFLICT (setting_key) DO NOTHING",
            (SEND_ALL_AT_ONCE_SETTING_KEY,),
        )
        cursor.execute('''
            INSERT INTO bot_users (user_id)
            SELECT DISTINCT uploader_id FROM files
            ON CONFLICT (user_id) DO NOTHING
        ''')
        for slot in AD_SLOTS:
            cursor.execute(
                "INSERT INTO ad_slots (slot) VALUES (%s) ON CONFLICT (slot) DO NOTHING",
                (slot,)
            )
        # 检查并添加字段
        cursor.execute("ALTER TABLE ad_slots ADD COLUMN IF NOT EXISTS buttons JSONB NOT NULL DEFAULT '[]'::jsonb")
        cursor.execute("CREATE TABLE IF NOT EXISTS ad_popups (id TEXT PRIMARY KEY, body TEXT NOT NULL)")
        cursor.execute("SELECT 1 FROM information_schema.columns WHERE table_name='files' AND column_name='file_caption'")
        if cursor.fetchone() is None:
            cursor.execute("ALTER TABLE files ADD COLUMN file_caption TEXT DEFAULT '未命名文件'")
        
        cursor.execute("ALTER TABLE ad_slots ADD COLUMN IF NOT EXISTS buttons JSONB NOT NULL DEFAULT '[]'::jsonb")
        cursor.execute("CREATE TABLE IF NOT EXISTS ad_popups (id TEXT PRIMARY KEY, body TEXT NOT NULL)")
        cursor.execute("SELECT 1 FROM information_schema.columns WHERE table_name='files' AND column_name='file_type'")
        if cursor.fetchone() is None:
            cursor.execute("ALTER TABLE files ADD COLUMN file_type VARCHAR(50) DEFAULT '文件'")
            
        cursor.execute("SELECT 1 FROM pg_class WHERE relname = 'idx_uploader_id'")
        if cursor.fetchone() is None:
            cursor.execute("CREATE INDEX idx_uploader_id ON files(uploader_id)")
            
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS resource_keywords (
                keyword TEXT PRIMARY KEY,
                share_id TEXT NOT NULL REFERENCES files(share_id) ON DELETE CASCADE
            )
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_keyword_share ON resource_keywords(share_id)")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS pending_link_deletions (
                chat_id BIGINT NOT NULL, message_id BIGINT NOT NULL,
                delete_at TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '5 minutes',
                PRIMARY KEY (chat_id, message_id)
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS share_visits (
                id BIGSERIAL PRIMARY KEY,
                share_id TEXT NOT NULL,
                user_id BIGINT NOT NULL,
                username TEXT,
                full_name TEXT,
                visited_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_share_visits_visited_at ON share_visits(visited_at DESC)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_share_visits_share_visited ON share_visits(share_id, visited_at DESC)")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS live_analytics_dashboards (
                chat_id BIGINT PRIMARY KEY,
                message_id BIGINT NOT NULL,
                active BOOLEAN NOT NULL DEFAULT TRUE,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS user_favorites (
                user_id BIGINT NOT NULL,
                share_id TEXT NOT NULL REFERENCES files(share_id) ON DELETE CASCADE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (user_id, share_id)
            )
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_user_favorites_user_created ON user_favorites(user_id, created_at DESC)")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS share_likes (
                user_id BIGINT NOT NULL,
                share_id TEXT NOT NULL REFERENCES files(share_id) ON DELETE CASCADE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (user_id, share_id)
            )
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_share_likes_share ON share_likes(share_id)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_bot_users_first_seen ON bot_users(first_seen)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_timestamp ON files(timestamp DESC)")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS admin_whitelist (
                user_id BIGINT PRIMARY KEY,
                added_by BIGINT,
                added_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        cursor.execute("SELECT user_id FROM admin_whitelist")
        DYNAMIC_ADMIN_IDS.clear()
        DYNAMIC_ADMIN_IDS.update(int(row[0]) for row in cursor.fetchall())
        conn.commit()
        cursor.close()
        logger.info("数据库表结构检查完毕。")
    except Exception as e:
        logger.error(f"数据库初始化失败: {e}")
        if conn: conn.rollback()
        raise
    finally:
        if conn: db_pool.putconn(conn)


def is_admin(user_id: Optional[int]) -> bool:
    return bool(user_id and (user_id in ADMIN_IDS or user_id in DYNAMIC_ADMIN_IDS))


def is_valid_ad_url(value: str) -> bool:
    try:
        parsed = urlparse(value)
        return parsed.scheme in {"http", "https", "tg"} and bool(parsed.netloc or parsed.scheme == "tg")
    except ValueError:
        return False


def parse_ad_buttons(value):
    if value.lower() == "none":
        return []
    rows = []
    for line_number, line in enumerate(value.splitlines(), 1):
        if not line.strip():
            continue
        row = []
        raw_items = [part.strip() for part in re.split(r"\s*(?:&&|\|)\s*", line.strip()) if part.strip()]
        for item in raw_items:
            parts = item.split(" - ", 1)
            if len(parts) != 2:
                match = re.match(r"^(.*?)\s*-\s*((?:https?://|tg://|t\.me/|telegram\.me/|popup:).+)$", item)
                if not match:
                    raise ValueError(f"第 {line_number} 行格式错误，请使用：按钮文字 - 链接")
                parts = [match.group(1), match.group(2)]
            label, target = (part.strip() for part in parts)
            style = None
            colors = {"红色": "danger", "绿色": "success", "蓝色": "primary", "默认": None}
            if label.startswith("[") and "]" in label:
                color, remaining = label[1:].split("]", 1)
                if color in colors:
                    style = colors[color]
                    label = remaining.strip()
                elif color.endswith("色"):
                    raise ValueError("按钮颜色只支持 [红色]、[绿色]、[蓝色] 或 [默认]。")
            if not label or len(label) > 32:
                raise ValueError("按钮文字必须为 1–32 个字符。")
            if target.startswith("popup:"):
                body = target[6:].strip()
                if not body or len(body.encode('utf-16-le')) // 2 > 200:
                    raise ValueError("弹窗文字必须为 1–200 个字符（表情可能占两个字符）。")
                row.append({"text": label, "popup": body})
            else:
                if target.startswith(("t.me/", "telegram.me/")):
                    target = "https://" + target
                if len(target) > 500 or not is_valid_ad_url(target):
                    raise ValueError("按钮链接无效，请使用 https://、http://、tg:// 或 t.me/ 链接。")
                row.append({"text": label, "url": target})
            if style:
                row[-1]["style"] = style
        if len(row) > 8:
            raise ValueError("每行最多设置 8 个按钮。")
        rows.append(row)
    if not rows or sum(map(len, rows)) > 40 or len(rows) > 20:
        raise ValueError("请设置 1–40 个按钮，最多 20 行；发送 none 清空按钮。")
    return rows


def ad_button_rows(ad):
    if not ad:
        return []
    rows = ad[4] if len(ad) > 4 else []
    if rows:
        return [[InlineKeyboardButton(
            button["text"],
            style=button.get("style"),
            **({"url": button["url"]} if "url" in button else {
                "callback_data": "adpopup:" + hashlib.sha256(button["popup"].encode()).hexdigest()[:32]
            })
        ) for button in row] for row in rows]
    if ad[2]:
        return [[InlineKeyboardButton(ad[1] or "查看详情", url=ad[2])]]
    return []


BUTTON_COLORS = {"danger": "🔴 红色", "success": "🟢 绿色", "primary": "🔵 蓝色", "default": "⚪ 默认"}


async def show_button_colors(update, context, slot, notice=""):
    original, label, url = await execute_db(
        "SELECT buttons, button_text, button_url FROM ad_slots WHERE slot = %s", (slot,), fetch_one=True)
    rows = original or ([[{"text": label or "查看详情", "url": url}]] if url else [])
    token = secrets.token_hex(4)
    context.user_data["ad_colors"] = dict(token=token, slot=slot, original=original, label=label, url=url, rows=rows)
    keyboard = []
    if rows:
        keyboard.append([InlineKeyboardButton("🎨 全部按钮统一颜色", callback_data=f"ad:color_pick:{slot}:{token}:all")])
        for i, row in enumerate(rows):
            for j, button in enumerate(row):
                color = BUTTON_COLORS.get(button.get("style"), BUTTON_COLORS["default"])
                keyboard.append([InlineKeyboardButton(
                    f"第{i + 1}行·{j + 1} {button['text']}（{color}）",
                    callback_data=f"ad:color_pick:{slot}:{token}:{i},{j}", style=button.get("style"))])
    keyboard.append([InlineKeyboardButton("‹ 返回广告位", callback_data=f"ad:slot:{slot}")])
    text = notice + ("🎨 点选要修改的按钮，再选择颜色。" if rows else "还没有按钮，请先设置按钮文字和链接。")
    await update.callback_query.edit_message_text(text, reply_markup=InlineKeyboardMarkup(keyboard))


async def handle_button_colors(update, context, slot, action, parts):
    query = update.callback_query
    if update.effective_chat.type != ChatType.PRIVATE:
        return
    context.user_data.pop("ad_edit", None)
    if action == "colors":
        await show_button_colors(update, context, slot)
        return
    state = context.user_data.get("ad_colors")
    if len(parts) < 5 or not state or state["slot"] != slot or state["token"] != parts[3]:
        await show_button_colors(update, context, slot, "设置页面已更新，请重新选择。\n\n")
        return
    target = parts[4]
    rows = json.loads(json.dumps(state["rows"]))
    if target == "all":
        selected = [button for row in rows for button in row]
        title = "全部按钮"
    else:
        try:
            i, j = map(int, target.split(","))
            if i < 0 or j < 0:
                return
            selected = [rows[i][j]]
            title = selected[0]["text"]
        except (ValueError, IndexError):
            return
    if action == "color_pick":
        keyboard = [[InlineKeyboardButton(name,
            callback_data=f"ad:color_save:{slot}:{state['token']}:{target}:{color}",
            style=None if color == "default" else color)
            for color, name in list(BUTTON_COLORS.items())[n:n + 2]] for n in (0, 2)]
        keyboard.append([InlineKeyboardButton("‹ 返回按钮列表", callback_data=f"ad:colors:{slot}")])
        await query.edit_message_text(f"为「{title}」选择颜色，点击后自动保存：", reply_markup=InlineKeyboardMarkup(keyboard))
        return
    if len(parts) != 6 or parts[5] not in BUTTON_COLORS:
        return
    color = parts[5]
    for button in selected:
        if color == "default":
            button.pop("style", None)
        else:
            button["style"] = color
    saved = await execute_db(
        "UPDATE ad_slots SET buttons = %s::jsonb, updated_by = %s, updated_at = NOW() "
        "WHERE slot = %s AND buttons = %s::jsonb "
        "AND button_text IS NOT DISTINCT FROM %s AND button_url IS NOT DISTINCT FROM %s RETURNING slot",
        (json.dumps(rows, ensure_ascii=False), query.from_user.id, slot,
         json.dumps(state["original"], ensure_ascii=False), state["label"], state["url"]), fetch_one=True, commit=True)
    notice = "✅ 颜色已保存。\n\n" if saved else "按钮内容刚刚发生变化，请重新选择。\n\n"
    if saved:
        invalidate_ad_cache(slot)
    await show_button_colors(update, context, slot, notice)


async def _get_setting_value(key: str) -> Optional[str]:
    now = time.monotonic()
    if db_pool is not None:
        cached = _settings_cache.get(key)
        if cached and now - cached[0] < SETTINGS_CACHE_TTL_SECONDS:
            return cached[1]
    row = await execute_db(
        "SELECT setting_value FROM bot_settings WHERE setting_key = %s",
        (key,),
        fetch_one=True,
    )
    value = str(row[0]) if row and row[0] is not None else None
    if db_pool is not None:
        _settings_cache[key] = (now, value)
    return value


async def get_ad(slot: str) -> Optional[Tuple[str, str, str, bool]]:
    now = time.monotonic()
    if db_pool is not None:
        cached = _ad_cache.get(slot)
        if cached and now - cached[0] < AD_CACHE_TTL_SECONDS:
            return cached[1]
    result = await execute_db(
        '''
        SELECT COALESCE(NULLIF(ad_text_html, ''), ad_text), button_text, button_url,
               ad_text_html <> '', buttons
        FROM ad_slots
        WHERE slot = %s AND enabled = TRUE
          AND (BTRIM(ad_text_html) <> '' OR BTRIM(ad_text) <> '' OR BTRIM(button_url) <> '' OR buttons <> '[]'::jsonb)
        ''',
        (slot,),
        fetch_one=True,
    )
    if db_pool is not None:
        _ad_cache[slot] = (now, result)
    return result


def format_ad_html(ad: Optional[Tuple[str, str, str, bool]], include_link: bool = True) -> str:
    if not ad:
        return ""
    ad_text, button_text, button_url, text_is_html = ad[:4]
    parts = []
    if ad_text:
        parts.append(ad_text if text_is_html else html.escape(ad_text))
    if button_url and include_link:
        label = html.escape(button_text or "查看详情")
        parts.append(f'<a href="{html.escape(button_url, quote=True)}">🔗 {label}</a>')
    if not parts:
        return ""
    return "\n\n" + "\n".join(parts)


async def ignore_channel_sync(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """频道自动同步到讨论群的帖子不参与机器人交互。"""
    message = update.effective_message
    if message and message.is_automatic_forward:
        raise ApplicationHandlerStop


async def track_user(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """记录与机器人发生过交互的用户，供管理员全员广播使用。"""
    user = update.effective_user
    if not user or user.is_bot:
        return
    now = time.monotonic()
    cached = _tracked_users_cache.get(user.id)
    if (
        cached
        and now - cached[0] < TRACK_USER_CACHE_TTL_SECONDS
        and cached[1] == user.username
        and cached[2] == user.full_name
    ):
        return
    row = await execute_db(
        '''
        INSERT INTO bot_users (user_id, username, full_name)
        VALUES (%s, %s, %s)
        ON CONFLICT (user_id) DO UPDATE SET
            username = EXCLUDED.username,
            full_name = EXCLUDED.full_name,
            is_blocked = FALSE,
            last_seen = NOW()
        WHERE bot_users.last_seen < NOW() - INTERVAL '1 hour'
           OR bot_users.username IS DISTINCT FROM EXCLUDED.username
           OR bot_users.full_name IS DISTINCT FROM EXCLUDED.full_name
           OR bot_users.is_blocked = TRUE
        RETURNING (xmax = 0)
        ''',
        (user.id, user.username, user.full_name),
        fetch_one=True,
        commit=True,
    )
    if len(_tracked_users_cache) >= TRACK_USER_CACHE_MAX_SIZE:
        _tracked_users_cache.clear()
    _tracked_users_cache[user.id] = (now, user.username, user.full_name)
    if row and row[0]:
        schedule_live_dashboard_refresh(context)


async def get_resource_ttl() -> int:
    value = await _get_setting_value(RESOURCE_TTL_SETTING_KEY)
    value = value if value is not None else "3600"
    return int(value) if value in {str(v) for v in RESOURCE_TTL_OPTIONS} else 3600


async def is_send_all_at_once() -> bool:
    value = await _get_setting_value(SEND_ALL_AT_ONCE_SETTING_KEY)
    return bool(value and value.lower() == "true")


async def schedule_resource_deletion(bot, chat_id, message_ids, seconds):
    if not seconds or not message_ids:
        return
    try:
        await execute_db(
            "INSERT INTO pending_link_deletions (chat_id, message_id, delete_at) "
            "SELECT %s, id, NOW() + %s * INTERVAL '1 second' FROM unnest(%s::bigint[]) AS id "
            "ON CONFLICT (chat_id, message_id) DO NOTHING",
            (chat_id, seconds, message_ids), commit=True,
        )
    except Exception:
        # 保存任务失败时立即收回，避免留下不会自动删除的资源。
        await bot.delete_messages(chat_id=chat_id, message_ids=message_ids)
        raise


async def is_content_protected() -> bool:
    """读取防转发开关（带 30 秒内存缓存，管理员修改时立即失效）。"""
    value = await _get_setting_value(CONTENT_PROTECTION_SETTING_KEY)
    return bool(value and value.lower() == "true")


async def is_membership_required() -> bool:
    value = await _get_setting_value(MEMBERSHIP_SETTING_KEY)
    return bool(value and value.lower() == "true")


def membership_configured() -> bool:
    return bool(REQUIRED_GROUP_ID and GROUP_INVITE_LINK)


async def membership_enforced() -> bool:
    enabled = await is_membership_required()
    if enabled and not membership_configured():
        logger.error("入群验证已开启，但缺少 REQUIRED_GROUP_ID 或 GROUP_INVITE_LINK；本次跳过验证。")
        return False
    return enabled

# --- 检查用户是否在指定群组 ---
async def is_user_in_group(user_id: int, context: ContextTypes.DEFAULT_TYPE) -> bool:
    if is_admin(user_id):
        return True
    now = time.monotonic()
    if db_pool is not None:
        cached_at = _membership_cache.get(user_id)
        if cached_at and now - cached_at < MEMBERSHIP_CACHE_TTL_SECONDS:
            return True
    try:
        member = await context.bot.get_chat_member(chat_id=REQUIRED_GROUP_ID, user_id=user_id)
        in_group = member.status not in [ChatMemberStatus.LEFT, ChatMemberStatus.BANNED]
        if in_group and db_pool is not None:
            if len(_membership_cache) >= TRACK_USER_CACHE_MAX_SIZE:
                _membership_cache.clear()
            _membership_cache[user_id] = now
        return in_group
    except Exception as e:
        logger.error(f"无法检查用户 {user_id} 的成员资格: {e}")
        return False


async def send_membership_prompt(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    target_share_id: Optional[str] = None,
) -> None:
    if update.callback_query:
        try:
            await update.callback_query.answer("⚠️ 请先加入官方群组。", show_alert=True)
        except BadRequest:
            pass
        return

    bot_username = context.bot_data.get('bot_username', '')
    retry_url = f"https://t.me/{bot_username}"
    if target_share_id:
        retry_url += f"?start={target_share_id}"
    external_bot_link = "https://t.me/kuai?start=a_3MM8X59"
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("🚀 启动机器人", url=external_bot_link)],
        [InlineKeyboardButton("👉 点击这里加入群组", url=GROUP_INVITE_LINK)],
        [InlineKeyboardButton("✅ 我已加入，重新验证", url=retry_url)],
    ])
    await update.effective_message.reply_text(
        "⚠️ <b>访问受限</b>\n\n"
        "请先启动指定机器人并加入官方群组，完成后点击“我已加入，重新验证”。",
        reply_markup=keyboard,
        parse_mode="HTML",
        disable_web_page_preview=True,
        protect_content=await is_content_protected(),
    )

# --- 群组验证装饰器 ---
def require_group_membership(func):
    @functools.wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        # 私聊功能才需要入群验证，群消息不能触发关注提示。
        if not update.effective_chat or update.effective_chat.type != ChatType.PRIVATE:
            return await func(update, context, *args, **kwargs)
        if not update.effective_user:
            return
        user_id = update.effective_user.id
        if is_admin(user_id):
            return await func(update, context, *args, **kwargs)
        if not await membership_enforced():
            return await func(update, context, *args, **kwargs)
        if await is_user_in_group(user_id, context):
            return await func(update, context, *args, **kwargs)
        await send_membership_prompt(update, context)
        return None
    return wrapper

# --- 分页键盘生成 ---
def create_pagination_keyboard(current_page: int, total_pages: int, callback_prefix: str, share_id: Optional[str] = None) -> List[List[InlineKeyboardButton]]:
    keyboard = []
    if total_pages > 1:
        page_buttons = []
        start_page = max(1, current_page - 2)
        end_page = min(total_pages, start_page + 4)
        start_page = max(1, end_page - 4)
        for p in range(start_page, end_page + 1):
            text = f"· {p} ·" if p == current_page else str(p)
            callback_data = "noop" if p == current_page else f"{callback_prefix}:{p}"
            if share_id:
                callback_data += f":{share_id}"
            page_buttons.append(InlineKeyboardButton(text, callback_data=callback_data))
        keyboard.append(page_buttons)
    
    nav_row, ends_row = [], []
    if current_page > 1:
        prev_callback = f"{callback_prefix}:{current_page - 1}"
        first_callback = f"{callback_prefix}:1"
        if share_id:
            prev_callback += f":{share_id}"
            first_callback += f":{share_id}"
        nav_row.insert(0, InlineKeyboardButton("‹ 上一页", callback_data=prev_callback))
        ends_row.insert(0, InlineKeyboardButton("« 首页", callback_data=first_callback))
    if current_page < total_pages:
        next_callback = f"{callback_prefix}:{current_page + 1}"
        last_callback = f"{callback_prefix}:{total_pages}"
        if share_id:
            next_callback += f":{share_id}"
            last_callback += f":{share_id}"
        nav_row.append(InlineKeyboardButton("下一页 ›", callback_data=next_callback))
        ends_row.append(InlineKeyboardButton("末页 »", callback_data=last_callback))
    
    if nav_row: keyboard.append(nav_row)
    if ends_row: keyboard.append(ends_row)
    return keyboard

# --- 主键盘与资源交互面板 ---
def build_main_reply_keyboard(user_id: Optional[int] = None) -> ReplyKeyboardMarkup:
    rows = [
        [
            KeyboardButton(text=MENU_RECOMMEND_TEXT, style="danger"),
            KeyboardButton(text=MENU_SEARCH_TEXT, style="danger"),
        ],
        [
            KeyboardButton(text=MENU_FAVORITES_TEXT, style="danger"),
            KeyboardButton(text=MENU_HISTORY_TEXT, style="danger"),
        ],
    ]
    return ReplyKeyboardMarkup(
        rows,
        resize_keyboard=True,
        one_time_keyboard=False,
        input_field_placeholder="请发送口令...",
    )


def build_two_column_resource_rows(
    items: List[Tuple[str, str]],
    bot_username: str,
) -> List[List[InlineKeyboardButton]]:
    rows: List[List[InlineKeyboardButton]] = []
    for idx in range(0, len(items), 2):
        pair = items[idx : idx + 2]
        row = []
        for share_id, title in pair:
            label = _truncate_caption(title, 14)
            url = f"https://t.me/{bot_username}?start={share_id}"
            row.append(InlineKeyboardButton(label, url=url))
        rows.append(row)
    return rows


def build_resource_control_panel(
    share_id: str,
    title: str,
    total_files: int,
    bot_username: str,
    resource_ttl: int,
    is_favorited: bool,
    like_count: int,
    pagination_rows: Optional[List[List[InlineKeyboardButton]]] = None,
    page: int = 1,
    total_pages: int = 1,
    send_all: bool = True,
) -> Tuple[str, InlineKeyboardMarkup]:
    safe_title = html.escape(_truncate_caption(title, 28))
    header = f"☁️ 口令 <b>{safe_title}</b> 共 {total_files} 个媒体"
    if not send_all and total_pages > 1:
        header += f" · 第 {page}/{total_pages} 页"
    if resource_ttl and resource_ttl in RESOURCE_TTL_OPTIONS:
        notice = f"⏰ 当前媒体阅后即焚（{RESOURCE_TTL_OPTIONS[resource_ttl]}后自动清理），请及时查看或加入收藏~"
    else:
        notice = "⏰ 当前媒体阅后即焚，请及时查看或加入收藏~"
    text = f"{header}\n\n<blockquote>{notice}</blockquote>"

    share_url = f"https://t.me/{bot_username}?start={share_id}"
    forward_url = f"https://t.me/share/url?url={quote(share_url, safe='')}&text={quote(_truncate_caption(title, 28), safe='')}"
    fav_label = "✅ 已收藏" if is_favorited else "⭐ 加入收藏"

    keyboard: List[List[InlineKeyboardButton]] = []
    if pagination_rows:
        keyboard.extend(pagination_rows)
    keyboard.append([
        InlineKeyboardButton(fav_label, callback_data=f"fav:{share_id}"),
        InlineKeyboardButton("👁 再次查看", url=share_url),
    ])
    keyboard.append([
        InlineKeyboardButton("❌ 关闭", callback_data="close_panel"),
        InlineKeyboardButton(f"❤️ {like_count}", callback_data=f"like:{share_id}"),
        InlineKeyboardButton("📤 分享", url=forward_url),
    ])
    return text, InlineKeyboardMarkup(keyboard)


RECOMMEND_TAB_META = {
    "hot": ("• <b>热搜</b>\n\n精心整理的全网最受关注的热点事件，让你不错过每一场好戏。"),
    "latest": ("• <b>最新</b>\n\n最新收录的精选资源，第一时间抢先看。"),
    "random": ("• <b>随机看</b>\n\n随机为你挑选热门资源，发现意外惊喜。"),
}


def build_recommend_panel(
    tab: str,
    items: List[Tuple[str, str]],
    bot_username: str,
    extra_rows: Optional[List[List[InlineKeyboardButton]]] = None,
) -> Tuple[str, InlineKeyboardMarkup]:
    active_tab = tab if tab in RECOMMEND_TAB_META else "hot"
    text = RECOMMEND_TAB_META[active_tab]
    if not items:
        text += "\n\n📭 暂无可推荐的资源。"

    tab_row = [
        InlineKeyboardButton(
            "🔥 热搜榜 ·" if active_tab == "hot" else "🔥 热搜榜",
            callback_data="rec:hot",
            style="danger",
        ),
        InlineKeyboardButton(
            "🆕 最新 ·" if active_tab == "latest" else "🆕 最新",
            callback_data="rec:latest",
            style="success",
        ),
        InlineKeyboardButton(
            "🎲 随机看 ·" if active_tab == "random" else "🎲 随机看",
            callback_data="rec:random",
            style="primary",
        ),
    ]
    keyboard: List[List[InlineKeyboardButton]] = [tab_row]
    keyboard.extend(build_two_column_resource_rows(items, bot_username))
    if extra_rows:
        keyboard.extend(extra_rows)
    return text, InlineKeyboardMarkup(keyboard)


def resolve_resource_title(
    keyword: Optional[str],
    file_caption: Optional[str],
    share_id: str,
) -> str:
    if keyword and keyword.strip():
        return keyword.strip()
    if file_caption:
        cleaned = file_caption.strip()
        if cleaned and not cleaned.startswith("批量上传"):
            return cleaned
    return f"资源 {share_id[:6]}"


async def fetch_random_share_id() -> Optional[str]:
    row = await execute_db(
        """
        SELECT f.share_id
        FROM files f
        WHERE EXISTS (SELECT 1 FROM resource_keywords rk WHERE rk.share_id = f.share_id)
        ORDER BY RANDOM()
        LIMIT 1
        """,
        fetch_one=True,
    )
    if row:
        return row[0]
    fallback = await execute_db(
        "SELECT share_id FROM files ORDER BY RANDOM() LIMIT 1",
        fetch_one=True,
    )
    return fallback[0] if fallback else None


async def get_share_panel_meta(
    share_id: str,
    user_id: Optional[int],
    fallback_caption: str,
) -> Tuple[str, bool, int]:
    row = await execute_db(
        """
        SELECT
            (SELECT rk.keyword FROM resource_keywords rk WHERE rk.share_id = %s ORDER BY rk.keyword LIMIT 1),
            CASE WHEN %s IS NOT NULL THEN EXISTS(
                SELECT 1 FROM user_favorites WHERE user_id = %s AND share_id = %s
            ) ELSE FALSE END,
            (SELECT COUNT(*) FROM share_likes WHERE share_id = %s)
        """,
        (share_id, user_id, user_id, share_id, share_id),
        fetch_one=True,
    )
    keyword = row[0] if row else None
    is_favorited = bool(row[1]) if row else False
    like_count = int(row[2]) if row else 0
    title = resolve_resource_title(keyword, fallback_caption, share_id)
    return title, is_favorited, like_count


async def fetch_recommend_items(tab: str, limit: int = 10) -> List[Tuple[str, str]]:
    if tab == "latest":
        rows = await execute_db(
            """
            SELECT f.share_id,
                   (SELECT rk.keyword FROM resource_keywords rk WHERE rk.share_id = f.share_id ORDER BY rk.keyword LIMIT 1),
                   f.file_caption
            FROM files f
            WHERE EXISTS (SELECT 1 FROM resource_keywords rk WHERE rk.share_id = f.share_id)
            ORDER BY f.timestamp DESC
            LIMIT %s
            """,
            (limit,),
            fetch_all=True,
        )
    elif tab == "random":
        rows = await execute_db(
            """
            SELECT f.share_id,
                   (SELECT rk.keyword FROM resource_keywords rk WHERE rk.share_id = f.share_id ORDER BY rk.keyword LIMIT 1),
                   f.file_caption
            FROM files f
            WHERE EXISTS (SELECT 1 FROM resource_keywords rk WHERE rk.share_id = f.share_id)
            ORDER BY RANDOM()
            LIMIT %s
            """,
            (limit,),
            fetch_all=True,
        )
    else:
        rows = await execute_db(
            """
            SELECT f.share_id,
                   (SELECT rk.keyword FROM resource_keywords rk WHERE rk.share_id = f.share_id ORDER BY rk.keyword LIMIT 1),
                   f.file_caption
            FROM files f
            LEFT JOIN (
                SELECT share_id, COUNT(*) AS cnt
                FROM share_visits
                WHERE visited_at >= NOW() - INTERVAL '7 days'
                GROUP BY share_id
            ) v ON v.share_id = f.share_id
            WHERE EXISTS (SELECT 1 FROM resource_keywords rk WHERE rk.share_id = f.share_id)
            ORDER BY COALESCE(v.cnt, 0) DESC, f.timestamp DESC
            LIMIT %s
            """,
            (limit,),
            fetch_all=True,
        )
    return [(r[0], resolve_resource_title(r[1], r[2], r[0])) for r in (rows or [])]


async def show_recommend_panel(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    tab: str = "hot",
) -> None:
    bot_username = context.bot_data.get("bot_username", "")
    items = await fetch_recommend_items(tab, limit=10)
    home_ad = await get_ad("home")
    extra_rows = ad_button_rows(home_ad)
    text, markup = build_recommend_panel(tab, items, bot_username, extra_rows=extra_rows)
    if update.callback_query:
        try:
            await update.callback_query.edit_message_text(
                text,
                parse_mode="HTML",
                reply_markup=markup,
                disable_web_page_preview=True,
            )
        except BadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                raise
    else:
        await update.effective_message.reply_text(
            text,
            parse_mode="HTML",
            reply_markup=markup,
            disable_web_page_preview=True,
            protect_content=await is_content_protected(),
        )


async def show_favorites_panel(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    page: int = 1,
) -> None:
    user = update.effective_user
    if not user:
        return
    bot_username = context.bot_data.get("bot_username", "")
    per_page = 10
    total_row = await execute_db(
        "SELECT COUNT(*) FROM user_favorites uf JOIN files f ON f.share_id = uf.share_id WHERE uf.user_id = %s",
        (user.id,),
        fetch_one=True,
    )
    total = int(total_row[0]) if total_row else 0
    if total == 0:
        text = "⭐ <b>我的收藏</b>\n\n📭 你还没有收藏任何资源，打开资源后点击「⭐ 加入收藏」即可保存。"
        if update.callback_query:
            await update.callback_query.edit_message_text(text, parse_mode="HTML")
        else:
            await update.effective_message.reply_text(text, parse_mode="HTML", protect_content=await is_content_protected())
        return
    total_pages = (total + per_page - 1) // per_page
    page = max(1, min(page, total_pages))
    offset = (page - 1) * per_page
    rows = await execute_db(
        """
        SELECT f.share_id,
               (SELECT rk.keyword FROM resource_keywords rk WHERE rk.share_id = f.share_id ORDER BY rk.keyword LIMIT 1),
               f.file_caption
        FROM user_favorites uf
        JOIN files f ON f.share_id = uf.share_id
        WHERE uf.user_id = %s
        ORDER BY uf.created_at DESC
        LIMIT %s OFFSET %s
        """,
        (user.id, per_page, offset),
        fetch_all=True,
    )
    items = [(r[0], resolve_resource_title(r[1], r[2], r[0])) for r in (rows or [])]
    keyboard = build_two_column_resource_rows(items, bot_username)
    if total_pages > 1:
        keyboard.extend(create_pagination_keyboard(page, total_pages, "favpage"))
    text = f"⭐ <b>我的收藏</b>（共 {total} 个 · 第 {page}/{total_pages} 页）"
    markup = InlineKeyboardMarkup(keyboard)
    if update.callback_query:
        await update.callback_query.edit_message_text(text, parse_mode="HTML", reply_markup=markup)
    else:
        await update.effective_message.reply_text(text, parse_mode="HTML", reply_markup=markup, protect_content=await is_content_protected())


async def show_history_panel(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    page: int = 1,
) -> None:
    user = update.effective_user
    if not user:
        return
    bot_username = context.bot_data.get("bot_username", "")
    per_page = 10
    total_row = await execute_db(
        "SELECT COUNT(DISTINCT v.share_id) FROM share_visits v JOIN files f ON f.share_id = v.share_id WHERE v.user_id = %s",
        (user.id,),
        fetch_one=True,
    )
    total = int(total_row[0]) if total_row else 0
    if total == 0:
        text = "📺 <b>最近看过</b>\n\n📭 你还没有浏览记录，去「⌘ 推荐」逛逛吧~"
        if update.callback_query:
            await update.callback_query.edit_message_text(text, parse_mode="HTML")
        else:
            await update.effective_message.reply_text(text, parse_mode="HTML", protect_content=await is_content_protected())
        return
    total_pages = (total + per_page - 1) // per_page
    page = max(1, min(page, total_pages))
    offset = (page - 1) * per_page
    rows = await execute_db(
        """
        SELECT f.share_id,
               (SELECT rk.keyword FROM resource_keywords rk WHERE rk.share_id = f.share_id ORDER BY rk.keyword LIMIT 1),
               f.file_caption,
               MAX(v.visited_at) AS last_at
        FROM share_visits v
        JOIN files f ON f.share_id = v.share_id
        WHERE v.user_id = %s
        GROUP BY f.share_id, f.file_caption
        ORDER BY last_at DESC
        LIMIT %s OFFSET %s
        """,
        (user.id, per_page, offset),
        fetch_all=True,
    )
    items = [(r[0], resolve_resource_title(r[1], r[2], r[0])) for r in (rows or [])]
    keyboard = build_two_column_resource_rows(items, bot_username)
    if total_pages > 1:
        keyboard.extend(create_pagination_keyboard(page, total_pages, "histpage"))
    text = f"📺 <b>最近看过</b>（共 {total} 个 · 第 {page}/{total_pages} 页）"
    markup = InlineKeyboardMarkup(keyboard)
    if update.callback_query:
        await update.callback_query.edit_message_text(text, parse_mode="HTML", reply_markup=markup)
    else:
        await update.effective_message.reply_text(text, parse_mode="HTML", reply_markup=markup, protect_content=await is_content_protected())


async def show_search_results(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    query_text: str,
) -> None:
    keyword = normalize_keyword(query_text)
    if not keyword:
        await update.effective_message.reply_text(
            "🔍 <b>搜索资源</b>\n\n请发送口令或关键词进行搜索~",
            parse_mode="HTML",
            protect_content=await is_content_protected(),
        )
        return
    bot_username = context.bot_data.get("bot_username", "")
    like_pattern = f"%{keyword}%"
    rows = await execute_db(
        """
        SELECT DISTINCT ON (f.share_id) f.share_id,
               rk.keyword,
               f.file_caption,
               CASE WHEN LOWER(COALESCE(rk.keyword, '')) = LOWER(%s) THEN 0 ELSE 1 END AS exact_rank,
               f.timestamp
        FROM files f
        LEFT JOIN resource_keywords rk ON rk.share_id = f.share_id
        WHERE rk.keyword ILIKE %s OR (f.file_caption NOT LIKE '批量上传%%' AND f.file_caption ILIKE %s)
        ORDER BY f.share_id, exact_rank ASC
        LIMIT 20
        """,
        (keyword, like_pattern, like_pattern),
        fetch_all=True,
    )
    sorted_rows = sorted(rows or [], key=lambda r: (r[3], -(r[4].timestamp() if r[4] else 0)))[:10]
    if not sorted_rows:
        await update.effective_message.reply_text(
            f"📭 未找到与「<b>{html.escape(keyword)}</b>」相关的资源，换个关键词试试吧~",
            parse_mode="HTML",
            protect_content=await is_content_protected(),
        )
        return
    items = [(r[0], resolve_resource_title(r[1], r[2], r[0])) for r in sorted_rows]
    keyboard = build_two_column_resource_rows(items, bot_username)
    await update.effective_message.reply_text(
        f"🔍 <b>搜索「{html.escape(keyword)}」</b>（共 {len(items)} 条结果）",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(keyboard),
        protect_content=await is_content_protected(),
    )


# --- 分页显示分享文件 ---
async def show_shared_files_page(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    share_id: str,
    page: int = 1,
    record_visit: bool = False,
):
    try:
        # ★ 改为异步 DB 查询
        result = await execute_db(
            "SELECT message_id, file_caption FROM files WHERE share_id = %s", 
            (share_id,), 
            fetch_one=True
        )

        if not result:
            await update.effective_message.reply_text("❌ 抱歉，这个分享链接无效或文件已被移除。", protect_content=await is_content_protected())
            return

        message_ids_str, file_caption = result
        all_ids = sorted(set(int(i) for i in message_ids_str.split(',') if i.strip()))
        total_files = len(all_ids)

        if total_files == 0:
            await update.effective_message.reply_text("ℹ️ 这个分享里暂时没有文件。", protect_content=await is_content_protected())
            return

        if record_visit:
            await record_share_visit(share_id, update.effective_user, context)

        total_pages = (total_files + FILES_PER_PAGE - 1) // FILES_PER_PAGE
        send_all = await is_send_all_at_once()
        if send_all:
            ids_to_send = all_ids
        else:
            page = max(1, min(page, total_pages))
            offset = (page - 1) * FILES_PER_PAGE
            ids_to_send = all_ids[offset : offset + FILES_PER_PAGE]

        resource_ttl = await get_resource_ttl()
        protected = await is_content_protected()
        # Telegram 单次最多转发 100 条，文件更多时自动分批
        sent_messages = []
        for start in range(0, len(ids_to_send), 100):
            batch = ids_to_send[start:start + 100]
            sent_messages.extend(await context.bot.copy_messages(
                chat_id=update.effective_chat.id,
                from_chat_id=PRIVATE_CHANNEL_ID,
                message_ids=batch,
                protect_content=protected,
            ))
            if start + 100 < len(ids_to_send):
                await asyncio.sleep(1)

        context.user_data['last_page_file_ids'] = [msg.message_id for msg in sent_messages]
        await schedule_resource_deletion(context.bot, update.effective_chat.id,
                                         context.user_data['last_page_file_ids'], resource_ttl)

        bot_username = context.bot_data.get("bot_username", "")
        user_id = update.effective_user.id if update.effective_user else None
        title, is_favorited, like_count = await get_share_panel_meta(share_id, user_id, file_caption)
        pagination_rows = [] if send_all else create_pagination_keyboard(page, total_pages, "spage", share_id)
        panel_text, panel_markup = build_resource_control_panel(
            share_id=share_id,
            title=title,
            total_files=total_files,
            bot_username=bot_username,
            resource_ttl=resource_ttl,
            is_favorited=is_favorited,
            like_count=like_count,
            pagination_rows=pagination_rows,
            page=page,
            total_pages=total_pages,
            send_all=send_all,
        )

        new_panel = await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text=panel_text,
            reply_markup=panel_markup,
            parse_mode="HTML",
            disable_web_page_preview=True,
            protect_content=protected,
        )
        context.user_data['last_control_panel_id'] = new_panel.message_id
        await schedule_resource_deletion(context.bot, new_panel.chat_id,
                                         [new_panel.message_id], resource_ttl)

        # 资源和控制台发送完毕后，将广告作为独立新消息发送
        ad = await get_ad("file_view")
        if ad:
            ad_text = format_ad_html(ad, include_link=False).strip()
            ad_rows = ad_button_rows(ad)
            if ad_text or ad_rows:
                await context.bot.send_message(
                    chat_id=update.effective_chat.id,
                    text=ad_text or "📣 推荐",
                    reply_markup=InlineKeyboardMarkup(ad_rows) if ad_rows else None,
                    parse_mode="HTML",
                    disable_web_page_preview=True,
                    protect_content=protected,
                )

    except Exception as e:
        logger.error(f"显示文件页错误 share_id={share_id}: {e}")
        await update.effective_message.reply_text("❌ 处理文件时出错，请稍后再试。", protect_content=await is_content_protected())

# --- /start 命令 ---
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.effective_user: return
    user = update.effective_user
    pending_share_id = context.user_data.get('pending_share_id')
    context.user_data.clear()
    
    target_share_id = context.args[0] if context.args else None
    if not target_share_id:
        target_share_id = pending_share_id
    
    if update.effective_chat.type != ChatType.PRIVATE and target_share_id:
        bot_username = context.bot_data.get('bot_username', '')
        private_start_url = f"https://t.me/{bot_username}?start={target_share_id}"
        keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("🔒 点击私聊获取文件", url=private_start_url)]])
        await update.message.reply_text("请在与我的私聊中获取文件，以保护您的隐私。", reply_markup=keyboard, do_quote=True, protect_content=await is_content_protected())
        return

    verification_enabled = await membership_enforced()
    if (
        update.effective_chat.type == ChatType.PRIVATE
        and verification_enabled
        and not await is_user_in_group(user.id, context)
    ):
        if target_share_id:
            context.user_data['pending_share_id'] = target_share_id
        await send_membership_prompt(update, context, target_share_id)
        return

    if target_share_id:
        if verification_enabled:
            verification_message = await update.message.reply_text("✅ 验证通过！正在为您准备文件...", protect_content=await is_content_protected())
        else:
            verification_message = None
        context.user_data.pop('pending_share_id', None)
        await show_shared_files_page(update, context, share_id=target_share_id, page=1, record_visit=True)
        if verification_message:
            try:
                await verification_message.delete()
            except BadRequest:
                pass
    else:
        context.user_data['state'] = 'default'
        keyboard = build_main_reply_keyboard(user.id)
        ad = await get_ad("home")
        welcome_text = "👋 <b>欢迎使用资源分享机器人！</b>\n\n点击下方菜单浏览推荐、收藏或直接发送口令搜索。"
        await update.message.reply_text(
            welcome_text,
            reply_markup=keyboard,
            parse_mode="HTML",
            disable_web_page_preview=True,
            protect_content=await is_content_protected(),
        )
        await show_recommend_panel(update, context, tab="hot")
        if ad:
            ad_text = format_ad_html(ad, include_link=False).strip()
            rows = ad_button_rows(ad)
            if ad_text:
                await update.message.reply_text(
                    ad_text,
                    parse_mode="HTML",
                    reply_markup=InlineKeyboardMarkup(rows) if rows else None,
                    disable_web_page_preview=True,
                    protect_content=await is_content_protected(),
                )


# --- /help 命令 ---
async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.effective_user: return
    help_text = (
        "👋 <b>你好！我是一个文件分享机器人。</b>\n\n"
        "<b>用法一：上传文件 (仅限私聊)</b>\n"
        "1. 点击 <b>'📤 上传文件'</b> 按钮进入上传模式。\n"
        "2. 发送任意数量的文件、视频、图片或相册。\n"
        "3. 全部发送完毕后，点击 <b>'✅ 完成上传'</b> 按钮，即可获得一个包含所有文件的分享链接。\n\n"
        "<b>用法二：获取文件</b>\n"
        "▪️ 点击朋友分享给你的链接，文件将会分页显示。\n"
        "▪️ 如果机器人提示，请先按要求加入群组。\n\n"
        "<b>用法三：群内关键词取资源</b>\n"
        "▪️ 上传完成后点击“设置关键词”，或在 /myfiles 中修改。\n"
        "▪️ 将机器人加入群并设为管理员，群友发送完整关键词即可获取链接。\n"
        "▪️ 群内链接消息 5 分钟后自动删除，原文件和分享链接仍有效。\n\n"
        "<b>文件管理 (仅限私聊)</b>\n"
        "▪️ 使用 /myfiles 命令来查看和管理您上传过的文件。\n\n"
        "⚠️ <b>使用条件:</b>\n"
        "为防止滥用，您必须先加入我们的官方群组才能使用机器人。"
    )
    if is_admin(update.effective_user.id):
        help_text += "\n\n<b>管理员</b>\n▪️ 使用 /ads 管理广告位和全员广播。\n▪️ 使用 /adcancel 取消正在进行的编辑或广播。"
    await update.message.reply_text(help_text, parse_mode="HTML", protect_content=await is_content_protected())

# --- /myfiles 分页 ---
async def show_my_files_page(update: Update, context: ContextTypes.DEFAULT_TYPE, page: int = 1):
    user_id = update.effective_user.id
    try:
        # ★ 改为异步 DB 查询
        count_res = await execute_db("SELECT COUNT(*) FROM files WHERE uploader_id = %s", (user_id,), fetch_one=True)
        total_files = count_res[0]

        if total_files == 0:
            text = "📁 你还没有上传过文件。\n点击下方「📤 上传文件」就能分享第一个文件。"
            if update.callback_query: await update.callback_query.edit_message_text(text, reply_markup=None)
            else: await update.message.reply_text(text, protect_content=await is_content_protected())
            return
        
        total_pages = (total_files + FILES_PER_PAGE - 1) // FILES_PER_PAGE
        page = max(1, min(page, total_pages))
        offset = (page - 1) * FILES_PER_PAGE
        
        # ★ 改为异步 DB 查询
        files_on_page = await execute_db(
            "SELECT share_id, file_caption, message_id FROM files WHERE uploader_id = %s ORDER BY timestamp DESC LIMIT %s OFFSET %s",
            (user_id, FILES_PER_PAGE, offset),
            fetch_all=True
        )

        file_keyboard = []
        for sid, cap, mids in files_on_page:
            file_count = len([i for i in (mids or "").split(',') if i.strip()])
            # 自动生成的“批量上传”标题没有辨识度，直接显示文件数量
            if cap.startswith("批量上传"):
                label = f"📄 分享 · {file_count} 个文件"
            else:
                # 防止 caption 太长破坏布局
                short_cap = cap[:20] + "..." if len(cap) > 20 else cap
                label = f"📄 {short_cap}"
            file_keyboard.append([
                InlineKeyboardButton(label, callback_data=f"info:{sid}"), 
                InlineKeyboardButton("🔑 关键词", callback_data=f"keyword:{sid}"),
                InlineKeyboardButton("🗑️ 删除", callback_data=f"delete:{sid}:{page}")
            ])
            
        pagination_keyboard = create_pagination_keyboard(page, total_pages, "page")
        full_keyboard = file_keyboard + pagination_keyboard
        reply_markup = InlineKeyboardMarkup(full_keyboard)
        if total_pages > 1:
            text = f"📁 <b>我的文件</b>\n第 {page} / {total_pages} 页 · 共 {total_files} 个分享"
        else:
            text = f"📁 <b>我的文件</b>\n共 {total_files} 个分享"

        if update.callback_query:
            # 忽略未修改错误
            try: await update.callback_query.edit_message_text(text=text, reply_markup=reply_markup, parse_mode="HTML")
            except BadRequest as e:
                if "Message is not modified" not in str(e): raise e
        else:
            await update.message.reply_text(text=text, reply_markup=reply_markup, parse_mode="HTML", protect_content=await is_content_protected())

    except Exception as e:
        logger.error(f"显示我的文件列表失败: {e}")

@require_group_membership
async def my_files_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_chat.type != ChatType.PRIVATE:
        await update.message.reply_text("请在与我的私聊中使用此命令来管理您的文件。", do_quote=True, protect_content=await is_content_protected())
        return
    await show_my_files_page(update, context, page=1)


# --- 实时数据流看板 ---
def format_percent_change(current: int, previous: int) -> str:
    if previous == 0:
        return "0%" if current == 0 else "+100.0%"
    pct = (current - previous) * 100.0 / previous
    if pct == 0:
        return "0%"
    return f"+{pct:.1f}%" if pct > 0 else f"{pct:.1f}%"


def format_trend_bars(daily_counts: List[Tuple[str, int]], unit: str, bar_width: int = 12) -> str:
    if not daily_counts or all(count <= 0 for _, count in daily_counts):
        return "暂无数据"
    counts = [count for _, count in daily_counts]
    max_val = max(counts)
    peak_marked = False
    lines = []
    for label, count in daily_counts:
        filled = round(count / max_val * bar_width) if max_val > 0 else 0
        if count > 0 and filled == 0:
            filled = 1
        bar = "█" * filled + "░" * (bar_width - filled)
        peak_mark = ""
        if count == max_val and max_val > 0 and not peak_marked:
            peak_mark = " 🔥"
            peak_marked = True
        lines.append(f"{label} {bar} {count}{unit}{peak_mark}")

    avg = round(sum(counts) / len(counts))
    if len(counts) >= 2:
        prev_val, curr_val = counts[-2], counts[-1]
        if curr_val > prev_val:
            arrow = "⬆️"
        elif curr_val < prev_val:
            arrow = "⬇️"
        else:
            arrow = "➡️"
        if prev_val == 0 and curr_val == 0:
            delta_str = "0.0%"
        elif prev_val == 0:
            delta_str = "+100.0%"
        else:
            delta_pct = (curr_val - prev_val) * 100.0 / prev_val
            delta_str = f"{delta_pct:+.1f}%" if delta_pct != 0 else "0.0%"
    else:
        arrow = "➡️"
        delta_str = "0.0%"
    lines.append("")
    lines.append(f"均值 {avg}{unit} {arrow} {delta_str} 峰值 {max_val}{unit}")
    return "\n".join(lines)


def format_visitor_label(username: Optional[str], full_name: Optional[str], user_id: int) -> str:
    if username:
        return f"@{username}"
    if full_name:
        name = full_name.strip()
        if len(name) > 16:
            name = name[:15] + "…"
        if name:
            return name
    return f"用户{user_id}"


def _truncate_caption(caption: Optional[str], max_len: int = 20) -> str:
    text = (caption or "未命名文件").strip().replace("\n", " ")
    return text if len(text) <= max_len else text[: max_len - 1] + "…"


def format_analytics_dashboard(snapshot: dict, live_enabled: bool = True) -> str:
    now = snapshot["now"]
    if now.tzinfo is None:
        now = now.replace(tzinfo=ANALYTICS_TZ)
    else:
        now = now.astimezone(ANALYTICS_TZ)
    date_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M")
    status_badge = "🟢 实时刷新中" if live_enabled else "⏸ 已暂停实时"

    today_visits = int(snapshot.get("today_visits", 0))
    yesterday_visits = int(snapshot.get("yesterday_visits", 0))
    today_shares = int(snapshot.get("today_shares", 0))
    last_week_shares = int(snapshot.get("last_week_shares", 0))
    today_new_users = int(snapshot.get("today_new_users", 0))

    visits_dod = format_percent_change(today_visits, yesterday_visits)
    shares_wow = format_percent_change(today_shares, last_week_shares)
    conv_pct = (today_new_users * 100.0 / today_visits) if today_visits > 0 else 0.0
    conversion_rate = f"{conv_pct:.1f}%"

    recent_visits = snapshot.get("recent_visits") or []
    if recent_visits:
        recent_lines = []
        for visited_at, username, full_name, user_id, file_caption in recent_visits[:5]:
            vt = visited_at.astimezone(ANALYTICS_TZ) if visited_at.tzinfo else visited_at.replace(tzinfo=ANALYTICS_TZ)
            visitor = html.escape(format_visitor_label(username, full_name, user_id))
            title = html.escape(_truncate_caption(file_caption))
            recent_lines.append(f"• {vt:%H:%M:%S} {visitor} 访问「{title}」")
        recent_section = "\n".join(recent_lines)
    else:
        recent_section = "📭 暂无最近访问记录"

    top_shares = snapshot.get("top_shares_today") or []
    if top_shares:
        top_lines = []
        for idx, (_share_id, file_caption, visit_count) in enumerate(top_shares[:5], 1):
            title = html.escape(_truncate_caption(file_caption, 24))
            top_lines.append(f"{idx}. {title} — <b>{visit_count}</b> 次")
        hot_section = "\n".join(top_lines)
    else:
        hot_section = "📭 今日暂无访问记录\n💡 分享你的内容，让更多人看到"

    visits_trend = format_trend_bars(snapshot.get("daily_visits_7d") or [], "次")
    users_trend = format_trend_bars(snapshot.get("daily_total_users_7d") or [], "人")

    return (
        f"📅 <b>{date_str}</b> ⏰ <b>{time_str}</b>  {status_badge}\n\n"
        f"🔥 <b>今日核心数据</b>\n\n"
        f"📊 访问量      <b>{today_visits}</b> 次   日环比 {visits_dod}\n"
        f"📦 新增分享    <b>{today_shares}</b> 个   周同比 {shares_wow}\n"
        f"👥 今日截至{time_str}新增 <b>{today_new_users}</b> 人   转化率 {conversion_rate} ⭐\n\n"
        f"⚡ <b>最近访问流水</b>\n\n"
        f"{recent_section}\n\n"
        f"🏆 <b>今日最热</b>\n\n"
        f"{hot_section}\n\n"
        f"📈 <b>7日访问趋势</b>\n\n"
        f"{visits_trend}\n\n"
        f"👥 <b>每日总用户趋势</b>\n\n"
        f"{users_trend}\n\n"
        f"<i>数据驱动的流量操盘系统 | 让每个访问都算数</i>"
    )


def build_analytics_keyboard(live_enabled: bool) -> InlineKeyboardMarkup:
    toggle_label = "⏸ 暂停实时" if live_enabled else "▶️ 开启实时"
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔄 立即刷新", callback_data="ad:stats_refresh"),
            InlineKeyboardButton(toggle_label, callback_data="ad:stats_live_toggle"),
        ],
        [InlineKeyboardButton("‹ 返回管理面板", callback_data="ad:list")],
    ])


async def fetch_analytics_snapshot(now: Optional[datetime] = None) -> dict:
    current_now = (now or datetime.now(ANALYTICS_TZ)).astimezone(ANALYTICS_TZ)
    today_start = current_now.replace(hour=0, minute=0, second=0, microsecond=0)
    tomorrow_start = today_start + timedelta(days=1)
    yesterday_start = today_start - timedelta(days=1)
    last_week_start = today_start - timedelta(days=7)
    last_week_end = last_week_start + timedelta(days=1)
    trend_start = today_start - timedelta(days=6)

    def _query():
        if db_pool is None:
            raise RuntimeError("数据库连接池尚未初始化。")
        conn = None
        try:
            conn = db_pool.getconn()
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) FROM share_visits WHERE visited_at >= %s AND visited_at < %s",
                    (today_start, tomorrow_start),
                )
                today_visits = cursor.fetchone()[0]

                cursor.execute(
                    "SELECT COUNT(*) FROM share_visits WHERE visited_at >= %s AND visited_at < %s",
                    (yesterday_start, today_start),
                )
                yesterday_visits = cursor.fetchone()[0]

                cursor.execute(
                    "SELECT COUNT(*) FROM files WHERE timestamp >= %s AND timestamp < %s",
                    (today_start, tomorrow_start),
                )
                today_shares = cursor.fetchone()[0]

                cursor.execute(
                    "SELECT COUNT(*) FROM files WHERE timestamp >= %s AND timestamp < %s",
                    (last_week_start, last_week_end),
                )
                last_week_shares = cursor.fetchone()[0]

                cursor.execute(
                    "SELECT COUNT(*) FROM bot_users WHERE first_seen >= %s AND first_seen < %s",
                    (today_start, tomorrow_start),
                )
                today_new_users = cursor.fetchone()[0]

                cursor.execute(
                    """
                    SELECT v.visited_at, v.username, v.full_name, v.user_id,
                           (SELECT rk.keyword FROM resource_keywords rk WHERE rk.share_id = v.share_id ORDER BY rk.keyword LIMIT 1),
                           f.file_caption,
                           v.share_id
                    FROM share_visits v
                    LEFT JOIN files f ON f.share_id = v.share_id
                    ORDER BY v.visited_at DESC
                    LIMIT 5
                    """
                )
                recent_visits = [
                    (r[0], r[1], r[2], r[3], resolve_resource_title(r[4], r[5], r[6]))
                    for r in cursor.fetchall()
                ]

                cursor.execute(
                    """
                    SELECT v.share_id,
                           (SELECT rk.keyword FROM resource_keywords rk WHERE rk.share_id = v.share_id ORDER BY rk.keyword LIMIT 1),
                           f.file_caption,
                           COUNT(*) AS cnt
                    FROM share_visits v
                    LEFT JOIN files f ON f.share_id = v.share_id
                    WHERE v.visited_at >= %s AND v.visited_at < %s
                    GROUP BY v.share_id, f.file_caption
                    ORDER BY cnt DESC, MAX(v.visited_at) DESC
                    LIMIT 5
                    """,
                    (today_start, tomorrow_start),
                )
                top_shares_today = [
                    (r[0], resolve_resource_title(r[1], r[2], r[0]), r[3])
                    for r in cursor.fetchall()
                ]

                cursor.execute(
                    """
                    SELECT (visited_at AT TIME ZONE 'Asia/Shanghai')::date AS d, COUNT(*)
                    FROM share_visits
                    WHERE visited_at >= %s AND visited_at < %s
                    GROUP BY d
                    """,
                    (trend_start, tomorrow_start),
                )
                visit_by_day = {row[0]: row[1] for row in cursor.fetchall()}

                cursor.execute(
                    "SELECT COUNT(*) FROM bot_users WHERE first_seen < %s",
                    (trend_start,),
                )
                base_users = cursor.fetchone()[0]

                cursor.execute(
                    """
                    SELECT (first_seen AT TIME ZONE 'Asia/Shanghai')::date AS d, COUNT(*)
                    FROM bot_users
                    WHERE first_seen >= %s AND first_seen < %s
                    GROUP BY d
                    """,
                    (trend_start, tomorrow_start),
                )
                new_users_by_day = {row[0]: row[1] for row in cursor.fetchall()}

            daily_visits_7d = []
            daily_total_users_7d = []
            running_users = base_users
            for offset in range(7):
                day_dt = trend_start + timedelta(days=offset)
                day_date = day_dt.date()
                label = day_dt.strftime("%m-%d")
                daily_visits_7d.append((label, int(visit_by_day.get(day_date, 0))))
                running_users += int(new_users_by_day.get(day_date, 0))
                daily_total_users_7d.append((label, int(running_users)))

            return {
                "now": current_now,
                "today_visits": int(today_visits),
                "yesterday_visits": int(yesterday_visits),
                "today_shares": int(today_shares),
                "last_week_shares": int(last_week_shares),
                "today_new_users": int(today_new_users),
                "recent_visits": recent_visits,
                "top_shares_today": top_shares_today,
                "daily_visits_7d": daily_visits_7d,
                "daily_total_users_7d": daily_total_users_7d,
            }
        finally:
            if conn:
                db_pool.putconn(conn)

    return await asyncio.to_thread(_query)


def schedule_live_dashboard_refresh(context: ContextTypes.DEFAULT_TYPE) -> None:
    job_queue = getattr(context, "job_queue", None)
    if job_queue is None:
        return
    if job_queue.get_jobs_by_name(LIVE_DASHBOARD_JOB_NAME):
        return
    job_queue.run_once(
        refresh_live_analytics_dashboards,
        when=LIVE_DASHBOARD_DEBOUNCE_SECONDS,
        name=LIVE_DASHBOARD_JOB_NAME,
    )


async def record_share_visit(share_id: str, user, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not user or getattr(user, "is_bot", False):
        return
    try:
        await execute_db(
            "INSERT INTO share_visits (share_id, user_id, username, full_name) VALUES (%s, %s, %s, %s)",
            (share_id, user.id, getattr(user, "username", None), getattr(user, "full_name", None)),
            commit=True,
        )
        schedule_live_dashboard_refresh(context)
    except Exception as e:
        logger.warning("记录分享访问失败 share_id=%s: %s", share_id, e)


async def refresh_live_analytics_dashboards(context: ContextTypes.DEFAULT_TYPE) -> None:
    rows = await execute_db(
        "SELECT chat_id, message_id FROM live_analytics_dashboards WHERE active = TRUE",
        fetch_all=True,
    )
    if not rows:
        return
    snapshot = await fetch_analytics_snapshot()
    text = format_analytics_dashboard(snapshot, live_enabled=True)
    markup = build_analytics_keyboard(live_enabled=True)
    cache = context.bot_data.setdefault("live_dashboard_cache", {})
    for chat_id, message_id in rows:
        key = (chat_id, message_id)
        if cache.get(key) == text:
            continue
        try:
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                parse_mode="HTML",
                reply_markup=markup,
                disable_web_page_preview=True,
            )
            cache[key] = text
        except RetryAfter:
            return
        except BadRequest as exc:
            err = str(exc).lower()
            if "message is not modified" in err:
                cache[key] = text
            elif any(s in err for s in ("message to edit not found", "message can't be edited", "chat not found")):
                cache.pop(key, None)
                await execute_db(
                    "UPDATE live_analytics_dashboards SET active = FALSE, updated_at = NOW() WHERE chat_id = %s AND message_id = %s",
                    (chat_id, message_id),
                    commit=True,
                )
            else:
                logger.warning("刷新实时数据看板失败 chat_id=%s message_id=%s: %s", chat_id, message_id, exc)
        except Forbidden:
            cache.pop(key, None)
            await execute_db(
                "UPDATE live_analytics_dashboards SET active = FALSE, updated_at = NOW() WHERE chat_id = %s AND message_id = %s",
                (chat_id, message_id),
                commit=True,
            )
        except NetworkError:
            return


async def show_analytics_dashboard(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    live_enabled: bool = True,
) -> None:
    snapshot = await fetch_analytics_snapshot()
    text = format_analytics_dashboard(snapshot, live_enabled=live_enabled)
    markup = build_analytics_keyboard(live_enabled=live_enabled)
    cache = context.bot_data.setdefault("live_dashboard_cache", {})
    if update.callback_query:
        msg = update.callback_query.message
        try:
            await update.callback_query.edit_message_text(
                text,
                parse_mode="HTML",
                reply_markup=markup,
                disable_web_page_preview=True,
            )
        except BadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                raise
        chat_id, message_id = msg.chat_id, msg.message_id
    else:
        sent = await update.effective_message.reply_text(
            text,
            parse_mode="HTML",
            reply_markup=markup,
            disable_web_page_preview=True,
            protect_content=await is_content_protected(),
        )
        chat_id, message_id = sent.chat_id, sent.message_id

    await execute_db(
        """
        INSERT INTO live_analytics_dashboards (chat_id, message_id, active, updated_at)
        VALUES (%s, %s, %s, NOW())
        ON CONFLICT (chat_id) DO UPDATE SET
            message_id = EXCLUDED.message_id,
            active = EXCLUDED.active,
            updated_at = NOW()
        """,
        (chat_id, message_id, live_enabled),
        commit=True,
    )
    if live_enabled:
        cache[(chat_id, message_id)] = text
    else:
        cache.pop((chat_id, message_id), None)


# --- 广告管理（仅 ADMIN_IDS 中的用户可用） ---
async def show_ads_panel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    rows = await execute_db(
        "SELECT slot, enabled, ad_text, ad_text_html, CASE WHEN buttons <> '[]'::jsonb THEN 'buttons' ELSE button_url END FROM ad_slots ORDER BY slot",
        fetch_all=True,
    )
    current = {
        slot: (enabled, ad_text, ad_text_html, button_url)
        for slot, enabled, ad_text, ad_text_html, button_url in rows
    }
    keyboard = [[InlineKeyboardButton("📊 实时数据看板", callback_data="ad:stats")]]
    for slot, display_name in AD_SLOTS.items():
        enabled, ad_text, ad_text_html, button_url = current.get(slot, (False, "", "", ""))
        has_content = bool(ad_text.strip() or ad_text_html.strip() or button_url.strip())
        status = "🟢" if enabled and has_content else "⚪"
        keyboard.append([InlineKeyboardButton(
            f"{status} {display_name}", callback_data=f"ad:slot:{slot}"
        )])
    user_count = await execute_db(
        "SELECT COUNT(*) FROM bot_users WHERE is_blocked = FALSE",
        fetch_one=True,
    )
    keyboard.append([InlineKeyboardButton(
        f"📣 全员广播（{user_count[0]} 人）", callback_data="ad:broadcast"
    )])
    membership_enabled = await is_membership_required()
    membership_status = "🟢 已开启" if membership_enabled else "⚪ 已关闭"
    keyboard.append([InlineKeyboardButton(
        f"👥 入群验证：{membership_status}", callback_data="ad:membership_toggle"
    )])
    protected = await is_content_protected()
    protection_status = "🟢 已开启" if protected else "⚪ 已关闭"
    keyboard.append([InlineKeyboardButton(
        f"🔒 禁止转发：{protection_status}", callback_data="ad:protection_toggle"
    )])
    resource_ttl = await get_resource_ttl()
    keyboard.append([
        InlineKeyboardButton(
            ("✅ " if seconds == resource_ttl else "") + label,
            callback_data=f"ad:resource_ttl:{seconds}",
        ) for seconds, label in RESOURCE_TTL_OPTIONS.items()
    ])
    send_all = await is_send_all_at_once()
    send_all_status = "🟢 已开启" if send_all else "⚪ 已关闭"
    keyboard.append([InlineKeyboardButton(
        f"📤 一次发全部文件：{send_all_status}", callback_data="ad:send_all_toggle"
    )])
    total_admins = len(ADMIN_IDS | DYNAMIC_ADMIN_IDS)
    keyboard.append([InlineKeyboardButton(
        f"👑 管理员白名单（{total_admins} 人）", callback_data="ad:admins"
    )])
    text = (
        "📣 <b>广告位管理</b>\n\n"
        "选择广告位进行编辑。🟢 表示已启用；没有广告文案时，即使启用也不会展示。\n\n"
        "全员广播支持保留 Telegram 文字格式、图片、视频、文件及说明文字。\n\n"
        f"👥 <b>入群验证：</b>{membership_status}\n"
        f"🔒 <b>禁止转发：</b>{protection_status}\n"
        "开启后，新发送的文字、文件和群资源回复将禁止转发及保存内容。\n"
        "仅影响之后新发的消息，历史消息保持原状态。\n\n"
        f"⏳ <b>领取资源消息自销毁：</b>{RESOURCE_TTL_OPTIONS[resource_ttl]}\n"
        "点击下方时间切换。用户打开资源链接后，收到的文件和分页提示按此时间删除。\n"
        "每页从发送时计时；切换只影响新消息，原文件不删除。群内链接仍为 5 分钟。\n\n"
        f"📤 <b>一次发全部文件：</b>{send_all_status}\n"
        "开启后，用户点一次资源链接就直接收到全部文件，不用再点下一页；"
        "文件超过 100 个时自动分批发送。关闭后恢复每页 10 个文件的分页浏览。"
    )
    markup = InlineKeyboardMarkup(keyboard)
    if update.callback_query:
        await update.callback_query.edit_message_text(text, parse_mode="HTML", reply_markup=markup)
    else:
        await update.effective_message.reply_text(text, parse_mode="HTML", reply_markup=markup, protect_content=await is_content_protected())


async def show_admin_whitelist_panel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    rows = await execute_db(
        """
        SELECT aw.user_id, bu.username, bu.full_name
        FROM admin_whitelist aw
        LEFT JOIN bot_users bu ON bu.user_id = aw.user_id
        ORDER BY aw.added_at DESC
        """,
        fetch_all=True,
    )
    dynamic_rows = rows or []
    env_list = "\n".join(f"• <code>{uid}</code>（环境固定）" for uid in sorted(ADMIN_IDS)) or "<i>无</i>"
    if dynamic_rows:
        dyn_lines = []
        for uid, username, full_name in dynamic_rows:
            label = format_visitor_label(username, full_name, uid) if (username or full_name) else ""
            suffix = f" ({html.escape(label)})" if label else ""
            dyn_lines.append(f"• <code>{uid}</code>{suffix}")
        dyn_list = "\n".join(dyn_lines)
    else:
        dyn_list = "<i>暂无动态添加的管理员</i>"

    text = (
        "👑 <b>管理员白名单管理</b>\n\n"
        "白名单内的用户拥有 <code>/ads</code> 管理权限以及发送 <code>1</code> 上传资源的权限。\n\n"
        f"<b>固定管理员（不可移除）</b>\n{env_list}\n\n"
        f"<b>白名单管理员（共 {len(dynamic_rows)} 人）</b>\n{dyn_list}"
    )
    keyboard = [[InlineKeyboardButton("➕ 添加管理员 ID", callback_data="ad:admin_add")]]
    for uid, username, full_name in dynamic_rows:
        if uid in ADMIN_IDS:
            continue
        short_label = f" ({format_visitor_label(username, full_name, uid)})" if (username or full_name) else ""
        keyboard.append([InlineKeyboardButton(
            f"🗑 移除 {uid}{short_label}",
            callback_data=f"ad:admin_del:{uid}",
        )])
    keyboard.append([InlineKeyboardButton("‹ 返回管理面板", callback_data="ad:list")])
    markup = InlineKeyboardMarkup(keyboard)
    if update.callback_query:
        await update.callback_query.edit_message_text(text, parse_mode="HTML", reply_markup=markup)
    else:
        await update.effective_message.reply_text(text, parse_mode="HTML", reply_markup=markup, protect_content=await is_content_protected())


async def show_ad_slot_panel(update: Update, context: ContextTypes.DEFAULT_TYPE, slot: str) -> None:
    if slot not in AD_SLOTS:
        return
    row = await execute_db(
        "SELECT enabled, ad_text, ad_text_html, button_text, button_url, updated_at, buttons FROM ad_slots WHERE slot = %s",
        (slot,),
        fetch_one=True,
    )
    enabled, ad_text, ad_text_html, button_text, button_url, updated_at, buttons = row
    status = "🟢 已启用" if enabled else "⚪ 已停用"
    if ad_text_html:
        preview = ad_text_html
    elif ad_text:
        preview = html.escape(ad_text)
    else:
        preview = "<i>未设置（只设置跳转链接也可以启用）</i>"
    url_preview = html.escape(button_url) if button_url else "<i>未设置</i>"
    text = (
        f"📍 <b>{AD_SLOTS[slot]}</b>\n"
        f"状态：{status}\n\n"
        f"<b>广告文案</b>\n{preview}\n\n"
        f"<b>按钮文字</b>：{html.escape(button_text or '查看详情')}\n"
        f"<b>跳转链接</b>：{url_preview}\n\n"
        f"<b>多按钮布局</b>：{len(buttons)} 行，共 {sum(map(len, buttons))} 个按钮（设置后优先显示）\n\n"
        f"最后更新：{updated_at:%Y-%m-%d %H:%M:%S %Z}"
    )
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("⏯ 启用 / 停用", callback_data=f"ad:toggle:{slot}")],
        [
            InlineKeyboardButton("✏️ 修改文案", callback_data=f"ad:edit_text:{slot}"),
            InlineKeyboardButton("🔗 修改链接", callback_data=f"ad:edit_url:{slot}"),
        ],
        [InlineKeyboardButton("🔘 设置多行按钮 / 弹窗", callback_data=f"ad:edit_buttons:{slot}")],
        [InlineKeyboardButton("🎨 点选按钮颜色", callback_data=f"ad:colors:{slot}")],
        [InlineKeyboardButton("🔘 修改旧版单按钮文字", callback_data=f"ad:edit_button:{slot}")],
        [InlineKeyboardButton("🧹 清空广告位", callback_data=f"ad:clear:{slot}")],
        [InlineKeyboardButton("‹ 返回广告位列表", callback_data="ad:list")],
    ])
    if update.callback_query:
        await update.callback_query.edit_message_text(text, parse_mode="HTML", reply_markup=keyboard, disable_web_page_preview=True)
    else:
        await update.effective_message.reply_text(text, parse_mode="HTML", reply_markup=keyboard, disable_web_page_preview=True, protect_content=await is_content_protected())


async def ads_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id if update.effective_user else None):
        await update.effective_message.reply_text("🚫 你没有广告管理权限。\n\n使用 /id 可查看自己的 Telegram 用户 ID。", protect_content=await is_content_protected())
        return
    if update.effective_chat.type != ChatType.PRIVATE:
        await update.effective_message.reply_text("请在机器人私聊中管理广告。", do_quote=True, protect_content=await is_content_protected())
        return
    context.user_data.pop("ad_edit", None)
    await show_ads_panel(update, context)


async def id_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user:
        await update.effective_message.reply_text(f"你的 Telegram 用户 ID：`{update.effective_user.id}`", parse_mode="Markdown", protect_content=await is_content_protected())


async def capture_broadcast_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """捕获管理员的广播原稿，并阻止它继续进入普通上传/文字处理器。"""
    if not context.user_data or context.user_data.get("broadcast_state") != "awaiting_message":
        return
    if not is_admin(update.effective_user.id if update.effective_user else None):
        context.user_data.pop("broadcast_state", None)
        return
    if update.effective_chat.type != ChatType.PRIVATE or not update.effective_message:
        return

    message = update.effective_message
    context.user_data["broadcast_draft"] = {
        "chat_id": message.chat_id,
        "message_id": message.message_id,
    }
    context.user_data["broadcast_state"] = "awaiting_confirmation"
    await message.reply_text("👁 <b>广播预览：</b>", parse_mode="HTML", protect_content=await is_content_protected())
    try:
        await context.bot.copy_message(
            chat_id=message.chat_id,
            from_chat_id=message.chat_id,
            message_id=message.message_id,
            protect_content=await is_content_protected(),
        )
    except BadRequest as e:
        context.user_data.pop("broadcast_draft", None)
        context.user_data["broadcast_state"] = "awaiting_message"
        await message.reply_text(f"❌ 这类消息暂不支持广播：{html.escape(str(e))}", parse_mode="HTML", protect_content=await is_content_protected())
        raise ApplicationHandlerStop

    target_count = await execute_db(
        "SELECT COUNT(*) FROM bot_users WHERE is_blocked = FALSE",
        fetch_one=True,
    )
    keyboard = InlineKeyboardMarkup([[
        InlineKeyboardButton("✅ 确认发送", callback_data="ad:broadcast_confirm"),
        InlineKeyboardButton("❌ 取消", callback_data="ad:broadcast_cancel"),
    ]])
    await message.reply_text(
        f"确认向 <b>{target_count[0]}</b> 位用户发送以上消息吗？\n\n发送后无法撤回。",
        parse_mode="HTML",
        reply_markup=keyboard,
        protect_content=await is_content_protected(),
    )
    raise ApplicationHandlerStop


async def run_broadcast(
    context: ContextTypes.DEFAULT_TYPE,
    broadcast_id: int,
    source_chat_id: int,
    source_message_id: int,
    status_chat_id: int,
    status_message_id: int,
) -> None:
    rows = await execute_db(
        "SELECT user_id FROM bot_users WHERE is_blocked = FALSE ORDER BY user_id",
        fetch_all=True,
    )
    user_ids = [row[0] for row in rows]
    success = blocked = failed = 0
    blocked_ids = []

    for index, user_id in enumerate(user_ids, start=1):
        try:
            await context.bot.copy_message(
                chat_id=user_id,
                from_chat_id=source_chat_id,
                message_id=source_message_id,
                protect_content=await is_content_protected(),
            )
            success += 1
        except RetryAfter as e:
            delay = e.retry_after.total_seconds() if hasattr(e.retry_after, "total_seconds") else float(e.retry_after)
            await asyncio.sleep(delay + 0.5)
            try:
                await context.bot.copy_message(
                    chat_id=user_id,
                    from_chat_id=source_chat_id,
                    message_id=source_message_id,
                    protect_content=await is_content_protected(),
                )
                success += 1
            except (Forbidden, BadRequest):
                blocked += 1
                blocked_ids.append(user_id)
            except Exception:
                failed += 1
        except (Forbidden, BadRequest):
            blocked += 1
            blocked_ids.append(user_id)
        except (TimedOut, NetworkError):
            failed += 1
        except Exception as e:
            logger.warning("广播发送给用户 %s 失败: %s", user_id, e)
            failed += 1

        # 控制在 Telegram 群发速率以内，并定期更新进度。
        await asyncio.sleep(0.045)
        if index % 100 == 0:
            try:
                await context.bot.edit_message_text(
                    chat_id=status_chat_id,
                    message_id=status_message_id,
                    text=(
                        f"📣 <b>正在广播…</b>\n\n"
                        f"进度：{index}/{len(user_ids)}\n"
                        f"成功：{success}　不可达：{blocked}　失败：{failed}"
                    ),
                    parse_mode="HTML",
                )
            except BadRequest:
                pass

    if blocked_ids:
        await execute_db(
            "UPDATE bot_users SET is_blocked = TRUE WHERE user_id = ANY(%s)",
            (blocked_ids,),
            commit=True,
        )
    await execute_db(
        '''
        UPDATE broadcasts SET total_count = %s, success_count = %s,
            blocked_count = %s, failed_count = %s, status = 'completed', finished_at = NOW()
        WHERE id = %s
        ''',
        (len(user_ids), success, blocked, failed, broadcast_id),
        commit=True,
    )
    try:
        await context.bot.edit_message_text(
            chat_id=status_chat_id,
            message_id=status_message_id,
            text=(
                "✅ <b>广播完成</b>\n\n"
                f"目标：{len(user_ids)}\n"
                f"成功：{success}\n"
                f"不可达：{blocked}\n"
                f"其他失败：{failed}"
            ),
            parse_mode="HTML",
        )
    except BadRequest:
        pass


async def handle_ad_callback(update: Update, context: ContextTypes.DEFAULT_TYPE, parts: List[str]) -> bool:
    if not parts or parts[0] != "ad":
        return False
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("你没有广告管理权限。", show_alert=True)
        return True
    try:
        await query.answer()
    except BadRequest:
        pass

    action = parts[1] if len(parts) > 1 else ""
    slot = parts[2] if len(parts) > 2 else ""
    if action == "list":
        context.user_data.pop("ad_edit", None)
        context.user_data.pop("broadcast_state", None)
        context.user_data.pop("broadcast_draft", None)
        if query.message:
            await execute_db(
                "UPDATE live_analytics_dashboards SET active = FALSE, updated_at = NOW() WHERE chat_id = %s AND message_id = %s",
                (query.message.chat_id, query.message.message_id),
                commit=True,
            )
            context.bot_data.get("live_dashboard_cache", {}).pop((query.message.chat_id, query.message.message_id), None)
        await show_ads_panel(update, context)
    elif action == "stats":
        if update.effective_chat.type != ChatType.PRIVATE:
            return True
        await show_analytics_dashboard(update, context, live_enabled=True)
    elif action == "stats_refresh":
        if update.effective_chat.type != ChatType.PRIVATE or not query.message:
            return True
        row = await execute_db(
            "SELECT active FROM live_analytics_dashboards WHERE chat_id = %s AND message_id = %s",
            (query.message.chat_id, query.message.message_id),
            fetch_one=True,
        )
        live_enabled = bool(row[0]) if row else True
        await show_analytics_dashboard(update, context, live_enabled=live_enabled)
    elif action == "stats_live_toggle":
        if update.effective_chat.type != ChatType.PRIVATE or not query.message:
            return True
        row = await execute_db(
            "SELECT active FROM live_analytics_dashboards WHERE chat_id = %s AND message_id = %s",
            (query.message.chat_id, query.message.message_id),
            fetch_one=True,
        )
        new_live_enabled = not bool(row[0]) if row else False
        await show_analytics_dashboard(update, context, live_enabled=new_live_enabled)
    elif action == "admins":
        if update.effective_chat.type != ChatType.PRIVATE:
            return True
        context.user_data.pop("ad_edit", None)
        await show_admin_whitelist_panel(update, context)
    elif action == "admin_add":
        if update.effective_chat.type != ChatType.PRIVATE:
            return True
        context.user_data["ad_edit"] = {"slot": "__admin__", "field": "admin_add"}
        await query.message.reply_text(
            "👑 <b>请发送要添加到管理员白名单的 Telegram 用户 ID</b>\n\n"
            "支持一次添加多个 ID，用英文逗号、空格或换行分隔。\n"
            "对方可向机器人发送 /id 查看自己的数字 ID。\n\n"
            "发送 /adcancel 可取消。",
            parse_mode="HTML",
            protect_content=await is_content_protected(),
        )
    elif action == "admin_del":
        if update.effective_chat.type != ChatType.PRIVATE:
            return True
        if not slot.isdigit():
            return True
        target_uid = int(slot)
        if target_uid in ADMIN_IDS:
            await query.message.reply_text("⚠️ 该 ID 为环境固定管理员，无法在此移除。", protect_content=await is_content_protected())
            return True
        await execute_db("DELETE FROM admin_whitelist WHERE user_id = %s", (target_uid,), commit=True)
        DYNAMIC_ADMIN_IDS.discard(target_uid)
        await show_admin_whitelist_panel(update, context)
    elif action == "resource_ttl":
        if update.effective_chat.type != ChatType.PRIVATE:
            return True
        if slot not in {str(value) for value in RESOURCE_TTL_OPTIONS}:
            return True
        await execute_db(
            "INSERT INTO bot_settings (setting_key, setting_value, updated_by) "
            "VALUES (%s, %s, %s) ON CONFLICT (setting_key) DO UPDATE SET "
            "setting_value = EXCLUDED.setting_value, updated_by = EXCLUDED.updated_by, updated_at = NOW()",
            (RESOURCE_TTL_SETTING_KEY, slot, query.from_user.id), commit=True,
        )
        invalidate_setting_cache(RESOURCE_TTL_SETTING_KEY)
        await show_ads_panel(update, context)
    elif action == "protection_toggle":
        if update.effective_chat.type != ChatType.PRIVATE:
            await query.message.reply_text("请在机器人私聊中修改禁止转发设置。", protect_content=await is_content_protected())
            return True
        await execute_db(
            "INSERT INTO bot_settings (setting_key, setting_value, updated_by) "
            "VALUES (%s, 'true', %s) ON CONFLICT (setting_key) DO UPDATE SET "
            "setting_value = CASE WHEN bot_settings.setting_value = 'true' "
            "THEN 'false' ELSE 'true' END, "
            "updated_by = EXCLUDED.updated_by, updated_at = NOW()",
            (CONTENT_PROTECTION_SETTING_KEY, query.from_user.id),
            commit=True,
        )
        invalidate_setting_cache(CONTENT_PROTECTION_SETTING_KEY)
        await show_ads_panel(update, context)
    elif action == "send_all_toggle":
        if update.effective_chat.type != ChatType.PRIVATE:
            await query.message.reply_text("请在机器人私聊中修改该设置。", protect_content=await is_content_protected())
            return True
        await execute_db(
            "INSERT INTO bot_settings (setting_key, setting_value, updated_by) "
            "VALUES (%s, 'true', %s) ON CONFLICT (setting_key) DO UPDATE SET "
            "setting_value = CASE WHEN bot_settings.setting_value = 'true' "
            "THEN 'false' ELSE 'true' END, "
            "updated_by = EXCLUDED.updated_by, updated_at = NOW()",
            (SEND_ALL_AT_ONCE_SETTING_KEY, query.from_user.id),
            commit=True,
        )
        invalidate_setting_cache(SEND_ALL_AT_ONCE_SETTING_KEY)
        await show_ads_panel(update, context)
    elif action == "membership_toggle":
        currently_enabled = await is_membership_required()
        if not currently_enabled and not membership_configured():
            await query.message.reply_text(
                "❌ 无法开启入群验证。请先在部署环境中设置 REQUIRED_GROUP_ID 和 GROUP_INVITE_LINK。"
            , protect_content=await is_content_protected())
            return True
        new_value = "false" if currently_enabled else "true"
        await execute_db(
            '''
            UPDATE bot_settings
            SET setting_value = %s, updated_by = %s, updated_at = NOW()
            WHERE setting_key = %s
            ''',
            (new_value, query.from_user.id, MEMBERSHIP_SETTING_KEY),
            commit=True,
        )
        invalidate_setting_cache(MEMBERSHIP_SETTING_KEY)
        await show_ads_panel(update, context)
    elif action == "broadcast":
        context.user_data.pop("ad_edit", None)
        context.user_data.pop("broadcast_draft", None)
        context.user_data["broadcast_state"] = "awaiting_message"
        await query.message.reply_text(
            "📣 <b>请发送要广播的消息</b>\n\n"
            "你可以先在 Telegram 输入框中设置粗体、斜体、链接等格式，也可以发送图片、视频或文件并填写说明文字。\n\n"
            "机器人会先显示预览，不会立即群发。发送 /adcancel 可取消。",
            parse_mode="HTML",
            protect_content=await is_content_protected(),
        )
    elif action == "broadcast_cancel":
        context.user_data.pop("broadcast_state", None)
        context.user_data.pop("broadcast_draft", None)
        await query.edit_message_text("✅ 已取消广播。")
    elif action == "broadcast_confirm":
        draft = context.user_data.get("broadcast_draft")
        if context.user_data.get("broadcast_state") != "awaiting_confirmation" or not draft:
            await query.edit_message_text("⚠️ 广播原稿已失效，请返回 /ads 重新操作。")
            return True
        target_count = await execute_db(
            "SELECT COUNT(*) FROM bot_users WHERE is_blocked = FALSE",
            fetch_one=True,
        )
        log_row = await execute_db(
            '''
            INSERT INTO broadcasts (admin_id, source_chat_id, source_message_id, total_count)
            VALUES (%s, %s, %s, %s) RETURNING id
            ''',
            (query.from_user.id, draft["chat_id"], draft["message_id"], target_count[0]),
            fetch_one=True,
            commit=True,
        )
        await query.edit_message_text(
            f"📣 <b>正在广播…</b>\n\n进度：0/{target_count[0]}",
            parse_mode="HTML",
        )
        status_message = query.message
        context.application.create_task(
            run_broadcast(
                context,
                log_row[0],
                draft["chat_id"],
                draft["message_id"],
                status_message.chat_id,
                status_message.message_id,
            ),
            update=update,
            name=f"broadcast-{log_row[0]}",
        )
        context.user_data.pop("broadcast_state", None)
        context.user_data.pop("broadcast_draft", None)
    elif slot not in AD_SLOTS:
        await query.message.reply_text("无效的广告位。", protect_content=await is_content_protected())
    elif action == "slot":
        context.user_data.pop("ad_edit", None)
        await show_ad_slot_panel(update, context, slot)
    elif action in {"colors", "color_pick", "color_save"}:
        await handle_button_colors(update, context, slot, action, parts)
    elif action == "toggle":
        ad_state = await execute_db(
            "SELECT enabled, ad_text, ad_text_html, CASE WHEN buttons <> '[]'::jsonb THEN 'buttons' ELSE button_url END FROM ad_slots WHERE slot = %s",
            (slot,),
            fetch_one=True,
        )
        enabled, ad_text, ad_text_html, button_url = ad_state
        if not enabled and not (ad_text.strip() or ad_text_html.strip() or button_url.strip()):
            await query.message.reply_text("⚠️ 请至少设置广告文字或按钮链接中的任意一项，再开启广告位。", protect_content=await is_content_protected())
            return True
        await execute_db(
            "UPDATE ad_slots SET enabled = NOT enabled, updated_by = %s, updated_at = NOW() WHERE slot = %s",
            (query.from_user.id, slot),
            commit=True,
        )
        invalidate_ad_cache(slot)
        await show_ad_slot_panel(update, context, slot)
    elif action == "clear":
        await execute_db(
            "UPDATE ad_slots SET enabled = FALSE, ad_text = '', ad_text_html = '', button_text = '查看详情', button_url = '', buttons = '[]'::jsonb, updated_by = %s, updated_at = NOW() WHERE slot = %s",
            (query.from_user.id, slot),
            commit=True,
        )
        invalidate_ad_cache(slot)
        context.user_data.pop("ad_edit", None)
        await show_ad_slot_panel(update, context, slot)
    elif action in {"edit_text", "edit_url", "edit_button", "edit_buttons"}:
        field = action.removeprefix("edit_")
        context.user_data["ad_edit"] = {"slot": slot, "field": field}
        prompts = {
            "buttons": (
                "请发送完整按钮布局，每次保存会替换原布局：\n\n"
                "单个：\n按钮文字 - t.me/LinkExample\n\n"
                "同一行多个（用 && 或 | 分隔，例如一行 3 个）：\n"
                "按钮一 - t.me/a && 按钮二 - t.me/b && 按钮三 - t.me/c\n"
                "或：\n"
                "按钮一 - t.me/a | 按钮二 - t.me/b | 按钮三 - t.me/c\n\n"
                "多行：换行即可，每行填写一组按钮。\n"
                "弹窗：\n按钮文字 - popup:弹窗文本\n\n"
                "颜色无需输入：保存后返回广告位，点击「🎨 点选按钮颜色」即可。\n\n"
                "最多 20 行、每行 8 个、共 40 个按钮；弹窗最多 200 字符。\n"
                "发送 none 清空多按钮布局，恢复旧版单按钮（如已设置）。"
            ),
            "text": (
                f"请发送新的广告文案（最多 {MAX_AD_TEXT_LENGTH} 个字符）。\n"
                "支持 Telegram 粗体、斜体、下划线、删除线、隐藏内容、代码和超链接格式。"
            ),
            "url": "请发送新的跳转链接（http、https 或 tg://），发送 none 可移除链接。",
            "button": "请发送新的按钮文字（最多 32 个字符）。",
        }
        await query.message.reply_text(prompts[field] + "\n发送 /adcancel 可取消。", protect_content=await is_content_protected())
    return True


async def process_ad_admin_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    edit = context.user_data.get("ad_edit")
    if not edit or not is_admin(update.effective_user.id if update.effective_user else None):
        return False
    value = update.message.text.strip()
    slot, field = edit["slot"], edit["field"]
    if field == "admin_add":
        raw_tokens = [tok.strip() for tok in re.split(r"[\s,，]+", value) if tok.strip()]
        if not raw_tokens or not all(tok.isdigit() and int(tok) > 0 for tok in raw_tokens):
            await update.message.reply_text(
                "❌ 请输入有效的数字 Telegram 用户 ID（多个用逗号或空格分隔），或发送 /adcancel 取消。",
                protect_content=await is_content_protected(),
            )
            return True
        added_ids = sorted({int(tok) for tok in raw_tokens})
        for uid in added_ids:
            await execute_db(
                "INSERT INTO admin_whitelist (user_id, added_by) VALUES (%s, %s) ON CONFLICT (user_id) DO NOTHING",
                (uid, update.effective_user.id),
                commit=True,
            )
            DYNAMIC_ADMIN_IDS.add(uid)
        context.user_data.pop("ad_edit", None)
        id_str = "、".join(str(uid) for uid in added_ids)
        await update.message.reply_text(
            f"✅ 已添加到管理员白名单：{id_str}",
            protect_content=await is_content_protected(),
        )
        await show_admin_whitelist_panel(update, context)
        return True
    if field == "buttons":
        try:
            rows = parse_ad_buttons(value)
        except ValueError as exc:
            await update.message.reply_text(str(exc), protect_content=await is_content_protected())
            return True
        for row in rows:
            for button in row:
                if "popup" in button:
                    body = button["popup"]
                    await execute_db(
                        "INSERT INTO ad_popups (id, body) VALUES (%s, %s) ON CONFLICT (id) DO NOTHING",
                        (hashlib.sha256(body.encode()).hexdigest()[:32], body), commit=True,
                    )
        await execute_db(
            "UPDATE ad_slots SET buttons = %s::jsonb, updated_by = %s, updated_at = NOW() WHERE slot = %s",
            (json.dumps(rows, ensure_ascii=False), update.effective_user.id, slot), commit=True,
        )
        invalidate_ad_cache(slot)
        context.user_data.pop("ad_edit", None)
        await update.message.reply_text("✅ 按钮布局已保存。", protect_content=await is_content_protected())
        await show_ad_slot_panel(update, context, slot)
        ad = await get_ad(slot)
        if rows:
            preview = ("", "", "", False, rows)
            await update.message.reply_text("按钮效果预览：", reply_markup=InlineKeyboardMarkup(ad_button_rows(preview)), protect_content=await is_content_protected())
        return True
    if field == "text":
        if not value or len(value) > MAX_AD_TEXT_LENGTH:
            await update.message.reply_text(f"文案必须为 1–{MAX_AD_TEXT_LENGTH} 个字符，请重新发送。", protect_content=await is_content_protected())
            return True
        # text_html 会保留管理员在 Telegram 中设置的链接、粗体、斜体等实体，
        # 同时自动转义手工输入的 HTML 标签，避免格式注入。
        html_value = update.message.text_html
        await execute_db(
            '''
            UPDATE ad_slots
            SET ad_text = %s, ad_text_html = %s, updated_by = %s, updated_at = NOW()
            WHERE slot = %s
            ''',
            (value, html_value, update.effective_user.id, slot),
            commit=True,
        )
        invalidate_ad_cache(slot)
        context.user_data.pop("ad_edit", None)
        await update.message.reply_text("✅ 已保存，并保留原消息中的文字格式与超链接。", protect_content=await is_content_protected())
        await show_ad_slot_panel(update, context, slot)
        return True
    elif field == "url":
        if value.lower() == "none":
            value = ""
        elif len(value) > 500 or not is_valid_ad_url(value):
            await update.message.reply_text("链接无效。请发送 http、https 或 tg:// 开头的完整链接，或发送 none 移除。", protect_content=await is_content_protected())
            return True
        column, value_to_save = "button_url", value
    else:
        if not value or len(value) > 32:
            await update.message.reply_text("按钮文字必须为 1–32 个字符，请重新发送。", protect_content=await is_content_protected())
            return True
        column, value_to_save = "button_text", value

    # column 只来自上方固定白名单，不接受用户输入。
    await execute_db(
        f"UPDATE ad_slots SET {column} = %s, updated_by = %s, updated_at = NOW() WHERE slot = %s",
        (value_to_save, update.effective_user.id, slot),
        commit=True,
    )
    context.user_data.pop("ad_edit", None)
    invalidate_ad_cache(slot)
    await update.message.reply_text("✅ 已保存。", protect_content=await is_content_protected())
    await show_ad_slot_panel(update, context, slot)
    return True


async def ad_cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id if update.effective_user else None):
        return
    context.user_data.pop("ad_edit", None)
    context.user_data.pop("broadcast_state", None)
    context.user_data.pop("broadcast_draft", None)
    await update.effective_message.reply_text("已取消本次编辑。", protect_content=await is_content_protected())
    await show_ads_panel(update, context)

# --- 按钮回调处理器 ---
async def button_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query

    if query.data.startswith("adpopup:"):
        row = await execute_db("SELECT body FROM ad_popups WHERE id = %s", (query.data.split(":", 1)[1],), fetch_one=True)
        try:
            await query.answer(row[0] if row else "该弹窗已失效。", show_alert=True)
        except BadRequest:
            pass
        return
    parts = query.data.split(":")
    if parts[0] == "ad":
        await handle_ad_callback(update, context, parts)
        return

    if parts[0] in ("fav", "like") and len(parts) >= 2:
        share_id = parts[1]
        user_id = query.from_user.id
        file_row = await execute_db(
            "SELECT message_id, file_caption FROM files WHERE share_id = %s",
            (share_id,),
            fetch_one=True,
        )
        if not file_row:
            try:
                await query.answer("该资源已不存在。", show_alert=True)
            except BadRequest:
                pass
            return
        message_ids_str, file_caption = file_row
        total_files = len([i for i in message_ids_str.split(",") if i.strip()])
        if parts[0] == "fav":
            existing = await execute_db(
                "SELECT 1 FROM user_favorites WHERE user_id = %s AND share_id = %s",
                (user_id, share_id),
                fetch_one=True,
            )
            if existing:
                await execute_db(
                    "DELETE FROM user_favorites WHERE user_id = %s AND share_id = %s",
                    (user_id, share_id),
                    commit=True,
                )
                toast = "已取消收藏"
            else:
                await execute_db(
                    "INSERT INTO user_favorites (user_id, share_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                    (user_id, share_id),
                    commit=True,
                )
                toast = "⭐ 已加入收藏"
        else:
            existing = await execute_db(
                "SELECT 1 FROM share_likes WHERE user_id = %s AND share_id = %s",
                (user_id, share_id),
                fetch_one=True,
            )
            if existing:
                await execute_db(
                    "DELETE FROM share_likes WHERE user_id = %s AND share_id = %s",
                    (user_id, share_id),
                    commit=True,
                )
                toast = "已取消点赞"
            else:
                await execute_db(
                    "INSERT INTO share_likes (user_id, share_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                    (user_id, share_id),
                    commit=True,
                )
                toast = "❤️ 点赞成功"
        try:
            await query.answer(toast)
        except BadRequest:
            pass
        title, is_favorited, like_count = await get_share_panel_meta(share_id, user_id, file_caption)
        resource_ttl = await get_resource_ttl()
        send_all = await is_send_all_at_once()
        total_pages = max(1, (total_files + FILES_PER_PAGE - 1) // FILES_PER_PAGE)
        pagination_rows = [] if send_all else create_pagination_keyboard(1, total_pages, "spage", share_id)
        panel_text, panel_markup = build_resource_control_panel(
            share_id=share_id,
            title=title,
            total_files=total_files,
            bot_username=context.bot_data.get("bot_username", ""),
            resource_ttl=resource_ttl,
            is_favorited=is_favorited,
            like_count=like_count,
            pagination_rows=pagination_rows,
            page=1,
            total_pages=total_pages,
            send_all=send_all,
        )
        try:
            await query.edit_message_text(
                panel_text,
                parse_mode="HTML",
                reply_markup=panel_markup,
                disable_web_page_preview=True,
            )
        except BadRequest:
            pass
        return

    # ★ 修复：捕获 Query is too old 错误
    try:
        await query.answer()
    except BadRequest as e:
        if "Query is too old" in str(e):
            logger.warning("回调查询已过期，忽略。")
        else:
            logger.error(f"Callback answer error: {e}")
    except Exception as e:
        logger.error(f"Callback unexpected error: {e}")

    action = parts[0]

    if action == "close_panel":
        last_page_ids = context.user_data.pop('last_page_file_ids', [])
        if last_page_ids:
            try:
                await context.bot.delete_messages(chat_id=query.message.chat_id, message_ids=last_page_ids)
            except Exception:
                pass
        try:
            await query.message.delete()
        except Exception:
            pass
        return
    if action == "rec":
        tab = parts[1] if len(parts) > 1 else "hot"
        if tab == "random":
            random_share_id = await fetch_random_share_id()
            if not random_share_id:
                await query.message.reply_text("📭 暂无可随机查看的资源。", protect_content=await is_content_protected())
                return
            await show_shared_files_page(update, context, share_id=random_share_id, page=1, record_visit=True)
            return
        await show_recommend_panel(update, context, tab=tab)
        return
    if action == "favpage" and len(parts) >= 2:
        await show_favorites_panel(update, context, page=int(parts[1]))
        return
    if action == "histpage" and len(parts) >= 2:
        await show_history_panel(update, context, page=int(parts[1]))
        return
    
    # 清理旧消息
    if action == "spage":
        last_page_ids = context.user_data.pop('last_page_file_ids', [])
        if last_page_ids:
            try: await context.bot.delete_messages(chat_id=query.message.chat_id, message_ids=last_page_ids)
            except: pass
        
        last_panel_id = context.user_data.pop('last_control_panel_id', None)
        if last_panel_id:
            try: await context.bot.delete_message(chat_id=query.message.chat_id, message_id=last_panel_id)
            except: pass

    if action == "keyword":
        if query.message.chat.type != ChatType.PRIVATE:
            return
        share_id = parts[1]
        owner = await execute_db("SELECT uploader_id FROM files WHERE share_id = %s", (share_id,), fetch_one=True)
        if not owner or owner[0] != query.from_user.id:
            await query.message.reply_text("您只能设置自己上传的资源关键词。", protect_content=await is_content_protected())
            return
        context.user_data['keyword_share_id'] = share_id
        current = await execute_db("SELECT keyword FROM resource_keywords WHERE share_id = %s ORDER BY keyword", (share_id,), fetch_all=True)
        await query.message.reply_text(
            "当前关键词：" + ("、".join(row[0] for row in current) or "未设置") +
            "\n请发送新关键词，多个词用逗号分隔（最多 10 个，每个最多 50 字）。\n关键词全局唯一，所有用户之间不能重复；重复时不保存，原设置不变。\n设置后群友发送完整关键词即可获取链接，链接消息 5 分钟后删除。\n发送“清除关键词”取消关联，/cancel 退出。"
        , protect_content=await is_content_protected())
    elif action == "page":
        await show_my_files_page(update, context, page=int(parts[1]))
    elif action == "spage":
        if len(parts) >= 3:
            await show_shared_files_page(update, context, share_id=parts[2], page=int(parts[1]))
    elif action == "delete":
        if len(parts) < 3: return
        share_id, current_page = parts[1], int(parts[2])
        user_id = query.from_user.id
        
        try:
            # ★ 改为异步 DB 查询
            result = await execute_db("SELECT uploader_id, message_id FROM files WHERE share_id = %s", (share_id,), fetch_one=True)

            if not result:
                try: await query.message.reply_text("🤔 文件好像已经被删除了。", protect_content=await is_content_protected())
                except: pass
                await show_my_files_page(update, context, page=current_page) # 刷新
                return

            uploader_id, message_ids_str = result
            if uploader_id != user_id:
                try: await query.message.reply_text("🚫 您没有权限删除此文件。", protect_content=await is_content_protected())
                except: pass
                return

            # ★ 改为异步 DB 删除
            await execute_db("DELETE FROM files WHERE share_id = %s", (share_id,), commit=True)
            
            # 删除后刷新页面
            await show_my_files_page(update, context, page=current_page)

            # 尝试删除频道消息
            try:
                message_ids = [int(i) for i in message_ids_str.split(',')]
                await context.bot.delete_messages(chat_id=PRIVATE_CHANNEL_ID, message_ids=message_ids)
            except Exception as e:
                logger.warning(f"从频道删除消息失败 (可能太旧): {e}")

        except Exception as e:
            logger.error(f"删除操作失败: {e}")
            
    elif action == "info":
        share_id = parts[1]
        bot_username = context.bot_data.get('bot_username', '')
        link = f"https://t.me/{bot_username}?start={share_id}"
        await query.message.reply_text(f"这是您选择的文件的分享链接：\n`{link}`", parse_mode="Markdown", protect_content=await is_content_protected())
    elif action == "noop":
        return

def escape_markdown_v2(text: str) -> str:
    escape_chars = r'_*[]()~`>#+-=|{}.!'
    return re.sub(f'([{re.escape(escape_chars)}])', r'\\\1', text)

@require_group_membership
async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_chat.type != ChatType.PRIVATE: return
    if not is_admin(update.effective_user.id if update.effective_user else None):
        await update.message.reply_text("🚫 仅管理员支持上传文件。", protect_content=await is_content_protected())
        return
    context.user_data.clear()
    context.user_data['state'] = 'awaiting_file'
    context.user_data['session_message_ids'] = []
    context.user_data['session_file_count'] = 0
    keyboard = ReplyKeyboardMarkup([[KeyboardButton(text=FINISH_UPLOAD_BUTTON_TEXT)]], resize_keyboard=True, one_time_keyboard=False)
    await update.message.reply_text("好的，请发送文件或相册。\n发送完毕后，点击“完成上传”生成链接。", reply_markup=keyboard, protect_content=await is_content_protected())

async def generate_unique_share_id() -> str:
    """生成不重复的四位纯数字分享后缀（0000–9999），极端满额时自动回退五位数字。"""
    for _ in range(50):
        candidate = f"{secrets.randbelow(10000):04d}"
        exists = await execute_db(
            "SELECT 1 FROM files WHERE share_id = %s",
            (candidate,),
            fetch_one=True,
        )
        if not exists:
            return candidate
    row = await execute_db(
        """
        SELECT LPAD(n::text, 4, '0')
        FROM generate_series(0, 9999) AS n
        WHERE NOT EXISTS (SELECT 1 FROM files WHERE share_id = LPAD(n::text, 4, '0'))
        ORDER BY RANDOM()
        LIMIT 1
        """,
        fetch_one=True,
    )
    if row:
        return row[0]
    while True:
        candidate = str(secrets.randbelow(90000) + 10000)
        exists = await execute_db(
            "SELECT 1 FROM files WHERE share_id = %s",
            (candidate,),
            fetch_one=True,
        )
        if not exists:
            return candidate


async def _send_upload_log(bot, log_msg: str) -> None:
    try:
        await bot.send_message(
            chat_id=PRIVATE_CHANNEL_ID,
            text=log_msg,
            parse_mode="MarkdownV2",
            disable_web_page_preview=True,
        )
    except Exception as exc:
        logger.warning("发送上传日志失败: %s", exc)


async def finish_upload_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.effective_user: return
    if update.effective_chat.type != ChatType.PRIVATE: return
    if not is_admin(update.effective_user.id):
        return

    protected = await is_content_protected()
    # 等待后台批处理完成（0.1s 步长，超过 0.5s 才发提示）
    wait_msg = None
    wait_count = 0
    if context.user_data.get('is_processing'):
        while context.user_data.get('is_processing') and wait_count < 300:
            if wait_count == 5 and wait_msg is None:
                wait_msg = await update.message.reply_text("⏳ 正在处理接收到的文件，请稍候...", protect_content=protected)
            await asyncio.sleep(0.1)
            wait_count += 1
        if wait_msg is not None:
            try: await wait_msg.delete()
            except: pass
        if context.user_data.get('is_processing'):
            await update.message.reply_text("文件仍在处理中，请稍等几秒后再次点击“完成上传”。", protect_content=protected)
            return

    user = update.effective_user
    user_id = user.id

    session_message_ids = sorted(set(context.user_data.pop('session_message_ids', [])))
    total_files = len(session_message_ids)
    context.user_data.pop('session_file_count', 0)
    context.user_data['is_processing'] = False

    if session_message_ids:
        try:
            bot_username = context.bot_data.get('bot_username')
            ids_str = ",".join(map(str, session_message_ids))
            file_type = "合集"
            share_id = None
            for _ in range(5):
                candidate = await generate_unique_share_id()
                caption = f"资源 {candidate}"
                try:
                    await execute_db(
                        "INSERT INTO files (share_id, message_id, uploader_id, file_caption, file_type) VALUES (%s, %s, %s, %s, %s)",
                        (candidate, ids_str, user_id, caption, file_type),
                        commit=True,
                    )
                    share_id = candidate
                    break
                except psycopg2.errors.UniqueViolation:
                    continue
            if not share_id:
                raise RuntimeError("无法分配唯一的四位分享编号")
            final_link = f"https://t.me/{bot_username}?start={share_id}"
            schedule_live_dashboard_refresh(context)

            ad = await get_ad("upload_done")
            user_message = (
                f"🎉 <b>上传完成</b>\n\n"
                f"已收好 {total_files} 个文件。\n\n"
                f"🔗 <b>分享链接</b>\n<code>{html.escape(final_link)}</code>"
                f"{format_ad_html(ad, include_link=False)}"
            )
            await update.message.reply_text(
                text=user_message + "\n\n🔑 想让群友用关键词领取？点下方按钮设置。",
                parse_mode="HTML",
                disable_web_page_preview=True,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔑 设置关键词", callback_data=f"keyword:{share_id}")]] + ad_button_rows(ad)),
                protect_content=protected,
            )

            # 私有频道日志后台异步发送，不阻塞用户
            escaped_link = escape_markdown_v2(final_link)
            escaped_name = escape_markdown_v2(user.full_name)
            log_msg = f"*New Upload*\nUser: {escaped_name}\nFiles: {total_files}\nLink: {escaped_link}"
            asyncio.create_task(_send_upload_log(context.bot, log_msg))

        except Exception as e:
            logger.error(f"生成链接失败: {e}")
            await update.message.reply_text(text="❌ 生成链接时发生错误，请稍后再试。", protect_content=protected)
    else:
        await update.message.reply_text(text="⚠️ 本次没有上传文件。", protect_content=protected)

    context.user_data.clear()
    context.user_data['state'] = 'default'
    keyboard = build_main_reply_keyboard(user_id)
    await update.message.reply_text("会话结束，发送 1 可再次上传。", reply_markup=keyboard, protect_content=protected)

async def cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.effective_user: return
    if update.effective_chat.type != ChatType.PRIVATE:
        await update.message.reply_text("请在私聊中使用。", do_quote=True, protect_content=await is_content_protected())
        return
    context.user_data.clear()
    context.user_data['state'] = 'default'
    keyboard = build_main_reply_keyboard(update.effective_user.id)
    await update.message.reply_text("✅ 已取消当前上传。", reply_markup=keyboard, protect_content=await is_content_protected())

async def process_and_collect_files_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    job = context.job
    user_id, chat_id, message_ids = job.data
    batch_key = job.name
    if batch_key and batch_key in context.bot_data:
        batch_data = context.bot_data.pop(batch_key, {})
        if batch_data.get('message_ids'):
            message_ids = batch_data['message_ids']
    forwarded_ids = []
    try:
        ordered_ids = sorted(set(message_ids))
        for idx in range(0, len(ordered_ids), 10):
            chunk = ordered_ids[idx:idx + 10]
            for attempt in range(3):
                try:
                    forwarded = await context.bot.forward_messages(
                        PRIVATE_CHANNEL_ID, chat_id, chunk, read_timeout=60.0
                    )
                    forwarded_ids.extend(msg.message_id for msg in forwarded)
                    break
                except RetryAfter as exc:
                    delay = exc.retry_after.total_seconds() if hasattr(exc.retry_after, 'total_seconds') else float(exc.retry_after)
                    await asyncio.sleep(delay + 1.0)
                except TimedOut:
                    if attempt == 2:
                        raise
                    await asyncio.sleep(1.0)
    except Exception as e:
        logger.error(f"处理文件Job失败: {e}")
    finally:
        if forwarded_ids:
            if user_id not in context.application.user_data:
                context.application.user_data[user_id] = {}
            user_data = context.application.user_data[user_id]
            user_data.setdefault('session_message_ids', []).extend(forwarded_ids)
            user_data['session_file_count'] = len(user_data['session_message_ids'])
        if user_id in context.application.user_data:
            user_data = context.application.user_data[user_id]
            pending_jobs = max(0, user_data.get('pending_file_jobs', 1) - 1)
            user_data['pending_file_jobs'] = pending_jobs
            user_data['is_processing'] = pending_jobs > 0

@require_group_membership
async def file_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_chat.type != ChatType.PRIVATE: return
    if not is_admin(update.effective_user.id if update.effective_user else None):
        await update.message.reply_text("🚫 仅管理员支持上传文件。", protect_content=await is_content_protected())
        return
    if context.user_data.get('state') != 'awaiting_file':
        await update.message.reply_text("请先发送 1 开启上传模式。", protect_content=await is_content_protected())
        return

    user = update.effective_user
    context.user_data['is_processing'] = True

    job_name = f"upload_batch:{user.id}"
    batch_context = context.bot_data.setdefault(job_name, {})
    is_new_batch = not batch_context.get('message_ids')
    batch_context.setdefault('message_ids', []).append(update.message.message_id)
    if is_new_batch:
        context.user_data['pending_file_jobs'] = context.user_data.get('pending_file_jobs', 0) + 1

    for job in context.job_queue.get_jobs_by_name(job_name):
        job.schedule_removal()

    context.job_queue.run_once(
        process_and_collect_files_job,
        0.5,
        data=[user.id, update.effective_chat.id, batch_context['message_ids']],
        name=job_name,
    )

    received_count = context.user_data.get('session_received_count', 0) + 1
    context.user_data['session_received_count'] = received_count
    try:
        await update.message.reply_text(
            f"📥 已收到第 {received_count} 个文件",
            do_quote=True,
            protect_content=await is_content_protected(),
        )
    except Exception:
        pass

def normalize_keyword(value: str) -> str:
    return unicodedata.normalize("NFKC", value).strip().casefold()


def parse_keywords(value: str) -> list[str]:
    keywords = [normalize_keyword(part) for part in re.split(r"[,，\n]", value) if part.strip()]
    if len(keywords) != len(set(keywords)):
        raise ValueError("关键词不能重复（英文大小写、全角半角及首尾空格差异视为相同），请修改后重新发送。")
    if not keywords or len(keywords) > 10 or any(len(word) > 50 or word.startswith('/') for word in keywords):
        raise ValueError("请设置 1～10 个关键词，每个最多 50 字，不能以 / 开头。")
    return keywords


async def replace_resource_keywords(share_id, user_id, keywords):
    # Ownership check and replacement are one transaction; conflicts keep old keywords intact.
    def run():
        conn = db_pool.getconn()
        try:
            with conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT uploader_id FROM files WHERE share_id = %s FOR UPDATE", (share_id,))
                    owner = cursor.fetchone()
                    if not owner or owner[0] != user_id:
                        return False
                    cursor.execute("DELETE FROM resource_keywords WHERE share_id = %s", (share_id,))
                    for keyword in keywords:
                        cursor.execute("INSERT INTO resource_keywords (keyword, share_id) VALUES (%s, %s)", (keyword, share_id))
                    new_caption = keywords[0] if keywords else f"资源 {share_id[:6]}"
                    cursor.execute("UPDATE files SET file_caption = %s WHERE share_id = %s", (new_caption, share_id))
            return True
        finally:
            db_pool.putconn(conn)
    return await asyncio.to_thread(run)


async def save_keyword_input(update, context):
    share_id = context.user_data['keyword_share_id']
    try:
        keywords = [] if update.message.text.strip() == "清除关键词" else parse_keywords(update.message.text)
        saved = await replace_resource_keywords(share_id, update.effective_user.id, keywords)
    except ValueError as exc:
        await update.message.reply_text(str(exc), protect_content=await is_content_protected())
        return
    except psycopg2.errors.UniqueViolation:
        await update.message.reply_text("其中有关键词已被其他资源使用，请换个关键词。原来的设置保持不变。", protect_content=await is_content_protected())
        return
    if not saved:
        context.user_data.pop('keyword_share_id', None)
        await update.message.reply_text("资源已删除，或您不是上传者。", protect_content=await is_content_protected())
        return
    context.user_data.pop('keyword_share_id', None)
    await update.message.reply_text(
        "✅ 已设置关键词：" + "、".join(keywords) +
        "\n将机器人加入群并设为管理员后，群友发送完整关键词即可获取资源。链接消息 5 分钟后自动删除。"
        if keywords else "✅ 已清除关键词，原分享链接仍可使用。"
    , protect_content=await is_content_protected())


async def group_keyword_handler(update, context):
    if not update.message or not update.effective_user or update.effective_user.is_bot:
        return
    keyword = normalize_keyword(update.message.text)
    if not keyword or len(keyword) > 50:
        return
    row = await execute_db(
        "SELECT f.share_id, f.message_id FROM resource_keywords k JOIN files f ON f.share_id = k.share_id WHERE k.keyword = %s",
        (keyword,), fetch_one=True,
    )
    if not row:
        return
    file_count = len([i for i in (row[1] or "").split(',') if i.strip()])
    link = f"https://t.me/{context.bot_data['bot_username']}?start={row[0]}"
    message = await update.message.reply_text(
        f"🔑 关键词：{keyword}\n📦 {file_count} 个文件\n🔗 {link}\n\n⏳ 本消息将在 5 分钟后自动删除。",
        disable_web_page_preview=True,
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("📥 获取资源", url=link)]])
    , protect_content=await is_content_protected())
    try:
        await execute_db(
            "INSERT INTO pending_link_deletions (chat_id, message_id) VALUES (%s, %s)",
            (message.chat_id, message.message_id), commit=True,
        )
    except Exception:
        # Never leave an untracked resource reply when persistence fails.
        await message.delete()
        raise


async def delete_expired_links(context):
    rows = await execute_db(
        "SELECT chat_id, message_id FROM pending_link_deletions WHERE delete_at <= NOW() ORDER BY delete_at LIMIT 100",
        fetch_all=True,
    )
    for chat_id, message_id in rows:
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=message_id)
        except RetryAfter as exc:
            delay = exc.retry_after.total_seconds() if hasattr(exc.retry_after, 'total_seconds') else exc.retry_after
            await execute_db(
                "UPDATE pending_link_deletions SET delete_at = NOW() + %s * INTERVAL '1 second' WHERE chat_id = %s AND message_id = %s",
                (delay + 1, chat_id, message_id), commit=True,
            )
            return
        except (BadRequest, Forbidden) as exc:
            if isinstance(exc, BadRequest) and "message to delete not found" in str(exc).lower():
                pass
            else:
                logger.warning("资源链接消息删除失败，稍后重试：chat_id=%s message_id=%s error=%s", chat_id, message_id, type(exc).__name__)
                await execute_db(
                    "UPDATE pending_link_deletions SET delete_at = NOW() + INTERVAL '5 minutes' WHERE chat_id = %s AND message_id = %s",
                    (chat_id, message_id), commit=True,
                )
                continue
        except NetworkError:
            return  # Keep persisted tasks for the next sweep, including after restart.
        await execute_db("DELETE FROM pending_link_deletions WHERE chat_id = %s AND message_id = %s", (chat_id, message_id), commit=True)


async def text_message_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_chat.type == ChatType.CHANNEL: return
    if not update.effective_user: return
    if update.effective_chat.type in (ChatType.GROUP, ChatType.SUPERGROUP):
        await group_keyword_handler(update, context)
        return
    if update.effective_chat.type != ChatType.PRIVATE: return
    if context.user_data.get('keyword_share_id'):
        await save_keyword_input(update, context)
        return
    if await process_ad_admin_input(update, context):
        return
    bot_username = context.bot_data.get('bot_username', '')
    user_text = update.message.text.strip()
    if user_text == "1" and is_admin(update.effective_user.id) and context.user_data.get('state') != 'awaiting_file':
        await button_handler(update, context)
        return
    if user_text in (MENU_RECOMMEND_TEXT, "推荐"):
        await show_recommend_panel(update, context, tab="hot")
        return
    if user_text in (MENU_SEARCH_TEXT, "搜索"):
        await update.message.reply_text(
            "🔍 <b>搜索资源</b>\n\n请直接发送口令或关键词进行搜索~",
            parse_mode="HTML",
            protect_content=await is_content_protected(),
        )
        return
    if user_text in (MENU_FAVORITES_TEXT, "收藏"):
        await show_favorites_panel(update, context, page=1)
        return
    if user_text in (MENU_HISTORY_TEXT, "看过"):
        await show_history_panel(update, context, page=1)
        return
    pattern = re.compile(rf"https?://t\.me/{bot_username}\?start=([A-Za-z0-9_-]+)")
    match = pattern.match(user_text)
    if match:
        context.args = [match.group(1)]
        await start(update, context)
    elif context.user_data.get('state') == 'awaiting_file':
        await update.message.reply_text("请发送文件，或者点击“完成上传”。", protect_content=await is_content_protected())
    else:
        if re.fullmatch(r"[A-Za-z0-9_-]{4,32}", user_text):
            exists = await execute_db(
                "SELECT 1 FROM files WHERE share_id = %s",
                (user_text,),
                fetch_one=True,
            )
            if exists:
                context.args = [user_text]
                await start(update, context)
                return
        await show_search_results(update, context, user_text)

# --- ★★★ 必须添加：初始化后回调 ★★★ ---
async def post_init(application: Application) -> None:
    bot_info = await application.bot.get_me()
    application.bot_data['bot_username'] = bot_info.username
    application.job_queue.run_repeating(delete_expired_links, interval=5, first=1,
                                        name="delete_expired_resource_links")
    application.job_queue.run_repeating(refresh_live_analytics_dashboards, interval=LIVE_DASHBOARD_POLL_SECONDS,
                                        first=LIVE_DASHBOARD_POLL_SECONDS, name=LIVE_DASHBOARD_PERIODIC_JOB_NAME)
    logger.info(f"机器人 {bot_info.username} 已成功初始化。")


async def post_shutdown(application: Application) -> None:
    if db_pool is not None:
        db_pool.closeall()
        logger.info("数据库连接池已关闭。")


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error("处理 Telegram 更新时发生未捕获异常", exc_info=context.error)

def main() -> None:
    # 1. 配置检查与数据库建表
    validate_config()
    init_database_pool()
    setup_database()
    if not ADMIN_IDS:
        logger.warning("未设置 ADMIN_IDS，广告管理面板将无人可以访问。")

    # 2. ★ 优化网络请求与高并发连接池（业务请求与 getUpdates 长轮询分离，防止互相阻塞）
    trequest = HTTPXRequest(
        connection_pool_size=HTTP_CONNECTION_POOL_SIZE,
        read_timeout=20.0,
        write_timeout=20.0,
        connect_timeout=10.0,
        pool_timeout=15.0,
        http_version="1.1",
    )
    get_updates_request = HTTPXRequest(
        connection_pool_size=4,
        read_timeout=35.0,
        write_timeout=20.0,
        connect_timeout=10.0,
        pool_timeout=15.0,
        http_version="1.1",
    )

    # 3. 构建应用（开启高并发更新处理，彻底消除单用户阻塞全局队列）
    builder = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .request(trequest)
        .get_updates_request(get_updates_request)
        .concurrent_updates(BOT_CONCURRENT_UPDATES)
    )
    
    if PROXY_URL:
        builder.proxy(PROXY_URL)
        logger.info("正在使用已配置的代理。")
        
    application = builder.build()

    application.add_handler(TypeHandler(Update, ignore_channel_sync), group=-3)
    application.add_handler(TypeHandler(Update, track_user), group=-2)
    application.add_handler(
        MessageHandler(filters.ALL & ~filters.COMMAND, capture_broadcast_message),
        group=-1,
    )
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("upload", button_handler))
    application.add_handler(CommandHandler("help", help_command))
    application.add_handler(CommandHandler("cancel", cancel_command))
    application.add_handler(CommandHandler("myfiles", my_files_command))
    application.add_handler(CommandHandler("id", id_command))
    application.add_handler(CommandHandler("ads", ads_command))
    application.add_handler(CommandHandler("adcancel", ad_cancel_command))
    application.add_handler(MessageHandler(filters.ChatType.PRIVATE & filters.TEXT & filters.Regex(f'^{UPLOAD_BUTTON_TEXT}$'), button_handler))
    application.add_handler(MessageHandler(filters.ChatType.PRIVATE & filters.TEXT & filters.Regex(f'^{FINISH_UPLOAD_BUTTON_TEXT}$'), finish_upload_handler))
    application.add_handler(MessageHandler(filters.ChatType.PRIVATE & (filters.PHOTO | filters.VIDEO | filters.AUDIO | filters.Document.ALL), file_handler))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_message_handler))
    application.add_handler(CallbackQueryHandler(button_callback_handler))
    application.add_error_handler(error_handler)
    
    logger.info(">>> 机器人正在启动... <<<")
    
    # ★ 启动时丢弃积压更新，防止死锁
    application.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)

if __name__ == '__main__':
    main()
