import os
import logging
import secrets
import re
import asyncio
import functools
import html
import json
import hashlib
import unicodedata
from urllib.parse import urlparse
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
            1, 20,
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
    return bool(user_id and user_id in ADMIN_IDS)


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
        for item in line.split("&&"):
            parts = item.strip().split(" - ", 1)
            if len(parts) != 2:
                raise ValueError(f"第 {line_number} 行格式错误，请使用：按钮文字 - 链接")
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
    await show_button_colors(update, context, slot, notice)


async def get_ad(slot: str) -> Optional[Tuple[str, str, str, bool]]:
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
    return result


def format_ad_html(ad: Optional[Tuple[str, str, str, bool]], include_link: bool = True) -> str:
    if not ad:
        return ""
    ad_text, button_text, button_url, text_is_html = ad[:4]
    block = "\n\n📢 <b>广告</b>"
    if ad_text:
        rendered_text = ad_text if text_is_html else html.escape(ad_text)
        block += f"\n{rendered_text}"
    if button_url and include_link:
        label = html.escape(button_text or "查看详情")
        block += f'\n<a href="{html.escape(button_url, quote=True)}">🔗 {label}</a>'
    return block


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
    await execute_db(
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
        ''',
        (user.id, user.username, user.full_name),
        commit=True,
    )


async def get_resource_ttl() -> int:
    row = await execute_db(
        "SELECT setting_value FROM bot_settings WHERE setting_key = %s",
        (RESOURCE_TTL_SETTING_KEY,), fetch_one=True,
    )
    value = str(row[0]) if row else "3600"
    return int(value) if value in {str(v) for v in RESOURCE_TTL_OPTIONS} else 3600


async def is_send_all_at_once() -> bool:
    row = await execute_db(
        "SELECT setting_value FROM bot_settings WHERE setting_key = %s",
        (SEND_ALL_AT_ONCE_SETTING_KEY,), fetch_one=True,
    )
    return bool(row and str(row[0]).lower() == "true")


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
    """每次发送时读取开关，使管理员修改立即生效。"""
    row = await execute_db(
        "SELECT setting_value FROM bot_settings WHERE setting_key = %s",
        (CONTENT_PROTECTION_SETTING_KEY,),
        fetch_one=True,
    )
    return bool(row and row[0].lower() == "true")


async def is_membership_required() -> bool:
    row = await execute_db(
        "SELECT setting_value FROM bot_settings WHERE setting_key = %s",
        (MEMBERSHIP_SETTING_KEY,),
        fetch_one=True,
    )
    return bool(row and row[0].lower() == "true")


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
    try:
        member = await context.bot.get_chat_member(chat_id=REQUIRED_GROUP_ID, user_id=user_id)
        return member.status not in [ChatMemberStatus.LEFT, ChatMemberStatus.BANNED]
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
    external_bot_link = "https://t.me/jisou?start=a_849529159"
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

# --- 分页显示分享文件 ---
async def show_shared_files_page(update: Update, context: ContextTypes.DEFAULT_TYPE, share_id: str, page: int = 1):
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
        all_ids = [int(i) for i in message_ids_str.split(',')]
        total_files = len(all_ids)

        if total_files == 0:
            await update.effective_message.reply_text("ℹ️ 这个分享里暂时没有文件。", protect_content=await is_content_protected())
            return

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

        # 稍微延迟
        await asyncio.sleep(0.5)

        keyboard = [] if send_all else create_pagination_keyboard(page, total_pages, "spage", share_id)
        ad = await get_ad("file_view")
        keyboard.extend(ad_button_rows(ad))
        reply_markup = InlineKeyboardMarkup(keyboard) if keyboard else None
        if send_all:
            text = f"📂 共 {total_files} 个文件，已全部发送"
        elif total_pages > 1:
            text = f"📂 共 {total_files} 个文件 · 第 {page} / {total_pages} 页"
        else:
            text = f"📂 共 {total_files} 个文件"
        if resource_ttl:
            text += f"\n⏳ {RESOURCE_TTL_OPTIONS[resource_ttl]}后自动清理本次发送的消息"
        if ad:
            text += format_ad_html(ad, include_link=False)
        
        new_panel = await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text=text,
            reply_markup=reply_markup,
            parse_mode="HTML",
            disable_web_page_preview=True
        , protect_content=await is_content_protected())
        context.user_data['last_control_panel_id'] = new_panel.message_id
        await schedule_resource_deletion(context.bot, new_panel.chat_id,
                                         [new_panel.message_id], resource_ttl)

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
        await show_shared_files_page(update, context, share_id=target_share_id, page=1)
        if verification_message:
            try:
                await verification_message.delete()
            except BadRequest:
                pass
    else:
        context.user_data['state'] = 'default'
        keyboard = ReplyKeyboardMarkup([[KeyboardButton(text=UPLOAD_BUTTON_TEXT)]], resize_keyboard=True, one_time_keyboard=False)
        ad = await get_ad("home")
        welcome_text = "👋 <b>欢迎使用文件分享机器人！</b>\n\n点击下方按钮上传文件或相册。\n使用 /help 查看更多指令。"
        await update.message.reply_text(
            welcome_text,
            reply_markup=keyboard,
            parse_mode="HTML",
            disable_web_page_preview=True,
            protect_content=await is_content_protected(),
        )
        if ad:
            rows = ad_button_rows(ad)
            await update.message.reply_text(
                format_ad_html(ad, include_link=False).strip(), parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup(rows) if rows else None,
                disable_web_page_preview=True, protect_content=await is_content_protected(),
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
    keyboard = []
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
    if context.user_data.get("broadcast_state") != "awaiting_message":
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
        await show_ads_panel(update, context)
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
        await show_ad_slot_panel(update, context, slot)
    elif action == "clear":
        await execute_db(
            "UPDATE ad_slots SET enabled = FALSE, ad_text = '', ad_text_html = '', button_text = '查看详情', button_url = '', buttons = '[]'::jsonb, updated_by = %s, updated_at = NOW() WHERE slot = %s",
            (query.from_user.id, slot),
            commit=True,
        )
        context.user_data.pop("ad_edit", None)
        await show_ad_slot_panel(update, context, slot)
    elif action in {"edit_text", "edit_url", "edit_button", "edit_buttons"}:
        field = action.removeprefix("edit_")
        context.user_data["ad_edit"] = {"slot": slot, "field": field}
        prompts = {
            "buttons": (
                "请发送完整按钮布局，每次保存会替换原布局：\n\n"
                "单个：\n按钮文字 - t.me/LinkExample\n\n"
                "同一行多个：\n按钮一 - t.me/LinkExample && 按钮二 - https://example.com\n\n"
                "多行：每行填写一组按钮。\n"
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
    context.user_data.clear()
    context.user_data['state'] = 'awaiting_file'
    context.user_data['session_message_ids'] = []
    context.user_data['session_file_count'] = 0
    keyboard = ReplyKeyboardMarkup([[KeyboardButton(text=FINISH_UPLOAD_BUTTON_TEXT)]], resize_keyboard=True, one_time_keyboard=False)
    await update.message.reply_text("好的，请发送文件或相册。\n发送完毕后，点击“完成上传”生成链接。", reply_markup=keyboard, protect_content=await is_content_protected())

async def finish_upload_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.effective_user: return
    if update.effective_chat.type != ChatType.PRIVATE: return
    
    # 等待后台处理
    wait_count = 0
    if context.user_data.get('is_processing'):
        wait_msg = await update.message.reply_text("⏳ 正在处理接收到的文件，请稍候...", protect_content=await is_content_protected())
        while context.user_data.get('is_processing') and wait_count < 20:
            await asyncio.sleep(0.5)
            wait_count += 1
        try: await wait_msg.delete()
        except: pass
        if context.user_data.get('is_processing'):
            await update.message.reply_text("文件仍在处理中，请稍等几秒后再次点击“完成上传”。", protect_content=await is_content_protected())
            return
    
    processing_message = await update.message.reply_text("🔄 正在生成分享链接...", protect_content=await is_content_protected())
    user = update.effective_user
    user_id = user.id
    
    session_message_ids = context.user_data.pop('session_message_ids', [])
    total_files = context.user_data.pop('session_file_count', 0)
    context.user_data['is_processing'] = False

    if session_message_ids:
        try:
            share_id = secrets.token_urlsafe(8)
            bot_username = context.bot_data.get('bot_username')
            final_link = f"https://t.me/{bot_username}?start={share_id}"
            ids_str = ",".join(map(str, session_message_ids))
            caption = f"批量上传 (共 {total_files} 个文件)"
            file_type = "合集"
            
            # ★ 改为异步 DB 插入
            await execute_db(
                "INSERT INTO files (share_id, message_id, uploader_id, file_caption, file_type) VALUES (%s, %s, %s, %s, %s)",
                (share_id, ids_str, user_id, caption, file_type),
                commit=True
            )
            
            ad = await get_ad("upload_done")
            user_message = (
                f"🎉 <b>上传完成</b>\n\n"
                f"已收好 {total_files} 个文件。\n\n"
                f"🔗 <b>分享链接</b>\n<code>{html.escape(final_link)}</code>"
                f"{format_ad_html(ad, include_link=False)}"
            )
            await processing_message.edit_text(
                text=user_message + "\n\n🔑 想让群友用关键词领取？点下方按钮设置。",
                parse_mode="HTML", disable_web_page_preview=True,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔑 设置关键词", callback_data=f"keyword:{share_id}")]] + ad_button_rows(ad))
            )
            
            # 日志
            escaped_link = escape_markdown_v2(final_link)
            escaped_name = escape_markdown_v2(user.full_name)
            log_msg = f"*New Upload*\nUser: {escaped_name}\nFiles: {total_files}\nLink: {escaped_link}"
            await context.bot.send_message(chat_id=PRIVATE_CHANNEL_ID, text=log_msg, parse_mode="MarkdownV2", disable_web_page_preview=True)
            
        except Exception as e:
            logger.error(f"生成链接失败: {e}")
            await processing_message.edit_text(text="❌ 生成链接时发生错误，请稍后再试。")
    else:
        await processing_message.edit_text(text="⚠️ 本次没有上传文件。")
        
    context.user_data.clear()
    context.user_data['state'] = 'default'
    keyboard = ReplyKeyboardMarkup([[KeyboardButton(text=UPLOAD_BUTTON_TEXT)]], resize_keyboard=True, one_time_keyboard=False)
    await update.message.reply_text("会话结束。再次点击按钮开始新上传。", reply_markup=keyboard, protect_content=await is_content_protected())

async def cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.effective_user: return
    if update.effective_chat.type != ChatType.PRIVATE:
        await update.message.reply_text("请在私聊中使用。", do_quote=True, protect_content=await is_content_protected())
        return
    context.user_data.clear()
    context.user_data['state'] = 'default'
    keyboard = ReplyKeyboardMarkup([[KeyboardButton(text=UPLOAD_BUTTON_TEXT)]], resize_keyboard=True, one_time_keyboard=False)
    await update.message.reply_text("✅ 已取消当前上传。", reply_markup=keyboard, protect_content=await is_content_protected())

async def process_and_collect_files_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    job = context.job
    user_id, chat_id, message_ids = job.data
    try:
        forwarded = await context.bot.forward_messages(PRIVATE_CHANNEL_ID, chat_id, message_ids)
        forwarded_ids = [msg.message_id for msg in forwarded]
        
        if user_id not in context.application.user_data:
            context.application.user_data[user_id] = {}
        
        user_data = context.application.user_data[user_id]
        if 'session_message_ids' not in user_data: user_data['session_message_ids'] = []
        if 'session_file_count' not in user_data: user_data['session_file_count'] = 0
            
        user_data['session_message_ids'].extend(forwarded_ids)
        user_data['session_file_count'] += len(forwarded_ids)
        
    except Exception as e:
        logger.error(f"处理文件Job失败: {e}")
    finally:
        if user_id in context.application.user_data:
            user_data = context.application.user_data[user_id]
            pending_jobs = max(0, user_data.get('pending_file_jobs', 1) - 1)
            user_data['pending_file_jobs'] = pending_jobs
            user_data['is_processing'] = pending_jobs > 0
        media_group_id = job.name
        if media_group_id and media_group_id in context.bot_data: 
            del context.bot_data[media_group_id]

@require_group_membership
async def file_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_chat.type != ChatType.PRIVATE: return
    if context.user_data.get('state') != 'awaiting_file':
        await update.message.reply_text("请先点击 '📤 上传文件' 按钮。", protect_content=await is_content_protected())
        return
    
    user = update.effective_user
    context.user_data['is_processing'] = True 
    
    media_group_id = update.message.media_group_id
    if media_group_id:
        job_name = str(media_group_id)
        group_context = context.bot_data.setdefault(job_name, {})
        is_first_in_group = not group_context.get('message_ids')
        group_context.setdefault('message_ids', []).append(update.message.message_id)
        if is_first_in_group:
            context.user_data['pending_file_jobs'] = context.user_data.get('pending_file_jobs', 0) + 1
            try: await update.message.reply_text("收到相册，正在处理... 全部发完请点完成。", do_quote=True, protect_content=await is_content_protected())
            except: pass
        
        for job in context.job_queue.get_jobs_by_name(job_name): 
            job.schedule_removal()
        
        context.job_queue.run_once(
            process_and_collect_files_job, 
            1.5, 
            data=[user.id, update.effective_chat.id, group_context['message_ids']], 
            name=job_name
        )
    else: 
        context.user_data['pending_file_jobs'] = context.user_data.get('pending_file_jobs', 0) + 1
        try: await update.message.reply_text("收到文件...", do_quote=True, protect_content=await is_content_protected())
        except: pass
        context.job_queue.run_once(
            process_and_collect_files_job, 
            0, 
            data=[user.id, update.effective_chat.id, [update.message.id]]
        )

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
    user_text = update.message.text
    pattern = re.compile(rf"https?://t\.me/{bot_username}\?start=([A-Za-z0-9_-]+)")
    match = pattern.match(user_text)
    if match:
        context.args = [match.group(1)]
        await start(update, context)
    elif context.user_data.get('state') == 'awaiting_file':
        await update.message.reply_text("请发送文件，或者点击“完成上传”。", protect_content=await is_content_protected())
    else:
        await update.message.reply_text("请点击 '📤 上传文件' 按钮开始。", protect_content=await is_content_protected())

# --- ★★★ 必须添加：初始化后回调 ★★★ ---
async def post_init(application: Application) -> None:
    bot_info = await application.bot.get_me()
    application.bot_data['bot_username'] = bot_info.username
    application.job_queue.run_repeating(delete_expired_links, interval=5, first=1,
                                        name="delete_expired_resource_links")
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

    # 2. ★ 优化网络请求 (去除报错参数，强制 HTTP 1.1)
    trequest = HTTPXRequest(
        connection_pool_size=20,
        read_timeout=60.0,
        write_timeout=60.0,
        connect_timeout=30.0,
        pool_timeout=30.0,
        http_version="1.1", 
    )

    # 3. 构建应用
    builder = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .request(trequest)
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
