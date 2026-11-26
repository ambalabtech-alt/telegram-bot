
import time
import json
from google.oauth2.service_account import Credentials as SACreds
import os, io, asyncio, logging, re, threading, sys
URL_RE = re.compile('(?i)\\b((?:https?|ftp)://[^\\s<>]+|www\\.[^\\s<>]+|[a-z0-9.-]+\\.[a-z]{2,}[^\\s<>]*)')

def extract_urls(text: str):
    """Виділяє всі посилання з тексту (http, https, ftp, www, доменні)."""
    return URL_RE.findall(text or '')
from dataclasses import dataclass, field
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
KYIV_TZ = ZoneInfo('Europe/Kyiv')

def now_kyiv() -> datetime:
    return datetime.now(KYIV_TZ)
from typing import Dict, List, Optional, Tuple, Set
from urllib.parse import quote
from dotenv import load_dotenv
from google.cloud import storage
DATE_RE = re.compile('^(\\d{1,2})\\.(\\d{1,2})(?:\\.(\\d{2,4}))?$')
NP_POSTOMAT_REF = 'f9316480-5f2d-425d-bc2c-ac7cd29decf0'
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import Message, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery, ContentType, ReplyKeyboardRemove, PollAnswer

async def _show_np_menu(msg: Message) -> None:
    """Show NP menu with proper clearing and state."""
    await _clear_inline_markup(msg)
    profiles = np_profiles_list(msg.chat.id) if 'np_profiles_list' in globals() else []
    await msg.answer('Доставити замовлення Новою Поштою. Оберіть пункт меню:', reply_markup=np_menu_kb(has_saved=bool(profiles)))
    st = state_by_chat.get(msg.chat.id)
    if st:
        st.prev_step = 'np_menu'
        st.current_step = 'np_menu'

async def _clear_inline_markup(msg: Message) -> None:
    """Best-effort remove lingering inline keyboards from the last inline message we sent."""
    st = state_by_chat.get(msg.chat.id)
    if st and getattr(st, 'last_inline_msg_id', None):
        mid = st.last_inline_msg_id
        try:
            await msg.bot.edit_message_reply_markup(chat_id=msg.chat.id, message_id=mid, reply_markup=None)
        except Exception:
            try:
                await msg.bot.delete_message(chat_id=msg.chat.id, message_id=mid)
            except Exception:
                pass
        st.last_inline_msg_id = None
import aiohttp
import gspread
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseUpload
from google.auth.transport.requests import Request
from google_auth_oauthlib.flow import InstalledAppFlow
from google.oauth2.credentials import Credentials as UserCreds
logging.basicConfig(level=logging.INFO, format='%(levelname)s:%(name)s:%(message)s')
logger = logging.getLogger('ambalab')

DIAG_LOGS = os.getenv('DIAG_LOGS', '1') == '1'

def diag_log(message: str, *args):
    if DIAG_LOGS:
        logger.info('[DIAG] ' + message, *args)

class diag_timer:
    def __init__(self, name: str, **ctx):
        self.name = name
        self.ctx = ctx
        self.start = 0.0

    def __enter__(self):
        self.start = time.perf_counter()
        diag_log('START %s ctx=%s', self.name, self.ctx)
        return self

    def __exit__(self, exc_type, exc, tb):
        duration = time.perf_counter() - self.start
        if duration >= 30:
            level = 'VERY_SLOW'
        elif duration >= 3:
            level = 'SLOW'
        else:
            level = 'OK'
        diag_log(
            'END %s duration=%.3fs level=%s exc=%s ctx=%s',
            self.name,
            duration,
            level,
            exc_type.__name__ if exc_type else '',
            self.ctx,
        )
        return False

import html
def _nonempty_text(s: str, min_len: int = 1) -> bool:
    return bool((s or '').strip()) and len((s or '').strip()) >= min_len

def _text_only(s: str, min_len: int = 1) -> bool:
    """
    Дозволяємо лише літери (укр/лат), пробіли, апостроф/дефіс. Міндовжина — параметром.
    """
    t = (s or '').strip()
    if len(t) < min_len:
        return False
    return re.fullmatch(r"[A-Za-zА-Яа-яЁёІіЇїЄє'’\- ]+", t) is not None

async def _safe_append_row(values: Dict[str, str], msg) -> Optional[int]:
    with diag_timer('safe_append_row', chat_id=getattr(getattr(msg, 'chat', None), 'id', None), order_id=values.get('order_id')):
        try:
            return append_row(values)
        except Exception:
            logger.exception('Sheets append_row failed')
            await msg.answer("Тимчасові складності зі зв'язком. Спробуйте пізніше.")
            return None

async def _append_row_bg(msg: Message, st: "OrderState", values: Dict[str, str]) -> None:
    """
    Створює рядок замовлення у Sheets у фоні, щоби не блокувати чат.
    Робить кілька спроб, якщо Google Sheets тимчасово віддає SSL/мережеву помилку.
    """
    last_error = None
    with diag_timer('append_row_bg.total', chat_id=getattr(msg.chat, 'id', None), order_id=getattr(st, 'order_id', None)):
        for attempt in range(3):
            try:
                # append_row синхронний — виконуємо у пулі потоків, щоб не блокувати event-loop
                with diag_timer('append_row_bg.attempt', attempt=attempt + 1, order_id=getattr(st, 'order_id', None)):
                    row = await asyncio.to_thread(append_row, values)
                st.sheet_row = row
                diag_log('append_row_bg.row_ready chat=%s order=%s row=%s', msg.chat.id, getattr(st, 'order_id', None), row)
                if getattr(st, 'start_failed', False):
                    try:
                        await asyncio.to_thread(set_cell, row, 'status', 'cancelled')
                        diag_log('append_row_bg.cancelled_failed_start chat=%s order=%s row=%s', msg.chat.id, getattr(st, 'order_id', None), row)
                    except Exception:
                        logger.exception('Failed to cancel row after first-prompt failure (row=%s, order=%s)', row, getattr(st, 'order_id', None))
                return
            except Exception as e:
                last_error = e
                logger.exception('Sheets append_row failed (bg), attempt %s/3', attempt + 1)
                if attempt < 2:
                    await asyncio.sleep(1 * (attempt + 1))

    logger.error('Sheets append_row failed completely after retries: %s', last_error)
    # Не валимо діалог — просто делікатно повідомляємо
    try:
        await msg.answer("Тимчасові складності зі зв'язком. Спробуйте пізніше.")
    except Exception:
        pass

async def _safe_set_cell(row: int, col_name: str, value, msg) -> bool:
    """Тихо і безпечно записує дані в Sheets.

    Якщо рядок ще не готовий або зсунувся (сортування/видалення),
    ми НЕ зупиняємо сценарій і НЕ пишемо клієнту.
    Запис відкладаємо і дозаписуємо, коли рядок стане доступним.
    """
    st = state_by_chat.get(msg.chat.id) if msg else None
    diag_log(
        'safe_set_cell.start chat=%s order=%s row=%s col=%s step=%s',
        getattr(getattr(msg, 'chat', None), 'id', None),
        getattr(st, 'order_id', None),
        row,
        col_name,
        getattr(st, 'step', None),
    )
    if not st:
        return True

    # Черга відкладених записів: список пар (col_name, value)
    if not hasattr(st, "_pending_updates"):
        st._pending_updates = []

    # Якщо рядок ще не готовий - дочекаємось появи sheet_row (до ~5 секунд)
    if not row:
        diag_log('safe_set_cell.wait_row chat=%s order=%s col=%s', msg.chat.id, getattr(st, 'order_id', None), col_name)
        for _ in range(10):  # 10 * 0.5s = 5s
            await asyncio.sleep(0.5)
            row = (getattr(st, 'sheet_row', 0) or 0)
            if row:
                break

    # Якщо рядка досі немає - відкладаємо запис і йдемо далі
    if not row:
        diag_log('safe_set_cell.defer_no_row chat=%s order=%s col=%s', msg.chat.id, getattr(st, 'order_id', None), col_name)
        st._pending_updates.append((col_name, value))
        return True

    # Перевіряємо, що поточний row досі належить цьому order_id
    try:
        with diag_timer('safe_set_cell.verify_order_id', row=row, col=col_name, order_id=getattr(st, 'order_id', None)):
            current_oid = (get_cell(row, 'order_id') or '').strip()
    except Exception:
        current_oid = ''

    if getattr(st, 'order_id', None) and current_oid != st.order_id:
        diag_log('safe_set_cell.row_mismatch chat=%s order=%s row=%s current_oid=%s col=%s', msg.chat.id, st.order_id, row, current_oid, col_name)
        with diag_timer('safe_set_cell.find_correct_row', order_id=st.order_id, col=col_name):
            new_row = find_row_by_order_id(st.order_id)
        if new_row:
            row = new_row
            st.sheet_row = new_row
        else:
            # Якщо не знайшли рядок - відкладаємо запис
            diag_log('safe_set_cell.defer_missing_order chat=%s order=%s col=%s', msg.chat.id, st.order_id, col_name)
            st._pending_updates.append((col_name, value))
            return True

    # Спочатку пробуємо злити відкладені записи
    if getattr(st, "_pending_updates", None):
        pending = st._pending_updates
        st._pending_updates = []
        for c, v in pending:
            try:
                with diag_timer('safe_set_cell.flush_pending', row=row, col=c, order_id=getattr(st, 'order_id', None)):
                    set_cell(row, c, v)
            except Exception:
                logger.exception("Sheets: deferred set_cell failed (%s)", c)
                st._pending_updates.append((c, v))

    # Тепер пишемо поточне значення
    try:
        with diag_timer('safe_set_cell.write_current', row=row, col=col_name, order_id=getattr(st, 'order_id', None)):
            set_cell(row, col_name, value)
    except Exception:
        logger.exception('Sheets set_cell(%s) failed', col_name)
        st._pending_updates.append((col_name, value))

    diag_log('safe_set_cell.end chat=%s order=%s row=%s col=%s', msg.chat.id, getattr(st, 'order_id', None), row, col_name)
    return True

async def _safe_set_cells_batch(row: int, values: Dict[str, str], msg) -> bool:
    """Verify the order row once, then write all supplied fields in one request."""
    st = state_by_chat.get(msg.chat.id) if msg else None
    if not st:
        return False

    if not row:
        for _ in range(10):
            await asyncio.sleep(0.5)
            row = int(getattr(st, 'sheet_row', 0) or 0)
            if row:
                break
    if not row:
        st._pending_updates = getattr(st, '_pending_updates', [])
        st._pending_updates.extend(values.items())
        return True

    try:
        current_oid = (await asyncio.to_thread(get_cell, row, 'order_id') or '').strip()
    except Exception:
        current_oid = ''
    if getattr(st, 'order_id', '') and current_oid != st.order_id:
        row = await asyncio.to_thread(find_row_by_order_id, st.order_id)
        if not row:
            st._pending_updates = getattr(st, '_pending_updates', [])
            st._pending_updates.extend(values.items())
            return True
        st.sheet_row = row

    try:
        await asyncio.to_thread(set_cells_batch, row, values)
    except Exception:
        logger.exception('Sheets batch write failed (row=%s, columns=%s)', row, list(values))
        st._pending_updates = getattr(st, '_pending_updates', [])
        st._pending_updates.extend(values.items())
    return True
load_dotenv()
BOOT_TS = int(time.time())
ORDER_PREFIX = 'VZ'
BOT_TOKEN = os.getenv('BOT_TOKEN')
SHEETS_SPREADSHEET_ID = os.getenv('SHEETS_SPREADSHEET_ID')
SHEETS_WORKSHEET_NAME = os.getenv('SHEETS_WORKSHEET_NAME', 'Лист1')
GOOGLE_AUTH_MODE = os.getenv('GOOGLE_AUTH_MODE', 'desktop')
OAUTH_CLIENT_SECRETS_JSON = os.getenv('OAUTH_CLIENT_SECRETS_JSON', 'oauth_client.json')
OAUTH_TOKEN_PATH = os.getenv('OAUTH_TOKEN_PATH', 'token_user.json')
FILES_CHANNEL_ID = int(os.getenv('FILES_CHANNEL_ID', '0'))
DRIVE_PARENT_FOLDER_ID = os.getenv('DRIVE_PARENT_FOLDER_ID', '').strip() or None
LAB_EMAIL = os.getenv('LAB_EMAIL', '').strip() or 'orders@example.com'
ADMIN_CHAT_ID = int(os.getenv('ADMIN_CHAT_ID', '0'))

TECH_CHAT_IDS = [
    6696112381,
    531973310,
    927388073,
]

WORK_CONTACT_CHAT_ID = 8053006968

DRIVE_SHARE_ANYONE = os.getenv('DRIVE_SHARE_ANYONE', '0') == '1'
NOVAPOSHTA_API_KEY = os.getenv('NOVAPOSHTA_API_KEY', '').strip()
assert BOT_TOKEN, 'BOT_TOKEN is empty'
assert SHEETS_SPREADSHEET_ID, 'SHEETS_SPREADSHEET_ID is empty'
assert OAUTH_CLIENT_SECRETS_JSON and os.path.exists(OAUTH_CLIENT_SECRETS_JSON), 'Set OAUTH_CLIENT_SECRETS_JSON and put oauth_client.json next to bot.py'
assert NOVAPOSHTA_API_KEY, 'NOVAPOSHTA_API_KEY is empty'
SCOPES = ['https://www.googleapis.com/auth/spreadsheets', 'https://www.googleapis.com/auth/drive.file', 'https://www.googleapis.com/auth/drive']
PRICE_URL = 'https://drive.google.com/file/d/1kjTVfhkm384f35SkaogaRtDXwPqjFkJc/view?usp=drive_link'
DUE_DATE_TEXT = (
    "Вкажіть дату здачі у форматі ДД.ММ або ДД.ММ.РРРР (наприклад 05.10):\n\n"
    "<b>Строки виготовлення робіт</b>\n"
    "Елайнери — до 3 робочих днів з моменту погодження\n"
    "Сплінт друкований — 7 робочих днів\n"
    "Сплінт фрезерований — 10 робочих днів\n"
    "МР, Хайрекс — 10 робочих днів\n"
    "Апарати на МІ — кожний етап до 10 робочих днів"
)
FILES_BATCH_ACK_DELAY_SEC = float(os.getenv('FILES_BATCH_ACK_DELAY_SEC', '1.2'))
# The FILE_TAIL_TIMEOUT_SEC constant and related tail window logic have been removed.
FILE_TAIL_TIMEOUT_SEC = int(os.getenv('FILE_TAIL_TIMEOUT_SEC', '15'))  # unused
BOT_STATE_SHEET_NAME = os.getenv('BOT_STATE_SHEET_NAME', '_bot_state')

# ---
# Опитування: назви аркушів для журналу та відповідей.
# Лист «Лог_опитувань» зберігає відправлені опитування (campaign_id, chat_id, phone, poll_id, message_id, options_json, status, details).
# Лист «Відповіді_опитувань» зберігає вибори лікарів (timestamp, campaign_id, poll_id, chat_id, phone, answer_index, answer_text, username).
POLL_LOG_SHEET_NAME = 'Лог_опитувань'
POLL_RESPONSES_SHEET_NAME = 'Відповіді_опитувань'

# -----------------------------------------------------------------------------
# Wave upload configuration
#
# The bot groups incoming files and links into "waves" (batches).  A wave is
# considered complete when there has been no new content for a given period of
# time.  The period is configurable via the following constants.  When a wave
# ends the bot sends a single “you can send more or press done” message.  This
# avoids spamming the user with acknowledgements on every file/link and makes
# the upload process smoother.
#
# Increase these values if your users tend to send files slowly (for example if
# they are large) or if you notice the bot splitting a single batch into
# multiple waves.  Decrease them if you need faster feedback.
FILES_WAVE_SILENCE_SEC = float(os.getenv('FILES_WAVE_SILENCE_SEC', '3.0'))
LINKS_WAVE_SILENCE_SEC = float(os.getenv('LINKS_WAVE_SILENCE_SEC', '3.0'))


def get_creds():
    """
    Повертає креденшли для Google API.
    Режими:
      - GOOGLE_AUTH_MODE=desktop  -> Desktop OAuth (InstalledAppFlow) + token_user.json
      - GOOGLE_AUTH_MODE=service  -> Service Account JSON
    За замовчуванням desktop — щоб нічого не міняти у твоїй роботі зараз.
    """
    mode = (os.getenv('GOOGLE_AUTH_MODE', 'desktop') or 'desktop').lower()
    cfg = OAUTH_CLIENT_SECRETS_JSON
    tok = OAUTH_TOKEN_PATH
    if mode == 'service':
        if os.path.exists(cfg):
            return SACreds.from_service_account_file(cfg, scopes=SCOPES)
        raise FileNotFoundError(f'Service Account JSON не знайдено: {cfg}')
    creds = None
    if os.path.exists(tok):
        try:
            creds = UserCreds.from_authorized_user_file(tok, SCOPES)
        except Exception:
            creds = None
    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            flow = InstalledAppFlow.from_client_secrets_file(cfg, SCOPES)
            try:
                creds = flow.run_local_server(port=0)
            except Exception:
                creds = flow.run_console()
        with open(tok, 'w', encoding='utf-8') as f:
            f.write(creds.to_json())
    return creds

def get_google_clients():
    creds = get_creds()
    gc = gspread.authorize(creds)
    sh = gc.open_by_key(SHEETS_SPREADSHEET_ID)
    ws = sh.worksheet(SHEETS_WORKSHEET_NAME)
    drive = build('drive', 'v3', credentials=creds, cache_discovery=False)
    return (gc, sh, ws, drive)
gc, sh, ws, drive = get_google_clients()

# --- Sheets order_id -> row cache (to speed up exact row lookup) ---
ORDER_ROW_CACHE = {"ts": 0.0, "map": {}}
ORDER_ROW_CACHE_TTL = 60  # seconds
ORDER_WRITE_LOCK = threading.Lock()

def append_files_method(row: int, method_key: str):
    """Append unique method keys to the existing 'files_method' column, comma-separated."""
    col = 'files_method'
    prev = (get_cell(row, col) or '').strip()
    parts = [p.strip() for p in prev.split(',') if p.strip()] if prev else []
    if method_key not in parts:
        parts.append(method_key)
        set_cell(row, col, ', '.join(parts))

HEADERS_CACHE: Dict[str, Dict[str, int]] = {}

# --- NP profiles cache --------------------------------------------------------

# Кеш для збережених адрес НП. Використовується для того, щоб не
# читати всю таблицю Лист2 кожного разу при відображенні вибору адреси
# Нової Пошти. Ключ — chat_id, значення — список профілів (словників з
# полями, що відповідають колонкам Лист2).  Кеш наповнюється при
# першому зверненні до np_profiles_list() для конкретного чату та
# оновлюється при додаванні/оновленні адрес через np_profile_upsert().
NP_PROFILES_CACHE: Dict[str, List[dict]] = {}

# Counts presses of the main-menu button "Зробити замовлення".
# The first press starts an order. Further presses are ignored until the bot
# returns this chat to the main menu or the first prompt fails to send.
NEW_ORDER_CLICK_COUNT: Dict[int, int] = {}

def _register_new_order_click(chat_id: int) -> bool:
    count = int(NEW_ORDER_CLICK_COUNT.get(chat_id, 0) or 0) + 1
    NEW_ORDER_CLICK_COUNT[chat_id] = count
    if count > 1:
        diag_log('new_order.click_ignored chat=%s count=%s', chat_id, count)
        return False
    diag_log('new_order.click_first chat=%s', chat_id)
    return True

def _reset_new_order_click_count(chat_id: int, reason: str) -> None:
    old = NEW_ORDER_CLICK_COUNT.pop(chat_id, None)
    if old is not None:
        diag_log('new_order.click_reset chat=%s reason=%s old=%s', chat_id, reason, old)

#
# A simple in-memory cache for mapping Telegram chat IDs to the doctor's phone
# number.  Loading phone numbers from Google Sheets on each order introduces
# noticeable latency.  Instead, we populate this cache once at startup and
# consult it on every order.  When a doctor enters their phone number for
# the first time, we update the cache immediately and persist it to Sheets
# asynchronously in the background.  The cache lives for the lifetime of the
# process; it is rebuilt on restart via `warmup_doctor_phone_cache()`.

DOCTOR_PHONE_CACHE: Dict[str, str] = {}

def warmup_doctor_phone_cache() -> None:
    """
    Populate DOCTOR_PHONE_CACHE with all chat_id → phone mappings from Лист2.

    This function performs a single read of the NP profiles worksheet to
    reconstruct the entire mapping.  It should be called once when the bot
    starts (for example in `_main()`) to avoid repeated expensive scans of
    Google Sheets on every order.  On any error, the cache is left empty.
    """
    global DOCTOR_PHONE_CACHE
    with diag_timer('doctor_phone_cache.warmup'):
        return _warmup_doctor_phone_cache_impl()

def _warmup_doctor_phone_cache_impl() -> None:
    global DOCTOR_PHONE_CACHE
    try:
        ws2 = np_profiles_ws()
        head = np_head(ws2)
        chat_col = head.get('chat_id')
        phone_col = head.get('phone')
        if not (chat_col and phone_col):
            DOCTOR_PHONE_CACHE = {}
            return
        # Read chat_id and phone columns.  If phone column is shorter, missing
        # entries default to empty string.
        chat_vals = ws2.col_values(chat_col)
        phone_vals = ws2.col_values(phone_col)
        cache: Dict[str, str] = {}
        for i, chat_id_val in enumerate(chat_vals):
            cid = str(chat_id_val or '').strip()
            if not cid:
                continue
            ph_val = phone_vals[i] if i < len(phone_vals) else ''
            ph = str(ph_val or '').strip()
            if ph:
                cache[cid] = ph
        DOCTOR_PHONE_CACHE = cache
    except Exception as e:
        logger.exception("Failed to warmup doctor phone cache: %s", e)
        DOCTOR_PHONE_CACHE = {}


def get_headers_map(ws_, cache_key: str, force: bool = False) -> Dict[str, int]:
    if force or cache_key not in HEADERS_CACHE:
        with diag_timer('sheets.headers_map.refresh', cache_key=cache_key, force=force):
            HEADERS_CACHE[cache_key] = {name.strip(): idx + 1 for idx, name in enumerate(_retry_sheets(ws_.row_values, 1))}
    return HEADERS_CACHE[cache_key]

def invalidate_headers_cache(cache_key: Optional[str] = None) -> None:
    if cache_key is None:
        HEADERS_CACHE.clear()
    else:
        HEADERS_CACHE.pop(cache_key, None)

def headers_map(ws_) -> Dict[str, int]:
    cache_key = 'main_ws' if ws_ == ws else f'ws_{id(ws_)}'
    return get_headers_map(ws_, cache_key)

def set_cell(row: int, col_name: str, value):
    with diag_timer('sheets.set_cell', row=row, col=col_name):
        col = headers_map(ws).get(col_name)
        if not col:
            logger.warning('Sheets: column %r not found', col_name)
            return
        _retry_sheets(ws.update_cell, row, col, str(value))

def set_cells_batch(row: int, values: Dict[str, str]) -> None:
    """Write several named columns in one Google Sheets API request."""
    with diag_timer('sheets.set_cells_batch', row=row, columns=list(values)):
        head = headers_map(ws)
        data = []
        for col_name, value in values.items():
            col = head.get(col_name)
            if not col:
                logger.warning('Sheets: column %r not found', col_name)
                continue
            data.append({
                'range': gspread.utils.rowcol_to_a1(row, col),
                'values': [[str(value or '')]],
            })
        if data:
            _retry_sheets(ws.batch_update, data, value_input_option='USER_ENTERED')

def get_cell(row: int, col_name: str) -> str:
    with diag_timer('sheets.get_cell', row=row, col=col_name):
        col = headers_map(ws).get(col_name)
        if not col:
            return ''
        return _retry_sheets(ws.cell, row, col).value

def get_row_snapshot(row: int) -> Dict[str, str]:
    """Read one order row once and return values keyed by column name."""
    with diag_timer('sheets.get_row_snapshot', row=row):
        head = headers_map(ws)
        row_values = _retry_sheets(ws.row_values, row) or []
        return {
            name: (str(row_values[col - 1]) if col - 1 < len(row_values) else '')
            for name, col in head.items()
        }

def find_row_by_order_id(order_id: str) -> int:
    """Знаходимо рядок замовлення СТРОГО по order_id (повний збіг) лише в колонці order_id.

    Оптимізація: використовуємо кеш (dict order_id -> row), щоб не читати колонку з Sheets на кожен запит.
    """
    with diag_timer('sheets.find_row_by_order_id', order_id=order_id):
        return _find_row_by_order_id_impl(order_id)

def _find_row_by_order_id_impl(order_id: str) -> int:
    if not order_id:
        return 0
    head = headers_map(ws)
    col = head.get('order_id')
    if not col:
        return 0

    try:
        target = str(order_id).strip()
        now = time.time()

        # 1) Швидкий шлях: якщо кеш ще "свіжий" — повертаємо з кешу
        if (now - ORDER_ROW_CACHE.get("ts", 0.0)) < ORDER_ROW_CACHE_TTL:
            row = ORDER_ROW_CACHE.get("map", {}).get(target, 0)
            if row:
                return row

        # 2) Оновлюємо кеш (читаємо ТІЛЬКИ колонку order_id)
        vals = _retry_sheets(ws.col_values, col)  # 1..N
        m = {}
        for i, v in enumerate(vals, start=1):
            key = str(v).strip()
            if key:
                m[key] = i  # якщо є дублікати — залишиться останній рядок

        ORDER_ROW_CACHE["map"] = m
        ORDER_ROW_CACHE["ts"] = now

        return m.get(target, 0)

    except Exception:
        logger.exception("Sheets: find_row_by_order_id failed")
        return 0

def append_row(values: Dict[str, str]) -> int:
    """
    Create a new order row strictly below the last row that has any data in A:AE.

    This function intentionally does NOT use ws.append_row for Лист1.
    Google Sheets can mis-detect the table area and append values to the right
    when the sheet has hidden/empty/visually separated columns.

    Rules:
    - read only A:AE;
    - find the last row where at least one cell in A:AE has data;
    - write the new order only to A{row}:AE{row};
    - never write outside A:AE;
    - never reuse empty-looking rows inside the existing table.
    """
    with diag_timer('sheets.append_row', order_id=str(values.get('order_id') or '').strip()):
        return _append_row_impl(values)

def _append_row_impl(values: Dict[str, str]) -> int:
    head = headers_map(ws)
    header_values = _retry_sheets(ws.row_values, 1) or []
    header_values = list(header_values) + [''] * (31 - len(header_values))
    order_id = str(values.get('order_id') or '').strip()
    if not order_id:
        raise RuntimeError("append_row: order_id is required")

    with ORDER_WRITE_LOCK:
        # Read the actual order table area only.
        table = _retry_sheets(ws.get, 'A:AE') or []

        last_used_row = 1  # row 1 is headers
        for row_num, row_vals in enumerate(table, start=1):
            padded = list(row_vals) + [''] * (31 - len(row_vals))
            if any(str(v or '').strip() != '' for v in padded[:31]):
                last_used_row = row_num

        target_row = max(last_used_row + 1, 2)

        # Extend rows if needed. Do not add columns.
        if target_row > ws.row_count:
            _retry_sheets(ws.add_rows, target_row - ws.row_count)

        # Build exactly 31 values for A:AE, aligned by physical column position.
        row_values = []
        for i in range(31):
            header_name = str(header_values[i] or '').strip()
            row_values.append(values.get(header_name, '') if header_name else '')

        # Hard write from column A to AE. This cannot start in S/U or any column to the right.
        _retry_sheets(
            ws.update,
            values=[row_values],
            range_name=f'A{target_row}:AE{target_row}',
            value_input_option='USER_ENTERED'
        )

        # Keep existing order_id lookup cache compatible with the rest of the bot.
        ORDER_ROW_CACHE.setdefault("map", {})[order_id] = target_row
        ORDER_ROW_CACHE["ts"] = time.time()

        return target_row

def update_joined(row: int, col_name: str, items: List[str]) -> str:
    prev = (get_cell(row, col_name) or '').strip()
    merged = (prev + ' ' if prev else '') + ' '.join(items)
    set_cell(row, col_name, merged)
    return merged

def np_profiles_ws():
    return sh.worksheet('Лист2')

def np_head(ws_) -> Dict[str, int]:
    return get_headers_map(ws_, 'np_profiles_ws')

def _is_retryable_sheets_error(e: Exception) -> bool:
    s = str(e)
    retry_markers = ('503', '429', 'Quota exceeded', 'timed out', 'UNAVAILABLE', 'Visibility check was unavailable', 'SSL')
    return any(m in s for m in retry_markers)

def _retry_sheets(fn, *args, retries: int = 3, base_delay: float = 1.0, **kwargs):
    last = None
    fn_name = getattr(fn, '__name__', repr(fn))
    for attempt in range(retries):
        try:
            with diag_timer('sheets.call', fn=fn_name, attempt=attempt + 1, retries=retries):
                return fn(*args, **kwargs)
        except Exception as e:
            last = e
            if attempt >= retries - 1 or not _is_retryable_sheets_error(e):
                raise
            diag_log('sheets.retry fn=%s attempt=%s/%s error=%r', fn_name, attempt + 1, retries, e)
            time.sleep(base_delay * (2 ** attempt))
    raise last

def _restore_order_state_from_sheet(chat_id: int) -> Optional['OrderState']:
    try:
        head = headers_map(ws)
        idx_chat = head.get('chat_id')
        idx_order = head.get('order_id')
        idx_status = head.get('status')
        if not (idx_chat and idx_order and idx_status):
            return None
        rows = _retry_sheets(ws.get_all_values)
        if len(rows) <= 1:
            return None
        active_statuses_exclude = {'order_submitted', 'cancelled', 'cancelled_by_user', 'auto_cancelled'}
        chosen = None
        for rownum in range(len(rows), 1, -1):
            row = rows[rownum - 1]
            chat_val = row[idx_chat - 1].strip() if idx_chat - 1 < len(row) else ''
            status_val = row[idx_status - 1].strip() if idx_status - 1 < len(row) else ''
            order_val = row[idx_order - 1].strip() if idx_order - 1 < len(row) else ''
            if chat_val == str(chat_id) and order_val and status_val not in active_statuses_exclude:
                chosen = (rownum, row)
                break
        if not chosen:
            return None

        rownum, row = chosen
        def rv(col_name: str) -> str:
            c = head.get(col_name)
            return row[c - 1].strip() if c and c - 1 < len(row) else ''

        st = OrderState()
        st.sheet_row = rownum
        st.order_id = rv('order_id')
        st.patient_lastname = rv('patient_lastname')
        st.work_type = rv('work_type')
        due = rv('due_date')
        if due:
            try:
                parsed = parse_date_uk(due)
                st.due_date_iso = parsed.isoformat() if parsed else due
            except Exception:
                st.due_date_iso = due
        st.np_city_ref = rv('np_city_ref')
        st.np_warehouse_ref = rv('np_warehouse_ref')
        files_method = rv('files_method')
        files_ids = rv('files_telegram_id')
        links = rv('links_external')
        notes = rv('notes')
        voice = rv('voice_id')

        st.telegram_file_ids = [p.strip() for p in re.split(r'[\s,]+', files_ids) if p.strip()]
        st.accepted_files_count = len(st.telegram_file_ids)
        st.links_external = [u for u in links.split() if u]
        st.accepted_links_count = len(st.links_external)
        st.accepted_notes_count = int(bool(notes.strip())) + len([v for v in voice.split() if v])

        if not rv('phone'):
            st.step = 'doctor_phone'
        elif not st.patient_lastname:
            st.step = 'patient_lastname'
        elif not st.work_type:
            st.step = 'work_type'
        elif not due:
            st.step = 'due_date'
        elif not files_method:
            st.step = 'np_menu'
        elif 'telegram_upload' in files_method and not st.accepted_files_count:
            st.step = 'await_tele_files'
        elif 'link' in files_method and not st.accepted_links_count:
            st.step = 'await_links'
        elif 'email' in files_method and not rv('email_sent'):
            st.step = 'email_wait_done'
        elif not (notes.strip() or voice.strip()):
            # No notes or voice yet – prompt the doctor whether they want to add any
            st.step = 'await_notes_choice'
        else:
            # Notes or voice messages already exist – stay in await_notes so the doctor can add more or press Done
            st.step = 'await_notes'
        return st
    except Exception:
        logger.exception('Order restore from sheet failed')
        return None

def bot_state_ws():
    return None

def bot_state_head() -> Dict[str, int]:
    return {}

def _bool_to_str(v: bool) -> str:
    return '1' if v else '0'

def _str_to_bool(v: str) -> bool:
    return str(v).strip() in ('1', 'true', 'True', 'yes', 'Yes')

def save_bot_state(chat_id: int, st: 'OrderState') -> None:
    return None

def load_bot_state(chat_id: int) -> Optional['OrderState']:
    return _restore_order_state_from_sheet(chat_id)

def delete_bot_state(chat_id: int) -> None:
    return None

async def save_bot_state_async(chat_id: int, st: 'OrderState') -> None:
    return None

async def load_bot_state_async(chat_id: int) -> Optional['OrderState']:
    return await asyncio.to_thread(load_bot_state, chat_id)

async def delete_bot_state_async(chat_id: int) -> None:
    return None

def np_profile_get(chat_id: int) -> dict:
    ws2 = np_profiles_ws()
    head = np_head(ws2)
    try:
        row = ws2.find(str(chat_id)).row

        def v(k):
            c = head.get(k)
            return ws2.cell(row, c).value if c else ''
        return {'phone': v('phone'), 'recipient_name': v('recipient_name'), 'recipient_phone': v('recipient_phone'), 'np_city_name': v('np_city_name'), 'np_warehouse_desc': v('np_warehouse_desc')}
    except Exception:
        return {}

def np_profile_upsert(chat_id: int, profile: dict):
    """
    MULTI-ROW LOGIC:
    - Для одного chat_id може бути багато адрес (рядків).
    - Якщо знайдено РЯДОК із ТАКОЮ Ж адресою (np_city_ref + np_warehouse_ref + recipient_phone) — оновлюємо його.
    - Інакше додаємо НОВИЙ рядок (append).
    """
    ws2 = np_profiles_ws()
    head = np_head(ws2)
    chat_col = head.get('chat_id')
    if not chat_col:
        row_dict = {h: '' for h in head.keys()}
        row_dict['chat_id'] = str(chat_id)
        for k, v in profile.items():
            if k in head:
                row_dict[k] = str(v or '')
        if head.get('updated_at'):
            row_dict['updated_at'] = datetime.now().strftime('%Y-%m-%d %H:%M')
        ws2.append_row([row_dict.get(h, '') for h in head.keys()], value_input_option='USER_ENTERED')
        return
    try:
        col_vals = ws2.col_values(chat_col)
    except Exception:
        col_vals = []
    target = str(chat_id).strip()
    match_rows = [idx + 1 for idx, val in enumerate(col_vals) if str(val).strip() == target]
    keys = ['np_city_ref', 'np_warehouse_ref', 'recipient_phone']

    def row_value(row_vals, key):
        c = head.get(key)
        return row_vals[c - 1] if c and c - 1 < len(row_vals) else ''
    same_row = None
    for row in match_rows:
        try:
            row_vals = ws2.row_values(row)
        except Exception:
            continue
        is_same = True
        for k in keys:
            want = str(profile.get(k, '') or '').strip()
            have = str(row_value(row_vals, k)).strip()
            if want != have:
                is_same = False
                break
        if is_same:
            same_row = row
            break
    if same_row:
        # Update the existing row with new values
        for k, v in profile.items():
            c = head.get(k)
            if c:
                ws2.update_cell(same_row, c, str(v or ''))
        if head.get('updated_at'):
            try:
                ws2.update_cell(same_row, head['updated_at'], datetime.now().strftime('%Y-%m-%d %H:%M'))
            except Exception:
                pass
    else:
        # Insert a new row for this chat_id
        row_dict = {h: '' for h in head.keys()}
        row_dict['chat_id'] = str(chat_id)
        for k, v in profile.items():
            if k in head:
                row_dict[k] = str(v or '')
        if head.get('updated_at'):
            row_dict['updated_at'] = datetime.now().strftime('%Y-%m-%d %H:%M')
        ws2.append_row([row_dict.get(h, '') for h in head.keys()], value_input_option='USER_ENTERED')

    # Invalidate the NP profiles cache for this chat_id so the next call to
    # np_profiles_list will refresh from Sheets.  Use str(chat_id) to match the
    # cache key format.
    try:
        cid = str(chat_id).strip()
        NP_PROFILES_CACHE.pop(cid, None)
    except Exception:
        pass

    return

def np_save_current_delivery(chat_id: int, st):
    """Зчитує поточні поля з Лист1 і зберігає/оновлює профіль у Лист2 (upsert)."""
    try:
        np_profile_upsert(chat_id, {'recipient_name': get_cell(st.sheet_row, 'recipient_name'), 'recipient_phone': normalize_ua_phone(get_cell(st.sheet_row, 'recipient_phone')) or get_cell(st.sheet_row, 'recipient_phone'), 'np_city_name': get_cell(st.sheet_row, 'np_city_name'), 'np_city_ref': get_cell(st.sheet_row, 'np_city_ref'), 'np_warehouse_desc': get_cell(st.sheet_row, 'np_warehouse_desc'), 'np_warehouse_ref': get_cell(st.sheet_row, 'np_warehouse_ref')})
    except Exception:
        pass

def doctor_phone_get(chat_id: int) -> str:
    """
    Return the cached doctor's phone number for the given chat_id.

    Instead of hitting Google Sheets on every call, this function looks up
    the phone number in the in-memory DOCTOR_PHONE_CACHE.  If the cache
    contains an entry for the provided chat_id, the corresponding phone
    number is returned; otherwise an empty string is returned.  The cache
    is populated at startup via `warmup_doctor_phone_cache()` and updated
    whenever a doctor enters their phone number for the first time.
    """
    return DOCTOR_PHONE_CACHE.get(str(chat_id).strip(), '')

def doctor_phone_create(chat_id: int, phone: str):
    """
    Create one profile row with chat_id + phone ONLY if no rows for chat_id exist.
    Does NOT update existing rows.
    """
    ws2 = np_profiles_ws()
    head = np_head(ws2)
    chat_col = head.get('chat_id')
    phone_col = head.get('phone')
    if not chat_col:
        row_dict = {h: '' for h in head.keys()}
        row_dict['chat_id'] = str(chat_id)
        if phone_col:
            row_dict['phone'] = str(phone or '')
        if head.get('updated_at'):
            row_dict['updated_at'] = datetime.now().strftime('%Y-%m-%d %H:%M')
        ws2.append_row([row_dict.get(h, '') for h in head.keys()], value_input_option='USER_ENTERED')
        return
    try:
        col_vals = ws2.col_values(chat_col)
    except Exception:
        col_vals = []
    target = str(chat_id).strip()
    match_rows = [idx + 1 for idx, val in enumerate(col_vals) if str(val).strip() == target]
    if match_rows:
        return
    row_dict = {h: '' for h in head.keys()}
    row_dict['chat_id'] = str(chat_id)
    if phone_col:
        row_dict['phone'] = str(phone or '')
    if head.get('updated_at'):
        row_dict['updated_at'] = datetime.now().strftime('%Y-%m-%d %H:%M')
    ws2.append_row([row_dict.get(h, '') for h in head.keys()], value_input_option='USER_ENTERED')

# -----------------------------------------------------------------------------
# Asynchronous persistence for doctor phone numbers

async def doctor_phone_save_bg(chat_id: int, phone: str) -> None:
    """
    Persist the doctor's phone number to Лист2 in the background.

    This coroutine attempts to append a new row to the NP profiles sheet via
    `doctor_phone_create()` until it succeeds or until roughly 10 seconds have
    elapsed.  It runs `doctor_phone_create()` in a thread to avoid blocking
    the event loop.  After a successful write, it updates the global
    DOCTOR_PHONE_CACHE so future orders skip asking for the phone again.  If
    the sheet cannot be updated within the time window, the exception is
    logged and the cache remains untouched (though the in-memory cache may
    already have been updated optimistically in the calling context).
    """
    start = time.monotonic()
    attempt = 0
    # Normalize inputs once
    chat_id_str = str(chat_id).strip()
    phone_str = str(phone).strip()
    while True:
        try:
            # doctor_phone_create() handles idempotence: it does nothing if the
            # chat_id already exists.  Run it in a thread pool to avoid
            # blocking the event loop with synchronous I/O.
            await asyncio.to_thread(doctor_phone_create, chat_id, phone_str)
            # Update cache on success
            DOCTOR_PHONE_CACHE[chat_id_str] = phone_str
            return
        except Exception as e:
            attempt += 1
            # Stop retrying after 10 seconds total
            if time.monotonic() - start > 10:
                logger.exception("Failed to save doctor phone for chat_id %s after %s attempts: %s", chat_id, attempt, e)
                return
            # Wait an exponentially increasing amount of time, capped at 5s
            delay = min(1 * (2 ** attempt), 5)
            await asyncio.sleep(delay)

def np_profiles_list(chat_id: int) -> List[dict]:
    """
    Return a list of saved NP delivery profiles for the given chat_id.

    To avoid repeated and potentially slow scans of the NP profiles sheet, an
    in-memory cache (NP_PROFILES_CACHE) is consulted first.  If a cached
    value exists for this chat_id the cached list is returned.  Otherwise
    the sheet is read, the results cached and returned.  Each profile is
    represented as a dict with keys matching the column names in Лист2.
    """
    cid = str(chat_id).strip()
    cached = NP_PROFILES_CACHE.get(cid)
    if cached is not None:
        # Return a copy so callers do not accidentally mutate the cache
        return [dict(p) for p in cached]
    ws2 = np_profiles_ws()
    head = np_head(ws2)
    chat_col = head.get('chat_id')
    if not chat_col:
        NP_PROFILES_CACHE[cid] = []
        return []
    # Read the chat_id column with simple retry logic for transient quota errors
    col_vals: List[str] = []
    for i in range(3):
        try:
            col_vals = ws2.col_values(chat_col)
            break
        except Exception as e:
            if 'Quota exceeded' in str(e) or '429' in str(e):
                time.sleep(1 * 2 ** i)
                continue
            raise
    target = cid
    match_rows = [idx + 1 for idx, val in enumerate(col_vals) if str(val).strip() == target]
    profiles: List[dict] = []
    for row in match_rows:
        # Read the entire row for matched rows, again with retry logic
        row_vals: List[str] = []
        for i in range(3):
            try:
                row_vals = ws2.row_values(row)
                break
            except Exception as e:
                if 'Quota exceeded' in str(e) or '429' in str(e):
                    time.sleep(1 * 2 ** i)
                    continue
                raise
        def v(k: str) -> str:
            c = head.get(k)
            return row_vals[c - 1] if c and c - 1 < len(row_vals) else ''
        profiles.append({
            '_row': row,
            'recipient_name': v('recipient_name'),
            'recipient_phone': v('recipient_phone'),
            'np_city_name': v('np_city_name'),
            'np_city_ref': v('np_city_ref'),
            'np_warehouse_desc': v('np_warehouse_desc'),
            'np_warehouse_ref': v('np_warehouse_ref'),
        })
    # Cache the result for future calls
    NP_PROFILES_CACHE[cid] = [dict(p) for p in profiles]
    return profiles

def np_profile_add(chat_id: int, profile: dict):
    ws2 = np_profiles_ws()
    head = np_head(ws2)
    row_dict = {h: '' for h in head.keys()}
    row_dict.update({'chat_id': str(chat_id), 'recipient_name': profile.get('recipient_name', ''), 'recipient_phone': profile.get('recipient_phone', ''), 'np_city_name': profile.get('np_city_name', ''), 'np_warehouse_desc': profile.get('np_warehouse_desc', ''), 'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M')})
    ws2.append_row([row_dict.get(h, '') for h in head.keys()], value_input_option='USER_ENTERED')

@dataclass
class OrderState:
    order_id: str = ''
    sheet_row: int = 0
    step: str = ''
    patient_lastname: str = ''
    work_type: str = ''
    due_date_iso: str = ''
    drive_folder_id: Optional[str] = None
    drive_folder_link: Optional[str] = None
    drive_file_links: List[str] = field(default_factory=list)
    telegram_file_ids: List[str] = field(default_factory=list)
    links_external: List[str] = field(default_factory=list)
    email: str = ''
    delivery_step: str = ''
    np_city_ref: str = ''
    np_warehouse_ref: str = ''
    offtopic_tries: int = 0
    seen_boot_ts: int = 0
    # The following group of fields implement the state machine for file and
    # link upload “waves”.  A wave groups together multiple files or links
    # arriving within a short period and ensures the bot sends only one
    # acknowledgement per wave.  See `FILES_WAVE_SILENCE_SEC` and
    # `LINKS_WAVE_SILENCE_SEC` for configuration.
    files_wave_id: int = 0
    files_wave_count: int = 0
    files_wave_last_ts: float = 0.0
    files_wave_ack_sent: bool = False
    files_wave_closed: bool = False
    files_wave_task: Optional[asyncio.Task] = None
    files_done_cutoff_ts: float = 0.0
    files_seen_keys: Set[str] = field(default_factory=set)
    files_active_media_group_id: str = ''
    files_active_media_group_last_ts: float = 0.0

    links_wave_id: int = 0
    links_wave_count: int = 0
    links_wave_last_ts: float = 0.0
    links_wave_ack_sent: bool = False
    links_wave_closed: bool = False
    links_wave_task: Optional[asyncio.Task] = None
    links_done_cutoff_ts: float = 0.0
    upload_step_token: int = 0
    upload_ui_closed: bool = False

    # Flags to control when the user may press the “✅ Готово” button.
    # During a file or link upload step the button should only work after
    # the bot has acknowledged the current wave of uploads (see
    # watch_files_wave/watch_links_wave).  These flags are reset to False
    # whenever a new file or link arrives and set to True by the watcher
    # once it sends the acknowledgement message.
    files_done_allowed: bool = False
    links_done_allowed: bool = False
    # Lock used to prevent double-handling of the Done action.  When the
    # user presses “✅ Готово” and the action is processed, this flag is
    # temporarily set to True.  It is reset when the next step begins.
    done_lock: bool = False
    # Legacy fields removed: the bot no longer supports tail uploads or batch
    # acknowledgements for file/link uploads.
    accepted_files_count: int = 0
    accepted_links_count: int = 0
    accepted_notes_count: int = 0
    pending_links: List[str] = field(default_factory=list)
    finalized: bool = False
    start_failed: bool = False
state_by_chat: Dict[int, OrderState] = {}

# =============================================================================
# Wave handling helpers
#
# These functions implement the logic for grouping incoming files and links into
# waves. A wave collects all items that arrive within a short period of
# silence, measured by FILES_WAVE_SILENCE_SEC and LINKS_WAVE_SILENCE_SEC.
# Exactly one acknowledgement message is sent at the end of each wave.  When
# the user presses “✅ Готово”, the current wave is forcibly closed and no
# further acknowledgements are sent for that step.

def reset_files_wave(st: 'OrderState') -> None:
    """Resets the file wave state on the given order state.

    Cancels any existing watcher task and clears counters, preparing to
    accumulate a new wave of file uploads.  This should be called when
    entering the file upload step.
    """
    st.upload_step_token = int(getattr(st, 'upload_step_token', 0) or 0) + 1
    st.upload_ui_closed = False
    st.files_wave_id += 1
    st.files_wave_count = 0
    st.files_wave_last_ts = 0.0
    st.files_wave_ack_sent = False
    st.files_wave_closed = False
    st.files_done_cutoff_ts = 0.0
    # Legacy flags files_done_pressed, file_tail_open and last_file_update_ts removed.
    st.files_seen_keys.clear()
    st.files_active_media_group_id = ''
    st.files_active_media_group_last_ts = 0.0
    # cancel old watcher
    task = getattr(st, 'files_wave_task', None)
    if task and not task.done():
        try:
            task.cancel()
        except Exception:
            pass
    st.files_wave_task = None


def reset_links_wave(st: 'OrderState') -> None:
    """Resets the link wave state on the given order state.

    Similar to reset_files_wave but for external link uploads.
    """
    st.upload_step_token = int(getattr(st, 'upload_step_token', 0) or 0) + 1
    st.upload_ui_closed = False
    st.links_wave_id += 1
    st.links_wave_count = 0
    st.links_wave_last_ts = 0.0
    st.links_wave_ack_sent = False
    st.links_wave_closed = False
    st.links_done_cutoff_ts = 0.0
    # cancel old watcher
    task = getattr(st, 'links_wave_task', None)
    if task and not task.done():
        try:
            task.cancel()
        except Exception:
            pass
    st.links_wave_task = None


def close_files_wave(st: 'OrderState') -> None:
    """Forcibly closes the current file wave and its UI context."""
    st.files_wave_closed = True
    st.files_done_cutoff_ts = time.time()
    # Legacy flags files_done_pressed, file_tail_open and last_file_update_ts removed.
    st.upload_ui_closed = True
    st.upload_step_token = int(getattr(st, 'upload_step_token', 0) or 0) + 1
    task = getattr(st, 'files_wave_task', None)
    if task and not task.done():
        try:
            task.cancel()
        except Exception:
            pass
    st.files_wave_task = None


def close_links_wave(st: 'OrderState') -> None:
    """Forcibly closes the current link wave and its UI context."""
    st.links_wave_closed = True
    st.links_done_cutoff_ts = time.time()
    st.upload_ui_closed = True
    st.upload_step_token = int(getattr(st, 'upload_step_token', 0) or 0) + 1
    task = getattr(st, 'links_wave_task', None)
    if task and not task.done():
        try:
            task.cancel()
        except Exception:
            pass
    st.links_wave_task = None


def build_file_event_key(msg: Message) -> str:
    """Builds a deduplication key for a file or photo event.

    This prevents counting the same file more than once in a wave.
    """
    if msg.content_type == ContentType.DOCUMENT:
        return f"doc:{msg.document.file_id}"
    return f"photo:{msg.photo[-1].file_id}"


def touch_files_wave(st: 'OrderState', msg: Message) -> None:
    """Updates the file wave state with a new file event.

    Increments the count if this file has not been seen in the current wave and
    updates the timestamp of the last file. If the previous wave has already
    produced an acknowledgement and enough silence has passed, this function
    automatically opens a NEW wave so the next burst of files also gets exactly
    one acknowledgement.
    """
    now_ts = time.time()

    # Reopen wave after a completed ack if a new burst starts later.
    if st.files_wave_ack_sent and (now_ts - st.files_wave_last_ts) > FILES_WAVE_SILENCE_SEC:
        st.files_wave_id += 1
        st.files_wave_count = 0
        st.files_wave_ack_sent = False
        st.files_seen_keys.clear()
        st.files_active_media_group_id = ''
        st.files_active_media_group_last_ts = 0.0
        st.files_wave_task = None

    key = build_file_event_key(msg)
    if key not in st.files_seen_keys:
        st.files_seen_keys.add(key)
        st.files_wave_count += 1
    st.files_wave_last_ts = now_ts

    # Track active media group to handle Telegram albums.
    media_group_id = ''
    try:
        media_group_id = str(getattr(msg, 'media_group_id', '') or '')
    except Exception:
        media_group_id = ''
    if media_group_id:
        st.files_active_media_group_id = media_group_id
        st.files_active_media_group_last_ts = now_ts


def touch_links_wave(st: 'OrderState', new_count: int) -> None:
    """Updates the link wave state.

    Increments the count by the number of new links and updates the timestamp
    of the last link. If the previous link wave has already produced an
    acknowledgement and enough silence has passed, a new wave is opened first.
    """
    if new_count <= 0:
        return

    now_ts = time.time()

    # Reopen wave after a completed ack if a new burst starts later.
    if st.links_wave_ack_sent and (now_ts - st.links_wave_last_ts) > LINKS_WAVE_SILENCE_SEC:
        st.links_wave_id += 1
        st.links_wave_count = 0
        st.links_wave_ack_sent = False
        st.links_wave_task = None

    st.links_wave_count += new_count
    st.links_wave_last_ts = now_ts


def ensure_files_wave_task(msg: Message, st: 'OrderState') -> None:
    """Ensures that a watcher task is running for the current file wave.

    If a watcher is already active nothing is done.  Otherwise a new
    asynchronous task is created that will wait for a period of silence and
    then send a single acknowledgement message to the user.  The task is
    cancelled automatically when the wave is closed or the step changes.
    """
    if st.files_wave_closed:
        return
    task = getattr(st, 'files_wave_task', None)
    if task is None or task.done():
        wave_id = st.files_wave_id
        token = int(getattr(st, 'upload_step_token', 0) or 0)
        st.files_wave_task = asyncio.create_task(
            watch_files_wave(msg.chat.id, st.order_id, wave_id, token)
        )


def ensure_links_wave_task(msg: Message, st: 'OrderState') -> None:
    """Ensures that a watcher task is running for the current link wave.

    Similar to ensure_files_wave_task but for links.
    """
    if st.links_wave_closed:
        return
    task = getattr(st, 'links_wave_task', None)
    if task is None or task.done():
        wave_id = st.links_wave_id
        token = int(getattr(st, 'upload_step_token', 0) or 0)
        st.links_wave_task = asyncio.create_task(
            watch_links_wave(msg.chat.id, st.order_id, wave_id, token)
        )


async def watch_files_wave(chat_id: int, order_id: str, wave_id: int, upload_token: int) -> None:
    """Watches for the end of a file upload wave.

    This coroutine periodically checks whether the current wave has ended.  A
    wave ends when there has been no new file for FILES_WAVE_SILENCE_SEC and
    there is no active media group being received.  Once ended, the bot
    sends exactly one acknowledgement message and marks the wave as
    acknowledged.
    """
    while True:
        await asyncio.sleep(0.35)
        st = state_by_chat.get(chat_id)
        if not st:
            return
        # if order changed or new wave started, exit
        if st.order_id != order_id or st.files_wave_id != wave_id:
            return
        if int(getattr(st, 'upload_step_token', 0) or 0) != upload_token:
            return
        if getattr(st, 'upload_ui_closed', False):
            return
        # closed wave or ack already sent -> exit
        if st.files_wave_closed or st.files_wave_ack_sent:
            return
        # if step changed away from file upload -> exit
        if st.step != 'await_tele_files':
            return
        # if still receiving a Telegram album, wait a bit longer
        if st.files_active_media_group_id:
            if (time.time() - st.files_active_media_group_last_ts) < 1.0:
                continue
            st.files_active_media_group_id = ''
            st.files_active_media_group_last_ts = 0.0
        # if not enough silence yet, continue
        silence = time.time() - st.files_wave_last_ts
        if silence < FILES_WAVE_SILENCE_SEC:
            continue
        # send ack
        try:
            await bot.send_message(chat_id, 'Можна докинути ще або натиснути «✅ Готово».', reply_markup=files_aux_kb())
            # Mark the current wave as acknowledged and enable the Done button.
            st.files_wave_ack_sent = True
            st.files_done_allowed = True
        except Exception:
            logger.exception('files wave ack send failed (chat_id=%s, order=%s)', chat_id, order_id)
        return


async def watch_links_wave(chat_id: int, order_id: str, wave_id: int, upload_token: int) -> None:
    """Watches for the end of a link upload wave.

    Similar to watch_files_wave but for external link uploads.  When the
    silence period has elapsed and no ack has been sent, the bot sends a
    single acknowledgement message.
    """
    while True:
        await asyncio.sleep(0.35)
        st = state_by_chat.get(chat_id)
        if not st:
            return
        if st.order_id != order_id or st.links_wave_id != wave_id:
            return
        if int(getattr(st, 'upload_step_token', 0) or 0) != upload_token:
            return
        if getattr(st, 'upload_ui_closed', False):
            return
        if st.links_wave_closed or st.links_wave_ack_sent:
            return
        if st.step != 'await_links':
            return
        silence = time.time() - st.links_wave_last_ts
        if silence < LINKS_WAVE_SILENCE_SEC:
            continue
        try:
            await bot.send_message(chat_id, 'Можна докинути ще або натиснути «✅ Готово».', reply_markup=files_aux_kb())
            # Mark the current link wave as acknowledged and enable the Done button.
            st.links_wave_ack_sent = True
            st.links_done_allowed = True
        except Exception:
            logger.exception('links wave ack send failed (chat_id=%s, order=%s)', chat_id, order_id)
        return

# The file tail window logic has been removed.  Late uploads after the user presses Done are no longer accepted.

def append_telegram_file_id_unique(row: int, file_id: str) -> str:
    # Keep the complete read-modify-write operation serialized. Without this,
    # two parallel files can both read the old value and overwrite each other.
    with ORDER_WRITE_LOCK:
        prev = (get_cell(row, 'files_telegram_id') or '').strip()
        parts = [p.strip() for p in re.split(r'[\s,]+', prev) if p.strip()]
        if file_id not in parts:
            parts.append(file_id)
            set_cell(row, 'files_telegram_id', ', '.join(parts))
        return ', '.join(parts)

def set_files_received_unless_final(row: int) -> None:
    """Do not let a late background upload overwrite a completed order."""
    with ORDER_WRITE_LOCK:
        current_status = (get_cell(row, 'status') or '').strip()
        if current_status in {'order_submitted', 'cancelled', 'cancelled_by_user', 'auto_cancelled'}:
            return
        set_cell(row, 'status', 'files_received')

# The batch acknowledgement logic has been removed.  Waves are acknowledged
# exclusively through the watch_files_wave/watch_links_wave coroutine.

async def _append_telegram_file_id_unique_async(row: int, file_id: str) -> str:
    return await asyncio.to_thread(append_telegram_file_id_unique, row, file_id)

async def handle_telegram_upload(msg: Message, st: 'OrderState', silent: bool = False, is_tail: bool = False) -> bool:
    """
    Handles an incoming Telegram file or photo during the file upload step.

    Files are grouped into waves (see wave helpers above).  When a file is
    received it is recorded in the order state, uploaded to the channel and
    Sheets in a background task, and the wave is updated.  A watcher task
    monitors the wave and sends exactly one acknowledgement message once the
    wave has ended.  If the wave has been closed (user pressed ✅ Готово) no
    further files are accepted for acknowledgement, though they are still
    saved silently.
    """
    # Do not process if channel is not configured
    if not FILES_CHANNEL_ID:
        return False
    # Once the step has been closed we no longer accept files for this upload method.
    if st.step != 'await_tele_files':
        return False
    # Validate file size for documents
    if msg.content_type == ContentType.DOCUMENT:
        if msg.document.file_size and msg.document.file_size > 2 * 1024 * 1024 * 1024:
            if not silent:
                await msg.answer('❌ Файл більший за 2 ГБ. Оберіть інший спосіб.', reply_markup=files_aux_kb())
            return False
        file_id = msg.document.file_id
    else:
        file_id = msg.photo[-1].file_id
    # Deduplicate within this upload session
    if file_id not in st.telegram_file_ids:
        st.telegram_file_ids.append(file_id)
        st.accepted_files_count += 1
    # Prepare caption for channel posting
    caption = f"ID замовлення: {nz(st.order_id)}\nПацієнт: {st.patient_lastname or ''}"
    async def _post_file_best_effort(row_snapshot: int, order_id_snapshot: str):
        try:
            # Upload file to channel with retries
            sent_to_channel = False
            for attempt in range(3):
                try:
                    if msg.content_type == ContentType.DOCUMENT:
                        await bot.send_document(FILES_CHANNEL_ID, file_id, caption=caption)
                    else:
                        await bot.send_photo(FILES_CHANNEL_ID, file_id, caption=caption)
                    sent_to_channel = True
                    break
                except Exception:
                    logger.exception('Send to channel failed, attempt %s/3', attempt + 1)
                    if attempt < 2:
                        await asyncio.sleep(1 * (2 ** attempt))
            if not sent_to_channel:
                logger.error('File was not saved to channel after 3 attempts (order=%s)', order_id_snapshot)
                return
            # Write file_id to Sheets with retries
            for attempt in range(3):
                try:
                    row = row_snapshot or getattr(st, 'sheet_row', 0)
                    if not row:
                        row = find_row_by_order_id(order_id_snapshot)
                    if row:
                        await _append_telegram_file_id_unique_async(row, file_id)
                        await asyncio.to_thread(set_files_received_unless_final, row)
                    break
                except Exception:
                    logger.exception('files_telegram_id write failed, attempt %s/3', attempt + 1)
                    if attempt < 2:
                        await asyncio.sleep(1 * (2 ** attempt))
        except Exception:
            logger.exception('post file save best-effort failed')
    # Snapshots for background task
    row_snapshot = getattr(st, 'sheet_row', 0)
    order_id_snapshot = st.order_id
    asyncio.create_task(_post_file_best_effort(row_snapshot, order_id_snapshot))
    return True

async def _warn_or_reset_to_menu(msg: Message, st: "OrderState") -> bool:
    """Мʼяко попереджає, на 3-й раз відправляє в Головне меню. Повертає True, якщо щось зроблено."""
    try:
        st.offtopic_tries += 1
    except Exception:
        await msg.answer("Будь ласка, притримуйтесь сценарію оформлення замовлення.", reply_markup=bottom_nav_kb())
        return True
    if st.offtopic_tries >= 3:
        if getattr(st, "sheet_row", None):
            try:
                set_cell(st.sheet_row, "status", "cancelled")
            except Exception:
                pass
        await msg.answer("Бачу, що ми відхиляємось від сценарію. Повертаю у Головне меню.", reply_markup=main_kb())
        state_by_chat[msg.chat.id] = OrderState()
        await delete_bot_state_async(msg.chat.id)
        _reset_new_order_click_count(msg.chat.id, 'reset_to_menu_offtopic')
        return True
    await msg.answer("Будь ласка, притримуйтесь сценарію оформлення замовлення.", reply_markup=bottom_nav_kb())
    return True


def main_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text='🧾 Зробити замовлення'), KeyboardButton(text='📷 Instagram')], [KeyboardButton(text="☎️ Зв'язатися з техніком"), KeyboardButton(text='📂 Завантажити прайс')]], resize_keyboard=True, is_persistent=True)

def files_method_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text='📁 Завантажити у бот (до 2Гб)')], [KeyboardButton(text='🔗 Надати посилання')], [KeyboardButton(text='✉️ Надіслати на e-mail')], [KeyboardButton(text='Відбитки')], [KeyboardButton(text='⬅️ Назад'), KeyboardButton(text='🏠 Головне меню')]], resize_keyboard=True, one_time_keyboard=True)

def done_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text='✅ Готово')], [KeyboardButton(text='⬅️ Назад'), KeyboardButton(text='🏠 Головне меню')]], resize_keyboard=True, one_time_keyboard=False, is_persistent=True)

def bottom_nav_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text='⬅️ Назад'), KeyboardButton(text='🏠 Головне меню')]], resize_keyboard=True, one_time_keyboard=True)

def files_aux_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text='⬅️ Обрати інший спосіб'), KeyboardButton(text='✅ Готово')], [KeyboardButton(text='⬅️ Назад'), KeyboardButton(text='🏠 Головне меню')]], resize_keyboard=True, one_time_keyboard=False, is_persistent=True)

async def _refresh_done_keyboard(msg: Message, text: str = 'Коли завершите, натисніть «✅ Готово».') -> None:
    """Force Telegram clients to reopen reply keyboard for note steps."""
    try:
        await msg.answer('‎', reply_markup=ReplyKeyboardRemove())
    except Exception:
        pass
    try:
        await asyncio.sleep(0.2)
    except Exception:
        pass
    await msg.answer(text, reply_markup=done_kb(), parse_mode='HTML')
NP_MENU_ADD = '✏️ Додати нову адресу'
NP_MENU_USE_SAVED = '📦 На збережену адресу'
NP_MENU_SKIP = '⏭️ Пропустити'

def np_menu_kb(has_saved: bool) -> ReplyKeyboardMarkup:
    rows = [[KeyboardButton(text=NP_MENU_ADD)]]
    if has_saved:
        rows.append([KeyboardButton(text=NP_MENU_USE_SAVED)])
    rows.append([KeyboardButton(text=NP_MENU_SKIP)])
    rows.append([KeyboardButton(text='⬅️ Назад'), KeyboardButton(text='🏠 Головне меню')])
    return ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True)

def notes_yesno_kb():
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text='Так'), KeyboardButton(text='Ні')], [KeyboardButton(text='⬅️ Назад'), KeyboardButton(text='🏠 Головне меню')]], resize_keyboard=True, one_time_keyboard=True)

def confirm_cancel_kb(one_time: bool=True) -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text='Так, скасувати і в меню'), KeyboardButton(text='Ні, продовжити')], [KeyboardButton(text='⬅️ Назад'), KeyboardButton(text='🏠 Головне меню')]], resize_keyboard=True, one_time_keyboard=one_time)

def _cancel_and_to_menu(msg: Message):
    st = state_by_chat.get(msg.chat.id)
    if st and getattr(st, 'sheet_row', None):
        try:
            set_cell(st.sheet_row, 'status', 'cancelled_by_user')
        except Exception:
            pass
    state_by_chat[msg.chat.id] = OrderState()
    _reset_new_order_click_count(msg.chat.id, 'cancel_and_to_menu')

def _prev_step(st: OrderState) -> tuple[str, str]:
    sname = st.step or ''
    dname = st.delivery_step or ''
    if dname == 'saved_pick':
        return ('np_menu', 'Доставити замовлення Новою Поштою. Оберіть пункт меню:')
    if sname == 'await_notes':
        return ('await_notes_choice', "Напишіть Ваш план лікування, всі важливі деталі щодо апарату та всі потрібні додаткові елементи (гачки, відростки, замки на кільцях).\n\n<b>ОБОВ'ЯЗКОВО</b> вкажіть у наряді, чи потрібні Вам інструменти в оренду: повний комплект, викрутка, гільзи, скан-абатменти або не потрібні.\n\nМаєте додаткові пояснення або уточнення?\n<b>Оберіть ТАК чи НІ.</b>")
    if sname == 'await_notes_choice':
        return ('choose_files_method', 'Оберіть спосіб передачі файлів:')
    if sname == 'choose_files_method':
        return ('np_menu', 'Доставити замовлення Новою Поштою. Оберіть пункт меню:')
    if sname in ('await_tele_files', 'await_links', 'email_wait_done'):
        return ('choose_files_method', 'Оберіть спосіб передачі файлів:')
    if dname == 'warehouse_text' or sname == 'await_np_number':
        return ('city_text', 'Вкажіть місто (наприклад: Київ):')
    if dname == 'city_text':
        return ('recv_phone', 'Введіть телефон отримувача (380XXXXXXXXX):')
    if dname == 'recv_phone':
        return ('recv_name', 'Вкажіть ПІБ отримувача:')
    if dname == 'recv_name':
        return ('np_menu', 'Доставити замовлення Новою Поштою. Оберіть пункт меню:')
    if dname == 'saved_pick':
        return ('np_menu', 'Доставити замовлення Новою Поштою. Оберіть пункт меню:')
    if sname == 'np_menu' or dname == 'recv_name' or dname:
        return ('due_date', DUE_DATE_TEXT)
    if sname == 'due_date':
        return ('work_type', 'Вкажіть, будь ласка, який апарат замовляєте (сплінт, елайнери тощо):')
    if sname == 'work_type':
        return ('patient_lastname', 'Вкажіть, будь ласка, прізвище пацієнта:')
    if sname == 'patient_lastname':
        return ('doctor_phone', 'Вкажіть, будь ласка, <b>Ваш номер телефону</b> для звʼязку:')
    return ('doctor_phone', 'Вкажіть, будь ласка, <b>Ваш номер телефону</b> для звʼязку:')

def gen_order_id() -> str:
    return f"{ORDER_PREFIX}-{now_kyiv().strftime('%y%m%d-%H%M%S')}"
    
def extract_urls(text: str) -> List[str]:
    return URL_RE.findall(text or '')

def parse_date_uk(text: str) -> Optional[date]:
    m = DATE_RE.match((text or '').strip())
    if not m:
        return None

    d, mth, y = m.groups()

    # поточний рік беремо у київському часі, не "як на сервері"
    base_year = now_kyiv().date().year

    if not y:
        year = base_year
    else:
        y = y.strip()
        # фікс: "26" -> 2026, а не рік 26
        if len(y) == 2:
            year = 2000 + int(y)
        elif len(y) == 4:
            year = int(y)
        else:
            return None

    try:
        return date(year, int(mth), int(d))
    except Exception:
        return None

def normalize_ua_phone(s: str):
    """
    Нормалізує український номер у формат 380XXXXXXXXX.
    Приймає +380..., 380..., 0XXXXXXXXX або будь-які 9+ цифр з «сміттям».
    Повертає None, якщо цифр < 9.
    """
    import re
    digits = ''.join(re.findall('\\d+', s or ''))
    if not digits:
        return None
    if digits.startswith('380') and len(digits) >= 12:
        return digits[:12]
    if digits.startswith('0') and len(digits) >= 10:
        return '380' + digits[1:10]
    if len(digits) >= 9:
        return '380' + digits[-9:]
    return None
WH_RE = re.compile('(поштомат|відділення|viddilennya|poshtomat|postomat|branch)?\\s*(?:№|#|номер|no|num|n)?\\s*(\\d{1,4})', re.IGNORECASE)

def normalize_wh_query(raw: str) -> str:
    s = (raw or '').strip()
    m = WH_RE.search(s)
    if not m:
        return s
    kind, num = m.groups()
    kind = (kind or '').lower()
    if 'поштомат' in kind or 'postomat' in kind or 'poshtomat' in kind:
        return f'Поштомат №{int(num)}'
    return f'Відділення №{int(num)}'
MAIN_BTNS = {'🧾 Зробити замовлення', '📂 Завантажити прайс', '📷 Instagram', "☎️ Зв'язатися з техніком"}

async def _silent_autostart_on_first_menu_click(msg: Message):
    st = state_by_chat.get(msg.chat.id) or OrderState()
    state_by_chat[msg.chat.id] = st
    if st.seen_boot_ts == BOOT_TS:
        return
    st.seen_boot_ts = BOOT_TS
    return

async def ensure_order_folder(st: OrderState):
    if st.drive_folder_id:
        return
    meta = {'name': st.order_id, 'mimeType': 'application/vnd.google-apps.folder', **({'parents': [DRIVE_PARENT_FOLDER_ID]} if DRIVE_PARENT_FOLDER_ID else {})}
    folder = drive.files().create(body=meta, fields='id,webViewLink').execute()
    st.drive_folder_id = folder['id']
    st.drive_folder_link = folder.get('webViewLink', '')
    set_cell(st.sheet_row, 'drive_folder_link', st.drive_folder_link)

def share_anyone(file_id: str):
    if not DRIVE_SHARE_ANYONE:
        return
    try:
        drive.permissions().create(fileId=file_id, body={'type': 'anyone', 'role': 'reader'}).execute()
    except Exception as e:
        logger.warning('Share-anyone failed: %s', e)

async def upload_to_drive(st: OrderState, file_name: str, data: bytes, mime: Optional[str]) -> Tuple[str, str]:
    """
    Якщо STORAGE_BACKEND=gcs — зберігаємо у Google Cloud Storage і повертаємо (object_name, url).
    Інакше працюємо по-старому через Google Drive і повертаємо (file_id, webViewLink).
    """
    backend = os.getenv("STORAGE_BACKEND", "drive").lower()

    if backend == "gcs":
        bucket_name = os.getenv("GCS_BUCKET")
        if not bucket_name:
            raise RuntimeError("GCS_BUCKET not configured")

        from google.cloud import storage
        import datetime

        # Клієнт GCS під сервісним акаунтом Cloud Run
        client = storage.Client()
        bucket = client.bucket(bucket_name)

        # «Папка» замовлення всередині бакету
        folder = f"{st.order_id}/"
        object_name = folder + file_name

        # Завантаження
        blob = bucket.blob(object_name)
        blob.upload_from_string(
            data,
            content_type=(mime or "application/octet-stream")
        )

        # Формуємо посилання
        if os.getenv("GCS_PUBLIC", "0") == "1":
            url = f"https://storage.googleapis.com/{bucket_name}/{object_name}"
        else:
            ttl = int(os.getenv("GCS_SIGNED_URL_TTL", "86400"))
            expires = datetime.timedelta(seconds=ttl)
            url = blob.generate_signed_url(version="v4", expiration=expires, method="GET")

        return object_name, url

    # ------------ СТАРИЙ ШЛЯХ: ЗБЕРЕЖЕННЯ У GOOGLE DRIVE ------------
    from googleapiclient.http import MediaIoBaseUpload

    await ensure_order_folder(st)
    media = MediaIoBaseUpload(
        io.BytesIO(data),
        mimetype=(mime or "application/octet-stream"),
        resumable=True
    )
    meta = {"name": file_name, "parents": [st.drive_folder_id]}

    f = drive.files().create(
        body=meta,
        media_body=media,
        fields="id,webViewLink"
    ).execute()

    share_anyone(f["id"])
    return f["id"], f.get("webViewLink", "")
NP_API_URL = 'https://api.novaposhta.ua/v2.0/json/'

async def np_api_call(model: str, method: str, props: dict) -> dict:
    payload = {'apiKey': NOVAPOSHTA_API_KEY, 'modelName': model, 'calledMethod': method, 'methodProperties': props or {}}
    timeout = aiohttp.ClientTimeout(total=20)
    last_error = None
    for attempt, delay in enumerate((0, 1, 2, 4), start=1):
        if delay:
            await asyncio.sleep(delay)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as s:
                async with s.post(NP_API_URL, json=payload) as r:
                    if r.status >= 500:
                        raise aiohttp.ClientResponseError(r.request_info, r.history, status=r.status, message='NP 5xx', headers=r.headers)
                    r.raise_for_status()
                    return await r.json()
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            last_error = e
            if attempt >= 4:
                raise
    raise last_error

async def np_search_cities(query: str, limit: int=10) -> list:
    resp = await np_api_call('Address', 'getCities', {'FindByString': query, 'Page': '1', 'Limit': str(limit)})
    return resp.get('data', []) if resp.get('success') else []

async def np_search_warehouses(city_ref: str, query: str, limit: int=20) -> list:
    if not city_ref:
        return []
    props = {'CityRef': city_ref, 'Page': '1', 'Limit': str(limit)}
    if query:
        props['FindByString'] = query
    resp = await np_api_call('Address', 'getWarehouses', props)
    return resp.get('data', []) if resp.get('success') else []

def nz(v):
    """Return em dash instead of None/empty/"None" strings for user-facing text."""
    return v if v not in (None, '', 'None') else '—'

def build_summary_text(st: OrderState, row_snapshot: Optional[Dict[str, str]] = None) -> str:
    snapshot = row_snapshot or {}
    state_fallback = {
        'patient_lastname': getattr(st, 'patient_lastname', ''),
        'work_type': getattr(st, 'work_type', ''),
        'due_date': getattr(st, 'due_date_iso', ''),
    }
    v = lambda name: snapshot.get(name, state_fallback.get(name, ''))

    # сирий вміст комірки
    fm_raw = (v('files_method') or '').strip()

    # мапа для "людських" назв
    files_map = {
        'telegram_upload': 'Завантаження у бот',
        'link': 'Посилання',
        'email': 'E-mail',
        'Imprint': 'Відбитки',
    }

    # підтримка кількох методів через кому, але без зміни старої поведінки
    if ',' in fm_raw:
        parts = [p.strip() for p in fm_raw.split(',') if p.strip()]
        human_parts = [files_map.get(p, p) for p in parts]
        files_human = ', '.join(human_parts) if human_parts else fm_raw
    else:
        files_human = files_map.get(fm_raw or '', fm_raw or '')

    base_text = (
        f"Ваше замовлення № <b>{nz(st.order_id)}</b> прийнято.\n\n"
        f"Пацієнт: <b>{nz(v('patient_lastname'))}</b>\n"
        f"Вид робіт: <b>{nz(v('work_type'))}</b>\n"
        f"Дата здачі: <b>{nz(v('due_date'))}</b>\n"
        f"Спосіб передачі файлів: <b>{files_human}</b>\n\n"
        f"Доставка:\n"
        f"— Місто: <b>{nz(v('np_city_name'))}</b>\n"
        f"— Відділення/Поштомат: <b>{nz(v('np_warehouse_desc'))}</b>\n"
        f"— Отримувач: <b>{nz(v('recipient_name'))}</b>\n\n"
        f"Дякуємо за співпрацю 🙂\n"
        f"Технік звʼяжеться з Вами найближчим часом."
    )

    # 2. Додатковий блок ТІЛЬКИ якщо серед методів є Imprint
    has_imprint = any(
        p.strip() == 'Imprint'
        for p in (fm_raw.split(',') if fm_raw else [])
    ) or fm_raw == 'Imprint'

    if has_imprint:
        base_text += (
            "\n\n"
            "Відбитки надсилайте:\n\n"
            "м. Одеса, 26 відділення\n"
            "тел.: 38 093 410 90 73\n"
            "Амбарцумян Вардгес"
        )

    return base_text

# =============================================================================
# Telegram transport diagnostics
#
# This section is intentionally diagnostic-only:
# - it does not change aiogram's default request timeout;
# - it does not retry or duplicate Telegram API calls;
# - it does not change the order state machine;
# - it never logs the bot token, message text, request body, or file contents.
# =============================================================================
import contextvars
import socket
import ssl
import uuid
from collections import Counter
from types import SimpleNamespace

from aiohttp import ClientSession, TraceConfig
from aiohttp.hdrs import USER_AGENT
from aiohttp.http import SERVER_SOFTWARE
from aiogram.__meta__ import __version__ as AIOGRAM_VERSION
from aiogram.client.session.aiohttp import AiohttpSession

TG_DIAG_ENABLED = os.getenv('TG_DIAG_ENABLED', '1') == '1'
TG_DIAG_LOOP_LAG_WARN_SEC = float(os.getenv('TG_DIAG_LOOP_LAG_WARN_SEC', '0.50'))
TG_DIAG_PROBE_TIMEOUT_SEC = float(os.getenv('TG_DIAG_PROBE_TIMEOUT_SEC', '5.0'))
TG_DIAG_WATCH_THRESHOLDS = (3.0, 10.0, 30.0, 55.0)
TG_SAFE_THIRD_RETRY_DELAY_SEC = float(os.getenv('TG_SAFE_THIRD_RETRY_DELAY_SEC', '10.0'))
TG_SAFE_RESCUE_RETRY_DELAY_SEC = float(os.getenv('TG_SAFE_RESCUE_RETRY_DELAY_SEC', '40.0'))

# Modern aiohttp transport settings. aiohttp >= 3.10 is required because
# happy_eyeballs_delay/interleave were added to TCPConnector in that branch.
TG_DNS_CACHE_TTL_SEC = int(os.getenv('TG_DNS_CACHE_TTL_SEC', '60'))
TG_HAPPY_EYEBALLS_DELAY_SEC = float(os.getenv('TG_HAPPY_EYEBALLS_DELAY_SEC', '0.25'))
TG_HAPPY_EYEBALLS_INTERLEAVE = int(os.getenv('TG_HAPPY_EYEBALLS_INTERLEAVE', '1'))
TG_CONNECT_TIMEOUT_SEC = float(os.getenv('TG_CONNECT_TIMEOUT_SEC', '5.0'))
TG_MIN_AIOHTTP_VERSION = (3, 10, 0)
TG_MIN_AIOGRAM_VERSION = (3, 30, 0)
TG_RECOMMENDED_AIOGRAM_VERSION = '3.30.0'
TG_RECOMMENDED_AIOHTTP_VERSION = '3.14.2'


def _version_tuple(value: str) -> tuple[int, int, int]:
    parts = []
    for token in re.findall(r'\d+', str(value or ''))[:3]:
        parts.append(int(token))
    while len(parts) < 3:
        parts.append(0)
    return tuple(parts[:3])


def _assert_modern_telegram_transport() -> None:
    aiohttp_version = str(getattr(aiohttp, '__version__', '') or '')
    aiogram_version = str(AIOGRAM_VERSION or '')
    if _version_tuple(aiogram_version) < TG_MIN_AIOGRAM_VERSION:
        raise RuntimeError(
            f'This test build requires aiogram>={TG_RECOMMENDED_AIOGRAM_VERSION}. '
            f'Installed aiogram={aiogram_version or "unknown"}.'
        )
    if _version_tuple(aiohttp_version) < TG_MIN_AIOHTTP_VERSION:
        raise RuntimeError(
            'This bot build requires aiohttp>=3.10 for Happy Eyeballs. '
            f'Installed aiohttp={aiohttp_version or "unknown"}. '
            f'Use aiogram=={TG_RECOMMENDED_AIOGRAM_VERSION} and '
            f'aiohttp=={TG_RECOMMENDED_AIOHTTP_VERSION}.'
        )
    if sys.version_info < (3, 10):
        raise RuntimeError('aiogram 3.30 requires Python 3.10 or newer')

_TG_REQUEST_ID = contextvars.ContextVar('tg_request_id', default='')
_TG_ACTIVE_REQUESTS: Dict[str, dict] = {}
_TG_EVENT_LOOP_MONITOR_TASK: Optional[asyncio.Task] = None
_TG_RESCUE_TASKS: Set[asyncio.Task] = set()
_TG_LAST_EVENT_LOOP_LAG = 0.0
_TG_LAST_EVENT_LOOP_LAG_TS = 0.0


def _tg_new_request_id() -> str:
    return 'tg-' + uuid.uuid4().hex[:10]


def _tg_safe_error_text(value) -> str:
    """Return a compact error string with the bot token and Bot API URL removed."""
    text = str(value or '')
    token = str(BOT_TOKEN or '')
    if token:
        text = text.replace(token, '<BOT_TOKEN>')
    text = re.sub(r'/bot[^/\s]+/', '/bot<BOT_TOKEN>/', text)
    text = re.sub(r'https://api\.telegram\.org/[^\s]+', 'https://api.telegram.org/<redacted>', text)
    return text[:500]


def _tg_method_name(method) -> str:
    return str(getattr(method, '__api_method__', '') or type(method).__name__)


def _tg_extract_chat_id(method):
    value = getattr(method, 'chat_id', None)
    if value is None:
        return None
    try:
        return int(value)
    except Exception:
        return str(value)[:80]


def _tg_order_context(chat_id) -> Tuple[str, str]:
    try:
        if isinstance(chat_id, int):
            st = state_by_chat.get(chat_id)
            if st:
                return str(getattr(st, 'order_id', '') or ''), str(getattr(st, 'step', '') or '')
    except Exception:
        pass
    return '', ''


def _tg_inflight_snapshot() -> dict:
    counts = Counter(str(r.get('method') or '') for r in _TG_ACTIVE_REQUESTS.values())
    oldest_age = 0.0
    now = time.monotonic()
    if _TG_ACTIVE_REQUESTS:
        oldest_age = max(now - float(r.get('started', now)) for r in _TG_ACTIVE_REQUESTS.values())
    return {
        'total': len(_TG_ACTIVE_REQUESTS),
        'sendMessage': counts.get('sendMessage', 0),
        'sendDocument': counts.get('sendDocument', 0),
        'sendPhoto': counts.get('sendPhoto', 0),
        'editMessageReplyMarkup': counts.get('editMessageReplyMarkup', 0),
        'getUpdates': counts.get('getUpdates', 0),
        'oldest_age': oldest_age,
    }


def _tg_task_stack(task: Optional[asyncio.Task], limit: int = 10) -> str:
    if task is None:
        return ''
    try:
        frames = task.get_stack(limit=limit)
    except Exception:
        return ''
    parts = []
    for frame in frames:
        code = frame.f_code
        parts.append(f'{os.path.basename(code.co_filename)}:{frame.f_lineno}:{code.co_name}')
    return ' <- '.join(parts[-limit:])


def _tg_process_snapshot() -> dict:
    try:
        fd_count = len(os.listdir('/proc/self/fd'))
    except Exception:
        fd_count = -1
    try:
        task_count = len(asyncio.all_tasks())
    except Exception:
        task_count = -1
    rss_kb = -1
    try:
        import resource
        rss_kb = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    except Exception:
        pass
    return {
        'asyncio_tasks': task_count,
        'threads': threading.active_count(),
        'open_fds': fd_count,
        'rss_kb': rss_kb,
    }


async def _tg_network_probe(request_id: str, reason_age: float) -> None:
    """Independent DNS and per-family TCP/TLS/HTTPS probes without bot credentials."""
    if not TG_DIAG_ENABLED:
        return

    host = 'api.telegram.org'
    loop = asyncio.get_running_loop()
    started = time.monotonic()
    resolved: dict[int, list[str]] = {socket.AF_INET: [], socket.AF_INET6: []}

    try:
        dns_started = time.monotonic()
        result = await asyncio.wait_for(
            loop.getaddrinfo(host, 443, type=socket.SOCK_STREAM),
            timeout=TG_DIAG_PROBE_TIMEOUT_SEC,
        )
        for family, _socktype, _proto, _canonname, sockaddr in result:
            if family not in resolved or not sockaddr:
                continue
            ip = str(sockaddr[0])
            if ip not in resolved[family]:
                resolved[family].append(ip)
        diag_log(
            'TG_PROBE DNS_OK id=%s trigger_age=%.1fs duration=%.3fs ipv4=%s ipv6=%s',
            request_id,
            reason_age,
            time.monotonic() - dns_started,
            resolved[socket.AF_INET][:8],
            resolved[socket.AF_INET6][:8],
        )
    except Exception as exc:
        diag_log(
            'TG_PROBE DNS_ERROR id=%s trigger_age=%.1fs duration=%.3fs exc=%s error=%s',
            request_id,
            reason_age,
            time.monotonic() - started,
            type(exc).__name__,
            _tg_safe_error_text(exc),
        )
        return

    async def probe_family(family: int, label: str) -> None:
        addresses = resolved.get(family) or []
        if not addresses:
            diag_log(
                'TG_PROBE FAMILY_SKIPPED id=%s family=%s reason=no_address',
                request_id,
                label,
            )
            return

        last_exc = None
        family_started = time.monotonic()
        for ip in addresses[:3]:
            writer = None
            attempt_started = time.monotonic()
            try:
                ssl_ctx = ssl.create_default_context()
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(
                        host=ip,
                        port=443,
                        family=family,
                        ssl=ssl_ctx,
                        server_hostname=host,
                    ),
                    timeout=TG_DIAG_PROBE_TIMEOUT_SEC,
                )
                peer = writer.get_extra_info('peername')
                ssl_obj = writer.get_extra_info('ssl_object')
                tls_version = ssl_obj.version() if ssl_obj else ''
                connect_duration = time.monotonic() - attempt_started

                writer.write(
                    b'GET / HTTP/1.1\r\n'
                    b'Host: api.telegram.org\r\n'
                    b'User-Agent: AmbaLab-TG-Diagnostics/2\r\n'
                    b'Connection: close\r\n\r\n'
                )
                await asyncio.wait_for(writer.drain(), timeout=TG_DIAG_PROBE_TIMEOUT_SEC)
                status_line = await asyncio.wait_for(
                    reader.readline(), timeout=TG_DIAG_PROBE_TIMEOUT_SEC
                )
                diag_log(
                    'TG_PROBE FAMILY_OK id=%s family=%s ip=%s connect=%.3fs total=%.3fs '
                    'peer=%s tls=%s status_line=%s',
                    request_id,
                    label,
                    ip,
                    connect_duration,
                    time.monotonic() - family_started,
                    peer,
                    tls_version,
                    status_line.decode('ascii', errors='replace').strip()[:120],
                )
                return
            except Exception as exc:
                last_exc = exc
                diag_log(
                    'TG_PROBE FAMILY_ATTEMPT_ERROR id=%s family=%s ip=%s duration=%.3fs '
                    'exc=%s error=%s',
                    request_id,
                    label,
                    ip,
                    time.monotonic() - attempt_started,
                    type(exc).__name__,
                    _tg_safe_error_text(exc),
                )
            finally:
                if writer is not None:
                    try:
                        writer.close()
                        await writer.wait_closed()
                    except Exception:
                        pass

        diag_log(
            'TG_PROBE FAMILY_FAILED id=%s family=%s total=%.3fs addresses=%s exc=%s error=%s',
            request_id,
            label,
            time.monotonic() - family_started,
            addresses[:3],
            type(last_exc).__name__ if last_exc else '',
            _tg_safe_error_text(last_exc),
        )

    await asyncio.gather(
        probe_family(socket.AF_INET, 'ipv4'),
        probe_family(socket.AF_INET6, 'ipv6'),
        return_exceptions=True,
    )


async def _tg_event_loop_monitor() -> None:
    """Log only abnormal asyncio scheduling delays and attach them to active requests."""
    global _TG_LAST_EVENT_LOOP_LAG, _TG_LAST_EVENT_LOOP_LAG_TS
    interval = 1.0
    loop = asyncio.get_running_loop()
    expected = loop.time() + interval
    try:
        while True:
            await asyncio.sleep(interval)
            now = loop.time()
            lag = max(0.0, now - expected)
            expected = now + interval
            _TG_LAST_EVENT_LOOP_LAG = lag
            _TG_LAST_EVENT_LOOP_LAG_TS = time.monotonic()
            if lag > 0:
                for rec in list(_TG_ACTIVE_REQUESTS.values()):
                    rec['max_event_loop_lag'] = max(float(rec.get('max_event_loop_lag', 0.0)), lag)
            if lag >= TG_DIAG_LOOP_LAG_WARN_SEC:
                diag_log(
                    'EVENT_LOOP_LAG lag=%.3fs active_tg=%s inflight=%s',
                    lag,
                    len(_TG_ACTIVE_REQUESTS),
                    _tg_inflight_snapshot(),
                )
    except asyncio.CancelledError:
        return


def _start_tg_diagnostics() -> None:
    global _TG_EVENT_LOOP_MONITOR_TASK
    if not TG_DIAG_ENABLED:
        return
    if _TG_EVENT_LOOP_MONITOR_TASK is None or _TG_EVENT_LOOP_MONITOR_TASK.done():
        _TG_EVENT_LOOP_MONITOR_TASK = asyncio.create_task(_tg_event_loop_monitor())
        diag_log(
            'TG_DIAG monitor_started aiogram=%s aiohttp=%s python=%s default_timeout=%s '
            'pool_limit=%s dns_ttl=%s happy_eyeballs_delay=%s interleave=%s family=%s',
            AIOGRAM_VERSION,
            getattr(aiohttp, '__version__', ''),
            '.'.join(map(str, sys.version_info[:3])),
            getattr(telegram_session, 'timeout', None) if 'telegram_session' in globals() else None,
            getattr(telegram_session, '_connector_init', {}).get('limit') if 'telegram_session' in globals() else None,
            getattr(telegram_session, '_connector_init', {}).get('ttl_dns_cache') if 'telegram_session' in globals() else None,
            getattr(telegram_session, '_connector_init', {}).get('happy_eyeballs_delay') if 'telegram_session' in globals() else None,
            getattr(telegram_session, '_connector_init', {}).get('interleave') if 'telegram_session' in globals() else None,
            getattr(telegram_session, '_connector_init', {}).get('family') if 'telegram_session' in globals() else None,
        )


class DiagnosticAiohttpSession(AiohttpSession):
    """Telegram session with transport tracing, short connect timeout, safe retries and delayed rescue delivery."""

    def __init__(self, *args, **kwargs):
        _assert_modern_telegram_transport()
        super().__init__(*args, **kwargs)

        # Preserve aiogram's SSL context and pool limit, but replace the old
        # one-address-at-a-time connection behaviour with aiohttp's modern
        # Happy Eyeballs strategy. AF_UNSPEC allows IPv4 and IPv6 candidates.
        self._connector_init = dict(getattr(self, '_connector_init', {}) or {})
        self._connector_init.update({
            'family': socket.AF_UNSPEC,
            'ttl_dns_cache': TG_DNS_CACHE_TTL_SEC,
            'happy_eyeballs_delay': TG_HAPPY_EYEBALLS_DELAY_SEC,
            'interleave': TG_HAPPY_EYEBALLS_INTERLEAVE,
        })
        self._trace_config = self._build_trace_config()

    def _build_trace_config(self) -> TraceConfig:
        def ctx_factory(*, trace_request_ctx=None):
            return SimpleNamespace(
                request_id=_TG_REQUEST_ID.get(),
                request_chunk_count=0,
                request_bytes=0,
                response_chunk_count=0,
                response_bytes=0,
            )

        trace = TraceConfig(trace_config_ctx_factory=ctx_factory)

        async def request_start(session, ctx, params):
            self._trace_phase(ctx.request_id, 'request_start', host=getattr(params.url, 'host', ''))

        async def queued_start(session, ctx, params):
            self._trace_phase(ctx.request_id, 'connection_queued_start')

        async def queued_end(session, ctx, params):
            self._trace_phase(ctx.request_id, 'connection_queued_end')

        async def connection_create_start(session, ctx, params):
            self._trace_phase(ctx.request_id, 'connection_create_start')

        async def connection_create_end(session, ctx, params):
            self._trace_phase(ctx.request_id, 'connection_create_end')

        async def connection_reuse(session, ctx, params):
            self._trace_phase(ctx.request_id, 'connection_reused')

        async def dns_start(session, ctx, params):
            self._trace_phase(ctx.request_id, 'dns_start', host=getattr(params, 'host', ''))

        async def dns_end(session, ctx, params):
            self._trace_phase(ctx.request_id, 'dns_end', host=getattr(params, 'host', ''))

        async def dns_hit(session, ctx, params):
            self._trace_phase(ctx.request_id, 'dns_cache_hit', host=getattr(params, 'host', ''))

        async def dns_miss(session, ctx, params):
            self._trace_phase(ctx.request_id, 'dns_cache_miss', host=getattr(params, 'host', ''))

        async def headers_sent(session, ctx, params):
            self._trace_phase(ctx.request_id, 'request_headers_sent')

        async def request_chunk_sent(session, ctx, params):
            size = len(getattr(params, 'chunk', b'') or b'')
            ctx.request_chunk_count += 1
            ctx.request_bytes += size
            if ctx.request_chunk_count == 1:
                self._trace_phase(ctx.request_id, 'request_body_first_chunk', bytes=size)
            rec = _TG_ACTIVE_REQUESTS.get(ctx.request_id)
            if rec is not None:
                rec['request_chunks'] = ctx.request_chunk_count
                rec['request_bytes'] = ctx.request_bytes

        async def response_chunk_received(session, ctx, params):
            size = len(getattr(params, 'chunk', b'') or b'')
            ctx.response_chunk_count += 1
            ctx.response_bytes += size
            if ctx.response_chunk_count == 1:
                self._trace_phase(ctx.request_id, 'response_first_chunk', bytes=size)
            rec = _TG_ACTIVE_REQUESTS.get(ctx.request_id)
            if rec is not None:
                rec['response_chunks'] = ctx.response_chunk_count
                rec['response_bytes'] = ctx.response_bytes

        async def request_end(session, ctx, params):
            self._trace_phase(
                ctx.request_id,
                'request_end',
                status=getattr(getattr(params, 'response', None), 'status', None),
                request_chunks=ctx.request_chunk_count,
                request_bytes=ctx.request_bytes,
                response_chunks=ctx.response_chunk_count,
                response_bytes=ctx.response_bytes,
            )

        async def request_exception(session, ctx, params):
            exc = getattr(params, 'exception', None)
            rec = _TG_ACTIVE_REQUESTS.get(ctx.request_id)
            if rec is not None:
                rec['failure_phase'] = rec.get('last_phase')
            self._trace_phase(
                ctx.request_id,
                'request_exception',
                exc=type(exc).__name__ if exc else '',
                error=_tg_safe_error_text(exc),
            )

        trace.on_request_start.append(request_start)
        trace.on_connection_queued_start.append(queued_start)
        trace.on_connection_queued_end.append(queued_end)
        trace.on_connection_create_start.append(connection_create_start)
        trace.on_connection_create_end.append(connection_create_end)
        trace.on_connection_reuseconn.append(connection_reuse)
        trace.on_dns_resolvehost_start.append(dns_start)
        trace.on_dns_resolvehost_end.append(dns_end)
        trace.on_dns_cache_hit.append(dns_hit)
        trace.on_dns_cache_miss.append(dns_miss)
        if hasattr(trace, 'on_request_headers_sent'):
            trace.on_request_headers_sent.append(headers_sent)
        if hasattr(trace, 'on_request_chunk_sent'):
            trace.on_request_chunk_sent.append(request_chunk_sent)
        if hasattr(trace, 'on_response_chunk_received'):
            trace.on_response_chunk_received.append(response_chunk_received)
        trace.on_request_end.append(request_end)
        trace.on_request_exception.append(request_exception)
        return trace

    async def create_session(self) -> ClientSession:
        # This mirrors aiogram's own AiohttpSession.create_session(), adding only TraceConfig.
        if self._should_reset_connector:
            await self.close()
        if self._session is None or self._session.closed:
            self._session = ClientSession(
                connector=self._connector_type(**self._connector_init),
                headers={USER_AGENT: f'{SERVER_SOFTWARE} aiogram/{AIOGRAM_VERSION}'},
                trace_configs=[self._trace_config],
            )
        self._should_reset_connector = False
        return self._session

    def _pool_snapshot(self) -> dict:
        try:
            session = self._session
            connector = getattr(session, 'connector', None) if session is not None else None
            if connector is None:
                return {'session': 'none'}
            acquired = len(getattr(connector, '_acquired', ()) or ())
            conns = getattr(connector, '_conns', {}) or {}
            pooled = sum(len(items) for items in conns.values())
            waiters_map = getattr(connector, '_waiters', {}) or {}
            waiters = sum(len(items) for items in waiters_map.values())
            return {
                'closed': bool(getattr(session, 'closed', False)),
                'limit': getattr(connector, 'limit', None),
                'limit_per_host': getattr(connector, 'limit_per_host', None),
                'acquired': acquired,
                'pooled': pooled,
                'waiters': waiters,
            }
        except Exception as exc:
            return {'snapshot_error': type(exc).__name__}

    def _trace_phase(self, request_id: str, phase: str, **extra) -> None:
        if not request_id:
            return
        rec = _TG_ACTIVE_REQUESTS.get(request_id)
        if rec is None:
            return
        now = time.monotonic()
        previous_phase_at = float(rec.get('last_phase_at', rec.get('started', now)))
        rec['last_phase'] = phase
        rec['last_phase_at'] = now
        rec.setdefault('phases', []).append((phase, now))
        if rec.get('verbose', True) or phase in ('request_exception',):
            diag_log(
                'TG_TRACE id=%s method=%s phase=%s since_prev=%.3fs age=%.3fs extra=%s pool=%s',
                request_id,
                rec.get('method'),
                phase,
                now - previous_phase_at,
                now - float(rec.get('started', now)),
                extra,
                self._pool_snapshot(),
            )

    async def _watch_request(self, request_id: str) -> None:
        previous = 0.0
        try:
            for threshold in TG_DIAG_WATCH_THRESHOLDS:
                await asyncio.sleep(max(0.0, threshold - previous))
                previous = threshold
                rec = _TG_ACTIVE_REQUESTS.get(request_id)
                if rec is None:
                    return
                now = time.monotonic()
                inflight = _tg_inflight_snapshot()
                pool = self._pool_snapshot()
                phase_age = now - float(rec.get('last_phase_at', rec.get('started', now)))
                diag_log(
                    'TG_REQUEST STILL_WAITING id=%s method=%s chat=%s order=%s step=%s age=%.3fs '
                    'last_phase=%s phase_age=%.3fs max_loop_lag=%.3fs inflight=%s pool=%s '
                    'request_chunks=%s request_bytes=%s response_chunks=%s response_bytes=%s',
                    request_id,
                    rec.get('method'),
                    rec.get('chat_id'),
                    rec.get('order_id'),
                    rec.get('step'),
                    now - float(rec.get('started', now)),
                    rec.get('last_phase'),
                    phase_age,
                    float(rec.get('max_event_loop_lag', 0.0)),
                    inflight,
                    pool,
                    rec.get('request_chunks', 0),
                    rec.get('request_bytes', 0),
                    rec.get('response_chunks', 0),
                    rec.get('response_bytes', 0),
                )
                if threshold in (10.0, 30.0):
                    diag_log(
                        'TG_REQUEST SNAPSHOT id=%s age=%.1fs process=%s task_stack=%s',
                        request_id,
                        threshold,
                        _tg_process_snapshot(),
                        _tg_task_stack(rec.get('task')),
                    )
                    asyncio.create_task(_tg_network_probe(request_id, threshold))
        except asyncio.CancelledError:
            return
        except Exception:
            logger.exception('TG diagnostic watchdog failed id=%s', request_id)

    async def make_request(self, bot, method, timeout=None):
        # Network protection must work even if verbose diagnostics are disabled.
        request_id = _tg_new_request_id()
        method_name = _tg_method_name(method)
        chat_id = _tg_extract_chat_id(method)
        order_id, step = _tg_order_context(chat_id)
        started = time.monotonic()
        verbose = method_name != 'getUpdates'
        effective_timeout = self.timeout if timeout is None else timeout
        rec = {
            'id': request_id,
            'method': method_name,
            'chat_id': chat_id,
            'order_id': order_id,
            'step': step,
            'started': started,
            'last_phase': 'aiogram_call_start',
            'last_phase_at': started,
            'max_event_loop_lag': 0.0,
            'task': asyncio.current_task(),
            'verbose': verbose,
            'timeout': effective_timeout,
            'request_chunks': 0,
            'request_bytes': 0,
            'response_chunks': 0,
            'response_bytes': 0,
        }
        _TG_ACTIVE_REQUESTS[request_id] = rec
        inflight = _tg_inflight_snapshot()
        if verbose:
            diag_log(
                'TG_REQUEST START id=%s method=%s chat=%s order=%s step=%s timeout=%s inflight=%s pool=%s',
                request_id,
                method_name,
                chat_id,
                order_id,
                step,
                effective_timeout,
                inflight,
                self._pool_snapshot(),
            )
        token = _TG_REQUEST_ID.set(request_id)
        watchdog = asyncio.create_task(self._watch_request(request_id)) if verbose else None
        try:
            if isinstance(effective_timeout, aiohttp.ClientTimeout):
                total_timeout = float(effective_timeout.total or 60.0)
            else:
                total_timeout = float(effective_timeout or 60.0)
            request_timeout = aiohttp.ClientTimeout(
                total=total_timeout,
                connect=min(TG_CONNECT_TIMEOUT_SEC, total_timeout),
                sock_connect=min(TG_CONNECT_TIMEOUT_SEC, total_timeout),
                sock_read=total_timeout,
            )
            def _is_safe_connection_failure(exc, attempt_phases, failure_phase, request_bytes):
                root = getattr(exc, '__cause__', None) or getattr(exc, '__context__', None)
                network_types = (
                    asyncio.TimeoutError,
                    TimeoutError,
                    aiohttp.ClientConnectionError,
                    OSError,
                )
                return (
                    method_name != 'getUpdates'
                    and (isinstance(root, network_types) or isinstance(exc, network_types))
                    and failure_phase in {'connection_create_start', 'dns_start', 'dns_end', 'dns_cache_hit', 'dns_cache_miss'}
                    and int(request_bytes or 0) == 0
                    and 'request_headers_sent' not in attempt_phases
                    and 'request_body_first_chunk' not in attempt_phases
                )

            async def _fresh_connection_attempt(attempt_no: int):
                # Use the diagnostic subclass for tracing, but call the base implementation
                # directly so this helper does not start its own nested retry chain.
                fresh_session = DiagnosticAiohttpSession()
                fresh_session._connector_init = dict(getattr(fresh_session, '_connector_init', {}) or {})
                fresh_session._connector_init['force_close'] = True
                attempt_started = time.monotonic()
                phase_offset = len(rec.get('phases', []))
                rec['failure_phase'] = None
                rec['request_chunks'] = 0
                rec['request_bytes'] = 0
                rec['response_chunks'] = 0
                rec['response_bytes'] = 0
                try:
                    diag_log(
                        'TG_SAFE_RETRY ATTEMPT_START id=%s method=%s attempt=%s fresh_connection=True',
                        request_id,
                        method_name,
                        attempt_no,
                    )
                    attempt_result = await super(DiagnosticAiohttpSession, fresh_session).make_request(
                        bot, method, timeout=request_timeout
                    )
                    diag_log(
                        'TG_SAFE_RETRY ATTEMPT_OK id=%s method=%s attempt=%s duration=%.3fs',
                        request_id,
                        method_name,
                        attempt_no,
                        time.monotonic() - attempt_started,
                    )
                    return attempt_result, None, False
                except Exception as attempt_exc:
                    attempt_phases = [name for name, _ in rec.get('phases', [])[phase_offset:]]
                    attempt_failure_phase = rec.get('failure_phase') or rec.get('last_phase')
                    attempt_request_bytes = int(rec.get('request_bytes', 0) or 0)
                    safe_for_next = _is_safe_connection_failure(
                        attempt_exc,
                        attempt_phases,
                        attempt_failure_phase,
                        attempt_request_bytes,
                    )
                    diag_log(
                        'TG_SAFE_RETRY ATTEMPT_FAILED id=%s method=%s attempt=%s duration=%.3fs '
                        'exc=%s failure_phase=%s request_bytes=%s safe_for_next=%s',
                        request_id,
                        method_name,
                        attempt_no,
                        time.monotonic() - attempt_started,
                        type(attempt_exc).__name__,
                        attempt_failure_phase,
                        attempt_request_bytes,
                        safe_for_next,
                    )
                    return None, attempt_exc, safe_for_next
                finally:
                    await fresh_session.close()

            async def _delayed_rescue_delivery() -> None:
                # This is a final, one-shot delivery attempt around the one-minute mark.
                # It is scheduled only after three failures that all happened before any
                # request bytes were sent, so it cannot duplicate an already submitted message.
                rescue_parent_id = request_id
                try:
                    diag_log(
                        'TG_SAFE_RESCUE WAIT id=%s method=%s chat=%s order=%s step=%s delay=%.1fs',
                        rescue_parent_id,
                        method_name,
                        chat_id,
                        order_id,
                        step,
                        TG_SAFE_RESCUE_RETRY_DELAY_SEC,
                    )
                    await asyncio.sleep(TG_SAFE_RESCUE_RETRY_DELAY_SEC)

                    # Rescue only active order prompts. If the user returned to the menu,
                    # cancelled, restarted or somehow advanced, the old prompt is stale.
                    if method_name != 'sendMessage' or not isinstance(chat_id, int) or not order_id:
                        diag_log(
                            'TG_SAFE_RESCUE SKIPPED id=%s method=%s reason=no_active_order_context',
                            rescue_parent_id,
                            method_name,
                        )
                        return
                    current_st = state_by_chat.get(chat_id)
                    if (
                        current_st is None
                        or str(getattr(current_st, 'order_id', '') or '') != order_id
                        or str(getattr(current_st, 'step', '') or '') != step
                        or bool(getattr(current_st, 'finalized', False))
                    ):
                        diag_log(
                            'TG_SAFE_RESCUE SKIPPED id=%s method=%s chat=%s order=%s step=%s '
                            'reason=context_changed current_order=%s current_step=%s finalized=%s',
                            rescue_parent_id,
                            method_name,
                            chat_id,
                            order_id,
                            step,
                            str(getattr(current_st, 'order_id', '') or '') if current_st else '',
                            str(getattr(current_st, 'step', '') or '') if current_st else '',
                            bool(getattr(current_st, 'finalized', False)) if current_st else False,
                        )
                        return

                    rescue_id = _tg_new_request_id()
                    rescue_started = time.monotonic()
                    rescue_rec = {
                        'id': rescue_id,
                        'method': method_name,
                        'chat_id': chat_id,
                        'order_id': order_id,
                        'step': step,
                        'started': rescue_started,
                        'last_phase': 'rescue_call_start',
                        'last_phase_at': rescue_started,
                        'max_event_loop_lag': 0.0,
                        'task': asyncio.current_task(),
                        'verbose': True,
                        'timeout': request_timeout,
                        'request_chunks': 0,
                        'request_bytes': 0,
                        'response_chunks': 0,
                        'response_bytes': 0,
                    }
                    _TG_ACTIVE_REQUESTS[rescue_id] = rescue_rec
                    rescue_token = _TG_REQUEST_ID.set(rescue_id)
                    rescue_session = DiagnosticAiohttpSession()
                    rescue_session._connector_init = dict(getattr(rescue_session, '_connector_init', {}) or {})
                    rescue_session._connector_init['force_close'] = True
                    try:
                        diag_log(
                            'TG_SAFE_RESCUE ATTEMPT_START id=%s parent_id=%s method=%s chat=%s order=%s step=%s',
                            rescue_id,
                            rescue_parent_id,
                            method_name,
                            chat_id,
                            order_id,
                            step,
                        )
                        rescue_result = await super(DiagnosticAiohttpSession, rescue_session).make_request(
                            bot, method, timeout=request_timeout
                        )
                        diag_log(
                            'TG_SAFE_RESCUE ATTEMPT_OK id=%s parent_id=%s method=%s duration=%.3fs '
                            'message_id=%s',
                            rescue_id,
                            rescue_parent_id,
                            method_name,
                            time.monotonic() - rescue_started,
                            getattr(rescue_result, 'message_id', None),
                        )
                    except Exception as rescue_exc:
                        diag_log(
                            'TG_SAFE_RESCUE ATTEMPT_FAILED id=%s parent_id=%s method=%s duration=%.3fs '
                            'exc=%s failure_phase=%s request_bytes=%s error=%s',
                            rescue_id,
                            rescue_parent_id,
                            method_name,
                            time.monotonic() - rescue_started,
                            type(rescue_exc).__name__,
                            rescue_rec.get('failure_phase') or rescue_rec.get('last_phase'),
                            int(rescue_rec.get('request_bytes', 0) or 0),
                            _tg_safe_error_text(rescue_exc),
                        )
                    finally:
                        await rescue_session.close()
                        _TG_REQUEST_ID.reset(rescue_token)
                        _TG_ACTIVE_REQUESTS.pop(rescue_id, None)
                except asyncio.CancelledError:
                    diag_log('TG_SAFE_RESCUE CANCELLED id=%s method=%s', rescue_parent_id, method_name)
                except Exception:
                    logger.exception(
                        'TG_SAFE_RESCUE INTERNAL_ERROR id=%s method=%s chat=%s order=%s step=%s',
                        rescue_parent_id,
                        method_name,
                        chat_id,
                        order_id,
                        step,
                    )

            try:
                result = await super().make_request(bot, method, timeout=request_timeout)
            except Exception as first_exc:
                first_phases = [name for name, _ in rec.get('phases', [])]
                first_failure_phase = rec.get('failure_phase') or rec.get('last_phase')
                first_request_bytes = int(rec.get('request_bytes', 0) or 0)
                safe_retry = _is_safe_connection_failure(
                    first_exc,
                    first_phases,
                    first_failure_phase,
                    first_request_bytes,
                )
                if not safe_retry:
                    diag_log(
                        'TG_SAFE_RETRY DENIED id=%s method=%s failure_phase=%s request_bytes=%s',
                        request_id,
                        method_name,
                        first_failure_phase,
                        first_request_bytes,
                    )
                    raise

                diag_log(
                    'TG_SAFE_RETRY ALLOWED id=%s method=%s failure_phase=%s request_bytes=0',
                    request_id,
                    method_name,
                    first_failure_phase,
                )

                result, second_exc, safe_for_third = await _fresh_connection_attempt(2)
                if second_exc is not None:
                    if not safe_for_third:
                        raise second_exc from first_exc

                    diag_log(
                        'TG_SAFE_RETRY THIRD_WAIT id=%s method=%s delay=%.1fs',
                        request_id,
                        method_name,
                        TG_SAFE_THIRD_RETRY_DELAY_SEC,
                    )
                    await asyncio.sleep(TG_SAFE_THIRD_RETRY_DELAY_SEC)
                    result, third_exc, safe_for_rescue = await _fresh_connection_attempt(3)
                    if third_exc is not None:
                        if safe_for_rescue:
                            rescue_task = asyncio.create_task(_delayed_rescue_delivery())
                            _TG_RESCUE_TASKS.add(rescue_task)
                            rescue_task.add_done_callback(_TG_RESCUE_TASKS.discard)
                            diag_log(
                                'TG_SAFE_RESCUE SCHEDULED id=%s method=%s chat=%s order=%s step=%s delay=%.1fs',
                                request_id,
                                method_name,
                                chat_id,
                                order_id,
                                step,
                                TG_SAFE_RESCUE_RETRY_DELAY_SEC,
                            )
                        else:
                            diag_log(
                                'TG_SAFE_RESCUE DENIED id=%s method=%s reason=third_attempt_may_have_sent_bytes',
                                request_id,
                                method_name,
                            )
                        raise third_exc from second_exc
            duration = time.monotonic() - started
            if verbose:
                diag_log(
                    'TG_REQUEST OK id=%s method=%s chat=%s duration=%.3fs result_type=%s message_id=%s '
                    'last_phase=%s max_loop_lag=%.3fs pool=%s',
                    request_id,
                    method_name,
                    chat_id,
                    duration,
                    type(result).__name__,
                    getattr(result, 'message_id', None),
                    rec.get('last_phase'),
                    float(rec.get('max_event_loop_lag', 0.0)),
                    self._pool_snapshot(),
                )
            return result
        except Exception as exc:
            duration = time.monotonic() - started
            root = getattr(exc, '__cause__', None) or getattr(exc, '__context__', None)
            retry_after = getattr(exc, 'retry_after', None)
            if retry_after is not None:
                diag_log(
                    'TG_RATE_LIMIT id=%s method=%s chat=%s duration=%.3fs retry_after=%s',
                    request_id,
                    method_name,
                    chat_id,
                    duration,
                    retry_after,
                )
            logger.error(
                '[DIAG] TG_REQUEST ERROR id=%s method=%s chat=%s order=%s step=%s duration=%.3fs '
                'timeout=%s exc=%s root_exc=%s error=%s root_error=%s last_phase=%s phase_age=%.3fs '
                'max_loop_lag=%.3fs inflight=%s pool=%s task_stack=%s',
                request_id,
                method_name,
                chat_id,
                order_id,
                step,
                duration,
                effective_timeout,
                type(exc).__name__,
                type(root).__name__ if root else '',
                _tg_safe_error_text(exc),
                _tg_safe_error_text(root),
                rec.get('last_phase'),
                time.monotonic() - float(rec.get('last_phase_at', started)),
                float(rec.get('max_event_loop_lag', 0.0)),
                _tg_inflight_snapshot(),
                self._pool_snapshot(),
                _tg_task_stack(rec.get('task')),
            )
            raise
        finally:
            if watchdog is not None:
                watchdog.cancel()
            _TG_REQUEST_ID.reset(token)
            _TG_ACTIVE_REQUESTS.pop(request_id, None)


telegram_session = DiagnosticAiohttpSession()
bot = Bot(BOT_TOKEN, session=telegram_session)
dp = Dispatcher()

async def notify_admin_new_order(msg: Message, st: OrderState):
    text = (
        f"<b>Нове замовлення</b>\n"
        f"Номер: <b>{nz(st.order_id)}</b>\n"
        f"Лікар: {(msg.from_user.full_name if msg.from_user else '')}"
        f" {('@' + msg.from_user.username if msg.from_user and msg.from_user.username else '')}\n"
        f"Пацієнт: {st.patient_lastname}\n"
        f"Апарат: {st.work_type}\n"
        f"Дата здачі: {st.due_date_iso}"
    )

    sent_chat_ids = set()
    with diag_timer('tech_notify.total', order_id=getattr(st, 'order_id', None), count=len(TECH_CHAT_IDS)):
        for chat_id in TECH_CHAT_IDS:
            try:
                if not chat_id:
                    continue
                chat_id = int(chat_id)
                if chat_id in sent_chat_ids:
                    logger.info('Tech notify skipped duplicate chat_id=%s for order=%s', chat_id, st.order_id)
                    continue
                sent_chat_ids.add(chat_id)
                with diag_timer('tech_notify.send_message', order_id=getattr(st, 'order_id', None), target_chat_id=chat_id):
                    await bot.send_message(chat_id, text, parse_mode='HTML')
            except Exception as e:
                logger.warning('Tech notify failed for %s: %s', chat_id, e)

@dp.message(CommandStart())
async def start(msg: Message):
    await _clear_inline_markup(msg)
    state_by_chat[msg.chat.id] = OrderState()
    await delete_bot_state_async(msg.chat.id)
    _reset_new_order_click_count(msg.chat.id, 'start_command')
    await msg.answer('Вітаємо! Це бот AmbaLab. Натисніть «🧾 Зробити замовлення», щоб розпочати.', reply_markup=main_kb())

@dp.message(F.text == '/menu')
async def menu_cmd(msg: Message):
    await _clear_inline_markup(msg)
    _reset_new_order_click_count(msg.chat.id, 'menu_command')
    state_by_chat[msg.chat.id] = state_by_chat.get(msg.chat.id, OrderState())
    await save_bot_state_async(msg.chat.id, state_by_chat[msg.chat.id])
    await msg.answer('Готові прийняти замовлення. Натисніть «🧾 Зробити замовлення».', reply_markup=main_kb())

@dp.message(F.text == '📷 Instagram')
async def instagram_btn(msg: Message):
    await _clear_inline_markup(msg)
    await _silent_autostart_on_first_menu_click(msg)
    ikb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text='Відкрити Instagram', url='https://www.instagram.com/ambalab.laboratory?igsh=eXN4NTVuenh1cHNs')]])
    resp = await msg.answer('Наш Instagram:', reply_markup=ikb)
    st = state_by_chat.get(msg.chat.id)
    if st:
        st.last_inline_msg_id = resp.message_id

@dp.message(F.text == '📂 Завантажити прайс')
async def price_btn(msg: Message):
    await _clear_inline_markup(msg)
    await _silent_autostart_on_first_menu_click(msg)
    ikb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text='Відкрити прайс (PDF)', url=PRICE_URL)]])
    resp = await msg.answer('Прайс (PDF):', reply_markup=ikb)
    st = state_by_chat.get(msg.chat.id)
    if st:
        st.last_inline_msg_id = resp.message_id

@dp.message(F.text == "☎️ Зв'язатися з техніком")
async def contact_tech(msg: Message):
    await _clear_inline_markup(msg)
    await _silent_autostart_on_first_menu_click(msg)

    doctor = msg.from_user.full_name if msg.from_user else ''
    username = msg.from_user.username if msg.from_user else None

    if username:
        try:
            if WORK_CONTACT_CHAT_ID:
                await bot.send_message(
                    WORK_CONTACT_CHAT_ID,
                    f"Лікар {doctor} хоче зв'язатися з техніком. Telegram: @{username}"
                )
        except Exception as e:
            logger.warning('Cannot ping work contact: %s', e)

        _reset_new_order_click_count(msg.chat.id, 'contact_tech_main_menu')
        await msg.answer(
            "Передали повідомлення техніку. Він зв'яжеться з Вами найближчим часом.",
            reply_markup=main_kb()
        )
        return

    ikb = InlineKeyboardMarkup(
        inline_keyboard=[[
            InlineKeyboardButton(
                text='Написати в AmbaLab',
                url='https://t.me/AmbaLab_laboratory'
            )
        ]]
    )
    resp = await msg.answer(
        'Напишіть нам, будь ласка 👇',
        reply_markup=ikb
    )
    st = state_by_chat.get(msg.chat.id)
    if st:
        st.last_inline_msg_id = resp.message_id

    _reset_new_order_click_count(msg.chat.id, 'contact_tech_main_menu')

@dp.message(F.text == '🧾 Зробити замовлення')
async def new_order(msg: Message):
    with diag_timer('new_order.total', chat_id=msg.chat.id):
        diag_log('new_order.start chat=%s', msg.chat.id)

        # Only the first press from the current main-menu cycle may start an order.
        # A delayed duplicate press is ignored even if it reaches the handler
        # after the first prompt has already been sent.
        if not _register_new_order_click(msg.chat.id):
            return

        st = None
        try:
            with diag_timer('new_order.clear_inline', chat_id=msg.chat.id):
                await _clear_inline_markup(msg)
            with diag_timer('new_order.silent_autostart', chat_id=msg.chat.id):
                await _silent_autostart_on_first_menu_click(msg)

            st = OrderState()
            st.order_id = gen_order_id()
            st.email = LAB_EMAIL
            st.accepted_files_count = 0
            st.accepted_links_count = 0
            st.accepted_notes_count = 0
            state_by_chat[msg.chat.id] = st
            await save_bot_state_async(msg.chat.id, st)

            with diag_timer('new_order.doctor_phone_get', chat_id=msg.chat.id, order_id=st.order_id):
                phone = doctor_phone_get(msg.chat.id)

            base_values = {
                'order_id': st.order_id,
                'created_at': now_kyiv().strftime('%d.%m.%Y %H:%M:%S'),
                'doctor_name': msg.from_user.full_name if msg.from_user else '',
                'tg_username': f'@{msg.from_user.username}' if msg.from_user and msg.from_user.username else '',
                'chat_id': str(msg.chat.id),
                'phone': phone,
                'status': 'new',
            }
            diag_log('new_order.append_row_task_create chat=%s order=%s phone_cached=%s', msg.chat.id, st.order_id, bool(phone))
            asyncio.create_task(_append_row_bg(msg, st, base_values))

            if not phone:
                st.step = 'doctor_phone'
                await save_bot_state_async(msg.chat.id, st)
                with diag_timer('new_order.answer_phone', chat_id=msg.chat.id, order_id=st.order_id):
                    await msg.answer('Вкажіть, будь ласка, Ваш номер телефону у міжнародному форматі:', reply_markup=bottom_nav_kb())
            else:
                st.step = 'patient_lastname'
                await save_bot_state_async(msg.chat.id, st)
                with diag_timer('new_order.answer_lastname', chat_id=msg.chat.id, order_id=st.order_id):
                    await msg.answer('Вкажіть, будь ласка, прізвище пацієнта:', reply_markup=bottom_nav_kb())
            diag_log('new_order.end chat=%s order=%s step=%s', msg.chat.id, st.order_id, st.step)

        except Exception:
            logger.exception('New order failed before the first prompt (chat=%s, order=%s)', msg.chat.id, getattr(st, 'order_id', None))

            # The background append may already have created the row or may do
            # so a little later. In both cases it must become cancelled.
            if st is not None:
                st.start_failed = True
                row = int(getattr(st, 'sheet_row', 0) or 0)
                if row:
                    try:
                        await asyncio.to_thread(set_cell, row, 'status', 'cancelled')
                    except Exception:
                        logger.exception('Failed to cancel row after first-prompt failure (row=%s, order=%s)', row, getattr(st, 'order_id', None))

            state_by_chat[msg.chat.id] = OrderState()
            await delete_bot_state_async(msg.chat.id)
            _reset_new_order_click_count(msg.chat.id, 'first_prompt_failed')

            # Show a fresh, explicit main menu. If Telegram is still unavailable,
            # state and click counter are already clean, so the old visible button
            # will work on the next press.
            try:
                await msg.answer(
                    'Готові прийняти замовлення. Натисніть «🧾 Зробити замовлення».',
                    reply_markup=main_kb(),
                )
            except Exception:
                logger.exception('Failed to show main menu after first-prompt failure (chat=%s)', msg.chat.id)
            return

async def ask_notes(msg: Message, st: OrderState):
    # Reset the Done lock when entering the notes step so that the Done button
    # can be used again in this new context.
    st.done_lock = False
    st.step = 'await_notes_choice'
    await save_bot_state_async(msg.chat.id, st)
    await msg.answer("Напишіть Ваш план лікування, всі важливі деталі щодо апарату та всі потрібні додаткові елементи (гачки, відростки, замки на кільцях).\n\n<b>ОБОВ'ЯЗКОВО</b> вкажіть у наряді, чи потрібні Вам інструменти в оренду: повний комплект, викрутка, гільзи, скан-абатменти або не потрібні.\n\nМаєте додаткові пояснення або уточнення?\n<b>Оберіть ТАК чи НІ.</b>", reply_markup=notes_yesno_kb(), parse_mode='HTML')

async def finalize_order(msg: Message, st: OrderState):
    diag_log('finalize.start chat=%s order=%s row=%s step=%s', msg.chat.id, getattr(st, 'order_id', None), getattr(st, 'sheet_row', None), getattr(st, 'step', None))
    # Prevent double-finalization
    if getattr(st, 'finalized', False):
        diag_log('finalize.skip_already_finalized chat=%s order=%s', msg.chat.id, getattr(st, 'order_id', None))
        return
    st.finalized = True

    # Ensure we operate on the correct sheet row for this order.  If the
    # remembered sheet_row does not match the order_id (e.g. due to row
    # deletion or movement) attempt to find the row by order_id.  If
    # still not found, create a new row and restore as much data as
    # possible from the OrderState before marking it submitted.
    try:
        # Determine the current row by order_id
        current_row = 0
        try:
            with diag_timer('finalize.find_row', chat_id=msg.chat.id, order_id=st.order_id):
                current_row = find_row_by_order_id(st.order_id)
        except Exception:
            current_row = 0
        if current_row:
            st.sheet_row = current_row
        # If the row is missing entirely, append a new one
        if not current_row:
            # Build base values similar to those used when starting an order
            phone = doctor_phone_get(msg.chat.id)
            base_values = {
                'order_id': st.order_id,
                'created_at': now_kyiv().strftime('%d.%m.%Y %H:%M:%S'),
                'doctor_name': msg.from_user.full_name if msg.from_user else '',
                'tg_username': f'@{msg.from_user.username}' if msg.from_user and msg.from_user.username else '',
                'chat_id': str(msg.chat.id),
                'phone': phone,
                'status': 'new',
            }
            # Append the new row synchronously to avoid interfering with finalization
            try:
                with diag_timer('finalize.append_replacement_row', chat_id=msg.chat.id, order_id=st.order_id):
                    new_row = append_row(base_values)
                st.sheet_row = new_row or st.sheet_row
            except Exception:
                logger.exception('Failed to append replacement row for missing order')
            # Restore key fields that were collected earlier in one request.
            row = st.sheet_row
            if row:
                try:
                    restore_values = {}
                    if st.patient_lastname:
                        restore_values['patient_lastname'] = st.patient_lastname
                    if st.work_type:
                        restore_values['work_type'] = st.work_type
                    if st.due_date_iso:
                        # Convert ISO date (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS) to dd.mm
                        try:
                            dt = datetime.fromisoformat(st.due_date_iso)
                            restore_values['due_date'] = dt.strftime('%d.%m.%Y')
                        except Exception:
                            pass
                    # NP delivery refs if available
                    if getattr(st, 'np_city_ref', None):
                        restore_values['np_city_ref'] = st.np_city_ref
                    if getattr(st, 'np_warehouse_ref', None):
                        restore_values['np_warehouse_ref'] = st.np_warehouse_ref
                    if restore_values:
                        with diag_timer('finalize.restore.batch', row=row, order_id=st.order_id):
                            set_cells_batch(row, restore_values)
                except Exception:
                    logger.exception('Failed to restore data to replacement row')
        # Set the final status
        if getattr(st, 'sheet_row', 0):
            try:
                with diag_timer('finalize.set_status', row=st.sheet_row, order_id=st.order_id):
                    with ORDER_WRITE_LOCK:
                        set_cell(st.sheet_row, 'status', 'order_submitted')
            except Exception:
                logger.exception('Failed to set final status')
    except Exception:
        logger.exception('Error during finalize_order')

    # One row read supplies every value used by the final message.
    summary_snapshot = {}
    if getattr(st, 'sheet_row', 0):
        try:
            summary_snapshot = await asyncio.to_thread(get_row_snapshot, st.sheet_row)
        except Exception:
            logger.exception('Failed to read final order snapshot (row=%s)', st.sheet_row)

    # Notify technicians about the submitted order.
    # This was missing, so notify_admin_new_order existed but was never called.
    try:
        with diag_timer('finalize.notify_tech', chat_id=msg.chat.id, order_id=st.order_id):
            await notify_admin_new_order(msg, st)
    except Exception:
        logger.exception('Failed to notify technicians about new order')

    # Send summary and reset state
    try:
        with diag_timer('finalize.answer_summary', chat_id=msg.chat.id, order_id=st.order_id):
            await msg.answer(build_summary_text(st, summary_snapshot), parse_mode='HTML', reply_markup=main_kb())
    except Exception:
        logger.exception('Failed to send summary')
    # Reset state for this chat
    state_by_chat[msg.chat.id] = OrderState()
    await delete_bot_state_async(msg.chat.id)
    _reset_new_order_click_count(msg.chat.id, 'finalize')
    diag_log('finalize.end chat=%s order=%s', msg.chat.id, getattr(st, 'order_id', None))

@dp.message()
async def flow(msg: Message):
    st = state_by_chat.get(msg.chat.id)
    diag_log(
        'flow.start chat=%s content=%s step=%s order=%s row=%s text_len=%s',
        msg.chat.id,
        msg.content_type,
        getattr(st, 'step', None),
        getattr(st, 'order_id', None),
        getattr(st, 'sheet_row', None),
        len((msg.text or '')),
    )
    if not st:
        st = await load_bot_state_async(msg.chat.id)
        if st:
            state_by_chat[msg.chat.id] = st
    if st:
        # Tail window refresh removed
        pass

    # Automatically cancel orders that were started on a previous day and not
    # completed.  If the order is still in progress the next day, mark the
    # corresponding row as auto_cancelled, clear the state and return to the
    # main menu.  We do this only when a sheet row and created_at field
    # exist.  If parsing fails or the row is not found, skip auto cancel.
    try:
        if st and st.order_id and not getattr(st, 'finalized', False):
            row = getattr(st, 'sheet_row', 0)
            # Refresh row by order_id if necessary
            if row:
                try:
                    current_oid = (get_cell(row, 'order_id') or '').strip()
                    if current_oid != st.order_id:
                        new_row = find_row_by_order_id(st.order_id)
                        if new_row:
                            row = new_row
                            st.sheet_row = new_row
                except Exception:
                    pass
            if row:
                created_str = ''
                try:
                    created_str = get_cell(row, 'created_at') or ''
                except Exception:
                    created_str = ''
                if created_str:
                    try:
                        # created_at is stored as 'dd.mm.YYYY HH:MM:SS'
                        created_dt = datetime.strptime(created_str.split()[0], '%d.%m.%Y')
                        if created_dt.date() < now_kyiv().date():
                            # Старе незавершене замовлення: тихо очищаємо стан.
                            # Нічого не пишемо в таблицю і не повідомляємо про скасування.
                            state_by_chat[msg.chat.id] = OrderState()
                            await delete_bot_state_async(msg.chat.id)
                            _reset_new_order_click_count(msg.chat.id, 'old_unfinished_reset')
                            await msg.answer(
                                'Готові прийняти замовлення. Натисніть «🧾 Зробити замовлення».',
                                reply_markup=main_kb()
                            )
                            return
                    except Exception:
                        pass
    except Exception:
        # On any failure, skip auto-cancel logic
        pass

    # Додатковий захист: URL/посилання поза сценарієм — також у Головне меню
    if msg.content_type == 'text':
        txt = (msg.text or '').strip()
        # Просте визначення URL або 'www.'/'t.me'/домен.зона
        url_like = bool(re.search(r"(https?://|www\.|t\.me/|\w+\.(?:ua|com|net|org|io|app|gov|edu)(/|\b))", txt, re.IGNORECASE))
        if url_like:
            st = state_by_chat.get(msg.chat.id)
            # Посилання очікуємо лише на кроках await_links або email_wait_done
            if not (st and st.step in ('await_links', 'email_wait_done')):
                if st and getattr(st, 'sheet_row', None):
                    try:
                        set_cell(st.sheet_row, 'status', 'cancelled')
                    except Exception:
                        pass
                await msg.answer('Повертаємось у Головне меню. Спробуйте ще раз.', reply_markup=main_kb())
                state_by_chat[msg.chat.id] = OrderState()
                await delete_bot_state_async(msg.chat.id)
                _reset_new_order_click_count(msg.chat.id, 'url_outside_flow_reset')
                return
    # Відновлення стану для файлів після рестарту/втрати памʼяті.
    # Якщо лікар надсилає документ або фото, але бот не памʼятає крок,
    # пробуємо знайти активне замовлення у таблиці. Якщо в ньому спосіб
    # передачі файлів telegram_upload, приймаємо файл і не відправляємо
    # лікаря у fallback "притримуйтесь сценарію".
    if msg.content_type in (ContentType.DOCUMENT, ContentType.PHOTO):
        st = state_by_chat.get(msg.chat.id)
        if not st or not getattr(st, 'order_id', ''):
            try:
                restored = await load_bot_state_async(msg.chat.id)
            except Exception:
                restored = None
            if restored:
                st = restored
                state_by_chat[msg.chat.id] = restored

        if st:
            try:
                row = getattr(st, 'sheet_row', 0) or 0
                files_method_val = ''
                if row:
                    try:
                        files_method_val = get_cell(row, 'files_method') or ''
                    except Exception:
                        files_method_val = ''
                if 'telegram_upload' in (files_method_val or '').lower():
                    st.step = 'await_tele_files'
                    try:
                        await save_bot_state_async(msg.chat.id, st)
                    except Exception:
                        pass
                    await handle_telegram_upload(msg, st, silent=False, is_tail=False)
                    return
            except Exception:
                logger.exception('File state restore failed')

    # Жорсткий захист: будь-який неочікуваний НЕ-текст → Головне меню
    st = state_by_chat.get(msg.chat.id)
    if msg.content_type != 'text':
        expecting_file = st and st.step == 'await_tele_files' and msg.content_type in (ContentType.DOCUMENT, ContentType.PHOTO)
        expecting_voice = st and st.step == 'await_notes' and msg.content_type == ContentType.VOICE
        # Tail file support removed: uploads after Done are no longer accepted.
        if not (expecting_file or expecting_voice):
            if st is not None:
                handled = await _warn_or_reset_to_menu(msg, st)
                if handled:
                    return
            await msg.answer('Повертаємось у Головне меню. Спробуйте ще раз.', reply_markup=main_kb())
            state_by_chat[msg.chat.id] = OrderState()
            await delete_bot_state_async(msg.chat.id)
            _reset_new_order_click_count(msg.chat.id, 'unexpected_content_reset')
            return
    st = state_by_chat.get(msg.chat.id)
    await _clear_inline_markup(msg)
    if (msg.text or '').strip() in MAIN_BTNS:
        return
    st = state_by_chat.get(msg.chat.id)
    text = (msg.text or '').strip()
    if st and st.delivery_step == 'saved_pick' and text == NP_MENU_USE_SAVED:
        await _show_np_saved_list(msg)
        return
    if text == '⬅️ Назад':
        st.confirm_exit = False
        if st and st.step in ('await_tele_files', 'await_links', 'email_wait_done'):
            st.step = 'choose_files_method'
            await save_bot_state_async(msg.chat.id, st)
            await msg.answer('Повернулись до вибору способу передачі файлів:', reply_markup=files_method_kb())
            return
        if not st:
            _reset_new_order_click_count(msg.chat.id, 'back_without_state_main_menu')
            await msg.answer('Готові прийняти замовлення. Натисніть «🧾 Зробити замовлення».', reply_markup=main_kb())
            return
        if st and st.delivery_step == 'saved_pick':
            has_saved = bool(np_profiles_list(msg.chat.id))
            st.step = 'np_menu'
            st.delivery_step = ''
            await _clear_inline_markup(msg)
            await msg.answer('Доставити замовлення Новою Поштою. Оберіть пункт меню:', reply_markup=np_menu_kb(has_saved))
            return
        prev_step, hint = _prev_step(st)
        if prev_step in ('recv_name', 'recv_phone', 'city_text', 'await_np_number'):
            st.delivery_step = prev_step
            st.step = ''
            await msg.answer(hint, parse_mode='HTML', reply_markup=bottom_nav_kb())
        else:
            st.step = prev_step
            st.delivery_step = ''
            if prev_step == 'await_notes_choice':
                await msg.answer(hint, reply_markup=notes_yesno_kb(), parse_mode='HTML')
            elif prev_step == 'np_menu':
                has_saved = bool(np_profiles_list(msg.chat.id))
                await _clear_inline_markup(msg)
                await msg.answer(hint, reply_markup=np_menu_kb(has_saved))
            elif prev_step == 'choose_files_method':
                await msg.answer(hint, reply_markup=files_method_kb())
            else:
                await msg.answer(hint, parse_mode='HTML', reply_markup=bottom_nav_kb())
        return
    if text == '🏠 Головне меню':
        if st:
            st.confirm_exit = True
        await msg.answer('Повернення у «Головне меню» скасує поточне замовлення. Справді вийти?', reply_markup=confirm_cancel_kb())
        return
    if st and getattr(st, 'confirm_exit', False):
        if text == 'Так, скасувати і в меню':
            if getattr(st, 'sheet_row', None):
                try:
                    set_cell(st.sheet_row, 'status', 'cancelled_by_user')
                except Exception:
                    pass
            state_by_chat[msg.chat.id] = OrderState()
            await delete_bot_state_async(msg.chat.id)
            _reset_new_order_click_count(msg.chat.id, 'user_cancel_to_menu')
            await msg.answer('Готові прийняти замовлення. Натисніть «🧾 Зробити замовлення».', reply_markup=main_kb())
            return
        if text == 'Ні, продовжити':
            st.confirm_exit = False
            if st.delivery_step in ('recv_name', 'recv_phone', 'city_text', 'await_np_number'):
                hints = {'recv_name': 'Вкажіть ПІБ отримувача:', 'recv_phone': 'Введіть телефон отримувача (380XXXXXXXXX):', 'city_text': 'Вкажіть місто (наприклад: Київ):', 'await_np_number': 'Введіть номер відділення або поштомату (наприклад: 15 або 2345).'}
                await msg.answer(hints[st.delivery_step], reply_markup=bottom_nav_kb())
            elif st.step in ('await_np_number','await_np_pick'):
                await _prompt_np_number(msg)
                return
            elif st.delivery_step == 'saved_pick':
                await _show_np_saved_list(msg)
                return
            elif st.step == 'email_wait_done':
                lastname = getattr(st, 'patient_lastname', '') or ''
                subject = f'AmbaLab order {nz(st.order_id)} - {lastname}' if lastname else f'AmbaLab order {nz(st.order_id)}'
                text = f'Скопіюйте електронну адресу і тему листа\n\n📧 <code>{LAB_EMAIL}</code>\n🧾 <code>{subject}</code>\n\nПісля відправлення листа натисніть «✅ Готово».'
                await msg.answer(text, parse_mode='HTML', reply_markup=files_aux_kb())
                return

            else:
                reprompt_map = {
                    'doctor_phone': ('Вкажіть, будь ласка, <b>Ваш номер телефону</b> для звʼязку:', bottom_nav_kb()),
                    'patient_lastname': ('Вкажіть, будь ласка, прізвище пацієнта:', bottom_nav_kb()),
                    'work_type': ('Вкажіть, будь ласка, який апарат замовляєте (сплінт, елайнери тощо):', bottom_nav_kb()),
                    'due_date': (DUE_DATE_TEXT, bottom_nav_kb()),
                    'np_menu': ('Доставити замовлення Новою Поштою. Оберіть пункт меню:', np_menu_kb(has_saved=bool(np_profiles_list(msg.chat.id)))),
                    'choose_files_method': ('Оберіть спосіб передачі файлів:', files_method_kb()),
                    'await_tele_files': (
                        '📎 <b>Надішліть файли</b> (можна кілька)\n\nКоли надішлете <b>ВСІ</b> файли, дочекайтеся <b>ПОВНОГО</b> завантаження\nі натисніть «✅ Готово».',
                        files_aux_kb(),
                    ),
                    'await_links': (
                        '🔗 <b>Надішліть посилання</b> (можна кілька)\n\nКоли відправите <b>ВСІ</b> посилання -\nнатисніть «✅ Готово».',
                        files_aux_kb(),
                    ),
                    'email_wait_done': ('Перевірте e-mail і тему повідомлення (скопіюйте й надішліть). Коли завершите - натисніть «✅ Готово».', done_kb()),
                    'await_notes_choice': ("Напишіть Ваш план лікування, всі важливі деталі щодо апарату та всі потрібні додаткові елементи (гачки, відростки, замки на кільцях).\n\n<b>ОБОВ'ЯЗКОВО</b> вкажіть у наряді, чи потрібні Вам інструменти в оренду: повний комплект, викрутка, гільзи, скан-абатменти або не потрібні.\n\nМаєте додаткові пояснення або уточнення?\n<b>Оберіть ТАК чи НІ.</b>", notes_yesno_kb()),
                    'await_notes': (
                        '💬 <b>Надішліть текстові або голосові повідомлення</b>\n\nПісля першого збереженого повідомлення зʼявиться кнопка «✅ Готово».',
                        bottom_nav_kb(),
                    ),
                }
                hint, kb = reprompt_map.get(st.step, ('Готові продовжити замовлення.', bottom_nav_kb()))
                resp = await msg.answer(hint, reply_markup=kb, parse_mode='HTML')
            st = state_by_chat.get(msg.chat.id)
            if st:
                st.last_inline_msg_id = resp.message_id
            return
    if text == '⬅️ Обрати інший спосіб':
        if st and st.step in ('await_tele_files', 'await_links', 'email_wait_done') and not getattr(st, 'upload_ui_closed', False):
            st.step = 'choose_files_method'
            st.upload_ui_closed = True
            st.upload_step_token = int(getattr(st, 'upload_step_token', 0) or 0) + 1
            await msg.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
            return
    allowed_done_states = {'await_tele_files', 'await_links', 'email_wait_done', 'await_notes', 'await_notes_choice'}
    # Treat typed variants of "готово" as Done.  Ignore Done presses outside of
    # upload or note steps so the button does not cancel other operations.
    if is_done_text(text) and (not st or st.step not in allowed_done_states):
        return
    if not st:
        state_by_chat[msg.chat.id] = OrderState()
        _reset_new_order_click_count(msg.chat.id, 'no_state_main_menu')
        return await msg.answer('Готові прийняти замовлення. Натисніть «🧾 Зробити замовлення».', reply_markup=main_kb())
    if st and st.step == 'await_notes_choice':
        choice = (msg.text or '').strip()
        if is_done_text(choice):
            return
        if choice == 'Так':
            st.step = 'await_notes'
            await save_bot_state_async(msg.chat.id, st)
            await msg.answer(
                '💬 <b>Надішліть текстові або голосові повідомлення</b>\n\nПісля першого збереженого повідомлення зʼявиться кнопка «✅ Готово».',
                reply_markup=bottom_nav_kb(),
                parse_mode='HTML'
            )
            return
        if choice == 'Ні':
            await finalize_order(msg, st)
            return
        await msg.answer('Будь ласка, виберіть «Так» або «Ні».', reply_markup=notes_yesno_kb())
        return
    if st.step in ('await_np_number', 'await_np_pick'):
        if msg.content_type != 'text' or not msg.text:
            await msg.answer('Вкажіть номер відділення/поштомату (тільки цифри).')
            return
        num, want_postomat = np_detect_kind(msg.text)
        if not num:
            await msg.answer('Вкажіть номер відділення/поштомату (тільки цифри).')
            return
        if not getattr(st, 'np_city_ref', ''):
            await msg.answer('Спочатку оберіть місто доставки.')
            return
        await msg.answer('🔎 Шукаю відділення/поштомат за номером…')
        try:
            whs = await asyncio.wait_for(np_search_warehouses(st.np_city_ref, str(num)), timeout=10)
        except asyncio.TimeoutError:
            await msg.answer('⏳ Нова Пошта довго відповідає. Спробуйте ввести номер ще раз або пізніше.')
            return
        except Exception as e:
            logger.warning('NP getWarehouses error: %s', e)
            whs = []
        if want_postomat is not None:
            filtered = [w for w in whs if _np_is_postomat(w) == want_postomat]
            whs = filtered or whs
        exact = [w for w in whs if str(w.get('Number')) == str(num)]
        whs = exact or whs
        whs = [w for w in whs if w.get('CityRef') == st.np_city_ref] or whs
        if not whs:
            await msg.answer('Тимчасові складності зі звʼязком. Спробуйте пізніше.')
            return
        if len(whs) > 1:
            st.last_np_items = whs[:10]
            rows = []
            for w in st.last_np_items:
                kind = 'Поштомат' if _np_is_postomat(w) else 'Відділення'
                label = f"{kind} №{w.get('Number')}: {(w.get('ShortAddress') or w.get('Description'))[:64]}"
                rows.append([InlineKeyboardButton(text=label, callback_data=f"np_wh_pick:{w.get('Ref', '')}")])
            rows.append([InlineKeyboardButton(text='↩️ Ввести інший номер', callback_data='np_wh_back')])
            st.step = 'await_np_pick'
            await save_bot_state_async(msg.chat.id, st)
            resp = await msg.answer('Знайшлось кілька варіантів. Оберіть потрібний:', reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
            st = state_by_chat.get(msg.chat.id)
            if st:
                st.last_inline_msg_id = resp.message_id
            return
        w = whs[0]
        desc = w.get('Description', f'№{num}')
        if not await _safe_set_cell(st.sheet_row, 'np_warehouse_desc', desc, msg): return
        if not await _safe_set_cell(st.sheet_row, 'np_warehouse_ref', w.get('Ref', ''), msg): return
        np_save_current_delivery(msg.chat.id, st)
        st.step = 'choose_files_method'
        await save_bot_state_async(msg.chat.id, st)
        await msg.answer(f'✅ Адресу доставки збережено: <b>{desc}</b>', parse_mode='HTML')
        await _clear_inline_markup(msg)
        await msg.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
        return
    if st.delivery_step:
        txt = (msg.text or '').strip()
        if st.delivery_step == 'recv_name':
            if not _text_only(txt, min_len=3):
                await msg.answer('Поле не може бути порожнім. Вкажіть ПІБ отримувача текстом.')
                return
            if not await _safe_set_cell(st.sheet_row, 'recipient_name', txt, msg): return
            await msg.answer('Введіть телефон отримувача (380XXXXXXXXX):', reply_markup=bottom_nav_kb())
            st.delivery_step = 'recv_phone'
            await save_bot_state_async(msg.chat.id, st)
            return
        if st.delivery_step == 'recv_phone':
            ph_digits = re.sub('\\D+', '', txt)
            if not re.fullmatch('380\\d{9}', ph_digits):
                await msg.answer('Будь ласка, введіть правильний номер телефону у форматі 380XXXXXXXXX (12 цифр).')
                return
            if not await _safe_set_cell(st.sheet_row, 'recipient_phone', ph_digits, msg): return
            await msg.answer('Вкажіть місто (наприклад: Київ):', reply_markup=bottom_nav_kb())
            st.delivery_step = 'city_text'
            await save_bot_state_async(msg.chat.id, st)
            return
        if st.delivery_step == 'city_text':
            if not await _safe_set_cell(st.sheet_row, 'np_city_name', txt, msg): return
            try:
                matches = await asyncio.wait_for(np_search_cities(txt), timeout=10)
            except asyncio.TimeoutError:
                await msg.answer('⏳ Нова Пошта довго відповідає. Зачекайте, будь ласка.')
                return
            except Exception as e:
                logger.warning('NP getCities error: %s', e)
                matches = []
            if not matches:
                await msg.answer('Тимчасові складності зі звʼязком. Спробуйте пізніше.')
                return
            if len(matches) == 1:
                city = matches[0]
                st.np_city_ref = city.get('Ref', '')
                if not await _safe_set_cell(st.sheet_row, 'np_city_name', city.get('Description', ''), msg): return
                if not await _safe_set_cell(st.sheet_row, 'np_city_ref', st.np_city_ref, msg): return
                st.delivery_step = ''
                st.step = 'await_np_number'
                await save_bot_state_async(msg.chat.id, st)
                await msg.answer('Введіть номер відділення або поштомату (наприклад: 15 або 2345).', reply_markup=bottom_nav_kb())
                return
            st.last_np_cities = matches[:20]
            rows = []
            for c in matches[:20]:
                label = c.get('Description', '')
                area = c.get('AreaDescription', '')
                text_btn = f'{label} ({area})' if area else label
                rows.append([InlineKeyboardButton(text=text_btn[:64], callback_data=f"np_city_pick:{c.get('Ref')}")])
            resp = await msg.answer('Знайдено кілька міст. Оберіть потрібне:', reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
            st = state_by_chat.get(msg.chat.id)
            if st:
                st.last_inline_msg_id = resp.message_id
            st = state_by_chat.get(msg.chat.id)
            if st:
                st.current_step = 'np_city_pick'
            return
        return
    if st.step == 'doctor_phone':
        raw = (msg.text or '').strip()
        txt_norm = re.sub(r'[ \-\(\)]', '', raw)
        if not re.fullmatch(r'^\+?[1-9]\d{11,14}$', txt_norm):
            await msg.answer('Вкажіть номер телефону у міжнародному форматі (наприклад, +380XXXXXXXXX).')
            return
        # Write the phone to the order row in Лист1.  Do not block on Sheets errors.
        if not await _safe_set_cell(st.sheet_row, 'phone', txt_norm, msg):
            return
        # Immediately update the in-memory cache to avoid re-asking for the phone
        # during this session.  Persist the new phone to Лист2 asynchronously.
        DOCTOR_PHONE_CACHE[str(msg.chat.id).strip()] = txt_norm
        # Schedule background persistence with retries up to 10 seconds.  The
        # coroutine is detached via create_task to avoid blocking the flow.
        asyncio.create_task(doctor_phone_save_bg(msg.chat.id, txt_norm))
        # Prompt for the next step without waiting for the background task
        st.step = 'patient_lastname'
        await save_bot_state_async(msg.chat.id, st)
        await msg.answer('Вкажіть, будь ласка, прізвище пацієнта:', reply_markup=bottom_nav_kb())
        return
    if st.step == 'patient_lastname':
        val = (msg.text or '').strip()
        diag_log('lastname.start chat=%s order=%s row=%s step=%s text_len=%s', msg.chat.id, st.order_id, st.sheet_row, st.step, len(val))
        if not _text_only(val, min_len=2):
            await msg.answer('Поле не може бути порожнім. Вкажіть прізвище пацієнта текстом.')
            return
        st.patient_lastname = val
        diag_log('lastname.state_saved chat=%s order=%s row=%s', msg.chat.id, st.order_id, st.sheet_row)
        with diag_timer('lastname.safe_set_cell', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
            if not await _safe_set_cell(st.sheet_row, 'patient_lastname', st.patient_lastname, msg): return
        st.step = 'work_type'
        await save_bot_state_async(msg.chat.id, st)
        with diag_timer('lastname.answer_work_type', chat_id=msg.chat.id, order_id=st.order_id):
            await msg.answer('Який апарат замовляєте (сплінт, елайнери тощо):', reply_markup=bottom_nav_kb())
        diag_log('lastname.end chat=%s order=%s row=%s next_step=%s', msg.chat.id, st.order_id, st.sheet_row, st.step)
        return
    if st.step == 'work_type':
        val = (msg.text or '').strip()
        diag_log('work_type.start chat=%s order=%s row=%s step=%s text_len=%s', msg.chat.id, st.order_id, st.sheet_row, st.step, len(val))
        if not _text_only(val, min_len=2):
            await msg.answer('Для вводу використовуйте тільки літери.')
            return
        st.work_type = val
        with diag_timer('work_type.safe_set_cell', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
            if not await _safe_set_cell(st.sheet_row, 'work_type', st.work_type, msg): return
        st.step = 'due_date'
        await save_bot_state_async(msg.chat.id, st)
        with diag_timer('work_type.answer_due_date', chat_id=msg.chat.id, order_id=st.order_id):
            await msg.answer(DUE_DATE_TEXT, reply_markup=bottom_nav_kb(), parse_mode='HTML')
        diag_log('work_type.end chat=%s order=%s row=%s next_step=%s', msg.chat.id, st.order_id, st.sheet_row, st.step)
        return
    if st and st.step == 'due_date':
        d = parse_date_uk(msg.text or '')
        if not d:
            await msg.answer('Не можу розпізнати дату. Приклад: 05.10 або 10.10.2026.')
            return

        # не приймаємо дату раніше поточної
        today = now_kyiv().date()
        if d < today:
            await msg.answer('Дата здачі не може бути в минулому. Вкажіть майбутню дату.')
            return

        st.due_date_iso = d.isoformat()
        ua = d.strftime('%d.%m.%Y')

        ok = await _safe_set_cell(st.sheet_row, 'due_date', ua, msg)
        if not ok:
            return

        profiles = np_profiles_list(msg.chat.id)
        st.step = 'np_menu'
        await save_bot_state_async(msg.chat.id, st)
        await msg.answer(
            'Доставити замовлення Новою Поштою. Оберіть пункт меню:',
            reply_markup=np_menu_kb(has_saved=bool(profiles))
        )
        return
    if st and st.step == 'np_menu':
        t = (msg.text or '').strip()
        if t == NP_MENU_ADD:
            st.delivery_step = 'recv_name'
            await save_bot_state_async(msg.chat.id, st)
            await msg.answer('Вкажіть ПІБ отримувача:', reply_markup=bottom_nav_kb())
            return
        if t == NP_MENU_USE_SAVED:
            profiles = np_profiles_list(msg.chat.id)
            if not profiles:
                st.delivery_step = 'recv_name'
                await save_bot_state_async(msg.chat.id, st)
                await msg.answer('Збережені адреси відсутні. Заповніть доставку.', reply_markup=bottom_nav_kb())
                await msg.answer('Вкажіть ПІБ отримувача:', reply_markup=bottom_nav_kb())
                return
            if len(profiles) == 1:
                p = profiles[0]
                phone_val = normalize_ua_phone(p.get('recipient_phone', '')) or p.get('recipient_phone', '')
                delivery_values = {
                    'recipient_name': p.get('recipient_name', ''),
                    'recipient_phone': phone_val,
                    'np_city_name': p.get('np_city_name', ''),
                    'np_warehouse_desc': p.get('np_warehouse_desc', ''),
                    'np_city_ref': p.get('np_city_ref', ''),
                    'np_warehouse_ref': p.get('np_warehouse_ref', ''),
                }
                if not await _safe_set_cells_batch(st.sheet_row, delivery_values, msg): return
                st.np_city_ref = delivery_values['np_city_ref']
                st.np_warehouse_ref = delivery_values['np_warehouse_ref']
                try:
                    np_profile_upsert(msg.chat.id, {'recipient_name': get_cell(st.sheet_row, 'recipient_name'), 'recipient_phone': normalize_ua_phone(get_cell(st.sheet_row, 'recipient_phone')) or get_cell(st.sheet_row, 'recipient_phone'), 'np_city_name': get_cell(st.sheet_row, 'np_city_name'), 'np_city_ref': get_cell(st.sheet_row, 'np_city_ref'), 'np_warehouse_desc': get_cell(st.sheet_row, 'np_warehouse_desc'), 'np_warehouse_ref': get_cell(st.sheet_row, 'np_warehouse_ref')})
                except Exception:
                    pass
                await msg.answer('Дані доставки підставлено.')
                await _clear_inline_markup(msg)
                await _clear_inline_markup(msg)
                st.delivery_step = ''
                st.step = 'choose_files_method'
                await save_bot_state_async(msg.chat.id, st)
                await msg.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
                return
            rows = []
            for pr in profiles[:20]:
                full_name = (pr.get('recipient_name') or '').strip()
                parts = full_name.split()
                if len(parts) == 3:
                    short_name = f'{parts[0]} {parts[1][0]}.{parts[2][0]}.'
                elif len(parts) == 2:
                    short_name = f'{parts[0]} {parts[1][0]}.'
                elif len(parts) == 1:
                    short_name = parts[0]
                else:
                    short_name = full_name
                text_btn = f"{short_name} • {pr.get('np_city_name', '')} • {pr.get('np_warehouse_desc', '')}"[:64]
                rows.append([InlineKeyboardButton(text=text_btn, callback_data=f"np_pick:{pr.get('_row', '0')}")])
            resp = await msg.answer('<b>ОБЕРІТЬ</b> потрібну збережену адресу:', reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode='HTML')
            st = state_by_chat.get(msg.chat.id)
            if st:
                st.last_inline_msg_id = resp.message_id
            st.delivery_step = 'saved_pick'
            st.step = ''
            st = state_by_chat.get(msg.chat.id)
            if st:
                st.prev_step = 'np_menu'
                st.current_step = 'np_saved_list'
            return
        if t == NP_MENU_SKIP:
            await _clear_inline_markup(msg)
            np_cols = ('recipient_name', 'recipient_phone', 'np_city_name', 'np_warehouse_desc', 'np_city_ref', 'np_warehouse_ref')
            if any(((get_cell(st.sheet_row, c) or '').strip() for c in np_cols)):
                for c in np_cols:
                    set_cell(st.sheet_row, c, '')
                st.np_city_ref = ''
                st.np_warehouse_ref = ''
            st.delivery_step = ''
            await _clear_inline_markup(msg)
            await _clear_inline_markup(msg)
            st.step = 'choose_files_method'
            await save_bot_state_async(msg.chat.id, st)
            await msg.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
            return
    if st.step == 'choose_files_method':
        t = msg.text or ''
        if 'Завантажити у бот' in t:
            append_files_method(st.sheet_row, 'telegram_upload')
            st.accepted_files_count = 0
            st.step = 'await_tele_files'
            await save_bot_state_async(msg.chat.id, st)
            await msg.answer("""📎 <b>Надішліть файли</b> (можна кілька)

Коли надішлете <b>ВСІ</b> файли, дочекайтеся <b>ПОВНОГО</b> завантаження
і натисніть «✅ Готово».""", reply_markup=files_aux_kb(), parse_mode='HTML')
            return
        if 'Надати посилання' in t:
            append_files_method(st.sheet_row, 'link')
            st.accepted_links_count = 0
            st.pending_links = []
            st.step = 'await_links'
            await save_bot_state_async(msg.chat.id, st)
            await msg.answer("""🔗 <b>Надішліть посилання</b> (можна кілька)

Коли відправите <b>ВСІ</b> посилання -
натисніть «✅ Готово».""", reply_markup=files_aux_kb(), parse_mode='HTML')
            return
        if 'e-mail' in t.lower() or 'email' in t.lower():
            append_files_method(st.sheet_row, 'email')
            if LAB_EMAIL:
                set_cell(st.sheet_row, 'email', LAB_EMAIL)
            lastname = getattr(st, 'patient_lastname', '') or ''
            subject = f'AmbaLab order {nz(st.order_id)} - {lastname}' if lastname else f'AmbaLab order {nz(st.order_id)}'
            text = f"""Скопіюйте електронну адресу і тему листа

📧 <code>{LAB_EMAIL}</code>

🧾 <code>{subject}</code>

Після відправлення листа натисніть «✅ Готово»."""
            st.step = 'email_wait_done'
            await save_bot_state_async(msg.chat.id, st)
            await msg.answer(text, parse_mode='HTML', reply_markup=files_aux_kb())
            return
        if 'Відбитки' in t:
            append_files_method(st.sheet_row, 'Imprint')
            await ask_notes(msg, st)
            return
        await msg.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
        return
    if st.step == 'await_links':
        diag_log('await_links.start chat=%s order=%s row=%s text_len=%s done=%s', msg.chat.id, st.order_id, st.sheet_row, len(msg.text or ''), is_done_text(msg.text or ''))
        # If the user indicates they are done (via button or typed text), finish this step
        if is_done_text(msg.text or ''):
            if st.done_lock:
                diag_log('await_links.done_locked chat=%s order=%s', msg.chat.id, st.order_id)
                return
            st.done_lock = True
            with diag_timer('await_links.done_check_existing_links', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
                existing_links = (get_cell(st.sheet_row, 'links_external') or '').strip()
            if st.accepted_links_count <= 0 and not st.pending_links and not existing_links:
                await msg.answer('Поки що посилань не додано. Надішліть хоча б одне або оберіть інший спосіб.', reply_markup=files_aux_kb())
                st.done_lock = False
                return
            with diag_timer('await_links.set_status_files_expected', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
                set_cell(st.sheet_row, 'status', 'files_expected')
            with diag_timer('await_links.ask_notes', chat_id=msg.chat.id, order_id=st.order_id):
                await ask_notes(msg, st)
            st.done_lock = False
            return
        urls = extract_urls(msg.text or '')
        if not urls:
            await msg.answer('Не бачу посилань. Надішліть URL, потім натисніть ✅ Готово.', reply_markup=files_aux_kb())
            return
        new_urls: List[str] = []
        for u in urls:
            if u not in st.pending_links:
                st.pending_links.append(u)
                st.accepted_links_count += 1
                new_urls.append(u)
        async def _save_links_best_effort(urls_to_save: List[str], row_snapshot: int, order_id_snapshot: str):
            with diag_timer('await_links.bg_save.total', order_id=order_id_snapshot, row=row_snapshot, count=len(urls_to_save)):
                try:
                    if urls_to_save:
                        row = row_snapshot or getattr(st, 'sheet_row', 0)
                        if not row:
                            with diag_timer('await_links.bg_save.find_row', order_id=order_id_snapshot):
                                row = find_row_by_order_id(order_id_snapshot)
                        if row:
                            with diag_timer('await_links.bg_save.update_joined', order_id=order_id_snapshot, row=row):
                                await asyncio.to_thread(update_joined, row, 'links_external', urls_to_save)
                            with diag_timer('await_links.bg_save.set_status', order_id=order_id_snapshot, row=row):
                                await asyncio.to_thread(set_cell, row, 'status', 'files_received')
                except Exception:
                    logger.exception('links best-effort save failed')
        row_snapshot = getattr(st, 'sheet_row', 0)
        order_id_snapshot = st.order_id
        # Save the new URLs in the background so we don't block the chat
        asyncio.create_task(_save_links_best_effort(new_urls, row_snapshot, order_id_snapshot))
        # Після відправлення посилання надішліть коротку підказку з клавіатурою
        # Це повідомлення піднімає кнопку «✅ Готово» без прихованих тригерів
        with diag_timer('await_links.answer_more', chat_id=msg.chat.id, order_id=st.order_id):
            await msg.answer('Можна надіслати ще або натиснути «✅ Готово».', reply_markup=files_aux_kb())
        return
    if st.step == 'await_tele_files':
        if is_done_text(msg.text or ''):
            if st.done_lock:
                return
            st.done_lock = True
            if st.accepted_files_count <= 0 and not st.telegram_file_ids and not (get_cell(st.sheet_row, 'files_telegram_id') or '').strip():
                await msg.answer('Поки що файлів не додано. Надішліть хоча б один файл або оберіть інший спосіб.', reply_markup=files_aux_kb())
                st.done_lock = False
                return
            set_cell(st.sheet_row, 'status', 'files_expected')
            await save_bot_state_async(msg.chat.id, st)
            await ask_notes(msg, st)
            st.done_lock = False
            return
    if st.step == 'email_wait_done':
        if is_done_text(msg.text or ''):
            st.upload_ui_closed = True
            st.upload_step_token = int(getattr(st, 'upload_step_token', 0) or 0) + 1
            set_cell(st.sheet_row, 'status', 'files_expected')
            set_cell(st.sheet_row, 'email_sent', 'Yes')
            set_cell(st.sheet_row, 'status', 'files_expected')
            # Batch acknowledgement invalidation removed
            await ask_notes(msg, st)
            return
    if st and st.step == 'await_tele_files' and msg.content_type in (ContentType.DOCUMENT, ContentType.PHOTO):
        await handle_telegram_upload(msg, st, silent=False, is_tail=False)
        return
    if st.step == 'await_notes':
        diag_log('await_notes.start chat=%s order=%s row=%s content=%s text_len=%s done=%s', msg.chat.id, st.order_id, st.sheet_row, msg.content_type, len(msg.text or ''), is_done_text(msg.text or ''))
        # If user typed Done or pressed the button
        if is_done_text(msg.text or ''):
            return await finalize_order(msg, st)
        if st and st.step == 'await_notes' and msg.content_type == ContentType.VOICE:
            file_id_tg = msg.voice.file_id
            st.accepted_notes_count += 1
            async def _save_voice_best_effort():
                with diag_timer('await_notes.voice.bg_save.total', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
                    try:
                        with diag_timer('await_notes.voice.get_file', chat_id=msg.chat.id, order_id=st.order_id):
                            file = await bot.get_file(file_id_tg)
                        with diag_timer('await_notes.voice.download_file', chat_id=msg.chat.id, order_id=st.order_id):
                            buf = await bot.download_file(file.file_path)
                        if hasattr(buf, 'read'):
                            data = buf.read()
                        elif isinstance(buf, (bytes, bytearray)):
                            data = bytes(buf)
                        else:
                            import io
                            bio = io.BytesIO()
                            await bot.download_file(file.file_path, destination=bio)
                            bio.seek(0)
                            data = bio.getvalue()
                        fname = f"voice_{nz(st.order_id)}_{datetime.now().strftime('%H%M%S')}.ogg"
                        with diag_timer('await_notes.voice.upload_to_drive', chat_id=msg.chat.id, order_id=st.order_id):
                            _, vlink = await upload_to_drive(st, fname, data, 'audio/ogg')
                        with diag_timer('await_notes.voice.save_link', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
                            prev_link = get_cell(st.sheet_row, 'voice_link')
                            set_cell(st.sheet_row, 'voice_link', (prev_link + ' ' if prev_link else '') + vlink)
                    except Exception:
                        logger.exception('Voice upload error')
            try:
                with diag_timer('await_notes.voice.save_voice_id', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
                    prev = await asyncio.to_thread(get_cell, st.sheet_row, 'voice_id')
                    await asyncio.to_thread(set_cell, st.sheet_row, 'voice_id', (prev + ' ' if prev else '') + file_id_tg)
            except Exception:
                logger.exception('voice_id save failed')
                await msg.answer('Не вдалося зберегти голосове повідомлення. Спробуйте надіслати ще раз.', reply_markup=bottom_nav_kb())
                return
            asyncio.create_task(_save_voice_best_effort())
            # Після збереження голосового повідомлення надішліть коротку підказку з клавіатурою
            # Користувач може додати ще повідомлення або натиснути «✅ Готово»
            with diag_timer('await_notes.voice.answer_more', chat_id=msg.chat.id, order_id=st.order_id):
                await msg.answer('Можна додати ще повідомлення або натиснути «✅ Готово».', reply_markup=done_kb())
            return
        if msg.text:
            st.accepted_notes_count += 1
            note_text = (msg.text or '')
            async def _save_note_best_effort():
                with diag_timer('await_notes.text.bg_save.total', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
                    try:
                        prev = get_cell(st.sheet_row, 'notes')
                        set_cell(st.sheet_row, 'notes', (prev + '\n' if prev else '') + note_text)
                    except Exception:
                        logger.exception('notes best-effort save failed')
            try:
                with diag_timer('await_notes.text.save_note', chat_id=msg.chat.id, order_id=st.order_id, row=st.sheet_row):
                    prev = await asyncio.to_thread(get_cell, st.sheet_row, 'notes')
                    await asyncio.to_thread(set_cell, st.sheet_row, 'notes', (prev + '\n' if prev else '') + note_text)
            except Exception:
                logger.exception('notes save failed')
                await msg.answer('Не вдалося зберегти повідомлення. Спробуйте надіслати ще раз.', reply_markup=bottom_nav_kb())
                return
            # Після збереження текстового повідомлення надішліть коротку підказку з клавіатурою
            # Користувач може додати ще повідомлення або натиснути «✅ Готово»
            with diag_timer('await_notes.text.answer_more', chat_id=msg.chat.id, order_id=st.order_id):
                await msg.answer('Можна додати ще повідомлення або натиснути «✅ Готово».', reply_markup=done_kb())
            return
        await msg.answer('Надішліть текстове або голосове повідомлення.', reply_markup=bottom_nav_kb())
        return

    # Якщо жодна з умов не спрацювала — користувач відійшов від сценарію
    st = state_by_chat.get(msg.chat.id)
    if st is not None:
        handled = await _warn_or_reset_to_menu(msg, st)
        if handled:
            return
    return
def _np_is_postomat(w: dict) -> bool:
    return w.get('TypeOfWarehouseRef') == NP_POSTOMAT_REF

def np_detect_kind(s: str):
    """
    Правило: беремо лише цифри з введення.
    - Якщо цифр немає -> (None, None) і просимо ввести номер.
    - Якщо довжина цифр ≤ 3 -> це відділення (want_postomat=False).
    - Якщо довжина цифр > 3 -> це поштомат (want_postomat=True).
    """
    import re
    s = (s or '').strip()
    digits = ''.join(re.findall('\\d+', s))
    if not digits:
        return (None, None)
    want_postomat = len(digits) > 3
    return (digits, want_postomat)
    return

@dp.callback_query(F.data == 'notes_yes')
async def notes_yes_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    await q.message.answer(
        '💬 <b>Надішліть текстові або голосові повідомлення</b>\n\nПісля першого збереженого повідомлення зʼявиться кнопка «✅ Готово».',
        reply_markup=bottom_nav_kb(),
        parse_mode='HTML'
    )
    st.step = 'await_notes'
    await save_bot_state_async(q.message.chat.id, st)
    await q.answer()

@dp.callback_query(F.data == 'notes_no')
async def notes_no_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    await finalize_order(q.message, st)
    await q.answer()

async def np_start_cb(q: CallbackQuery):
    """Старт майстра нової адреси: ПІБ → телефон → місто → номер відділення/поштомату."""
    st = state_by_chat.get(q.message.chat.id)
    if not st:
        await q.answer()
        return
    st.delivery_step = 'recv_name'
    await q.message.answer('Вкажіть ПІБ отримувача:')
    await q.answer()

async def np_skip_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    if st:
        st.delivery_step = ''
    await q.message.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
    st.step = 'choose_files_method'
    await q.answer()

@dp.callback_query(F.data == 'np_use_saved')
async def np_use_saved_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    profiles = np_profiles_list(q.message.chat.id)
    if not profiles:
        await q.message.answer('Збережені адреси відсутні. Заповніть доставку.')
        st.delivery_step = 'recv_name'
        await q.message.answer('Вкажіть ПІБ отримувача:')
        return await q.answer()
    if len(profiles) == 1:
        p = profiles[0]
        phone_val = normalize_ua_phone(p.get('recipient_phone', '')) or p.get('recipient_phone', '')
        delivery_values = {
            'recipient_name': p.get('recipient_name', ''),
            'recipient_phone': phone_val,
            'np_city_name': p.get('np_city_name', ''),
            'np_warehouse_desc': p.get('np_warehouse_desc', ''),
            'np_city_ref': p.get('np_city_ref', ''),
            'np_warehouse_ref': p.get('np_warehouse_ref', ''),
        }
        if not await _safe_set_cells_batch(st.sheet_row, delivery_values, q.message): return await q.answer()
        st.np_city_ref = delivery_values['np_city_ref']
        st.np_warehouse_ref = delivery_values['np_warehouse_ref']
        # Do not upsert the profile when using a saved address.  We only
        # upsert on new addresses; otherwise duplicates may be created.  Simply
        # inform the user that the delivery data has been applied and proceed.
        await q.message.answer('Дані доставки підставлено.')
        await q.message.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
        st.delivery_step = ''
        st.step = 'choose_files_method'
        # Persist the updated state
        await save_bot_state_async(q.message.chat.id, st)
        return await q.answer()
    rows = []
    for pr in profiles[:20]:
        full_name = (pr.get('recipient_name') or '').strip()
        parts = full_name.split()
        short_name = ''
        if len(parts) == 3:
            short_name = f'{parts[0]} {parts[1][0]}.{parts[2][0]}.'
        elif len(parts) == 2:
            short_name = f'{parts[0]} {parts[1][0]}.'
        elif len(parts) == 1:
            short_name = parts[0]
        else:
            short_name = full_name
        text = f"{short_name} • {pr.get('np_city_name', '')} • {pr.get('np_warehouse_desc', '')}"[:64]
        rows.append([InlineKeyboardButton(text=text, callback_data=f"np_pick:{pr['_row']}")])
    rows += [[InlineKeyboardButton(text='✏️ Заповнити нову адресу', callback_data='np_start')], [InlineKeyboardButton(text='⏭️ Пропустити', callback_data='np_skip')]]
    resp = await q.message.answer('<b>ОБЕРІТЬ</b> потрібну збережену адресу:', reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode='HTML')
    if st:
        st.delivery_step = 'saved_pick'
        st.step = ''
        st.last_inline_msg_id = resp.message_id
    return await q.answer()

@dp.callback_query(F.data.startswith('np_pick:'))
async def np_pick_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    try:
        row = int(q.data.split(':', 1)[1])
    except Exception:
        return await q.answer()

    # Одразу підтверджуємо натискання Telegram.
    await q.answer()

    # Читання Лист2 синхронне, тому запускаємо його в окремому потоці.
    # Поки Google Sheets читає рядок, паралельно надсилаємо користувачу
    # повідомлення, що вибрана збережена адреса вже обробляється.
    def _load_saved_np_row():
        ws2 = np_profiles_ws()
        head = np_head(ws2)
        row_vals = []
        for i in range(3):
            try:
                row_vals = ws2.row_values(row)
                break
            except Exception as e:
                if 'Quota exceeded' in str(e) or '429' in str(e):
                    time.sleep(1 * 2 ** i)
                    continue
                raise
        return head, row_vals

    row_task = asyncio.create_task(asyncio.to_thread(_load_saved_np_row))
    await q.message.answer('⏳ Підставляю дані доставки…')
    head, row_vals = await row_task

    def v(k: str) -> str:
        c = head.get(k)
        return row_vals[c - 1] if c and c - 1 < len(row_vals) else ''
    phone_val = normalize_ua_phone(v('recipient_phone')) or v('recipient_phone')
    delivery_values = {
        'recipient_name': v('recipient_name'),
        'recipient_phone': phone_val,
        'np_city_name': v('np_city_name'),
        'np_warehouse_desc': v('np_warehouse_desc'),
        'np_city_ref': v('np_city_ref'),
        'np_warehouse_ref': v('np_warehouse_ref'),
    }
    if not await _safe_set_cells_batch(st.sheet_row, delivery_values, q.message): return
    st.np_city_ref = delivery_values['np_city_ref']
    st.np_warehouse_ref = delivery_values['np_warehouse_ref']
    await q.message.answer('Дані доставки підставлено.')
    await q.message.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
    st.delivery_step = ''
    st.step = 'choose_files_method'

@dp.callback_query(F.data.startswith('np_city_pick:'))
async def np_city_pick_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    try:
        ref = q.data.split(':', 1)[1]
    except Exception:
        await q.answer()
        return
    st.np_city_ref = ref
    if not await _safe_set_cell(st.sheet_row, 'np_city_ref', ref, q.message): return await q.answer()
    city_name = ''
    for c in getattr(st, 'last_np_cities', []) or []:
        if c.get('Ref') == ref:
            city_name = c.get('Description', '') or c.get('DescriptionRu', '')
            break
    if city_name:
        if not await _safe_set_cell(st.sheet_row, 'np_city_name', city_name, q.message): return await q.answer()
    st.delivery_step = ''
    st.step = 'await_np_number'
    await q.message.answer('Введіть номер відділення або поштомату (наприклад: 15 або 2345).')
    await q.answer()

@dp.callback_query(F.data.startswith('np_wh_pick:'))
async def np_wh_pick_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    ref = q.data.split(':', 1)[1]
    picked = None
    for w in getattr(st, 'last_np_items', []) or []:
        if w.get('Ref') == ref:
            picked = w
            break
    if not await _safe_set_cell(st.sheet_row, 'np_warehouse_ref', ref, q.message): return await q.answer()
    np_save_current_delivery(q.message.chat.id, st)
    if picked:
        if not await _safe_set_cell(st.sheet_row, 'np_warehouse_desc', picked.get('Description', ''), q.message): return await q.answer()
        if picked.get('CityDescription'):
            if not await _safe_set_cell(st.sheet_row, 'np_city_name', picked.get('CityDescription'), q.message): return await q.answer()
    st.delivery_step = ''
    st.step = 'choose_files_method'
    await q.message.answer('Адресу доставки збережено.')
    await q.message.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
    await q.answer()

async def np_wh_back_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    st.step = 'await_np_number'
    await q.message.answer('Введіть інший номер відділення або поштомату:')
    await q.answer()

@dp.callback_query(F.data == 'files_methods_back')
async def files_methods_back_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    if not st:
        try:
            await q.answer(cache_time=1)
        except Exception:
            pass
        return
    await q.message.answer('Оберіть спосіб передачі файлів:', reply_markup=files_method_kb())
    st.step = 'choose_files_method'
    try:
        await q.answer(cache_time=1)
    except Exception:
        pass

@dp.callback_query(F.data == 'email_copy')
async def email_copy_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    lastname = getattr(st, 'patient_lastname', '') or ''
    subj = f'AmbaLab order {nz(st.order_id)} - {lastname}' if st and lastname else f'AmbaLab order {nz(st.order_id)}' if st else 'AmbaLab order'
    await q.message.answer(f'Скопіюйте адресу та тему:\nEmail: <code>{LAB_EMAIL}</code>\nТема: <code>{subj}</code>', parse_mode='HTML')
    await q.answer('Скопіюйте з повідомлення нижче')

@dp.callback_query(F.data == 'email_done')
async def email_done_cb(q: CallbackQuery):
    st = state_by_chat.get(q.message.chat.id)
    set_cell(st.sheet_row, 'status', 'files_expected')
    set_cell(st.sheet_row, 'email_sent', 'Yes')
    await ask_notes(q.message, st)
    await q.answer()

# ==== Helpers added: _prompt_np_number and _show_np_saved_list ====
async def _prompt_np_number(msg):
    """Повторити підказку для введення номера відділення/поштомату."""
    await msg.answer(
        'Введіть номер відділення або поштомату (наприклад: 15 або 2345).',
        reply_markup=bottom_nav_kb()
    )


async def _show_np_saved_list(msg):
    """Показати список збережених адрес НП з inline-кнопками."""
    st = state_by_chat.get(msg.chat.id)
    profiles = np_profiles_list(msg.chat.id) if 'np_profiles_list' in globals() else []
    if not profiles:
        await msg.answer('Збережених адрес немає.', reply_markup=np_menu_kb(False))
        if st:
            st.delivery_step = ''
        return

    rows = []
    for pr in profiles[:30]:
        text_btn = pr.get('np_warehouse_desc') or pr.get('np_city_name') or 'Адреса'
        rows.append([
            InlineKeyboardButton(
                text=str(text_btn)[:64],
                callback_data=f"np_pick:{pr.get('_row', '0')}"
            )
        ])
    markup = InlineKeyboardMarkup(inline_keyboard=rows)
    sent = await msg.answer('<b>ОБЕРІТЬ</b> потрібну збережену адресу:', reply_markup=markup, parse_mode='HTML')

    if st:
        st.last_inline_msg_id = getattr(sent, "message_id", None)
        st.delivery_step = 'saved_pick'
        st.prev_step = 'np_menu'
        st.current_step = 'np_saved_list'

# ====== Auto-cancel unfinished orders at midnight (Europe/Kyiv) ======
FINAL_STATUSES = {'order_submitted', 'cancelled', 'cancelled_by_user', 'auto_cancelled'}

def _is_unfinished(status: str) -> bool:
    return (status or '').strip() not in FINAL_STATUSES

def _parse_created_at(s: str):
    """
    Очікуємо формат 'YYYY-MM-DD HH:MM' у локальному часі.
    Повертаємо aware-дату в Europe/Kyiv або None.
    """
    try:
        dt = datetime.strptime((s or '').strip(), '%Y-%m-%d %H:%M')
        return dt.replace(tzinfo=ZoneInfo('Europe/Kyiv'))
    except Exception:
        return None

# -----------------------------------------------------------------------------
# Helper functions for user input and keyboard handling
#
# 1. is_done_text(text: str) -> bool
#    Returns True if the provided text represents a “done” command.  This
#    function normalizes case and whitespace and treats common variants such
#    as “готово”, “Готово”, “ГОТОВО” and the emoji-based “✅ Готово” as
#    equivalent.  It allows the doctor to type “готово” manually when the
#    reply keyboard is hidden.
#
# 2. refresh_reply_keyboard(msg: Message, kb: ReplyKeyboardMarkup) -> None
#    Sends a zero-width space to the chat with the provided reply keyboard
#    markup and immediately deletes the message.  This has the effect of
#    re-activating the reply keyboard without leaving any visible messages in
#    the chat history.  It should only be used sparingly on steps such as
#    await_links and await_notes where Telegram hides the keyboard after the
#    user enters a message.

def is_done_text(text: Optional[str]) -> bool:
    """Determine whether a text message should be treated as a Done action."""
    if not text:
        return False
    t = text.strip().lower()
    # Normalize common variations: remove emoji tick if present
    t = t.replace('✅', '').strip()
    return t in {'готово', 'done', '+'}

async def refresh_reply_keyboard(msg: Message, kb: ReplyKeyboardMarkup) -> None:
    """Silently re-send a reply keyboard to re-activate it.

    Telegram hides the reply keyboard after the user types a message.
    To make the keyboard visible again without spamming the chat, we send
    a message consisting of a zero-width space and immediately delete it.
    If sending or deleting fails we ignore the exception.
    """
    try:
        tmp = await msg.answer("\u200b", reply_markup=kb)
        # Give Telegram a short time to display the keyboard before deleting
        await asyncio.sleep(0.15)
        try:
            await msg.bot.delete_message(chat_id=msg.chat.id, message_id=tmp.message_id)
        except Exception:
            pass
    except Exception:
        # If we fail to send or delete, silently ignore
        pass

# === Retry helpers for Google Sheets (503/429) ===
import gspread

async def _get_all_values_with_retry(ws, retries: int = 5, base_delay: int = 5, max_delay: int = 60):
    """
    Надійне читання всієї таблиці.
    Ретраї на тимчасові збої Google API (503), з експоненційною паузою.
    """
    for attempt in range(1, retries + 1):
        try:
            return ws.get_all_values()
        except gspread.exceptions.APIError as e:
            msg = str(e)
            if ("503" in msg) or ("The service is currently unavailable" in msg):
                if attempt < retries:
                    delay = min(base_delay * (2 ** (attempt - 1)), max_delay)
                    logger.warning(f"Sheets 503 on get_all_values(); retry {attempt}/{retries} in {delay}s")
                    await asyncio.sleep(delay)
                    continue
            # інші помилки (або остання спроба) — піднімаємо далі
            raise

async def _set_cell_with_retry(row: int, col_name: str, value: str,
                               retries: int = 5, base_delay: int = 5, max_delay: int = 60):
    """
    Надійний запис у комірку.
    Ретраї на 503/429 (квоти), з експоненційною паузою.
    """
    for attempt in range(1, retries + 1):
        try:
            set_cell(row, col_name, value)
            return
        except Exception as e:
            s = str(e)
            transient = ("503" in s) or ("429" in s) or ("Quota" in s) or ("temporarily" in s)
            if transient and attempt < retries:
                delay = min(base_delay * (2 ** (attempt - 1)), max_delay)
                logger.warning(f"Sheets transient error on set_cell({row},{col_name}); retry {attempt}/{retries} in {delay}s")
                await asyncio.sleep(delay)
                continue
            raise
# === /Retry helpers ===

async def _cancel_yesterdays_unfinished_orders():
    """
    На північ перевіряємо всі замовлення за попередню добу і
    тільки незавершеним ставимо status='auto_cancelled',
    сповіщаємо лікаря і повертаємо Головне меню.
    """
    tz = ZoneInfo('Europe/Kyiv')
    now = datetime.now(tz)
    yesterday = (now.date() - timedelta(days=1))

    # читаємо всю таблицю разом
    all_vals = await _get_all_values_with_retry(ws)
    if not all_vals:
        return

    head = headers_map(ws)
    idx_created = head.get('created_at')
    idx_status  = head.get('status')
    idx_chat    = head.get('chat_id')
    idx_order   = head.get('order_id')

    if not (idx_created and idx_status and idx_chat):
        logger.warning('Auto-cancel: missing required columns (need created_at, status, chat_id).')
        return

    for rownum in range(2, len(all_vals) + 1):
        try:
            created_raw = ws.cell(rownum, idx_created).value or ''
            status_raw  = ws.cell(rownum, idx_status).value or ''
            chat_raw    = ws.cell(rownum, idx_chat).value or ''
            order_id    = ws.cell(rownum, idx_order).value if idx_order else ''

            dt = _parse_created_at(created_raw)
            if not dt or dt.date() != yesterday:
                continue  # беремо тільки вчорашні

            if not _is_unfinished(status_raw):
                continue  # завершені/скасовані/auto_cancelled не чіпаємо

            # 1) проставити статус
            try:
                await _set_cell_with_retry(rownum, 'status', 'auto_cancelled')
            except Exception:
                logger.exception('Auto-cancel: failed to write status for row %s', rownum)

            # 2) повідомити лікаря і вивести Головне меню
            chat_id = None
            try:
                chat_id = int(str(chat_raw).strip())
            except Exception:
                pass

            if chat_id:
                try:
                    await bot.send_message(
                        chat_id,
                        "Ваше незавершене замовлення скасовано. Щоб розпочати нове, натисніть «Зробити замовлення».",
                        reply_markup=main_kb()
                    )
                except Exception:
                    logger.exception('Auto-cancel: failed to notify chat_id=%s', chat_id)

                # 3) скинути локальний стан
                try:
                    state_by_chat[chat_id] = OrderState()
                    _reset_new_order_click_count(chat_id, 'auto_cancel_scheduler')
                except Exception:
                    pass

            logger.info('Auto-cancelled unfinished order %s (row %s)', order_id, rownum)

        except Exception:
            logger.exception('Auto-cancel: loop error at row %s', rownum)

async def _midnight_scheduler():
    """
    Безкінечний планувальник:
    засинає до найближчої 00:00 (Europe/Kyiv), потім запускає перевірку.
    """
    tz = ZoneInfo('Europe/Kyiv')
    while True:
        now = datetime.now(tz)
        nxt = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        await asyncio.sleep((nxt - now).total_seconds())
        try:
            await _cancel_yesterdays_unfinished_orders()
        except Exception:
            logger.exception('Auto-cancel: midnight run failed')
        await asyncio.sleep(1)  # антидубль на випадок мікросекундних зсувів
# ====== /Auto-cancel ======
        
# ==== End helpers ====

# ==== Опитування через Telegram poll ====
# Блок нижче реалізує журнал опитувань та обробку відповідей
# на неанонімні Telegram poll. Функції використовують вже існуючі
# змінні (sh, _retry_sheets, now_kyiv, doctor_phone_get) для роботи
# з Google Sheets.

def poll_log_ws():
    """Повертає аркуш журналу відправлених опитувань."""
    return sh.worksheet(POLL_LOG_SHEET_NAME)

def poll_responses_ws():
    """Повертає аркуш з відповідями на опитування."""
    return sh.worksheet(POLL_RESPONSES_SHEET_NAME)

def find_poll_log_by_poll_id(poll_id: str) -> dict:
    """
    Шукає запис про опитування за poll_id у журналі.
    Повертає campaign_id, chat_id, phone та список варіантів (options).
    """
    try:
        ws_poll_log = poll_log_ws()
        rows = _retry_sheets(ws_poll_log.get_all_records)
        for row in rows:
            if str(row.get('poll_id', '')).strip() == str(poll_id).strip():
                options_raw = row.get('options_json', '[]')
                try:
                    options = json.loads(options_raw)
                except Exception:
                    options = []
                return {
                    'campaign_id': str(row.get('campaign_id', '')).strip(),
                    'chat_id': str(row.get('chat_id', '')).strip(),
                    'phone': str(row.get('phone', '')).strip(),
                    'options': options,
                }
    except Exception:
        logger.exception('Poll: failed to find poll log by poll_id=%s', poll_id)
    return {}

def upsert_poll_response(row: list) -> None:
    """
    Додає або оновлює відповідь у аркуші Відповіді_опитувань.
    Одна пара (poll_id, chat_id) — одна актуальна відповідь.
    """
    ws_resp = poll_responses_ws()
    poll_id = str(row[2])
    chat_id = str(row[3])
    # Читаємо всі значення для пошуку існуючого рядка
    values = _retry_sheets(ws_resp.get_all_values)
    if len(values) > 1:
        for idx, existing in enumerate(values[1:], start=2):
            existing_poll_id = existing[2] if len(existing) > 2 else ''
            existing_chat_id = existing[3] if len(existing) > 3 else ''
            if str(existing_poll_id) == poll_id and str(existing_chat_id) == chat_id:
                _retry_sheets(
                    ws_resp.update,
                    values=[row],
                    range_name=f'A{idx}:H{idx}',
                    value_input_option='USER_ENTERED'
                )
                return
    _retry_sheets(
        ws_resp.append_row,
        row,
        value_input_option='USER_ENTERED'
    )

@dp.poll_answer()
async def handle_poll_answer(poll_answer: PollAnswer):
    """
    Обробляє відповіді на Telegram poll. Записує (timestamp, campaign_id, poll_id,
    chat_id, phone, answer_index, answer_text, username) у таблицю.
    """
    try:
        poll_id = str(poll_answer.poll_id)
        user = poll_answer.user
        chat_id = str(user.id) if user else ''
        if not poll_id or not chat_id:
            return
        # Знаходимо журнал для цього poll_id
        log_data = await asyncio.to_thread(find_poll_log_by_poll_id, poll_id)
        if not log_data:
            logger.warning('Poll: unknown poll_id=%s from chat_id=%s', poll_id, chat_id)
            return
        option_ids = list(poll_answer.option_ids or [])
        if not option_ids:
            answer_index = ''
            answer_text = ''
        else:
            answer_index = option_ids[0]
            options = log_data.get('options', [])
            # На випадок, якщо індекс виходить за межі
            answer_text = options[answer_index] if answer_index < len(options) else str(answer_index)
        phone = log_data.get('phone') or doctor_phone_get(chat_id)
        username = getattr(user, 'username', '') or ''
        row = [
            now_kyiv().strftime('%Y-%m-%d %H:%M:%S'),
            log_data.get('campaign_id', ''),
            poll_id,
            chat_id,
            phone,
            answer_index,
            answer_text,
            username
        ]
        await asyncio.to_thread(upsert_poll_response, row)
    except Exception:
        logger.exception('Poll: handle_poll_answer failed')


async def main():
    logger.info('Starting AmbaLab Bot...')
    _start_tg_diagnostics()
    # asyncio.create_task(_midnight_scheduler())   # тимчасово вимкнули
    # Before starting polling, warm up the doctor phone cache.  This loads
    # existing chat_id → phone mappings from Лист2 so the bot does not have
    # to scan the sheet for each new order.
    try:
        warmup_doctor_phone_cache()
    except Exception:
        logger.exception('Doctor phone cache warmup failed')
    await dp.start_polling(bot)

# --- Cloud Run entrypoint: HTTP server + aiogram polling ---
import os
from aiohttp import web

async def _health(request):
    return web.Response(text="ok")

async def _main():
    _start_tg_diagnostics()
    # 1) HTTP-сервер для healthcheck-ів Cloud Run
    app = web.Application()
    app.add_routes([web.get("/", _health), web.get("/healthz", _health)])
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", int(os.environ.get("PORT", "8080")))
    await site.start()
    # asyncio.create_task(_midnight_scheduler())   # тимчасово вимкнули

    # 2) Запускаємо бота в режимі polling
    # Перед запуском бота прогріваємо кеш телефонів лікарів.  Це зчитує Лист2
    # один раз та наповнює DOCTOR_PHONE_CACHE, щоб уникнути гальм під час
    # створення замовлень.  Якщо прогрів не вдається, ми залишимо кеш порожнім
    # і будемо поводитись так, ніби у профілі немає телефонів.
    try:
        warmup_doctor_phone_cache()
    except Exception:
        logger.exception('Doctor phone cache warmup failed')
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())

if __name__ == "__main__":
    asyncio.run(_main())
