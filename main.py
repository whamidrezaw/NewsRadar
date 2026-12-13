"""
NewsRadar v9.3 - Battle-Hardened Edition
Features: 
- DB Worker Pool (Parallel Processing)
- Global Flood Lock (Coordinated Backoff)
- Real-time Metrics (Observability)
- Integrated Discovery Pipeline (With Memory Safety)
- Robust Retry Logic & Error Handling
- Telegram Channel Logging (New Feature)
"""

import os
import sys
import json
import asyncio
import logging
import re
import hashlib
import html
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Set

import motor.motor_asyncio
import pymongo.errors
from telethon import TelegramClient, events, errors
from telethon.sessions import StringSession
from telethon.tl.types import MessageMediaPhoto, MessageMediaDocument

# وب‌سرور برای زنده نگه داشتن در Render
try:
    from web_server import keep_alive
except ImportError:
    def keep_alive(): pass

# ============================================================================
# 1. LOGGING & METRICS
# ============================================================================
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger("NewsRadar-v9.3")

# --- کلاس جدید برای ارسال لاگ به کانال تلگرام ---
class TelegramLogHandler(logging.Handler):
    """
    این کلاس لاگ‌های مهم را به کانال تلگرام ارسال می‌کند.
    """
    def __init__(self, client, chat_id, is_flood_active=None):
        super().__init__()
        self.client = client
        self.chat_id = chat_id
        self.is_flood_active = is_flood_active

    @staticmethod
    def _consume_task_exception(task: asyncio.Task) -> None:
        if not task.cancelled():
            task.exception()

    def emit(self, record):
        # جلوگیری از ارسال لاگ‌های خود کتابخانه Telethon (برای جلوگیری از لوپ)
        if "telethon" in record.name.lower(): return
        if self.is_flood_active and self.is_flood_active(): return

        try:
            loop = asyncio.get_running_loop()
            msg = self.format(record)
            # ارسال پیام به صورت Task جداگانه تا سرعت برنامه اصلی گرفته نشود
            if self.client.is_connected():
                safe_msg = html.escape(msg, quote=False)
                task = loop.create_task(
                    self.client.send_message(
                        self.chat_id, 
                        f"<code>{safe_msg}</code>", 
                        parse_mode='html'
                    )
                )
                task.add_done_callback(self._consume_task_exception)
        except RuntimeError:
            pass
        except Exception:
            # اگر خطایی در ارسال لاگ بود، نادیده بگیر تا برنامه متوقف نشود
            pass

# ============================================================================
# 2. CONFIGURATION
# ============================================================================
@dataclass
class Config:
    API_ID: int
    API_HASH: str
    STRING_SESSION: str
    TARGET_CHANNEL: int
    MONGO_URI: str
    
    # تنظیمات صنعتی
    DB_WORKER_COUNT: int = 3         # تعداد پردازشگرهای موازی دیتابیس
    INGEST_QUEUE_SIZE: int = 2000    # کنترل رم
    PUBLISH_QUEUE_SIZE: int = 1000
    DUPLICATE_TTL: int = 86400 * 3
    
    # === تنظیمات لاگ تلگرام ===
    # آیدی کانال لاگ را در Environment Variable با نام LOG_CHANNEL_ID ست کنید (0 = غیرفعال)
    LOG_CHANNEL_ID: int = 0
    
    # ⚠️ مهم: شناسه (ID) عددی کانال‌های خود را اینجا وارد کنید
    NEWS_SOURCES: Dict[int, str] = field(default_factory=lambda: {
        -1001056129826: "khabarfuri", 
        -1002908786619: "GTAVFREEE", 
    })
    
    PROXY_SOURCES: Dict[int, str] = field(default_factory=lambda: {
        -1003653053311: "V2rrayVPN",
        -1002908786619: "GTAVFREEE", 
        -1002258272508: "mitivpn",
    })
    
    PROXY_FILE_EXTENSIONS: tuple = ('.npvt', '.pv', '.conf', '.ovpn')
    
    BLACKLIST: tuple = (
        "@deutsch_news1", "deutsch_news1", 
        "radiofarda_official", "Tasnimnews", "@TasnimNews",
        "@KhabarFuri", "KhabarFuri", "KHABAREROOZ_IR",
        "عضو شوید", "لینک عضویت", "join", "Join",
        "تبلیغ", "vpn", "VPN", "proxy", "فیلترشکن",
        "اینستاگرام", "youtube", "twitter", "http", "www.",
        "@", "🆔", "👇", "👉", "pv", "PV",
        "tasnimnews.ir"
    )
    
    SIG_NEWS = "\n\n📡 <b>رادار اخبار</b>\n🆔 @NewsRadar_hub"
    SIG_PROXY = "\n\n🔐 <b>کانفیگ اختصاصی</b>\n🆔 @NewsRadar_hub"

    @staticmethod
    def _parse_sources_env(env_name: str) -> Dict[int, str] | None:
        raw = (os.getenv(env_name) or "").strip()
        if not raw:
            return None
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as e:
            raise RuntimeError(f"CRITICAL CONFIG ERROR: '{env_name}' is not valid JSON: {e}") from e
        if not isinstance(parsed, dict):
            raise RuntimeError(f"CRITICAL CONFIG ERROR: '{env_name}' must be a JSON object mapping channel IDs to names.")
        try:
            return {int(k): str(v) for k, v in parsed.items()}
        except (TypeError, ValueError) as e:
            raise RuntimeError(f"CRITICAL CONFIG ERROR: '{env_name}' keys must be integer channel IDs: {e}") from e

    @classmethod
    def from_env(cls):
        target_raw = (os.getenv("TARGET_CHANNEL") or "").strip()
        if not target_raw:
            raise RuntimeError("CRITICAL CONFIG ERROR: 'TARGET_CHANNEL' is missing or blank.")
        try:
            target: int | str = int(target_raw)
        except ValueError:
            target = target_raw
        if target == 0:
            raise RuntimeError("CRITICAL CONFIG ERROR: 'TARGET_CHANNEL' must not be 0.")

        api_id_raw = (os.getenv("TELEGRAM_API_ID") or "").strip()
        try:
            api_id = int(api_id_raw)
        except ValueError:
            api_id = 0
        if api_id <= 0:
            raise RuntimeError("CRITICAL CONFIG ERROR: 'TELEGRAM_API_ID' must be a positive integer.")

        api_hash = (os.getenv("TELEGRAM_API_HASH") or "").strip()
        if not api_hash:
            raise RuntimeError("CRITICAL CONFIG ERROR: 'TELEGRAM_API_HASH' is missing or blank.")

        string_session = (os.getenv("STRING_SESSION") or "").strip()
        if not string_session:
            raise RuntimeError("CRITICAL CONFIG ERROR: 'STRING_SESSION' is missing or blank.")

        # تلاش برای خواندن کانال لاگ از Environment Variables
        log_channel_raw = (os.getenv("LOG_CHANNEL_ID") or "").strip()
        try:
            log_channel = int(log_channel_raw) if log_channel_raw else None
        except ValueError:
            log_channel = None

        kwargs: Dict[str, Any] = {
            "API_ID": api_id,
            "API_HASH": api_hash,
            "STRING_SESSION": string_session,
            "TARGET_CHANNEL": target,
            "MONGO_URI": os.getenv("MONGO_URI", "mongodb://localhost:27017"),
            "LOG_CHANNEL_ID": log_channel if log_channel is not None else cls.LOG_CHANNEL_ID,
        }
        news_override = cls._parse_sources_env("NEWS_SOURCES_JSON")
        if news_override is not None:
            kwargs["NEWS_SOURCES"] = news_override
        proxy_override = cls._parse_sources_env("PROXY_SOURCES_JSON")
        if proxy_override is not None:
            kwargs["PROXY_SOURCES"] = proxy_override

        return cls(**kwargs)

# ============================================================================
# 3. CONTENT ENGINE
# ============================================================================
class ContentEngine:
# 🟢 جایگزین کن:
    PROTOCOL_PATTERN = re.compile(r'(?:vmess|vless|trojan|ss|tuic|hysteria2?|http|https)://[^\s<>"\)\]]+', re.IGNORECASE)
    MTPROTO_PATTERN = re.compile(r'https://t\.me/proxy\?[^\s<>"\)\]]+', re.IGNORECASE)
    MENTION_CLEANER = re.compile(r'@[a-zA-Z0-9_]+')
    MD_LINK_CLEANER = re.compile(r'\[[^\]]*\]\([^)]*\)')
    MD_FORMAT_CLEANER = re.compile(r'\*\*|__|`')
    URL_CLEANER = re.compile(r'https?://\S+|www\.\S+', re.IGNORECASE)
    ASCII_TOKEN_RE = re.compile(r'[A-Za-z0-9_]+')
    HAS_WORD_CHAR_RE = re.compile(r'[A-Za-z0-9\u0600-\u06FF]')
    PROMO_POST_KEYWORDS = (
        'beshcanbot',
        'تعرفه سرویس',
        'اشتراک تست رایگان',
        'خرید، تمدید',
        'خرید و تمدید',
        'محدودیت زمان و تعداد کاربر',
        'محدودیت زمانی داری',
    )
    PROMO_LINE_KEYWORDS = (
        'sabznetbot',
        'beshcanbot',
        'کانفیگ اختصاصی',
        'مخصوص نت ملی',
        'نت ملی',
        '| اخبار',
    )

    @staticmethod
    def sanitize_text(text: str) -> str:
        if not text: return ""
        return text.replace('\n', ' ').replace('\r', '').replace('\u200c', '').strip()

    @staticmethod
    def get_content_hash(text: str) -> str:
        if not text: return "empty"
        normalized = re.sub(r'\s+', '', text.lower().strip())
        return hashlib.sha256(normalized.encode('utf-8')).hexdigest()

# 🟢 جایگزین کن:
    @classmethod
    def extract_proxies(cls, raw_text: str) -> list:
        if not raw_text: return []
        sanitized_text = cls.sanitize_text(raw_text)
        results = []
        results.extend(cls.PROTOCOL_PATTERN.findall(raw_text))
        results.extend(cls.MTPROTO_PATTERN.findall(raw_text))
        results.extend(cls.PROTOCOL_PATTERN.findall(sanitized_text))
        
        # فیلتر کردن لینک‌های مزاحم
        cleaned_results = []
        for p in results:
            p = p.strip(").], ")
            if len(p) < 10: continue
            # اگر http است اما مربوط به تلگرام/اینستاگرام/توییتر است، کانفیگ نیست
            if p.lower().startswith('http'):
                if any(x in p.lower() for x in ['t.me', 'instagram.com', 'youtube.com', 'twitter.com', 'x.com']):
                    continue
            cleaned_results.append(p)
            
        return list(set(cleaned_results))

    @classmethod
    def clean_news(cls, text: str, blacklist: tuple) -> str:
        if not text: return None
        lowered = text.lower()
        if any(kw in lowered for kw in cls.PROMO_POST_KEYWORDS):
            return None

        text = cls.MD_LINK_CLEANER.sub('', text)
        text = cls.URL_CLEANER.sub('', text)
        text = cls.MENTION_CLEANER.sub('', text)
        text = cls.MD_FORMAT_CLEANER.sub('', text)

        for bad in blacklist:
            if not bad or bad in ('http', 'www.', '@'):
                continue
            if cls.ASCII_TOKEN_RE.fullmatch(bad):
                text = re.sub(rf'\b{re.escape(bad)}\b', '', text, flags=re.IGNORECASE)
            else:
                text = re.sub(re.escape(bad), '', text, flags=re.IGNORECASE)

        cleaned_lines = []
        for raw_line in text.splitlines():
            line = re.sub(r'[ \t]{2,}', ' ', raw_line).strip()
            if not line:
                if cleaned_lines and cleaned_lines[-1] != '':
                    cleaned_lines.append('')
                continue
            line_norm = line.lower()
            if any(pk in line_norm for pk in cls.PROMO_LINE_KEYWORDS):
                continue
            if not cls.HAS_WORD_CHAR_RE.search(line):
                continue
            cleaned_lines.append(line)

        while cleaned_lines and cleaned_lines[-1] == '':
            cleaned_lines.pop()

        result = '\n'.join(cleaned_lines).strip()
        if not result:
            return None
        return result

    @staticmethod
    def get_emoji(text: str) -> str:
        t = text.lower()
        if any(x in t for x in ['فوری', 'urgent']): return '🔴'
        if any(x in t for x in ['اقتصاد', 'دلار', 'طلا']): return '💰'
        if any(x in t for x in ['جنگ', 'حمله', 'war']): return '⚔️'
        return '📰'

# ============================================================================
# 4. DATABASE
# ============================================================================
class Database:
    def __init__(self, uri: str):
        self.client = motor.motor_asyncio.AsyncIOMotorClient(
            uri,
            serverSelectionTimeoutMS=5000,
            connectTimeoutMS=5000,
        )
        self.db = self.client.newsradar_v9
        self.history = self.db.history

    async def initialize(self, duplicate_ttl: int = Config.DUPLICATE_TTL):
        try:
            await self.history.create_index("created_at", expireAfterSeconds=duplicate_ttl)
        except pymongo.errors.OperationFailure as e:
            if getattr(e, "code", None) == 85:
                await self.db.command(
                    "collMod",
                    self.history.name,
                    index={"keyPattern": {"created_at": 1}, "expireAfterSeconds": duplicate_ttl},
                )
            else:
                raise
        await self.history.create_index("content_hash", unique=True)

    def close(self):
        self.client.close()

    async def save_if_new(self, content_hash: str, source: str) -> bool:
        try:
            await self.history.insert_one({
                "content_hash": content_hash,
                "source": source,
                "created_at": datetime.now(timezone.utc)
            })
            return True
        except pymongo.errors.DuplicateKeyError:
            return False

# ============================================================================
# 5. PIPELINE ARCHITECTURE (The Engine)
# ============================================================================
class PipelineManager:
    def __init__(self, client: TelegramClient, config: Config, db: Database):
        self.client = client
        self.config = config
        self.db = db
        
        # Queues
        self.ingest_queue = asyncio.Queue(maxsize=config.INGEST_QUEUE_SIZE)
        self.fast_publish_queue = asyncio.Queue(maxsize=config.PUBLISH_QUEUE_SIZE)
        self.slow_publish_queue = asyncio.Queue(maxsize=config.PUBLISH_QUEUE_SIZE)
        
        # Global Flood Control
        self.global_flood_lock = asyncio.Lock()
        self.flood_cooldown = 0
        
        # Metrics
        self.metrics = {
            "ingest_in": 0, "ingest_drop": 0,
            "processed_db": 0, "published": 0,
            "discovery_log": 0, "start_time": time.time()
        }
        
        # Discovery Cache with Simple Memory Limit
        self.discovery_cache: Set[int] = set()
        self._tasks: List[asyncio.Task] = []

    # --- Ingestion (Zero Latency) ---
    async def ingest(self, payload: Dict[str, Any]):
        try:
            self.ingest_queue.put_nowait(payload)
            self.metrics["ingest_in"] += 1
        except asyncio.QueueFull:
            self.metrics["ingest_drop"] += 1
            if self.metrics["ingest_drop"] % 50 == 0:
                logger.warning(f"⚠️ DROP ALERT | Queue Full | Total: {self.metrics['ingest_drop']} | Source: {payload.get('source', 'unknown')}")

    # --- Workers Management ---
    async def start_processors(self):
        logger.info("🏭 Starting Battle-Hardened Workers...")
        
        # 1. DB Worker Pool (Parallel)
        for i in range(self.config.DB_WORKER_COUNT):
            self._tasks.append(asyncio.create_task(self._safe_runner(self._db_processor, f"DB_Worker_{i}")))
            
        # 2. Publishers
        self._tasks.append(asyncio.create_task(self._safe_runner(self._fast_publisher, "Fast_Publisher")))
        self._tasks.append(asyncio.create_task(self._safe_runner(self._slow_publisher, "Slow_Publisher")))
        
        # 3. Metrics Monitor
        self._tasks.append(asyncio.create_task(self._safe_runner(self._monitor_metrics, "Metrics_Monitor")))

    async def stop(self):
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    async def _safe_runner(self, func, name):
        """Immortal Runner with Jitter"""
        while True:
            try:
                await func()
            except asyncio.CancelledError: break
            except Exception as e:
                sleep_time = random.uniform(3, 8)
                logger.error(f"❌ {name} Crashed! Restarting in {sleep_time:.1f}s... Error: {e}")
                await asyncio.sleep(sleep_time)

    # --- DB Processors ---
    async def _db_processor(self):
        while True:
            item = await self.ingest_queue.get()
            try:
                if item['type'] == 'discovery':
                    chat_id = item['chat_id']
                    
                    # Memory Safety Check for Discovery Cache
                    if len(self.discovery_cache) > 1000:
                        self.discovery_cache.clear()
                        logger.info("🧹 Discovery Cache Cleared (Memory Safety)")

                    if chat_id not in self.discovery_cache:
                        logger.info(f"🔍 Discovery: {item['title']} -> ID: {chat_id}")
                        self.discovery_cache.add(chat_id)
                        self.metrics["discovery_log"] += 1
                    continue

                source = item['source']
                to_publish = []
                
                # Logic
                if item['type'] == 'raw_proxy':
                    proxies = ContentEngine.extract_proxies(item['text'])
                    for conf in proxies:
                        h = ContentEngine.get_content_hash(conf)
                        if await self.db.save_if_new(h, source):
                            to_publish.append({'type': 'proxy_text', 'content': conf, 'source': source})
                    
                    if item.get('file_name'):
                        u_id = f"{item['file_name']}_{item['file_size']}"
                        h = ContentEngine.get_content_hash(u_id)
                        if await self.db.save_if_new(h, source):
                            to_publish.append({'type': 'proxy_file', 'msg_obj': item['msg_obj'], 'source': source})

                elif item['type'] == 'raw_news':
                    clean = ContentEngine.clean_news(item['text'], self.config.BLACKLIST)
                    if clean:
                        h = ContentEngine.get_content_hash(clean)
                        if await self.db.save_if_new(h, source):
                            to_publish.append({'type': 'news', 'text': clean, 'msg_obj': item['msg_obj'], 'source': source, 'is_heavy': item.get('is_heavy')})

                # Dispatch
                for p_item in to_publish:
                    target_q = self.slow_publish_queue if (p_item.get('is_heavy') or p_item['type'] == 'proxy_file') else self.fast_publish_queue
                    await target_q.put(p_item)
                
                self.metrics["processed_db"] += 1

            except Exception as e:
                logger.error(f"DB Proc Error: {e}")
            finally:
                self.ingest_queue.task_done()

    # --- Global Flood Control & Retry ---
    async def _safe_send(self, *args, **kwargs):
        """Global Flood Aware Sender with Robust Retry"""
        async with self.global_flood_lock:
            now = time.time()
            if now < self.flood_cooldown:
                wait_time = self.flood_cooldown - now
                logger.warning(f"🌊 Global FloodWait Active: Waiting {wait_time:.1f}s...")
                await asyncio.sleep(wait_time)

        retries = 3
        flood_retries = 3
        permanent_errors = tuple(
            err for err in (
                getattr(errors, "BadRequestError", None),
                getattr(errors, "ChatWriteForbiddenError", None),
                getattr(errors, "MediaCaptionTooLongError", None),
                getattr(errors, "MessageTooLongError", None),
            )
            if isinstance(err, type) and issubclass(err, BaseException)
        )
        while retries > 0:
            try:
                return await self.client.send_message(*args, **kwargs)
            
            except errors.FloodWaitError as e:
                # Critical: Must respect Telegram
                flood_retries -= 1
                async with self.global_flood_lock:
                    self.flood_cooldown = time.time() + e.seconds + 2
                logger.critical(f"🌊 GLOBAL FLOODWAIT HIT: {e.seconds}s. Locking all workers.")
                if flood_retries <= 0:
                    logger.error("❌ Aborting send after max FloodWait retries.")
                    return None
                await asyncio.sleep(e.seconds + 2)
            
            except permanent_errors as e:
                logger.error(f"❌ Permanent Send Error (no retry): {e}")
                return None

            except Exception as e:
                # Retryable Network/Server Errors
                logger.error(f"⚠️ Send Error (Retry {retries}/3): {e}")
                retries -= 1
                if retries > 0:
                    await asyncio.sleep(1.5)
                
        logger.error("❌ Failed to send message after retries.")
        return None

    # --- Publishers ---
    async def _fast_publisher(self):
        while True:
            item = await self.fast_publish_queue.get()
            try:
                sent = None
                if item['type'] == 'proxy_text':
                    safe_content = html.escape(item['content'], quote=False)
                    txt = f"🔑 <b>Connect to Freedom</b>\n\n<code>{safe_content}</code>{self.config.SIG_PROXY}"
                    sent = await self._safe_send(self.config.TARGET_CHANNEL, txt, parse_mode='html', link_preview=False)
                elif item['type'] == 'news':
                    sent = await self._publish_news_item(item)
                
                if sent:
                    self.metrics["published"] += 1
                await asyncio.sleep(random.uniform(0.8, 1.5))
            finally:
                self.fast_publish_queue.task_done()

    async def _slow_publisher(self):
        while True:
            item = await self.slow_publish_queue.get()
            try:
                sent = None
                if item['type'] == 'proxy_file':
                    safe_source = html.escape(str(item['source']), quote=False)
                    caption = f"📁 <b>Config File</b>\nSource: {safe_source}{self.config.SIG_PROXY}"
                    sent = await self._safe_send(self.config.TARGET_CHANNEL, message=caption, file=item['msg_obj'].media, parse_mode='html')
                elif item['type'] == 'news':
                    sent = await self._publish_news_item(item)
                
                if sent:
                    self.metrics["published"] += 1
                await asyncio.sleep(random.uniform(2.5, 5.0))
            finally:
                self.slow_publish_queue.task_done()

    @staticmethod
    def _fit_escaped(raw: str, budget: int) -> str:
        if budget <= 0:
            return ""
        escaped = html.escape(raw, quote=False)
        if len(escaped) <= budget:
            return escaped
        lo, hi = 0, len(raw)
        best = ""
        while lo <= hi:
            mid = (lo + hi) // 2
            candidate = html.escape(raw[:mid] + "…", quote=False)
            if len(candidate) <= budget:
                best = candidate
                lo = mid + 1
            else:
                hi = mid - 1
        return best

    @classmethod
    def _build_news_caption(cls, emoji: str, header: str, body: str, sig: str, max_len: int) -> str:
        prefix = f"<b>{emoji} "
        mid = "</b>\n\n" if body.strip() else "</b>"
        overhead = len(prefix) + len(mid) + len(sig)
        safe_header = cls._fit_escaped(header, max_len - overhead)
        body_budget = max_len - overhead - len(safe_header)
        safe_body = cls._fit_escaped(body, body_budget)
        if not safe_body and mid != "</b>":
            mid = "</b>"
        return f"{prefix}{safe_header}{mid}{safe_body}{sig}"

    async def _publish_news_item(self, item):
        text = item['text']
        msg_obj = item['msg_obj']
        emoji = ContentEngine.get_emoji(text)
        header = text.split('\n')[0]
        body = '\n'.join(text.split('\n')[1:])

        valid_media = isinstance(msg_obj.media, (MessageMediaPhoto, MessageMediaDocument))
        max_len = 1024 if valid_media else 4096
        caption = self._build_news_caption(emoji, header, body, self.config.SIG_NEWS, max_len)

        if valid_media:
            return await self._safe_send(self.config.TARGET_CHANNEL, message=caption, file=msg_obj.media, parse_mode='html')
        return await self._safe_send(self.config.TARGET_CHANNEL, caption, parse_mode='html', link_preview=False)

    # --- Observability ---
    async def _monitor_metrics(self):
        while True:
            await asyncio.sleep(60)
            uptime = int(time.time() - self.metrics["start_time"])
            
            # Simple health check
            status = "🟢 Healthy"
            if self.metrics["ingest_drop"] > 1000: status = "🔴 High Drops"
            elif self.ingest_queue.qsize() > 1500: status = "🟡 Queue Backlog"

            logger.info(
                f"📊 STATS [{status}] (Up {uptime}s) | "
                f"IngestQ: {self.ingest_queue.qsize()} | "
                f"FastQ: {self.fast_publish_queue.qsize()} | "
                f"SlowQ: {self.slow_publish_queue.qsize()} | "
                f"Drops: {self.metrics['ingest_drop']} | "
                f"DB_Proc: {self.metrics['processed_db']} | "
                f"Pub: {self.metrics['published']}"
            )

# ============================================================================
# 6. MAIN CONTROLLER
# ============================================================================
def _build_payloads_for_message(config: Config, chat_id: int, msg: Any) -> List[Dict[str, Any]]:
    payloads: List[Dict[str, Any]] = []
    if chat_id in config.PROXY_SOURCES:
        proxy_payload: Dict[str, Any] = {
            'source': config.PROXY_SOURCES[chat_id],
            'text': msg.text or "",
            'msg_obj': msg,
            'type': 'raw_proxy',
        }
        if msg.file and msg.file.name:
            if any(msg.file.name.lower().endswith(ext) for ext in config.PROXY_FILE_EXTENSIONS):
                proxy_payload['file_name'] = msg.file.name.lower()
                proxy_payload['file_size'] = msg.file.size
        payloads.append(proxy_payload)

    if chat_id in config.NEWS_SOURCES:
        payloads.append({
            'source': config.NEWS_SOURCES[chat_id],
            'text': msg.text or "",
            'msg_obj': msg,
            'type': 'raw_news',
            'is_heavy': bool(msg.video or msg.gif),
        })
    return payloads


async def main():
    config = Config.from_env()
    db = Database(config.MONGO_URI)
    client = TelegramClient(StringSession(config.STRING_SESSION), config.API_ID, config.API_HASH)
    pipeline = PipelineManager(client, config, db)

    try:
        await db.initialize(config.DUPLICATE_TTL)
        await client.start()

        # ------------------------------------------------------------
        # فعال‌سازی لاگ تلگرام (بخش جدید)
        # ------------------------------------------------------------
        if config.LOG_CHANNEL_ID:
            try:
                tg_handler = TelegramLogHandler(
                    client,
                    config.LOG_CHANNEL_ID,
                    is_flood_active=lambda: time.time() < pipeline.flood_cooldown,
                )
                tg_handler.setLevel(logging.INFO) # فقط لاگ‌های مهم و اطلاعاتی
                formatter = logging.Formatter('<b>%(levelname)s</b>: %(message)s')
                tg_handler.setFormatter(formatter)
                logger.addHandler(tg_handler)
                logger.info(f"✅ لاگ‌های سیستم به کانال {config.LOG_CHANNEL_ID} متصل شد.")
            except Exception as e:
                print(f"خطا در اتصال لاگ تلگرام: {e}")
        # ------------------------------------------------------------

        await pipeline.start_processors()

        @client.on(events.NewMessage())
        @client.on(events.MessageEdited())   # <--- این خط اضافه شود
        async def handler(event):
            try:
                chat_id = event.chat_id
                payloads = _build_payloads_for_message(config, chat_id, event.message)

                # Discovery Logic
                if not payloads:
                    chat_title = "Unknown"
                    if event.chat:
                        if hasattr(event.chat, 'title'):
                            chat_title = event.chat.title
                        elif hasattr(event.chat, 'first_name'):
                            chat_title = event.chat.first_name

                    await pipeline.ingest({'type': 'discovery', 'chat_id': chat_id, 'title': chat_title or "Unknown"})
                    return

                for payload in payloads:
                    await pipeline.ingest(payload)

            except Exception as e:
                logger.error(f"Handler Error: {e}")

        logger.info("⏳ Starting Backfill...")
        one_hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)
        all_source_ids = list(dict.fromkeys(list(config.NEWS_SOURCES.keys()) + list(config.PROXY_SOURCES.keys())))

        if not all_source_ids: logger.warning("⚠️ No IDs in Config! Discovery Mode Active.")

        for chat_id in all_source_ids:
            try:
                async for msg in client.iter_messages(chat_id, offset_date=one_hour_ago, reverse=True, limit=200):
                    for payload in _build_payloads_for_message(config, chat_id, msg):
                        await pipeline.ingest(payload)
                    await asyncio.sleep(0.01)

                logger.info(f"✅ Backfill pushed for {chat_id}")
            except Exception as e:
                logger.error(f"Backfill Error {chat_id}: {e}")

        logger.info("✅ Backfill Complete. Live Mode ON.")
        await client.run_until_disconnected()
    finally:
        await pipeline.stop()
        if client.is_connected():
            await client.disconnect()
        db.close()

if __name__ == "__main__":
    keep_alive()
    try:
        asyncio.run(main())
    except KeyboardInterrupt: pass
    except Exception as e: logger.critical(f"Fatal: {e}")





