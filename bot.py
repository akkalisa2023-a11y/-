import os, json, logging, random, calendar, re
from zoneinfo import ZoneInfo
import uuid
import fcntl
import time, threading

# Railway крутится в UTC, а вся команда — по Москве. Чтобы метки времени
# в базе (чек-ины, разборы, отчёты) не съезжали на 3 часа, везде вместо
# datetime.now() используем эту функцию. Возвращает наивный datetime
# (без tzinfo) — специально, чтобы не ломать сравнения со старыми
# метками, которые уже сохранены в базе без часового пояса.
MOSCOW_TZ = ZoneInfo("Europe/Moscow")
def now_msk():
    from datetime import datetime as _dt
    return _dt.now(MOSCOW_TZ).replace(tzinfo=None)
from flask import Flask, request, jsonify, Response
from flask_cors import CORS
import requests
from datetime import datetime, timedelta
from pathlib import Path
from apscheduler.schedulers.background import BackgroundScheduler

app = Flask(__name__)
CORS(app)

BOT_TOKEN     = os.environ.get("BOT_TOKEN", "YOUR_TOKEN_HERE")
CHAT_ID       = os.environ.get("CHAT_ID", "YOUR_CHAT_ID")
DASHBOARD_URL = os.environ.get("DASHBOARD_URL", "https://ваш-дашборд.com")
API_SECRET    = os.environ.get("API_SECRET")  # ОБЯЗАТЕЛЬНО задай своё значение в Railway — без него доступ к защищённым эндпоинтам будет закрыт всем
OWNER_ID      = os.environ.get("OWNER_ID", "6251390433")  # кому пересылать сообщения торговых и сводки

# Кто исключён из отчёта бота (но остаётся в дашборде)
EXCLUDED_FROM_REPORT = ["Бузина Яна"]

# Через сколько часов после разбора Валеры слать напоминание, если ТП не ответил
REMINDER_HOURS = float(os.environ.get("REMINDER_HOURS", "2"))

# Через сколько часов после выдачи партнёра на отработку (или после нажатия
# "Ещё в работе") напоминать торговому, если решения (Договорился/Отказ) всё ещё нет
REACTIVATION_REMINDER_HOURS = float(os.environ.get("REACTIVATION_REMINDER_HOURS", "24"))

# Через сколько дней после "Не дозвонился" напоминать торговому попробовать
# снова — повторяется (не один раз), пока статус не сменится на другой
NO_ANSWER_REMINDER_DAYS = float(os.environ.get("NO_ANSWER_REMINDER_DAYS", "3"))

# Как часто повторять напоминание по "Без ответа" / "В работе" после первого
# (первое приходит через REACTIVATION_REMINDER_HOURS, дальше — каждые N дней)
REACTIVATION_REPEAT_DAYS = float(os.environ.get("REACTIVATION_REPEAT_DAYS", "1"))

# Сколько напоминаний по реактивации один торговый получает за один запуск
# планировщика (раз в 30 мин) — чтобы после выходных не прилетело всё разом
MAX_REMINDERS_PER_TP_RUN = int(os.environ.get("MAX_REMINDERS_PER_TP_RUN", "3"))

# Во сколько часов (по времени сервера) слать запрос геолокации агентам, через запятую
CHECKIN_HOURS = os.environ.get("CHECKIN_HOURS", "10,13,16,18")
# Дни недели для чек-инов — по умолчанию будни (пн-пт), без выходных.
# Формат APScheduler: mon,tue,wed,thu,fri,sat,sun или диапазоны "mon-fri"
CHECKIN_WORKDAYS = os.environ.get("CHECKIN_WORKDAYS", "mon-fri")
# Через сколько минут после запроса считать чек-ин пропущенным
CHECKIN_TIMEOUT_MIN = int(os.environ.get("CHECKIN_TIMEOUT_MIN", "30"))
# Во сколько часов присылать владельцу итоговый свод за день (после последнего
# времени чек-ина + запас, чтобы все успели ответить)
DAILY_SUMMARY_HOUR = int(os.environ.get("DAILY_SUMMARY_HOUR", "20"))

# Railway Volume — постоянное хранилище, подключено на /data.
# Если вдруг volume не смонтирован (например, локальный запуск), откатываемся на /tmp.
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
try:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    _probe = DATA_DIR / ".write_probe"
    _probe.write_text("ok")
    _probe.unlink()
except Exception:
    logging.warning(f"/data недоступен ({DATA_DIR}), откатываюсь на /tmp — данные будут теряться при рестарте!")
    DATA_DIR = Path("/tmp")

DATA_FILE = DATA_DIR / "dash_data.json"
_LOCK_FILE = DATA_DIR / "dash_data.lock"

class db_lock:
    """Блокировка на файле — гарантирует, что два входящих запроса от
    Telegram (например, локация и почти сразу следом фото) не будут
    одновременно читать-менять-писать базу и не затрут изменения друг
    друга. Без этого гонка могла тихо стирать только что сохранённые
    точки чек-ина или очередь ожидания фото."""
    def __enter__(self):
        self._f = open(_LOCK_FILE, "w")
        fcntl.flock(self._f, fcntl.LOCK_EX)
        return self
    def __exit__(self, exc_type, exc_val, exc_tb):
        fcntl.flock(self._f, fcntl.LOCK_UN)
        self._f.close()

logging.basicConfig(level=logging.INFO)

# ── ХРАНИЛИЩЕ ────────────────────────────────────────────────

def load_db():
    db = {"months": {}, "privl": [], "privl_total": {},
          "pending_calls": {}, "tp_contacts": {}, "answered_calls": [],
          "checkins": {}, "checkin_requests": {}}
    if DATA_FILE.exists():
        try:
            db.update(json.loads(DATA_FILE.read_text()))
        except Exception:
            pass
    db.setdefault("pending_calls", {})
    db.setdefault("tp_contacts", {})
    db.setdefault("answered_calls", [])
    db.setdefault("checkins", {})          # {date: {tp_name: [{lat, lon, ts}, ...]}}
    db.setdefault("checkin_requests", {})  # {date: {tp_name: {"sent_at": iso, "responded": bool}}}
    db.setdefault("awaiting_photo", {})    # {user_id: [{"date":, "name":, "idx":}, ...]} — очередь ждущих фото
    db.setdefault("territories", {})       # {tp_name: [city1, city2, ...]} — закреплённые города
    db.setdefault("territory_requests", {})  # {request_id: {"tp_name":, "city":, "status":}}
    db.setdefault("inactive_tp", [])       # уволенные — скрыты из бота/территорий, но статистика остаётся
    db.setdefault("vacations", {})          # {tp_name: [{"start": "YYYY-MM-DD", "end": "YYYY-MM-DD"}, ...]}
    db.setdefault("seen_subdealers", [])    # ["торговый|||имя_субдилера", ...] — кому уже сообщили
    db.setdefault("tp_name_codes", {})     # {short_code: full_tp_name} — для callback_data кнопок
    db.setdefault("reactivation", {})      # {req_id: {partner, tp, status, ...}} — спящие партнёры на отработке
    db.setdefault("admin_state", {})       # {"action": "...", ...} — что владелец сейчас вводит боту
    db.setdefault("partner_trend_state", {})  # {partner_name: {"status":, "notified_status":}} — дедуп уведомлений о падении/нуле
    return db

def save_db(db):
    DATA_FILE.write_text(json.dumps(db, ensure_ascii=False))

# ── AUTH ─────────────────────────────────────────────────────

def check_auth():
    # Если секрет не задан на сервере (переменная API_SECRET пустая) — доступ
    # закрыт всегда, даже если кто-то пришлёт пустой заголовок. Раньше был
    # угадываемый дефолт прямо в открытом коде — в публичном репозитории
    # это равнялось отсутствию защиты вообще.
    if not API_SECRET:
        return False
    secret = request.headers.get("X-API-Secret") or request.args.get("secret")
    return secret == API_SECRET

# ── СОПОСТАВЛЕНИЕ ИМЁН ТП ↔ TELEGRAM ────────────────────────

def days_passed_for_forecast(last_date_str):
    """Считает, сколько суток месяца реально прошло — для формулы
    прогноза (факт / дней_прошло × дней_в_месяце). Если last_date — это
    сегодня, сутки ещё не закончились: без этого на последнем дне месяца
    day == days_in_month, и прогноз "запирается" на факте (100% раньше
    времени). Возвращает (days_passed, days_in_month) или (None, None)."""
    if not last_date_str:
        return None, None
    y, mo, d = (int(x) for x in last_date_str.split("-"))
    days_in_month = calendar.monthrange(y, mo)[1]
    days_passed = float(d)
    today = now_msk()
    if today.year == y and today.month == mo and today.day == d:
        frac_today = max((today.hour * 60 + today.minute) / (24 * 60), 0.05)
        days_passed = (d - 1) + frac_today
    return days_passed, days_in_month

def norm_name(name):
    """Нормализует ФИО партнёра для сравнения: нижний регистр + схлопывает
    лишние пробелы. Без этого 'Солтаев Умар' и 'СОЛТАЕВ УМАР' (или с двойным
    пробелом) считались бы разными людьми и активации не находились."""
    return " ".join((name or "").split()).lower()

def extract_partner_info(raw_text):
    """Владелец часто копирует партнёра целой карточкой из своей системы:
    'ФИО\\nтелефон / RT-код\\nИсточник' (несколько строк) или всё в одну
    строку. ФИО/телефон/RT-код распознаём отдельно — они нужны только
    для сопоставления с отчётом по активациям (RT-код самый надёжный).
    Само отображение (торговому, в дашборде) идёт по 'full' — это вся
    введённая карточка как есть, без обрезки: торговому нужен телефон
    и источник, чтобы реально прозвонить партнёра, а не только имя."""
    text = raw_text or ""
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    first_line = lines[0] if lines else ""
    full = "\n".join(lines)  # та же карточка, просто без пустых строк по краям

    # RT-код и телефон могут быть на первой строке (если всё в одну строку)
    # или на второй (карточка из нескольких строк) — ищем по всему тексту.
    rt_match = re.search(r"\bRT\d+\b", text, re.IGNORECASE)
    rt_code = rt_match.group(0).upper() if rt_match else ""
    phone_match = re.search(r"\b(\d{9,12})\b", text)
    phone = phone_match.group(1) if phone_match else ""

    # ФИО — часть первой строки до первой цифры/слэша (номер телефона/RT-код)
    m = re.match(r"^([^\d/]+)", first_line)
    fio = (m.group(1) if m else first_line).strip(" ,-")
    return {"fio": fio, "phone": phone, "rt_code": rt_code, "full": full or fio}

def clean_tp_name(name):
    """Убирает пометки типа '(Торговый New)' из имени ТП"""
    return name.split("(")[0].strip()

def match_tp_name(query_name, tp_keys):
    """Ищет имя ТП (query_name — то, что пришло из Telegram) среди списка
    полных имён ТП (tp_keys), той же логикой частичного совпадения,
    что уже используется в build_privl_callout."""
    query_name = (query_name or "").strip()
    if not query_name:
        return None
    q_first = query_name.split()[0].lower() if query_name.split() else ""
    for k in tp_keys:
        k_clean = clean_tp_name(k)
        k_first = k_clean.split()[0].lower() if k_clean.split() else ""
        if not q_first or not k_first:
            continue
        if q_first == k_first or q_first in k_clean.lower() or k_first in query_name.lower():
            return k
    return None

# ── ЧЕК-ИНЫ ГЕОЛОКАЦИИ ───────────────────────────────────────

import hashlib

def get_all_tp_names(db, include_inactive=False):
    """Список всех ТП за последний загруженный месяц — используем как
    источник истины 'кто вообще есть в команде', а не только тех, кого
    когда-либо вызывали на разбор. По умолчанию не включает уволенных
    (см. db['inactive_tp']) — их статистика по активациям никуда не
    девается, но в регистрации бота и территориях они больше не нужны."""
    months = db.get("months", {})
    if not months:
        return []
    last_key = sorted(months.keys())[-1]
    tp_list = months[last_key].get("tp", [])
    names = [t["name"] for t in tp_list]
    if not include_inactive:
        inactive = set(db.get("inactive_tp", []))
        names = [n for n in names if n not in inactive]
    return names

def tp_name_code(name):
    """Короткий стабильный код имени ТП — Telegram callback_data ограничен
    64 байтами, а полные кириллические ФИО с пометками в него не влезают."""
    return hashlib.md5(name.encode("utf-8")).hexdigest()[:12]

def today_key():
    return now_msk().strftime("%Y-%m-%d")

def is_on_vacation(db, tp_name, date_str=None):
    """Проверяет, находится ли ТП в отпуске на указанную дату (по умолчанию
    сегодня) — по графику, заданному владельцем в '🏖️ Отпуска'."""
    date_str = date_str or today_key()
    ranges = db.get("vacations", {}).get(tp_name, [])
    for r in ranges:
        if r.get("start", "") <= date_str <= r.get("end", ""):
            return True
    return False

def tp_notifiable(db, tp_name):
    """Можно ли слать торговому автоматические уведомления: не в выходные
    (сб/вс по Москве) и не в отпуске. На то, что владелец сам запросил
    (/digest, /batch, ручная выдача), это не влияет."""
    if now_msk().weekday() >= 5:
        return False
    n = norm_name(tp_name)
    for k in db.get("vacations", {}):
        if norm_name(k) == n and is_on_vacation(db, k):
            return False
    return True

def send_registration_keyboard(chat_id, db):
    """Присылает агенту список ТП кнопками — чтобы он один раз явно
    указал, кто он, вместо ненадёжного автоматического угадывания по имени."""
    all_names = get_all_tp_names(db)
    if not all_names:
        send_message(
            "Пока не могу показать список — нет загруженных данных по ТП. Напишите руководителю.",
            chat_id=chat_id
        )
        return

    # Сохраняем код -> полное имя, чтобы потом расшифровать выбор
    code_map = db.setdefault("tp_name_codes", {})
    for name in all_names:
        code_map[tp_name_code(name)] = name
    save_db(db)

    buttons = [[{"text": clean_tp_name(name), "callback_data": f"reg:{tp_name_code(name)}"}] for name in all_names]
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": "👋 Привет! Выбери своё имя из списка, чтобы бот знал, кто ты — это нужно для чек-инов по геолокации и разборов Валеры.",
        "reply_markup": {"inline_keyboard": buttons}
    }
    try:
        r = requests.post(url, json=payload, timeout=10)
        res = r.json()
        if not res.get("ok"):
            logging.error(f"send_registration_keyboard: Telegram отклонил запрос: {res}")
    except Exception as e:
        logging.error(f"send_registration_keyboard error: {e}")

def answer_callback_query(callback_query_id, text=""):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery"
    try:
        requests.post(url, json={"callback_query_id": callback_query_id, "text": text}, timeout=10)
    except Exception as e:
        logging.error(f"answer_callback_query error: {e}")

def handle_registration_callback(callback_query):
    """Обрабатывает выбор агентом своего имени из списка — сохраняет
    железную привязку chat_id ↔ имя ТП, без угадывания."""
    data_str = callback_query.get("data", "")
    from_user = callback_query.get("from", {})
    user_id = from_user.get("id", "")
    username = from_user.get("username", "")
    cq_id = callback_query.get("id", "")

    if not data_str.startswith("reg:"):
        return
    code = data_str[len("reg:"):]

    db = load_db()
    tp_name = db.get("tp_name_codes", {}).get(code)
    if not tp_name:
        answer_callback_query(cq_id, "Список устарел, напиши /register ещё раз")
        return

    db.setdefault("tp_contacts", {})[tp_name] = {"id": user_id, "username": username}
    save_db(db)

    answer_callback_query(cq_id, "Готово!")
    send_message(
        f"✅ Записал: ты — <b>{clean_tp_name(tp_name)}</b>.\n\n"
        f"Теперь будешь получать запросы на чек-ин и разборы Валеры сюда.",
        chat_id=user_id
    )
    logging.info(f"Agent registered: {tp_name} -> {user_id}")

def send_location_keyboard(chat_id):
    """Просит агента отправить геолокацию — одна кнопка, без набора текста"""
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": "📍 Валера просит отметиться — жми кнопку ниже, а следом пришли фото с точки (обязательно)",
        "reply_markup": {
            "keyboard": [[{"text": "📍 Отправить локацию", "request_location": True}]],
            "resize_keyboard": True,
            "one_time_keyboard": True
        }
    }
    try:
        r = requests.post(url, json=payload, timeout=10)
        res = r.json()
        if not res.get("ok"):
            logging.error(f"send_location_keyboard: Telegram отклонил запрос: {res}")
    except Exception as e:
        logging.error(f"send_location_keyboard error: {e}")

def request_all_checkins():
    """Рассылает запрос геолокации всем ТП, чей chat_id уже известен
    (агент хотя бы раз писал боту). Помечает отправку, чтобы позже
    можно было увидеть, кто не ответил."""
    db = load_db()
    contacts = db.get("tp_contacts", {})
    if not contacts:
        logging.info("request_all_checkins: нет известных контактов ТП")
        return 0

    date_key = today_key()
    reqs = db.setdefault("checkin_requests", {}).setdefault(date_key, {})
    now_iso = now_msk().isoformat()
    sent = 0
    for tp_name, contact in contacts.items():
        if is_on_vacation(db, tp_name, date_key):
            continue  # в отпуске — не дёргаем
        chat_id = contact.get("id")
        if not chat_id:
            continue
        send_location_keyboard(chat_id)
        reqs[tp_name] = {"sent_at": now_iso, "responded": False}
        sent += 1
    save_db(db)
    logging.info(f"Checkin requests sent to {sent} agents")
    return sent

def tp_name_for_user(user_id, db):
    """Ищет уже зарегистрированное (через явный выбор кнопкой) имя ТП по
    user_id — это авторитетный источник истины, в отличие от угадывания
    по тексту имени в Telegram-профиле (которое может быть на другом
    языке/в другом формате, чем ФИО в отчётах)."""
    contacts = db.get("tp_contacts", {})
    for name, contact in contacts.items():
        if str(contact.get("id", "")) == str(user_id):
            return name
    return None

YANDEX_GEOCODER_KEY = os.environ.get("YANDEX_GEOCODER_KEY", "3f602451-361b-4835-b80b-f2e0602fe739")

def _reverse_geocode_yandex(lat, lon, kind=None):
    """Обратное геокодирование через Яндекс. Важно: у Яндекса координаты
    в запросе идут в порядке lon,lat, в отличие от большинства сервисов.

    ВАЖНЫЙ НЮАНС (выяснено по логам): поле 'province' у Яндекса для
    Москвы — это не округ города (ЦАО/САО), а федеральный округ России
    ("Центральный федеральный округ" — вся центральная Россия целиком!).
    Настоящего района/округа Москвы Яндекс для многих точек вообще не
    возвращает — только страна → федеральный округ → город → улица.
    Поэтому 'province' сюда не включаем — только district/area/locality,
    и отдельно сообщаем, нашёлся ли реально районный уровень."""
    try:
        params = {
            "apikey": YANDEX_GEOCODER_KEY,
            "format": "json",
            "geocode": f"{lon},{lat}",
            "results": 1,
        }
        if kind:
            params["kind"] = kind
        r = requests.get("https://geocode-maps.yandex.ru/1.x/", params=params, timeout=10)
        data = r.json()
        members = data.get("response", {}).get("GeoObjectCollection", {}).get("featureMember", [])
        if not members:
            return [], False
        components = members[0]["GeoObject"]["metaDataProperty"]["GeocoderMetaData"]["Address"]["Components"]
        by_kind = {}
        for c in components:
            k, name = c.get("kind"), c.get("name")
            if k and name:
                by_kind.setdefault(k, name)
        logging.info(f"Yandex geocode raw components ({lat},{lon}, kind={kind}): {by_kind}")
        has_district_level = "district" in by_kind or "area" in by_kind
        # 'province' намеренно не включаем — это федеральный округ, а не городской
        candidates = [by_kind[k] for k in ("district", "area", "locality") if k in by_kind]
        return candidates, has_district_level
    except Exception as e:
        logging.error(f"_reverse_geocode_yandex error: {e}")
        return [], False

def _reverse_geocode_osm(lat, lon, zoom=14):
    """Бесплатный обратный геокодер OpenStreetMap Nominatim — резервный
    вариант, если у Яндекса не получилось (сбой, лимит и т.п.). Возвращает
    набор возможных названий места, от самого точного к общему."""
    try:
        r = requests.get(
            "https://nominatim.openstreetmap.org/reverse",
            params={"lat": lat, "lon": lon, "format": "json", "zoom": zoom, "addressdetails": 1},
            headers={"User-Agent": "AS-Partner-Dashboard/1.0"},
            timeout=10
        )
        addr = r.json().get("address", {})
        candidates = [
            addr.get("city_district"), addr.get("suburb"), addr.get("borough"),
            addr.get("town"), addr.get("village"),
            addr.get("municipality"), addr.get("county"), addr.get("city"),
        ]
        return [c for c in candidates if c]
    except Exception as e:
        logging.error(f"_reverse_geocode_osm error: {e}")
        return []

def reverse_geocode_location(lat, lon, zoom=14):
    """Определяет место чек-ина — сначала пробуем геокодер Яндекса.
    ВАЖНО: для многих точек внутри Москвы Яндекс вообще не даёт
    районный/окружной уровень (см. комментарий в _reverse_geocode_yandex) —
    тогда доверять его "Москва" нельзя, сразу подключаем бесплатный
    OpenStreetMap, у которого есть city_district/suburb для Москвы."""
    candidates, has_district = _reverse_geocode_yandex(lat, lon)

    if not has_district:
        precise, has_district2 = _reverse_geocode_yandex(lat, lon, kind="district")
        if has_district2:
            candidates = precise
            has_district = True

    if not has_district:
        # Яндекс не дал районного уровня — пробуем OSM, у него это часто есть
        osm_candidates = _reverse_geocode_osm(lat, lon, zoom=zoom)
        logging.info(f"OSM fallback candidates ({lat},{lon}): {osm_candidates}")
        if osm_candidates:
            candidates = osm_candidates  # предпочитаем OSM, если он дал хоть что-то

    logging.info(f"Финальные кандидаты геокодинга ({lat},{lon}): {candidates}")
    return candidates

MOSCOW_OKRUGS = {
    "цао": "центральный административный округ",
    "сао": "северный административный округ",
    "свао": "северо-восточный административный округ",
    "вао": "восточный административный округ",
    "ювао": "юго-восточный административный округ",
    "юао": "южный административный округ",
    "юзао": "юго-западный административный округ",
    "зао": "западный административный округ",
    "сзао": "северо-западный административный округ",
    "зелао": "зеленоградский административный округ",
    "нао": "новомосковский административный округ",
    "тао": "троицкий административный округ",
}

def expand_okrug_aliases(names):
    """«ЗАО» и «Западный административный округ» — одно и то же место,
    но текстово не совпадают. Разворачиваем сокращения в обе стороны,
    чтобы сравнение видело эту связь."""
    expanded = set(names)
    for n in names:
        if n in MOSCOW_OKRUGS:
            expanded.add(MOSCOW_OKRUGS[n])
        for abbr, full in MOSCOW_OKRUGS.items():
            if n == full:
                expanded.add(abbr)
    return expanded

def send_territory_request_button(chat_id, request_id, place):
    """Кнопка «это моя территория» — агент может сам попросить закрепить
    за собой место, где его засекли вне зоны. Решение всё равно за
    руководителем (см. handle_territory_approval_callback)."""
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": f"Если «{place}» — правда твоя территория, можешь попросить руководителя закрепить её за тобой:",
        "reply_markup": {"inline_keyboard": [[
            {"text": "📍 Запросить закрепление территории", "callback_data": f"terrreq:{request_id}"}
        ]]}
    }
    try:
        requests.post(url, json=payload, timeout=10)
    except Exception as e:
        logging.error(f"send_territory_request_button error: {e}")

def handle_territory_request_callback(callback_query):
    """Агент нажал «запросить закрепление» — пересылаем владельцу с
    кнопками решения, ничего не меняем в территориях без его ответа."""
    data_str = callback_query.get("data", "")
    cq_id = callback_query.get("id", "")
    from_user = callback_query.get("from", {})
    user_id = from_user.get("id", "")
    request_id = data_str[len("terrreq:"):]

    db = load_db()
    req = db.get("territory_requests", {}).get(request_id)
    if not req or req.get("status") != "pending":
        answer_callback_query(cq_id, "Запрос уже обработан или устарел")
        return

    tp_name = req["tp_name"]
    city = req["city"]
    req["status"] = "awaiting_approval"
    save_db(db)

    answer_callback_query(cq_id, "Отправил руководителю на согласование")
    send_message(f"📨 Запрос по «{city}» отправлен руководителю, ждём решения.", chat_id=user_id)

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": OWNER_ID,
        "text": f"🗺️ <b>{clean_tp_name(tp_name)}</b> просит закрепить за собой «{city}» — добавить в его территорию?",
        "parse_mode": "HTML",
        "reply_markup": {"inline_keyboard": [[
            {"text": "✅ Одобрить", "callback_data": f"terrapp:{request_id}:yes"},
            {"text": "❌ Отклонить", "callback_data": f"terrapp:{request_id}:no"}
        ]]}
    }
    try:
        requests.post(url, json=payload, timeout=10)
    except Exception as e:
        logging.error(f"handle_territory_request_callback owner notify error: {e}")

def handle_territory_approval_callback(callback_query):
    """Только владелец может одобрить/отклонить — при одобрении город
    сразу добавляется в территорию агента на дашборде."""
    data_str = callback_query.get("data", "")
    cq_id = callback_query.get("id", "")
    from_user = callback_query.get("from", {})
    approver_id = from_user.get("id", "")

    parts = data_str.split(":")
    if len(parts) != 3:
        return
    _, request_id, decision = parts

    if str(approver_id) != str(OWNER_ID):
        answer_callback_query(cq_id, "Решение по территориям принимает только руководитель")
        return

    db = load_db()
    req = db.get("territory_requests", {}).get(request_id)
    if not req:
        answer_callback_query(cq_id, "Запрос не найден (возможно, устарел)")
        return

    tp_name = req["tp_name"]
    city = req["city"]
    contact = db.get("tp_contacts", {}).get(tp_name)
    agent_chat_id = contact.get("id") if contact else None

    if decision == "yes":
        territories = db.setdefault("territories", {})
        lst = territories.setdefault(tp_name, [])
        if city not in lst:
            lst.append(city)
        req["status"] = "approved"
        answer_callback_query(cq_id, "Добавлено в территорию!")
        if agent_chat_id:
            send_message(f"✅ Руководитель подтвердил: «{city}» теперь твоя закреплённая территория.", chat_id=agent_chat_id)
    else:
        req["status"] = "rejected"
        answer_callback_query(cq_id, "Отклонено")
        if agent_chat_id:
            send_message(f"❌ Руководитель не подтвердил «{city}» как твою территорию.", chat_id=agent_chat_id)

    save_db(db)

# ── РЕАКТИВАЦИЯ СПЯЩИХ ПАРТНЁРОВ ──────────────────────────────
# Владелец вводит партнёра + ТП прямо в боте (по одному, без опечаток —
# копирует из своей системы). Бот шлёт ТП кнопки, ответ ТП летит владельцу
# с пометкой, какой именно ТП ответил. Финальную галочку "закрепил" ставит
# сам владелец — только с этого момента партнёр официально на отслеживании.

def find_owning_tp(db, partner_name):
    """Ищет, за каким ТП числится партнёр с таким именем — по данным
    активаций (свежие месяцы приоритетнее). Сравниваем через norm_name
    (регистр/пробелы не должны ломать совпадение — то же, что и в
    реактивации партнёров, где уже ловили такой же баг)."""
    partner_key = norm_name(partner_name)
    if not partner_key:
        return None
    months = db.get("months", {})
    for m in sorted(months.keys(), reverse=True):
        for p in months[m].get("partners", []):
            if norm_name(p.get("r") or "") == partner_key:
                return p.get("t")
    return None

def start_reactivation_flow(chat_id, db):
    """Владелец прислал /reactivate — показываем список ТП кнопками."""
    all_names = get_all_tp_names(db)
    if not all_names:
        send_message("Нет загруженных данных по ТП — сначала залей активации.", chat_id=chat_id)
        return
    code_map = db.setdefault("tp_name_codes", {})
    for name in all_names:
        code_map[tp_name_code(name)] = name
    save_db(db)
    buttons = [[{"text": clean_tp_name(name), "callback_data": f"rtp:{tp_name_code(name)}"}] for name in all_names]
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": "🎯 Кому из ТП отдаём партнёра на отработку?",
        "reply_markup": {"inline_keyboard": buttons}
    }
    try:
        requests.post(url, json=payload, timeout=10)
    except Exception as e:
        logging.error(f"start_reactivation_flow error: {e}")

def handle_reactivation_tp_pick_callback(callback_query):
    """Владелец выбрал ТП — ждём следующим сообщением имя партнёра."""
    data_str = callback_query.get("data", "")
    cq_id = callback_query.get("id", "")
    from_user = callback_query.get("from", {})
    user_id = from_user.get("id", "")

    if str(user_id) != str(OWNER_ID):
        answer_callback_query(cq_id, "Только руководитель может это делать")
        return

    code = data_str[len("rtp:"):]
    db = load_db()
    tp_name = db.get("tp_name_codes", {}).get(code)
    if not tp_name:
        answer_callback_query(cq_id, "Список устарел, напиши /reactivate ещё раз")
        return

    db["admin_state"] = {"action": "await_reactivation_name", "tp": tp_name}
    save_db(db)
    answer_callback_query(cq_id, "Выбрано!")
    send_message(f"Пришли ФИО партнёра для <b>{clean_tp_name(tp_name)}</b> следующим сообщением.", chat_id=user_id)

def handle_reactivation_name_input(text, user_id, db):
    """Владелец прислал ФИО партнёра — создаём запись и шлём ТП кнопки."""
    state = db.get("admin_state", {})
    tp_name = state.get("tp")
    db["admin_state"] = {}

    info = extract_partner_info(text)
    partner_name = info["fio"]
    if not partner_name:
        save_db(db)
        return

    # Ищем уже существующие заявки по этому партнёру: активная (не отказ) —
    # блокируем повторную выдачу; отказная — переиспользуем ту же запись
    # (перезатираем данные), чтобы не плодить дубли при повторной попытке.
    # RT-код надёжнее имени (не зависит от написания) — сверяем в первую
    # очередь по нему, если он есть; иначе — по имени.
    existing_active = None
    existing_active_id = None
    existing_declined_id = None
    for rid, req in db.get("reactivation", {}).items():
        same = False
        if info["rt_code"] and req.get("rt_code"):
            same = req["rt_code"] == info["rt_code"]
        else:
            same = req.get("partner", "").strip().lower() == partner_name.lower()
        if not same:
            continue
        if req.get("status") != "tp_declined":
            existing_active = req
            existing_active_id = rid
            break
        existing_declined_id = rid

    if existing_active:
        save_db(db)
        status_label = {
            "pending_tp": "ждёт ответа торгового",
            "in_progress": "в работе",
            "no_answer": "не дозвонился, пробует ещё",
            "tp_agreed": "уже договорились",
            "tracking": "закреплён и отслеживается",
        }.get(existing_active.get("status"), existing_active.get("status"))
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": user_id,
            "text": f"⚠️ Партнёр уже был отдан <b>{clean_tp_name(existing_active['tp'])}</b> "
                    f"(статус: {status_label}) — повторно выдать нельзя, пока по нему нет отказа:\n{info['full']}\n\n"
                    f"Если это ошибка (например, отдал не тому) — можно перекрепить на другого торгового:",
            "parse_mode": "HTML",
            "reply_markup": {"inline_keyboard": [[
                {"text": "🔁 Перекрепить на другого", "callback_data": f"reactreassign:{existing_active_id}"}
            ]]}
        }
        try:
            requests.post(url, json=payload, timeout=10)
        except Exception as e:
            logging.error(f"handle_reactivation_name_input duplicate notify error: {e}")
        return

    new_record = {
        "partner": partner_name,
        "partner_full": info["full"],
        "phone": info["phone"],
        "rt_code": info["rt_code"],
        "tp": tp_name,
        "status": "pending_tp",       # pending_tp -> tp_agreed/tp_declined -> tracking
        "assigned_at": now_msk().isoformat(),
        "closed_at": None,
        "revived": False,
        "notified_status": "none",    # "none" | "not_revived" | "revived" — дедуп уведомлений
        "last_touched_at": now_msk().isoformat(),  # когда последний раз что-то произошло — от этого считаем напоминание
        "reminded": False,
    }
    if existing_declined_id:
        # Повторная попытка по ранее отказавшему партнёру — перезаписываем
        # старую запись новыми данными вместо создания дубля.
        req_id = existing_declined_id
        db["reactivation"][req_id] = new_record
    else:
        req_id = uuid.uuid4().hex[:10]
        db.setdefault("reactivation", {})[req_id] = new_record
    save_db(db)

    partner_display = info["full"]  # полная карточка — торговому нужен телефон, чтобы реально прозвонить
    contact = db.get("tp_contacts", {}).get(tp_name)
    if contact and contact.get("id"):
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": contact["id"],
            "text": f"🎯 Валера даёт тебе на отработку партнёра:\n<b>{partner_display}</b>\n\nПрозвони/съезди и отметь результат:",
            "parse_mode": "HTML",
            "reply_markup": {"inline_keyboard": [[
                {"text": "✅ Договорился", "callback_data": f"react:{req_id}:agree"},
                {"text": "❌ Отказ", "callback_data": f"react:{req_id}:decline"},
            ], [
                {"text": "⏳ Ещё в работе", "callback_data": f"react:{req_id}:progress"},
                {"text": "📵 Не дозвонился", "callback_data": f"react:{req_id}:no_answer"},
            ]]}
        }
        try:
            requests.post(url, json=payload, timeout=10)
        except Exception as e:
            logging.error(f"handle_reactivation_name_input notify error: {e}")
        send_message(f"✅ Отправил {clean_tp_name(tp_name)} партнёра:\n{partner_display}", chat_id=user_id)
    else:
        send_message(
            f"⚠️ {clean_tp_name(tp_name)} ещё не зарегистрирован в боте — не смог отправить:\n{partner_display}\n\n"
            f"Запись сохранил, отправь ему сам, что ты решил, чтобы он написал /start боту.",
            chat_id=user_id
        )

def handle_reactivation_tp_response_callback(callback_query):
    """ТП нажал одну из кнопок по своему партнёру на отработке."""
    data_str = callback_query.get("data", "")
    cq_id = callback_query.get("id", "")
    from_user = callback_query.get("from", {})

    parts = data_str.split(":")
    if len(parts) != 3:
        return
    _, req_id, decision = parts

    db = load_db()
    req = db.get("reactivation", {}).get(req_id)
    if not req:
        answer_callback_query(cq_id, "Запись не найдена (возможно, устарела)")
        return

    message = callback_query.get("message", {}) or {}
    msg_chat_id = (message.get("chat", {}) or {}).get("id")
    msg_id = message.get("message_id")

    # Финальное решение (договорился/отказ) менять больше нельзя —
    # только "ещё в работе" было промежуточным статусом.
    if req.get("status") in ("tp_agreed", "tp_declined"):
        answer_callback_query(cq_id, "Решение уже зафиксировано, изменить нельзя")
        if msg_chat_id and msg_id:
            clear_inline_keyboard(msg_chat_id, msg_id)
        return

    partner = req["partner"]
    tp_display = clean_tp_name(req["tp"])

    if decision == "agree":
        req["status"] = "tp_agreed"
        answer_callback_query(cq_id, "Отметил — договорился!")
        save_db(db)
        if msg_chat_id and msg_id:
            clear_inline_keyboard(msg_chat_id, msg_id)
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": OWNER_ID,
            "text": f"✅ <b>{tp_display}</b> → {req.get('partner_full', partner)}: договорились!\n\nЗакрепить в отслеживании?",
            "parse_mode": "HTML",
            "reply_markup": {"inline_keyboard": [[
                {"text": "📌 Закрепить", "callback_data": f"reactconfirm:{req_id}"}
            ]]}
        }
        try:
            requests.post(url, json=payload, timeout=10)
        except Exception as e:
            logging.error(f"handle_reactivation_tp_response_callback owner notify error: {e}")
    elif decision == "decline":
        req["status"] = "tp_declined"
        answer_callback_query(cq_id, "Отметил отказ")
        save_db(db)
        if msg_chat_id and msg_id:
            clear_inline_keyboard(msg_chat_id, msg_id)
        send_message(f"❌ <b>{tp_display}</b> → {partner}: отказ.", chat_id=OWNER_ID)
    elif decision == "no_answer":
        req["status"] = "no_answer"
        req["last_touched_at"] = now_msk().isoformat()
        req["reminded"] = False
        answer_callback_query(cq_id, "Принято, попробуй ещё раз позже")
        save_db(db)
        if msg_chat_id and msg_id:
            set_inline_keyboard(msg_chat_id, msg_id, _with_territory(req_id, req, [[
                {"text": "✅ Договорился", "callback_data": f"react:{req_id}:agree"},
                {"text": "❌ Отказ", "callback_data": f"react:{req_id}:decline"},
            ], [
                {"text": "⏳ Ещё в работе", "callback_data": f"react:{req_id}:progress"},
            ]]))
        send_message(f"📵 <b>{tp_display}</b> → {partner}: не дозвонился, пробует ещё.", chat_id=OWNER_ID)
    else:  # progress
        req["status"] = "in_progress"
        req["last_touched_at"] = now_msk().isoformat()
        req["reminded"] = False
        answer_callback_query(cq_id, "Принято, жду обновления")
        save_db(db)
        if msg_chat_id and msg_id:
            set_inline_keyboard(msg_chat_id, msg_id, _with_territory(req_id, req, [[
                {"text": "✅ Договорился", "callback_data": f"react:{req_id}:agree"},
                {"text": "❌ Отказ", "callback_data": f"react:{req_id}:decline"},
            ]]))
        send_message(f"⏳ <b>{tp_display}</b> → {partner}: ещё в работе.", chat_id=OWNER_ID)

def handle_reactivation_reassign_callback(callback_query):
    """Владелец нажал 'Перекрепить на другого' — показываем список ТП
    (кроме текущего) кнопками, аналогично обычной выдаче."""
    data_str = callback_query.get("data", "")
    cq_id = callback_query.get("id", "")
    from_user = callback_query.get("from", {})
    user_id = from_user.get("id", "")

    if str(user_id) != str(OWNER_ID):
        answer_callback_query(cq_id, "Только руководитель может это делать")
        return

    req_id = data_str[len("reactreassign:"):]
    db = load_db()
    req = db.get("reactivation", {}).get(req_id)
    if not req:
        answer_callback_query(cq_id, "Запись не найдена (возможно, устарела)")
        return

    answer_callback_query(cq_id, "Выбери нового торгового")
    all_names = get_all_tp_names(db)
    code_map = db.setdefault("tp_name_codes", {})
    for name in all_names:
        code_map[tp_name_code(name)] = name
    save_db(db)

    buttons = [
        [{"text": clean_tp_name(name), "callback_data": f"reactreassignto:{req_id}:{tp_name_code(name)}"}]
        for name in all_names if name != req.get("tp")
    ]
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": user_id,
        "text": f"🔁 Перекрепляем партнёра на кого?\n{req.get('partner_full', req.get('partner', ''))}",
        "reply_markup": {"inline_keyboard": buttons}
    }
    try:
        requests.post(url, json=payload, timeout=10)
    except Exception as e:
        logging.error(f"handle_reactivation_reassign_callback error: {e}")

def handle_reactivation_reassign_pick_callback(callback_query):
    """Владелец выбрал нового торгового — переносим запись на него:
    сбрасываем статус в 'ждёт ответа', уведомляем и старого (что партнёр
    больше не за ним), и нового (как при обычной выдаче)."""
    data_str = callback_query.get("data", "")
    cq_id = callback_query.get("id", "")
    from_user = callback_query.get("from", {})
    user_id = from_user.get("id", "")

    if str(user_id) != str(OWNER_ID):
        answer_callback_query(cq_id, "Только руководитель может это делать")
        return

    rest = data_str[len("reactreassignto:"):]
    parts = rest.split(":", 1)
    if len(parts) != 2:
        return
    req_id, code = parts

    db = load_db()
    req = db.get("reactivation", {}).get(req_id)
    if not req:
        answer_callback_query(cq_id, "Запись не найдена (возможно, устарела)")
        return
    new_tp = db.get("tp_name_codes", {}).get(code)
    if not new_tp:
        answer_callback_query(cq_id, "Торговый не найден")
        return

    old_tp = req.get("tp")
    req["tp"] = new_tp
    req["status"] = "pending_tp"
    req["assigned_at"] = now_msk().isoformat()
    req["closed_at"] = None
    req["revived"] = False
    req["notified_status"] = "none"
    req["last_touched_at"] = now_msk().isoformat()
    req["reminded"] = False
    save_db(db)
    answer_callback_query(cq_id, f"Перекрепил на {clean_tp_name(new_tp)}")

    partner_display = req.get("partner_full", req.get("partner", ""))

    old_contact = db.get("tp_contacts", {}).get(old_tp)
    if old_contact and old_contact.get("id"):
        send_message(
            f"↩️ Партнёр переотдан другому торговому — можешь его больше не отрабатывать:\n{partner_display}",
            chat_id=old_contact["id"]
        )

    new_contact = db.get("tp_contacts", {}).get(new_tp)
    if new_contact and new_contact.get("id"):
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": new_contact["id"],
            "text": f"🎯 Валера даёт тебе на отработку партнёра:\n<b>{partner_display}</b>\n\nПрозвони/съезди и отметь результат:",
            "parse_mode": "HTML",
            "reply_markup": {"inline_keyboard": [[
                {"text": "✅ Договорился", "callback_data": f"react:{req_id}:agree"},
                {"text": "❌ Отказ", "callback_data": f"react:{req_id}:decline"},
            ], [
                {"text": "⏳ Ещё в работе", "callback_data": f"react:{req_id}:progress"},
                {"text": "📵 Не дозвонился", "callback_data": f"react:{req_id}:no_answer"},
            ]]}
        }
        try:
            requests.post(url, json=payload, timeout=10)
        except Exception as e:
            logging.error(f"handle_reactivation_reassign_pick_callback notify error: {e}")
        send_message(f"✅ Перекрепил на {clean_tp_name(new_tp)}:\n{partner_display}", chat_id=user_id)
    else:
        send_message(
            f"⚠️ {clean_tp_name(new_tp)} ещё не зарегистрирован в боте — не смог отправить:\n{partner_display}\n\n"
            f"Запись перекрепил, отправь ему сам, чтобы он написал /start боту.",
            chat_id=user_id
        )

def handle_reactivation_admin_confirm_callback(callback_query):
    """Финальная галочка владельца — с этого момента партнёр официально
    на отслеживании, начинается сверка с активациями."""
    data_str = callback_query.get("data", "")
    cq_id = callback_query.get("id", "")
    from_user = callback_query.get("from", {})
    user_id = from_user.get("id", "")

    if str(user_id) != str(OWNER_ID):
        answer_callback_query(cq_id, "Только руководитель может это делать")
        return

    req_id = data_str[len("reactconfirm:"):]
    db = load_db()
    req = db.get("reactivation", {}).get(req_id)
    if not req:
        answer_callback_query(cq_id, "Запись не найдена")
        return

    req["status"] = "tracking"
    req["closed_at"] = now_msk().isoformat()
    save_db(db)
    answer_callback_query(cq_id, "Закреплено, слежу за динамикой!")
    send_message(f"📌 Закрепил: {req['partner']} → {clean_tp_name(req['tp'])}. Дам знать, как только оживёт.", chat_id=user_id)

    tp_contact = db.get("tp_contacts", {}).get(req["tp"])
    if tp_contact and tp_contact.get("id"):
        send_message(
            f"📌 Партнёр закреплён за тобой. Валера будет следить за динамикой:\n{req.get('partner_full', req['partner'])}",
            chat_id=tp_contact["id"]
        )

def _find_reactivation_row(partners, rt_code, name):
    """Строка отчёта для партнёра на отработке. Сначала по RT. По имени —
    только если RT нет у записи или у строки: тёзка с другим RT не в счёт."""
    rt_code = (rt_code or "").strip().upper()
    if rt_code:
        for p in partners:
            if (p.get("rt") or "").strip().upper() == rt_code:
                return p
    key = norm_name(name)
    for p in partners:
        if norm_name(p.get("r", "")) != key:
            continue
        if rt_code and (p.get("rt") or "").strip():
            continue
        return p
    return None

def reconcile_reactivations(db, cur_key):
    """Вызывается после каждой заливки активаций — сверяет всех
    закреплённых на отслеживании партнёров с новыми данными за месяц.
    По каждому закреплённому партнёру: если появились активации —
    шлём "ожил" один раз (когда статус меняется). Если активаций всё ещё
    нет — шлём "не ожил" каждый раз при заливке, пока не оживёт, чтобы
    торговый не терял их из виду в общем списке."""
    reactivation = db.get("reactivation", {})
    if not reactivation:
        return
    month_partners = db["months"].get(cur_key, {}).get("partners", [])
    all_partners = [p for m in db["months"].values() for p in m.get("partners", [])]
    changed = False
    not_revived_by_tp = {}  # {tp_name: [partner_names]}

    for req_id, req in reactivation.items():
        if req.get("status") != "tracking":
            continue
        partner = req["partner"]
        tp_name = req["tp"]
        rt_code = req.get("rt_code", "")
        p = _find_reactivation_row(month_partners, rt_code, partner)
        acts = p.get("acts", 0) if p else 0
        # Снимаем ложное «ожил», поставленное раньше по тёзке: по этому
        # партнёру нет ни одной строки, а по имени есть только чужой RT
        if (req.get("revived") and rt_code
                and _find_reactivation_row(all_partners, rt_code, partner) is None
                and any(norm_name(x.get("r", "")) == norm_name(partner) for x in all_partners)):
            req["revived"] = False
            req["notified_status"] = "none"
            changed = True
        contact = db.get("tp_contacts", {}).get(tp_name)

        if req.get("last_acts") != acts:
            req["last_acts"] = acts
            changed = True

        if acts > 0 and not req.get("revived"):
            req["revived"] = True
            changed = True
        if acts > 0 and req.get("revived"):
            if req.get("notified_status") != "revived":
                req["notified_status"] = "revived"
                changed = True
                if contact and contact.get("id"):  # «ожил» приходит всегда, и в выходные, и в отпуске
                    send_message(f"🎉 Ура, партнёр ожил — {acts} акт. в этом месяце! Отличная работа!\n{req.get('partner_full', partner)}", chat_id=contact["id"])
                send_message(f"🎉 У <b>{clean_tp_name(tp_name)}</b> ожил партнёр {partner} — {acts} акт.!", chat_id=OWNER_ID)
        elif acts == 0 and not req.get("revived"):
            not_revived_by_tp.setdefault(tp_name, []).append(req.get("partner_full", partner))

    for tp_name, names in not_revived_by_tp.items():
        contact = db.get("tp_contacts", {}).get(tp_name)
        names_list = "\n\n".join(f"• {n}" for n in names)
        if contact and contact.get("id") and tp_notifiable(db, tp_name):
            word = "партнёр" if len(names) == 1 else "партнёры"
            send_message(
                f"😴 Ещё не ожил{'и' if len(names)>1 else ''} {word} за тобой:\n\n{names_list}",
                chat_id=contact["id"]
            )

    if changed:
        save_db(db)

# ── ТЕЛЕФОНЫ ПАРТНЁРОВ (для сводок торговым) ──────────────────
# Файл partner_phones.json владелец присылает боту в Telegram (как список
# спящих). Лежит на Volume, на GitHub его заливать нельзя — там телефоны.
PHONES_FILE = DATA_DIR / "partner_phones.json"
_PHONES_CACHE = {"mtime": None, "data": {}}

def load_phones():
    """{RT-код: 10 цифр телефона}. Перечитывается, только если файл изменился."""
    try:
        if PHONES_FILE.exists():
            m = PHONES_FILE.stat().st_mtime
            if _PHONES_CACHE["mtime"] != m:
                raw = json.loads(PHONES_FILE.read_text())
                if isinstance(raw, dict) and isinstance(raw.get("phones"), dict):
                    raw = raw["phones"]
                _PHONES_CACHE["data"] = raw if isinstance(raw, dict) else {}
                _PHONES_CACHE["mtime"] = m
            return _PHONES_CACHE["data"]
    except Exception as e:
        logging.error(f"load_phones error: {e}")
    return {}

def fmt_phone(p):
    """+79777778788 — слитно, Telegram сам подсвечивает такой номер."""
    d = "".join(ch for ch in str(p or "") if ch.isdigit())
    if len(d) == 11 and d[0] in "78":
        d = d[1:]
    return "+7" + d if len(d) == 10 else ""

def _phone_line(ids):
    """Вторая строка под партнёром: «+7977… / RT…». Пусто, если RT неизвестен."""
    rt = next((i for i in ids if re.fullmatch(r"RT\d+", str(i))), None)
    if not rt:
        return ""
    ph = fmt_phone(load_phones().get(rt))
    return "\n" + (f"{ph} / {rt}" if ph else rt)

def handle_phones_upload(msg, user_id):
    """Владелец прислал partner_phones.json — заменяем базу телефонов."""
    doc = msg.get("document", {}) or {}
    if doc.get("file_size", 0) > 19_000_000:
        send_message("Файл слишком большой (лимит Telegram 20 МБ).", chat_id=user_id)
        return
    try:
        info = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getFile",
                            params={"file_id": doc["file_id"]}, timeout=15).json()
        if not info.get("ok"):
            send_message("Не смог получить файл от Telegram, пришли ещё раз.", chat_id=user_id)
            return
        raw = requests.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{info['result']['file_path']}", timeout=120).content
        data = json.loads(raw.decode("utf-8"))
        phones = data.get("phones") if isinstance(data, dict) and "phones" in data else data
        if not isinstance(phones, dict) or not phones:
            send_message("В файле нет телефонов — проверь, что это partner_phones.json.", chat_id=user_id)
            return
        clean = {str(k).strip().upper(): v for k, v in phones.items() if fmt_phone(v)}
        PHONES_FILE.write_text(json.dumps({"uploaded_at": now_msk().isoformat(), "phones": clean}, ensure_ascii=False))
        _PHONES_CACHE["mtime"] = None
        send_message(f"✅ Телефоны загружены: {len(clean)} партнёров. Теперь они будут в сводках.", chat_id=user_id)
    except Exception as e:
        logging.error(f"handle_phones_upload error: {e}")
        send_message("Не получилось разобрать файл. Пришли partner_phones.json ещё раз.", chat_id=user_id)

# ── ЕЖЕНЕДЕЛЬНАЯ СВОДКА ПО ПАРТНЁРАМ + АЛЕРТ «ЗАТИХ» ───────────
WEEKLY_DIGEST_HOUR = int(os.environ.get("WEEKLY_DIGEST_HOUR", "10"))  # во сколько по Москве в понедельник
QUIET_MULT = 3        # тишина = во столько раз дольше обычного интервала между продажами
QUIET_MIN_DAYS = 3    # но не раньше чем через столько дней
QUIET_MAX_DAYS = 14   # и порог не выше
QUIET_GIVEUP_DAYS = 30  # дольше — уже «спящий», это дело реактивации

MONTH_SHORT = ["", "Янв", "Фев", "Мар", "Апр", "Май", "Июн", "Июл", "Авг", "Сен", "Окт", "Ноя", "Дек"]

def _shift_month(key, delta):
    y, m = (int(x) for x in key.split("-"))
    idx = y * 12 + (m - 1) + delta
    return f"{idx // 12}-{idx % 12 + 1:02d}"

def _month_label(key):
    return MONTH_SHORT[int(key.split("-")[1])]

def _tp_contact_info(db, tp_name):
    """(контакт, причина). Контакт None — если не зарегистрирован, уволен или в отпуске;
    причина говорит, что именно."""
    if not tp_name:
        return None, "нет торгового"
    contacts = db.get("tp_contacts", {})
    tp_by_norm = {norm_name(n): n for n in get_all_tp_names(db, include_inactive=True)}
    canonical = tp_by_norm.get(norm_name(tp_name), tp_name)
    if canonical in set(db.get("inactive_tp", [])):
        return None, "уволен"
    if is_on_vacation(db, canonical):
        return None, "в отпуске"
    contact = contacts.get(canonical)
    if not contact:
        matched = match_tp_name(canonical, contacts.keys())
        contact = contacts.get(matched) if matched else None
    if contact and contact.get("id"):
        return contact, None
    return None, "не зарегистрирован в боте"

def _tp_contact_for(db, tp_name):
    """Контакт торгового в боте. None — если не зарегистрирован, уволен или в отпуске."""
    return _tp_contact_info(db, tp_name)[0]

def _send_chunked(chat_id, head, lines):
    """Шапка + список; длинный список режем на несколько сообщений (лимит Telegram)."""
    parts, cur_lines, cur_len = [], [], len(head)
    for ln in lines:
        if cur_lines and cur_len + len(ln) + 1 > 3500:
            parts.append(cur_lines)
            cur_lines, cur_len = [], len(head)
        cur_lines.append(ln)
        cur_len += len(ln) + 1
    if cur_lines:
        parts.append(cur_lines)
    ok = True
    for chunk in parts:
        res = send_message(head + "\n\n" + "\n".join(chunk), chat_id=chat_id)
        if not res.get("ok"):
            ok = False
    return ok

def _month_index(db, mk):
    """Партнёры месяца без фрода: {норм.имя: {name, tp, ids}} и {id: акты}.
    id — RT-код или нормализованное имя (так партнёр находится между месяцами,
    даже если имя записано чуть иначе)."""
    entries, counts = {}, {}
    for p in db.get("months", {}).get(mk, {}).get("partners", []):
        name = (p.get("r") or "").strip()
        if not name:
            continue
        nn = norm_name(name)
        rt = (p.get("rt") or "").strip().upper()
        ids = {nn} | ({rt} if rt else set())
        n = p.get("acts", 0) - p.get("fraud", 0)
        e = entries.setdefault(nn, {"name": name, "tp": p.get("t"), "ids": set()})
        e["ids"] |= ids
        if p.get("t"):
            e["tp"] = p.get("t")
        for i in ids:
            counts[i] = counts.get(i, 0) + n
    return entries, counts

def _send_sections(chat_id, head, sections):
    """Одно сообщение: шапка + несколько секций (подзаголовок + список).
    Если не влезает в лимит Telegram, режем и повторяем подзаголовок секции."""
    msgs, cur = [], head
    for sub, lines in sections:
        started = False
        for ln in lines:
            add = ("\n\n" + sub if not started else "") + "\n" + ln
            if cur != head and len(cur) + len(add) > 3500:
                msgs.append(cur)
                cur = head
                add = "\n\n" + sub + "\n" + ln
            cur += add
            started = True
    if cur != head:
        msgs.append(cur)
    ok = True
    for m in msgs:
        res = send_message(m, chat_id=chat_id)
        if not res.get("ok"):
            ok = False
    return ok

def reconcile_partner_trends(db, cur_key, prev_key, preview_chat=None):
    """Недельная часть: «ушли в ноль» и «просели». Считаем без фрода, как и
    «активные 3м+» в дашборде. «Ушёл в ноль» — в прошлом месяце продавал,
    в этом 0 или нет в отчёте (ровно те, кто может выпасть из 3м+).
    «Просел» — прогноз на конец месяца ниже прошлого месяца на 20%+.
    Вызывается по понедельникам (weekly_partner_digest)."""
    from html import escape as _esc
    if not prev_key:
        return
    cur_month = db["months"].get(cur_key, {})
    last_date = cur_month.get("last_date")
    days_passed, days_in_month = days_passed_for_forecast(last_date)

    def forecast_for(acts):
        if days_passed and days_in_month and days_passed > 0:
            return round(acts / days_passed * days_in_month)
        return acts

    ent_prev, cnt_prev = _month_index(db, prev_key)
    ent_cur, cnt_cur = _month_index(db, cur_key)
    m2 = _shift_month(prev_key, -1)
    cnt_prev2 = _month_index(db, m2)[1] if m2 in db["months"] else None  # для разбивки «2 месяца подряд / только прошлый»
    cur_tp = {}
    for e in ent_cur.values():
        for i in e["ids"]:
            cur_tp[i] = e["tp"]

    by_tp = {}
    for e in ent_prev.values():
        n_prev = max((cnt_prev.get(i, 0) for i in e["ids"]), default=0)
        if n_prev <= 0:
            continue
        n_cur = max((cnt_cur.get(i, 0) for i in e["ids"]), default=0)
        tp_name = next((cur_tp[i] for i in e["ids"] if cur_tp.get(i)), None) or e["tp"]
        bucket = by_tp.setdefault(tp_name, {"zero": [], "decline": []})
        if n_cur <= 0:
            n_prev2 = max((cnt_prev2.get(i, 0) for i in e["ids"]), default=0) if cnt_prev2 is not None else None
            bucket["zero"].append((e["name"], n_prev, n_prev2, _phone_line(e["ids"])))
        else:
            fc = forecast_for(n_cur)
            if fc < n_prev:
                pct = round((n_prev - fc) / n_prev * 100)
                if pct >= 20:
                    bucket["decline"].append((e["name"], n_prev, fc, pct, _phone_line(e["ids"])))

    day_txt = ""
    if last_date:
        try:
            day_txt = f", по темпу на {int(last_date.split('-')[2])}-е число"
        except Exception:
            day_txt = ""
    y, mo = (int(x) for x in cur_key.split("-"))
    left = calendar.monthrange(y, mo)[1] - now_msk().day
    L1, L2, Lc = _month_label(prev_key), _month_label(m2), _month_label(cur_key)
    head_zero_plain = ("🔴 <b>Ушли в ноль</b> — в прошлом месяце продавали, в этом пока ни одной активации. "
                       "Чтобы остаться в «активных 3м+», им надо продать в этом месяце:")
    head_zero = (f"🔴 <b>Ушли в ноль</b> — в {L1} продавали, а в этом месяце пока ни одной активации "
                 f"(до конца месяца осталось {left} дн.).")
    sub_both = (f"⚠️ <b>Продавали 2 месяца подряд</b> ({L2} и {L1}) — они уже в «активных 3м+». "
                f"Не продадут в этом месяце — выпадут, надо удержать:")
    sub_only = (f"🆕 <b>Новые и ожившие</b> (продавали только в {L1}) — могут попасть в «активные 3м+» "
                f"(авансом), если продадут в этом месяце:")
    head_decl = f"🟡 <b>Просели</b> — прогноз на месяц ниже прошлого на 20% и больше{day_txt}:"

    stats = {"sent": {}, "skipped": {}}
    for tp_name, bucket in by_tp.items():
        disp = clean_tp_name(tp_name) if tp_name else "без торгового"
        n_zero, n_decl = len(bucket["zero"]), len(bucket["decline"])
        if not (n_zero or n_decl):
            continue
        contact, reason = _tp_contact_info(db, tp_name)
        if preview_chat:
            target, pre = preview_chat, f"👤 <i>для: {_esc(disp)}</i>\n\n"
        elif contact:
            target, pre = contact["id"], ""
        else:
            stats["skipped"][disp] = (reason, n_zero, n_decl)
            continue
        stats["sent"][disp] = (n_zero, n_decl)
        if bucket["zero"]:
            zs = sorted(bucket["zero"], key=lambda x: -x[1])
            if cnt_prev2 is None:
                lines = [f"• {_esc(n)} — было {p1}{ph}" for n, p1, _, ph in zs]
                _send_chunked(target, pre + head_zero_plain, lines)
            else:
                both = [f"• {_esc(n)} — {L2}: {p2}, {L1}: {p1}{ph}" for n, p1, p2, ph in zs if p2 and p2 > 0]
                only = [f"• {_esc(n)} — {L1}: {p1}{ph}" for n, p1, p2, ph in zs if not p2 or p2 <= 0]
                _send_sections(target, pre + head_zero, [(sub_both, both), (sub_only, only)])
        if bucket["decline"]:
            lines = [f"• {_esc(n)} — прогноз {fc} против {prev} (−{pct}%){ph}"
                     for n, prev, fc, pct, ph in sorted(bucket["decline"], key=lambda x: -x[3])]
            _send_chunked(target, pre + head_decl, lines)
    return stats

NEWP_MIN_DAYS = 7    # не трогаем совсем новых — дадим неделю
NEWP_MAX_DAYS = 30   # дольше месяца без продаж — уже не «новый», а мёртвый

def _newp_key(name):
    return norm_name(name).replace("ё", "е")

def reconcile_new_partners(db, preview_chat=None):
    """«Новый партнёр не продал»: привлечён 7–30 дней назад, а активаций (без
    фрода) нет — торговому список: позвони, помоги с первой продажей. Список и
    даты привлечения берём из отчёта привлечения (cohort, поле d). Партнёры
    ищутся по ФИО — как в воронке на дашборде."""
    from html import escape as _esc
    now = now_msk()
    cur_key = f"{now.year}-{now.month:02d}"
    prev_key = _shift_month(cur_key, -1)
    pm = db.get("privl_months", {})
    cohorts = []
    for mk in (prev_key, cur_key):
        cohorts += [c for c in ((pm.get(mk) or {}).get("cohort") or [])]
    stats = {"sent": {}, "skipped": {}, "no_list": not cohorts,
             "no_dates": bool(cohorts) and not any(c.get("d") for c in cohorts)}
    if not cohorts:
        return stats
    sold = set()
    for mk, mo in db.get("months", {}).items():
        if mk < prev_key:
            continue
        for p in mo.get("partners", []):
            if (p.get("acts", 0) - p.get("fraud", 0)) > 0:
                sold.add(_newp_key(p.get("r")))
    by_tp = {}
    for c in cohorts:
        d = c.get("d")
        if not d or not c.get("t"):
            continue
        try:
            age = (now.date() - datetime.strptime(d, "%Y-%m-%d").date()).days
        except Exception:
            continue
        if not (NEWP_MIN_DAYS <= age <= NEWP_MAX_DAYS) or _newp_key(c.get("n")) in sold:
            continue
        if any(ex in c["t"] for ex in EXCLUDED_FROM_REPORT):
            continue
        by_tp.setdefault(c["t"], []).append((age, c.get("n", ""), d))
    head = ("🆕 <b>Новые партнёры без продаж.</b> Привлечены от недели до месяца назад, "
            "а ни одной активации пока нет. Позвони, помоги с первой продажей:")
    for tp, items in by_tp.items():
        disp = clean_tp_name(tp)
        contact, reason = _tp_contact_info(db, tp)
        if preview_chat:
            target, pre = preview_chat, f"👤 <i>для: {_esc(disp)}</i>\n\n"
        elif contact:
            target, pre = contact["id"], ""
        else:
            stats["skipped"][disp] = (reason, len(items))
            continue
        items.sort(key=lambda x: -x[0])
        lines = [f"• {_esc(n)} — привлечён {d[8:10]}.{d[5:7]}, {age} дн. назад" for age, n, d in items]
        _send_chunked(target, pre + head, lines)
        stats["sent"][disp] = len(items)
    return stats

def _new_partners_owner_text(stats, verbose, preview=False):
    """Итог для владельца. verbose=False (понедельничная автосводка) — молчим, если слать нечего."""
    from html import escape as _esc
    if stats.get("no_list"):
        return "🆕 Новые партнёры без продаж: нет списка привлечённых за этот и прошлый месяц. Залей отчёт привлечения." if verbose else None
    if stats.get("no_dates"):
        return "🆕 Новые партнёры без продаж: в списке привлечённых нет дат. Залей отчёт привлечения заново через обновлённый дашборд, и бот начнёт присылать."
    if not stats["sent"] and not stats["skipped"]:
        return "🆕 Новых партнёров без продаж нет 🎉" if verbose else None
    lines = ["👀 <b>Новые без продаж</b> (предпросмотр, торговым ничего не отправлено)" if preview
             else "🆕 <b>Новые партнёры без продаж</b> отправлены торговым:"]
    for name, n in stats["sent"].items():
        lines.append(f"• {_esc(name)}: {n}")
    if stats["skipped"]:
        lines += ["", "⚠️ Не получили (бот не смог написать, передай сам):"]
        for name, (reason, n) in stats["skipped"].items():
            lines.append(f"• {_esc(name)} — {reason} ({n})")
    return "\n".join(lines)

def weekly_partner_digest():
    """Каждый понедельник: «ушли в ноль» + «просели».
    Если отчёт активаций давно не заливали — не шлём (иначе цифры врут) и
    предупреждаем владельца."""
    try:
        db = load_db()
        months = db.get("months", {})
        now = now_msk()
        cur_key = f"{now.year}-{now.month:02d}"
        cur = months.get(cur_key) or {}
        last_date = cur.get("last_date")
        stale = True
        if last_date:
            try:
                stale = (now.date() - datetime.strptime(last_date, "%Y-%m-%d").date()).days > 3
            except Exception:
                stale = True
        if stale:
            shown = last_date or "нет данных за этот месяц"
            send_message(f"⚠️ Недельная сводка по партнёрам не ушла: отчёт активаций давно не обновлялся (последние данные: {shown}). Залей свежий отчёт — сводка придёт в следующий понедельник.", chat_id=OWNER_ID)
            return
        prev_key = _shift_month(cur_key, -1)
        if int(last_date.split("-")[2]) >= 7 and prev_key in months:
            stats = reconcile_partner_trends(db, cur_key, prev_key)
            note = _digest_unreached_text(stats)
            if note:
                send_message(note, chat_id=OWNER_ID)
        try:
            nt = _new_partners_owner_text(reconcile_new_partners(db), False)
            if nt:
                send_message(nt, chat_id=OWNER_ID)
        except Exception as e:
            logging.error(f"new partners digest error: {e}")
        logging.info("Weekly partner digest sent")
    except Exception as e:
        logging.error(f"weekly_partner_digest error: {e}")

def _digest_unreached_text(stats):
    """Кому из торговых сводка не дошла (и почему) — чтобы владелец мог передать сам."""
    from html import escape as _esc
    if not stats or not stats.get("skipped"):
        return None
    lines = ["⚠️ <b>Не получили сводку</b> (бот не смог им написать, передай сам):"]
    for name, (reason, nz, nd) in stats["skipped"].items():
        parts = []
        if nz:
            parts.append(f"🔴 {nz}")
        if nd:
            parts.append(f"🟡 {nd}")
        lines.append(f"• {_esc(name)} — {reason} ({' · '.join(parts)})")
    return "\n".join(lines)

def run_digest_now(owner_chat, preview=False):
    """/digest — сводка «ушли в ноль» и «просели» прямо сейчас, по запросу
    владельца. /digest me — предпросмотр: все сообщения приходят только владельцу,
    торговым ничего не уходит."""
    try:
        db = load_db()
        months = db.get("months", {})
        now = now_msk()
        cur_key = f"{now.year}-{now.month:02d}"
        last_date = (months.get(cur_key) or {}).get("last_date")
        if not last_date:
            send_message("⚠️ Нет данных за этот месяц — залей свежий отчёт активаций и повтори /digest.", chat_id=owner_chat)
            return
        try:
            age = (now.date() - datetime.strptime(last_date, "%Y-%m-%d").date()).days
        except Exception:
            age = 99
        if age > 3:
            send_message(f"⚠️ Отчёт активаций старый (последние данные: {last_date}). Залей свежий и повтори /digest.", chat_id=owner_chat)
            return
        try:
            nstats = reconcile_new_partners(db, preview_chat=owner_chat if preview else None)
            nt = _new_partners_owner_text(nstats, True, preview)
            if nt:
                send_message(nt, chat_id=owner_chat)
        except Exception as e:
            logging.error(f"new partners (manual) error: {e}")
        prev_key = _shift_month(cur_key, -1)
        if prev_key not in months:
            send_message("⚠️ Нет данных за прошлый месяц — сравнивать не с чем.", chat_id=owner_chat)
            return
        day = int(last_date.split("-")[2])
        if day < 7:
            send_message(f"⚠️ В отчёте данные только по {day}-е число. В начале месяца прогноз скачет, сводку не шлю — повтори после 7-го.", chat_id=owner_chat)
            return
        stats = reconcile_partner_trends(db, cur_key, prev_key, preview_chat=owner_chat if preview else None)
        if not stats["sent"] and not stats["skipped"]:
            send_message("Сводка пустая: ушедших в ноль и просевших партнёров нет. 🎉", chat_id=owner_chat)
            return
        head = "👀 <b>Предпросмотр</b> (торговым ничего не отправлено)" if preview else f"✅ <b>Сводка отправлена</b> (данные по {day}-е число)"
        lines = [head, ""]
        for name, (nz, nd) in stats["sent"].items():
            parts = []
            if nz:
                parts.append(f"🔴 {nz}")
            if nd:
                parts.append(f"🟡 {nd}")
            lines.append(f"• {name}: {' · '.join(parts)}")
        send_message("\n".join(lines), chat_id=owner_chat)
        note = _digest_unreached_text(stats)
        if note:
            send_message(note, chat_id=owner_chat)
    except Exception as e:
        logging.error(f"run_digest_now error: {e}")
        send_message("❌ Не получилось собрать сводку, посмотри логи Railway.", chat_id=owner_chat)

def reconcile_partner_quiet(db, cur_key):
    """Алерт «партнёр затих»: у каждого партнёра свой порог — в 3 раза дольше
    его обычного интервала между продажами (по прошлому месяцу), от 3 до 14
    дней. Дни считаем от последней даты в отчёте. Партнёр с < 3 активаций
    в прошлом месяце не проверяется (нет базы). По одной паузе — одно
    сообщение. Срабатывает при заливке отчёта."""
    from html import escape as _esc
    if now_msk().weekday() >= 5:
        return  # выходные — не шлём; уйдёт при следующей заливке в будни
    cur_month = db["months"].get(cur_key, {})
    ref = cur_month.get("last_date")
    if not ref:
        return
    try:
        ref_d = datetime.strptime(ref, "%Y-%m-%d")
    except Exception:
        return
    prev_key = _shift_month(cur_key, -1)
    y, mo = (int(x) for x in prev_key.split("-"))
    prev_days = calendar.monthrange(y, mo)[1]
    state = db.setdefault("partner_quiet_state", {})

    merged = {}
    for mk in (prev_key, cur_key):
        for p in db["months"].get(mk, {}).get("partners", []):
            name = (p.get("r") or "").strip()
            if not name:
                continue
            rt = (p.get("rt") or "").strip().upper()
            key = rt or norm_name(name)
            e = merged.setdefault(key, {"name": name, "tp": p.get("t"), "ld": None, "prev": 0})
            e["name"] = name
            e["tp"] = p.get("t") or e["tp"]
            if p.get("ld") and (not e["ld"] or p["ld"] > e["ld"]):
                e["ld"] = p["ld"]
            if mk == prev_key:
                e["prev"] += p.get("acts", 0) - p.get("fraud", 0)

    by_tp = {}
    for key, e in merged.items():
        if not (e["ld"] and e["tp"] and e["prev"] >= 3):
            continue
        try:
            days = (ref_d - datetime.strptime(e["ld"], "%Y-%m-%d")).days
        except Exception:
            continue
        interval = prev_days / e["prev"]
        threshold = min(max(int(-(-interval * QUIET_MULT // 1)), QUIET_MIN_DAYS), QUIET_MAX_DAYS)
        if not (threshold <= days <= QUIET_GIVEUP_DAYS):
            continue
        skey = f"{key}|{e['ld']}"
        if skey in state:
            continue
        by_tp.setdefault(e["tp"], []).append((days, e["name"], e["ld"], e["prev"], skey, _phone_line({key})))

    head = ("🔕 <b>Партнёры, которые затихли.</b> Это твои действующие партнёры: раньше продавали регулярно, "
            "а сейчас дольше обычного нет активаций. Позвони, узнай, в чём дело:")
    for tp_name, items in by_tp.items():
        contact = _tp_contact_for(db, tp_name)
        if not contact:
            continue
        items.sort(key=lambda x: -x[0])
        lines = [f"• {_esc(n)} — обычно ~{prev} акт./мес, последняя активация {ld[8:10]}.{ld[5:7]}, тишина {d} дн.{ph}"
                 for d, n, ld, prev, _, ph in items]
        if _send_chunked(contact["id"], head, lines):
            for it in items:
                state[it[4]] = True
    save_db(db)

def resolve_and_check_territory(db, tp_name, lat, lon, contact_user_id):
    """Определяет место чек-ина и, если агенту назначена территория,
    проверяет попадание по ЛЮБОМУ из кандидатов названий (район/город/
    округ). Возвращает (display_place, status), где status один из:
    'ok' — всё в порядке или территория не назначена;
    'violation' — реально вне закреплённой территории;
    'unknown' — геокодер не смог определить место даже со второй
    попытки; это СЕРАЯ ЗОНА — не считается ничьей виной, никому не
    прилетает никаких сообщений, дашборд просто покажет точку серым."""
    candidates = reverse_geocode_location(lat, lon, zoom=14)
    is_bare_moscow = len(candidates) == 1 and candidates[0].strip().lower() == "москва"

    display_place = candidates[0] if candidates else None

    if is_bare_moscow:
        # Серая зона: ни разбора, ни уведомлений — ни владельцу, ни агенту.
        # Дашборд отметит эту точку серым, чтобы было видно, что тут просто
        # не хватило данных, а не что-то скрывается.
        return display_place, "unknown"

    assigned = db.get("territories", {}).get(tp_name, [])
    if not candidates or not assigned:
        return display_place, "ok"  # территория не назначена — сверять не с чем, значит всё ок

    candidates_norm = expand_okrug_aliases([c.strip().lower() for c in candidates])
    assigned_norm = expand_okrug_aliases([c.strip().lower() for c in assigned if c.strip()])
    matches = any(
        cn == an or cn in an or an in cn
        for cn in candidates_norm for an in assigned_norm
    )
    if matches:
        return display_place, "ok"

    register_pending_calls(db, {"territory": [tp_name]})
    if contact_user_id:
        combined_text = (
            f"📍 Валера заметил, что ты в районе «{display_place}» — это не твоя закреплённая территория.\n\n"
            f"• Если это разовая ситуация (заезжал по делам, менял точку и т.п.) — "
            f"напиши объяснение прямо сюда, текстом, сейчас же.\n\n"
            f"• Если «{display_place}» на самом деле должна быть твоей постоянной территорией — "
            f"нажми кнопку ниже, чтобы запросить её закрепление у руководителя."
        )
        request_id = uuid.uuid4().hex[:10]
        db.setdefault("territory_requests", {})[request_id] = {
            "tp_name": tp_name, "city": display_place, "status": "pending"
        }
        reply_markup = {"inline_keyboard": [[
            {"text": "📍 Запросить закрепление территории", "callback_data": f"terrreq:{request_id}"}
        ]]}
        send_message(combined_text, chat_id=contact_user_id, reply_markup=reply_markup)
    return display_place, "violation"

def handle_checkin(msg, db):
    """Обрабатывает входящее сообщение с геолокацией от агента.
    Фото теперь обязательно — чек-ин считается завершённым только после
    того, как следом придёт фото (см. handle_checkin_photo)."""
    from_user = msg.get("from", {})
    user_id   = from_user.get("id", "")
    user_name = (from_user.get("first_name", "") + " " + from_user.get("last_name", "")).strip()
    loc       = msg["location"]
    date_key  = today_key()
    now_iso   = now_msk().isoformat()

    # Сначала — уже зарегистрированная явная привязка по user_id (надёжно).
    # Только если агент почему-то ещё не регистрировался — пробуем угадать
    # по имени из Telegram-профиля, как раньше.
    all_tp_names = get_all_tp_names(db)
    matched_key = tp_name_for_user(user_id, db) or match_tp_name(user_name, all_tp_names) or user_name

    point = {"lat": loc["latitude"], "lon": loc["longitude"], "ts": now_iso, "photo_file_id": None}

    # Проверяем территорию — не бросает исключение наружу, если геокодер недоступен
    city, territory_status = resolve_and_check_territory(db, matched_key, loc["latitude"], loc["longitude"], user_id)
    point["resolved_city"] = city
    point["territory_status"] = territory_status  # "ok" | "violation" | "unknown"
    point["outside_territory"] = (territory_status == "violation")  # для обратной совместимости с дашбордом

    day_points = db.setdefault("checkins", {}).setdefault(date_key, {})
    day_points.setdefault(matched_key, []).append(point)
    point_idx = len(day_points[matched_key]) - 1

    # Ждём фото следующим сообщением — чек-ин пока не считается отвеченным.
    # Очередь (список), а не одна запись — если агент отметится второй раз
    # до того, как пришлёт фото за первый, обе отметки не потеряются.
    # Заодно чистим записи не за сегодня — застрявший мусор из старых
    # версий кода не должен накапливаться и мешать сегодняшним чек-инам.
    awaiting_all = db.setdefault("awaiting_photo", {})
    prev_raw = awaiting_all.get(str(user_id)) or []
    if isinstance(prev_raw, dict):
        prev_raw = [prev_raw]  # старый формат до обновления — подстраховка
    user_queue = [item for item in prev_raw if item.get("date") == date_key]
    user_queue.append({"date": date_key, "name": matched_key, "idx": point_idx})
    awaiting_all[str(user_id)] = user_queue

    save_db(db)
    send_message(
        "📍 Локация принята! Теперь пришли, пожалуйста, фото с этой точки 📷 — без него чек-ин не считается выполненным.",
        chat_id=user_id,
        reply_markup={"remove_keyboard": True}
    )
    logging.info(f"Checkin location saved for {matched_key}, ждём фото")

def handle_checkin_photo(msg, db):
    """Обрабатывает фото, присланное следом за геолокацией — довершает чек-ин.
    Берём только записи ЗА СЕГОДНЯ — если в очереди случайно застряла
    старая запись с прошлых дней (например, из-за ошибки в старой версии
    кода), она молча отбрасывается, а не перехватывает свежее фото."""
    from_user = msg.get("from", {})
    user_id = str(from_user.get("id", ""))
    awaiting = db.get("awaiting_photo", {})
    raw_queue = awaiting.get(user_id) or []
    if isinstance(raw_queue, dict):
        raw_queue = [raw_queue]  # старый формат до обновления (одна запись, не список) — подстраховка

    today = today_key()
    queue = [item for item in raw_queue if item.get("date") == today]
    stale_count = len(raw_queue) - len(queue)
    if stale_count:
        logging.info(f"handle_checkin_photo: отброшено {stale_count} устаревших записей ожидания для {user_id}")

    if not queue:
        if user_id in awaiting:
            del awaiting[user_id]  # чистим и устаревшие, раз уж дошли до сюда
        send_message(
            "📷 Фото получил, но сейчас не жду его от тебя — сначала нажми кнопку локации, если это был чек-ин.",
            chat_id=int(user_id) if user_id.isdigit() else user_id
        )
        return

    photo_sizes = msg.get("photo", [])
    if not photo_sizes:
        return
    file_id = photo_sizes[-1]["file_id"]  # последний элемент — самое большое разрешение

    pending_info = queue.pop(0)  # самая ранняя СЕГОДНЯШНЯЯ ожидающая отметка
    if queue:
        awaiting[user_id] = queue  # оставшиеся сегодняшние — обратно в очередь
    else:
        del awaiting[user_id]  # всё разобрано (устаревшие уже отброшены выше)

    date_key = pending_info["date"]
    name     = pending_info["name"]
    idx      = pending_info["idx"]

    try:
        db["checkins"][date_key][name][idx]["photo_file_id"] = file_id
    except (KeyError, IndexError):
        logging.error(f"handle_checkin_photo: не нашёл точку для {name}/{date_key}/{idx}")
        return

    # Только теперь, с фото, чек-ин считается выполненным
    reqs = db.get("checkin_requests", {}).get(date_key, {})
    if name in reqs:
        reqs[name]["responded"] = True

    save_db(db)
    send_message(
        "✅ Фото принято, чек-ин засчитан!",
        chat_id=int(user_id) if user_id.isdigit() else user_id,
        reply_markup={"remove_keyboard": True}
    )
    logging.info(f"Checkin photo saved for {name}")

def send_daily_checkin_summary():
    """Раз в день (после последнего времени чек-ина) — свод владельцу:
    кто сколько отметок с фото реально прошёл за сегодня, из скольких
    ожидалось. Сортировка — сначала худшие, чтобы сразу бросались в глаза."""
    try:
        db = load_db()
        date_key = today_key()
        contacts = db.get("tp_contacts", {})
        if not contacts:
            return  # некому докладывать — никто ещё не зарегистрирован

        checkins = db.get("checkins", {}).get(date_key, {})
        expected = len([h for h in CHECKIN_HOURS.split(",") if h.strip()]) or 1

        rows = []
        for tp_name in contacts.keys():
            points = checkins.get(tp_name, [])
            done = sum(1 for p in points if p.get("photo_file_id"))
            on_vac = is_on_vacation(db, tp_name, date_key)
            rows.append((tp_name, done, on_vac))
        rows.sort(key=lambda x: (x[2], x[1]))  # отпускники в конец, потом худшие сверху

        lines = [f"<b>📋 Итоги чек-инов за {date_key}</b>", ""]
        for tp_name, done, on_vac in rows:
            if on_vac:
                lines.append(f"🏖️ {clean_tp_name(tp_name)}: в отпуске")
                continue
            icon = "✅" if done >= expected else ("⚠️" if done > 0 else "❌")
            lines.append(f"{icon} {clean_tp_name(tp_name)}: {done}/{expected}")

        send_message("\n".join(lines), chat_id=OWNER_ID)
        logging.info(f"Daily checkin summary sent for {date_key}")
    except Exception as e:
        logging.error(f"send_daily_checkin_summary error: {e}")

def check_missed_checkins():
    """Раз в N минут смотрит, кто не ответил на сегодняшний запрос
    геолокации дольше CHECKIN_TIMEOUT_MIN, и один раз уведомляет владельца.
    Отдельно отмечает тех, кто прислал локацию, но забыл фото."""
    try:
        db = load_db()
        date_key = today_key()
        reqs = db.get("checkin_requests", {}).get(date_key, {})
        if not reqs:
            return
        now = now_msk()
        changed = False
        missed_none  = []  # вообще не ответили
        missed_photo = []  # локация есть, фото нет
        awaiting = db.get("awaiting_photo", {})
        names_awaiting_photo = {
            item["name"]
            for queue in awaiting.values()
            for item in (queue if isinstance(queue, list) else [queue])
            if item.get("date") == date_key
        }

        for tp_name, info in reqs.items():
            if info.get("responded") or info.get("missed_notified"):
                continue
            try:
                sent_at = datetime.fromisoformat(info["sent_at"])
            except Exception:
                continue
            if now - sent_at < timedelta(minutes=CHECKIN_TIMEOUT_MIN):
                continue
            display = clean_tp_name(tp_name)
            if tp_name in names_awaiting_photo:
                missed_photo.append(display)
            else:
                missed_none.append(display)
            info["missed_notified"] = True
            changed = True

        if missed_none or missed_photo:
            lines = ["⏰ <b>Не отметились по геолокации:</b>", ""]
            if missed_none:
                lines += [f"👤 {name}" for name in missed_none]
            if missed_photo:
                lines += ["", "📷 <i>Прислали локацию, но не прислали фото:</i>"]
                lines += [f"👤 {name}" for name in missed_photo]
            send_message("\n".join(lines), chat_id=OWNER_ID)
        if changed:
            save_db(db)
    except Exception as e:
        logging.error(f"check_missed_checkins error: {e}")

# ── АВТОРАЗДАЧА СПЯЩИХ ПАРТНЁРОВ (/batch) ─────────────────────
# Временная функция. Выключается переменной BATCH_ENABLED=0 в Railway —
# тогда /batch и заливка списка перестают работать, всё остальное (в т.ч.
# уже выданные партнёры, статусы, напоминания) продолжает жить как раньше.
# Список спящих (с телефонами) лежит в ОТДЕЛЬНОМ файле на Volume — его можно
# удалить, ничего не ломая. На GitHub этот файл заливать нельзя (репозиторий
# публичный): владелец присылает его боту в Telegram.

BATCH_ENABLED = os.environ.get("BATCH_ENABLED", "1") != "0"
BATCH_DEFAULT_SIZE = int(os.environ.get("BATCH_SIZE", "50"))
SLEEPING_FILE = DATA_DIR / "sleeping_list.json"

def load_sleeping_items():
    try:
        if SLEEPING_FILE.exists():
            data = json.loads(SLEEPING_FILE.read_text())
            return data.get("items", []) if isinstance(data, dict) else []
    except Exception as e:
        logging.error(f"load_sleeping_items error: {e}")
    return []

def handle_sleeping_upload(msg, user_id):
    """Владелец прислал боту файл sleeping_list.json — заменяем очередь спящих.
    Уже выданные партнёры не потеряются и не задвоятся: при раздаче бот
    пропускает тех, у кого RT-код уже есть в реактивации."""
    if not BATCH_ENABLED:
        send_message("Автораздача отключена (BATCH_ENABLED=0 в Railway).", chat_id=user_id)
        return
    doc = msg.get("document", {}) or {}
    name = (doc.get("file_name") or "").lower()
    if not name.endswith(".json"):
        send_message("Жду файл <b>sleeping_list.json</b> — этот не подходит.", chat_id=user_id)
        return
    if doc.get("file_size", 0) > 15_000_000:
        send_message("Файл слишком большой (лимит 15 МБ).", chat_id=user_id)
        return
    try:
        info = requests.get(
            f"https://api.telegram.org/bot{BOT_TOKEN}/getFile",
            params={"file_id": doc["file_id"]}, timeout=15
        ).json()
        if not info.get("ok"):
            send_message("Не смог получить файл от Telegram, пришли ещё раз.", chat_id=user_id)
            return
        raw = requests.get(
            f"https://api.telegram.org/file/bot{BOT_TOKEN}/{info['result']['file_path']}", timeout=60
        ).content
        data = json.loads(raw.decode("utf-8"))
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list) or not items:
            send_message("В файле нет списка партнёров — проверь, что это sleeping_list.json.", chat_id=user_id)
            return
        clean = []
        for it in items:
            if isinstance(it, dict) and it.get("r") and it.get("n"):
                it["r"] = str(it["r"]).strip().upper()
                clean.append(it)
        if not clean:
            send_message("Не нашёл ни одного партнёра с RT-кодом и ФИО.", chat_id=user_id)
            return
        SLEEPING_FILE.write_text(json.dumps({"uploaded_at": now_msk().isoformat(), "items": clean}, ensure_ascii=False))
        db = load_db()
        queue = batch_queue(db, clean)
        no_phone = sum(1 for it in clean if not it.get("ph"))
        note = f"\n⚠️ Без телефона: {no_phone}." if no_phone else ""
        send_message(
            f"✅ Список загружен: {len(clean)} партнёров, из них ещё не выдано {len(queue)}.{note}\n"
            f"Раздать на сегодня: /batch (или /batch 30 — другое количество).",
            chat_id=user_id
        )
    except Exception as e:
        logging.error(f"handle_sleeping_upload error: {e}")
        send_message("Не получилось разобрать файл. Пришли sleeping_list.json ещё раз.", chat_id=user_id)

def batch_queue(db, items):
    """Очередь: все, кого ещё не выдавали (по RT-коду, любой статус в
    реактивации), по приоритету от большего к меньшему."""
    used = {str(r.get("rt_code", "")).strip().upper() for r in db.get("reactivation", {}).values() if r.get("rt_code")}
    queue = [it for it in items if it["r"] not in used]
    queue.sort(key=lambda x: -(x.get("p") or 0))
    return queue

def _surname(name):
    parts = clean_tp_name(name or "").split()
    return parts[0].lower() if parts else ""

def batch_active_contacts(db):
    """Зарегистрированные в боте торговые, кроме уволенных. Второй список —
    те из них, кто сейчас в отпуске (им ничего не выдаём)."""
    inactive = set(db.get("inactive_tp", []))
    active, on_vac = {}, {}
    for name, c in db.get("tp_contacts", {}).items():
        if not c.get("id") or name in inactive:
            continue
        (on_vac if is_on_vacation(db, name) else active)[name] = c
    return active, on_vac

def batch_select(db, queue, n, office_names):
    """Раздаём первых n из очереди — ТОЛЬКО тем, кто сегодня в офисе
    (в полях обзванивать некогда, им ничего не шлём).
    • Подканал МСК и аплайн = действующий торговый (по фамилии) → ему лично,
      но только если он сегодня в офисе. Если не в офисе или в отпуске —
      партнёр остаётся в очереди до следующего раза.
    • Всё остальное (Дилерский, Маркетинг, Сим-мастер, МСК с уволенным
      аплайном) → общий пул, поровну между теми, кто сегодня в офисе."""
    active, on_vac = batch_active_contacts(db)
    by_surname = {_surname(nm): nm for nm in active if _surname(nm)}
    vac_surnames = {_surname(nm) for nm in on_vac if _surname(nm)}
    office = [nm for nm in office_names if nm in active]

    assigned, rr, total = {}, 0, 0
    skipped_vac = skipped_away = 0
    for it in queue:
        if total >= n:
            break
        tp = None
        if "МСК" in (it.get("s") or ""):
            sn = _surname(it.get("u"))
            if sn in by_surname:
                if by_surname[sn] in office:
                    tp = by_surname[sn]
                else:
                    skipped_away += 1  # его торговый сегодня не в офисе — ждёт в очереди
                    continue
            elif sn in vac_surnames:
                skipped_vac += 1
                continue
        if tp is None:
            if not office:
                break
            tp = office[rr % len(office)]
            rr += 1
        assigned.setdefault(tp, []).append(it)
        total += 1
    return assigned, skipped_vac, skipped_away, total

def batch_card_text(it):
    """Карточка в том же виде, как владелец вставляет вручную:
    ФИО / телефон / RT, ниже — подробности."""
    ph = it.get("ph") or ""
    lines = [it["n"], f"{ph} / {it['r']}" if ph else it["r"]]
    details = []
    if it.get("o"):
        details.append(f"Оператор: {it['o']}")
    if it.get("d"):
        details.append(f"последняя активация {it['d']}")
    if details:
        lines.append(" · ".join(details))
    extra = []
    if it.get("t"):
        extra.append(f"раньше ~{round(float(it['t']))} акт./мес")
    if it.get("k"):
        extra.append(f"ср. чек {it['k']} ₽")
    if extra:
        lines.append(" · ".join(extra))
    return "\n".join(lines)

def _with_territory(req_id, req, rows):
    """Для партнёров из авторазадачи добавляем кнопку «Не моя территория»."""
    if req.get("source") == "batch":
        rows = list(rows) + [[{"text": "↩️ Не моя территория", "callback_data": f"reactterr:{req_id}"}]]
    return rows

def batch_card_markup(req_id, req):
    return {"inline_keyboard": _with_territory(req_id, req, [[
        {"text": "✅ Договорился", "callback_data": f"react:{req_id}:agree"},
        {"text": "❌ Отказ", "callback_data": f"react:{req_id}:decline"},
    ], [
        {"text": "⏳ Ещё в работе", "callback_data": f"react:{req_id}:progress"},
        {"text": "📵 Не дозвонился", "callback_data": f"react:{req_id}:no_answer"},
    ]])}

def batch_create_records(db, assigned):
    """Создаём записи реактивации — такие же, как при ручной выдаче через
    /reactivate, поэтому кнопки, напоминания, «Закрепить» и вкладка
    «Реактивация» в дашборде работают без изменений."""
    now_iso = now_msk().isoformat()
    react = db.setdefault("reactivation", {})
    cards = {}  # {tp_name: [(req_id, full_text), ...]}
    for tp, its in assigned.items():
        for it in its:
            req_id = uuid.uuid4().hex[:10]
            full = batch_card_text(it)
            react[req_id] = {
                "partner": it["n"],
                "partner_full": full,
                "phone": "".join(ch for ch in (it.get("ph") or "") if ch.isdigit()),
                "rt_code": it["r"],
                "tp": tp,
                "status": "pending_tp",
                "assigned_at": now_iso,
                "closed_at": None,
                "revived": False,
                "notified_status": "none",
                "last_touched_at": now_iso,
                "reminded": False,
                "source": "batch",
                "held_by": [tp],
            }
            cards.setdefault(tp, []).append((req_id, full, dict(react[req_id])))
    return cards

def _send_batch_cards(cards, chat_ids):
    """Шлём карточки в отдельном потоке и с паузами — 50 сообщений подряд
    упираются в лимиты Telegram, а вебхук не должен висеть десятки секунд."""
    from html import escape as _esc
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    for tp, items in cards.items():
        chat_id = chat_ids.get(tp)
        if not chat_id:
            continue
        try:
            send_message(
                f"📋 Валера раздаёт обзвон: сегодня тебе <b>{len(items)}</b> партнёров. "
                f"Карточки ниже — отмечай результат кнопками. "
                f"Если партнёр не с твоей территории — кнопка «Не моя территория», передашь коллеге.",
                chat_id=chat_id
            )
        except Exception as e:
            logging.error(f"_send_batch_cards header error: {e}")
        for req_id, full, req in items:
            payload = {
                "chat_id": chat_id,
                "text": f"🎯 На отработку:\n<b>{_esc(full)}</b>",
                "parse_mode": "HTML",
                "reply_markup": batch_card_markup(req_id, req),
            }
            try:
                res = requests.post(url, json=payload, timeout=10).json()
                if not res.get("ok"):
                    logging.error(f"_send_batch_cards: Telegram отклонил карточку {req_id}: {res}")
            except Exception as e:
                logging.error(f"_send_batch_cards error: {e}")
            time.sleep(0.4)

def start_batch_flow(chat_id, db, n):
    """/batch [N] — спрашиваем владельца, кто сегодня в офисе (общий пул
    уйдёт им), потом раздаём."""
    if not BATCH_ENABLED:
        send_message("Автораздача отключена (BATCH_ENABLED=0 в Railway).", chat_id=chat_id)
        return
    items = load_sleeping_items()
    if not items:
        send_message("Список спящих ещё не загружен. Пришли мне файл <b>sleeping_list.json</b> одним сообщением.", chat_id=chat_id)
        return
    queue = batch_queue(db, items)
    if not queue:
        send_message("Очередь пуста — всех из списка уже выдавали. 🎉", chat_id=chat_id)
        return
    active, on_vac = batch_active_contacts(db)
    if not active:
        send_message("Ни один торговый не зарегистрирован в боте (нужен /start у каждого).", chat_id=chat_id)
        return
    code_map = db.setdefault("tp_name_codes", {})
    for name in active:
        code_map[tp_name_code(name)] = name
    db["admin_state"] = {"action": "batch_office", "n": n, "office": []}
    save_db(db)
    send_message(
        f"📋 Раздаём <b>{n}</b> (в очереди {len(queue)}).\n\n"
        f"Кто сегодня в офисе? Карточки уйдут только им: поровну общий пул, "
        f"а «свои» партнёры — их аплайнам, если те в офисе. "
        f"Кто в полях — тому ничего не шлю, его партнёры подождут в очереди.",
        chat_id=chat_id,
        reply_markup={"inline_keyboard": batch_office_buttons(list(active.keys()), [])}
    )

def batch_office_buttons(names, chosen_codes):
    rows = []
    for name in names:
        code = tp_name_code(name)
        mark = "✅ " if code in chosen_codes else ""
        rows.append([{"text": mark + clean_tp_name(name), "callback_data": f"batchoff:{code}"}])
    rows.append([{"text": "▶️ Раздать", "callback_data": "batchgo"}])
    return rows

def handle_batch_office_toggle_callback(callback_query):
    cq_id = callback_query.get("id", "")
    user_id = (callback_query.get("from", {}) or {}).get("id", "")
    if str(user_id) != str(OWNER_ID):
        answer_callback_query(cq_id, "Только руководитель может это делать")
        return
    code = callback_query.get("data", "")[len("batchoff:"):]
    db = load_db()
    state = db.get("admin_state", {})
    if state.get("action") != "batch_office":
        answer_callback_query(cq_id, "Раздача устарела, напиши /batch заново")
        return
    chosen = state.setdefault("office", [])
    if code in chosen:
        chosen.remove(code)
    else:
        chosen.append(code)
    save_db(db)
    answer_callback_query(cq_id)
    message = callback_query.get("message", {}) or {}
    chat_id = (message.get("chat", {}) or {}).get("id")
    msg_id = message.get("message_id")
    if chat_id and msg_id:
        active, _ = batch_active_contacts(db)
        set_inline_keyboard(chat_id, msg_id, batch_office_buttons(list(active.keys()), chosen))

def handle_batch_go_callback(callback_query):
    cq_id = callback_query.get("id", "")
    user_id = (callback_query.get("from", {}) or {}).get("id", "")
    if str(user_id) != str(OWNER_ID):
        answer_callback_query(cq_id, "Только руководитель может это делать")
        return
    db = load_db()
    state = db.get("admin_state", {})
    message = callback_query.get("message", {}) or {}
    chat_id = (message.get("chat", {}) or {}).get("id")
    msg_id = message.get("message_id")
    if state.get("action") != "batch_office":
        answer_callback_query(cq_id, "Уже раздано или устарело")
        if chat_id and msg_id:
            clear_inline_keyboard(chat_id, msg_id)
        return
    n = int(state.get("n") or BATCH_DEFAULT_SIZE)
    code_map = db.get("tp_name_codes", {})
    office_names = [code_map[c] for c in state.get("office", []) if c in code_map]
    if not office_names:
        answer_callback_query(cq_id, "Отметь хотя бы одного, кто в офисе")
        return  # состояние не сбрасываем — можно выбрать и нажать «Раздать» ещё раз
    db["admin_state"] = {}  # сразу сбрасываем — повторное нажатие не раздаст второй раз
    save_db(db)
    answer_callback_query(cq_id, "Раздаю!")
    if chat_id and msg_id:
        clear_inline_keyboard(chat_id, msg_id)

    queue = batch_queue(db, load_sleeping_items())
    assigned, skipped_vac, skipped_away, total = batch_select(db, queue, n, office_names)
    if not total:
        send_message("Раздавать нечего: для тех, кто в офисе, подходящих партнёров не нашлось.", chat_id=user_id)
        return
    cards = batch_create_records(db, assigned)
    save_db(db)

    active, _ = batch_active_contacts(db)
    chat_ids = {tp: active[tp]["id"] for tp in cards if tp in active}
    threading.Thread(target=_send_batch_cards, args=(cards, chat_ids), daemon=True).start()

    lines = [f"✅ Раздал <b>{total}</b>:"]
    for tp, its in sorted(cards.items(), key=lambda x: -len(x[1])):
        lines.append(f"• {clean_tp_name(tp)}: {len(its)}")
    lines.append(f"\nОсталось в очереди: {len(queue) - total}")
    if skipped_vac:
        lines.append(f"Пропущено (аплайн в отпуске): {skipped_vac}")
    if skipped_away:
        lines.append(f"Пропущено (аплайн сегодня не в офисе): {skipped_away}, они ждут в очереди")
    send_message("\n".join(lines), chat_id=user_id)

# ── «НЕ МОЯ ТЕРРИТОРИЯ»: торговый сам передаёт партнёра коллеге ──

def handle_territory_start_callback(callback_query):
    """Торговый нажал «Не моя территория» — показываем коллег кнопками.
    Тех, кто уже держал этого партнёра, не предлагаем (чтобы не гонять
    его по кругу)."""
    from html import escape as _esc
    cq_id = callback_query.get("id", "")
    user_id = (callback_query.get("from", {}) or {}).get("id", "")
    req_id = callback_query.get("data", "")[len("reactterr:"):]
    db = load_db()
    req = db.get("reactivation", {}).get(req_id)
    if not req:
        answer_callback_query(cq_id, "Запись не найдена (возможно, устарела)")
        return
    if req.get("status") not in ("pending_tp", "in_progress", "no_answer"):
        answer_callback_query(cq_id, "Решение уже зафиксировано, передать нельзя")
        return
    contact = db.get("tp_contacts", {}).get(req["tp"])
    if not contact or str(contact.get("id")) != str(user_id):
        answer_callback_query(cq_id, "Это не твой партнёр")
        return
    held = set(req.get("held_by") or []) | {req["tp"]}
    active, _ = batch_active_contacts(db)
    options = [nm for nm in active if nm not in held]
    if not options:
        answer_callback_query(cq_id, "Передать некому")
        return
    message = callback_query.get("message", {}) or {}
    req["terr_card"] = {"chat": (message.get("chat", {}) or {}).get("id"), "msg": message.get("message_id")}
    code_map = db.setdefault("tp_name_codes", {})
    rows = []
    for nm in options:
        code_map[tp_name_code(nm)] = nm
        rows.append([{"text": clean_tp_name(nm), "callback_data": f"reactterrto:{req_id}:{tp_name_code(nm)}"}])
    rows.append([{"text": "✖ Отмена", "callback_data": "reactterrx"}])
    save_db(db)
    answer_callback_query(cq_id)
    send_message(f"↩️ Кому передать партнёра?\n<b>{_esc(req['partner'])}</b>", chat_id=user_id,
                 reply_markup={"inline_keyboard": rows})

def handle_territory_cancel_callback(callback_query):
    cq_id = callback_query.get("id", "")
    answer_callback_query(cq_id, "Ок, партнёр остался у тебя")
    message = callback_query.get("message", {}) or {}
    chat_id = (message.get("chat", {}) or {}).get("id")
    msg_id = message.get("message_id")
    if chat_id and msg_id:
        clear_inline_keyboard(chat_id, msg_id)

def handle_territory_pick_callback(callback_query):
    """Торговый выбрал коллегу: партнёр переезжает к нему (статус «без
    ответа», напоминания с нуля), у старого карточка гаснет, владельцу
    приходит отбивка «кто кому передал» с кнопкой «Перекрепить»."""
    from html import escape as _esc
    cq_id = callback_query.get("id", "")
    user_id = (callback_query.get("from", {}) or {}).get("id", "")
    rest = callback_query.get("data", "")[len("reactterrto:"):]
    parts = rest.split(":", 1)
    if len(parts) != 2:
        return
    req_id, code = parts
    db = load_db()
    req = db.get("reactivation", {}).get(req_id)
    message = callback_query.get("message", {}) or {}
    list_chat = (message.get("chat", {}) or {}).get("id")
    list_msg = message.get("message_id")
    if list_chat and list_msg:
        clear_inline_keyboard(list_chat, list_msg)  # список убираем сразу — двойной тап не передаст дважды
    if not req or req.get("status") not in ("pending_tp", "in_progress", "no_answer"):
        answer_callback_query(cq_id, "Уже передано или решение зафиксировано")
        return
    old_tp = req["tp"]
    old_contact = db.get("tp_contacts", {}).get(old_tp)
    if not old_contact or str(old_contact.get("id")) != str(user_id):
        answer_callback_query(cq_id, "Это не твой партнёр")
        return
    new_tp = db.get("tp_name_codes", {}).get(code)
    active, _ = batch_active_contacts(db)
    held = set(req.get("held_by") or []) | {old_tp}
    if not new_tp or new_tp not in active or new_tp in held:
        answer_callback_query(cq_id, "Этому торговому передать нельзя")
        return

    now_iso = now_msk().isoformat()
    req.setdefault("held_by", [old_tp])
    req["held_by"].append(new_tp)
    req["tp"] = new_tp
    req["status"] = "pending_tp"
    req["assigned_at"] = now_iso
    req["last_touched_at"] = now_iso
    req["reminded"] = False
    old_card = req.pop("terr_card", None)
    save_db(db)
    answer_callback_query(cq_id, f"Передал: {clean_tp_name(new_tp)}")

    if old_card and old_card.get("chat") and old_card.get("msg"):
        clear_inline_keyboard(old_card["chat"], old_card["msg"])
    send_message(f"✅ Передал партнёра {clean_tp_name(new_tp)}:\n{req['partner']}", chat_id=user_id)

    full = req.get("partner_full", req["partner"])
    try:
        requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json={
            "chat_id": active[new_tp]["id"],
            "text": f"↪️ {_esc(clean_tp_name(old_tp))} передал тебе партнёра (не его территория):\n<b>{_esc(full)}</b>\n\nПрозвони и отметь результат:",
            "parse_mode": "HTML",
            "reply_markup": batch_card_markup(req_id, req),
        }, timeout=10)
    except Exception as e:
        logging.error(f"handle_territory_pick_callback notify new tp error: {e}")

    try:
        requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json={
            "chat_id": OWNER_ID,
            "text": f"↪️ <b>{_esc(clean_tp_name(old_tp))}</b> передал партнёра → <b>{_esc(clean_tp_name(new_tp))}</b> (не его территория):\n{_esc(full)}",
            "parse_mode": "HTML",
            "reply_markup": {"inline_keyboard": [[
                {"text": "🔁 Перекрепить на другого", "callback_data": f"reactreassign:{req_id}"}
            ]]}
        }, timeout=10)
    except Exception as e:
        logging.error(f"handle_territory_pick_callback notify owner error: {e}")

# ── ВСЁ ЧТО БЫЛО В ТВОЁМ ФАЙЛЕ ──────────────────────────────

def set_inline_keyboard(chat_id, message_id, buttons):
    """Меняет кнопки у уже отправленного сообщения. buttons — список
    рядов кнопок (как в reply_markup.inline_keyboard), пустой список [[]]
    или [] полностью убирает клавиатуру."""
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageReplyMarkup"
    try:
        requests.post(url, json={
            "chat_id": chat_id, "message_id": message_id,
            "reply_markup": {"inline_keyboard": buttons}
        }, timeout=10)
    except Exception as e:
        logging.error(f"set_inline_keyboard error: {e}")

def clear_inline_keyboard(chat_id, message_id):
    """Убирает кнопки у уже отправленного сообщения — используем, когда
    решение по партнёру стало финальным (договорился/отказ), чтобы
    торговый не мог поменять выбор повторным нажатием."""
    set_inline_keyboard(chat_id, message_id, [])

def send_message(text, parse_mode="HTML", chat_id=None, reply_markup=None):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": chat_id or CHAT_ID,
        "text": text,
        "parse_mode": parse_mode,
        "disable_web_page_preview": False
    }
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    # Telegram иногда рвёт соединение (Connection reset by peer) или просит
    # подождать (429). Пробуем до 3 раз и НЕ роняем вызывающий код: при сбое
    # возвращаем {"ok": False}, чтобы остальные сообщения всё равно ушли.
    last_err = None
    for attempt in range(3):
        try:
            r = requests.post(url, json=payload, timeout=10)
            res = r.json()
            if res.get("error_code") == 429:
                time.sleep(min((res.get("parameters") or {}).get("retry_after", 2), 10))
                continue
            return res
        except Exception as e:
            last_err = e
            logging.warning(f"send_message попытка {attempt+1}/3 не удалась: {e}")
            time.sleep(1 + attempt)
    logging.error(f"send_message: не отправлено после 3 попыток: {last_err}")
    return {"ok": False, "description": str(last_err)}

def grade_emoji(grade):
    return {"S": "🏆", "A": "🔥", "B": "👍", "C": "⚠️"}.get(grade, "")

def fraud_warning(fraud_pct):
    if fraud_pct > 30: return "🚨🚨 КРИТИЧНО"
    if fraud_pct > 15: return "🚨 Высокий"
    if fraud_pct > 5:  return "⚠️ Есть"
    return None

def get_praise(rank, grade, name):
    first_name = name.split()[0]
    if rank == 1:
        phrases = [
            f"🏆 {first_name} снова №1 — машина продаж!",
            f"🚀 {first_name} рвёт всех — абсолютный топ месяца!",
            f"💎 {first_name} на вершине — держи темп, чемпион!",
            f"👑 {first_name} — король месяца! Так держать!",
            f"⚡ {first_name} впереди всех — Фёдор аплодирует!"
        ]
    elif rank == 2:
        phrases = [
            f"🥈 {first_name} — крепкий второй! До первого рукой подать 💪",
            f"🥈 {first_name} дышит в спину лидеру — так держать!",
            f"🥈 {first_name} — второй, но с амбициями на первое место! 🔥"
        ]
    elif rank == 3:
        phrases = [
            f"🥉 {first_name} — бронза! В тройке лучших — уже круто 👏",
            f"🥉 {first_name} в топ-3 — отличный результат!",
            f"🥉 {first_name} в тройке! Ещё чуть-чуть — и выше! 🚀"
        ]
    elif grade == "A":
        phrases = [f"🔥 {first_name} — огонь месяца! Растёшь!",
                   f"💪 {first_name} в отличной форме — так держать!",
                   f"📈 {first_name} показывает уверенный результат!"]
    else:
        return None
    return random.choice(phrases)

def build_insights(data):
    d = data["current"]
    prev = data.get("prev")
    insights = []
    if prev:
        forecast = d.get("forecast")
        prev_total = prev.get("total", 0)
        if forecast and prev_total:
            # Сравниваем прогноз на месяц с прошлым месяцем — не сырой факт
            # на сегодня (что всегда выглядит как обвал в начале месяца).
            diff = forecast - prev_total
            diff_pct = round(diff / prev_total * 100)
            if diff < 0:
                insights.append(f"📉 По прогнозу активации упадут на {abs(diff)} ({abs(diff_pct)}%) к прошлому месяцу — нужен разбор причин")
            elif diff > 0:
                insights.append(f"📈 По прогнозу активации вырастут на {diff} (+{diff_pct}%) к прошлому месяцу — команда прибавляет!")
        elif prev_total:
            # Нет данных для прогноза (нет last_date) — сравниваем как есть, редкий случай
            diff = d.get("total", 0) - prev_total
            diff_pct = round(diff / prev_total * 100)
            if diff < 0:
                insights.append(f"📉 Активации упали на {abs(diff)} ({abs(diff_pct)}%) — нужен разбор причин")
            elif diff > 0:
                insights.append(f"📈 Активации выросли на {diff} (+{diff_pct}%) — команда прибавила!")
        fraud_now  = d.get("fraud_pct", 0)
        fraud_prev = prev.get("fraud_pct", 0)
        if fraud_now > fraud_prev + 5:
            insights.append(f"⚠️ Фрод вырос с {fraud_prev}% до {fraud_now}% — срочно разобраться!")
        elif fraud_now < fraud_prev - 3:
            insights.append(f"✅ Фрод снизился с {fraud_prev}% до {fraud_now}% — хорошая работа!")
    tp_list = d.get("tp", [])
    if tp_list:
        top = tp_list[0]
        top_name  = top["name"].split("(")[0].strip().split()[0]
        top_share = round(top["acts"] / d.get("total", 1) * 100)
        if top_share > 40:
            insights.append(f"⚡ {top_name} даёт {top_share}% всех активаций — высокая зависимость от одного ТП")
    return insights

def build_report(data, month_label, is_final=False):
    d       = data["current"]
    prev    = data.get("prev")
    tp_list = d.get("tp", [])
    now     = now_msk().strftime("%d.%m.%Y %H:%M")

    header_emoji = "🏁" if is_final else "📊"
    header_word  = "ИТОГИ" if is_final else "Отчёт за"
    lines = [
        f"<b>{header_emoji} АС — {header_word} {month_label}</b>",
        f"<i>Обновлено: {now}</i>", "",
    ]

    total     = d.get("total", 0)
    ap        = d.get("ap", 0)
    p3        = d.get("p3", 0)
    p10       = d.get("p10", 0)
    fraud     = d.get("fraud", 0)
    fraud_pct = d.get("fraud_pct", 0)
    forecast  = d.get("forecast")
    last_date = d.get("last_date", "")

    trend = ""
    if prev:
        diff  = total - prev.get("total", 0)
        trend = f" {'📈 +' if diff >= 0 else '📉 '}{diff} vs пред. мес."

    # Прогноз / итог
    forecast_str = ""
    if is_final:
        forecast_str = f"\n🏁 <b>Итог месяца:</b> {total:,} акт. (месяц закрыт)".replace(",", " ")
    elif forecast and last_date:
        day = int(last_date.split("-")[2]) if last_date else 0
        pct = round(total/forecast*100) if forecast else 0
        forecast_str = f"\n📈 <b>Прогноз на месяц:</b> {forecast:,} акт. (факт по {day}-е — {pct}% выполнения)".replace(",", " ")

    lines += [
        "━━━━━━━━━━━━━━━━━━━━",
        f"⚡ <b>Активаций:</b> {total:,}{trend}".replace(",", " ") + forecast_str,
        f"👥 <b>Партнёров активных:</b> {ap}",
        f"🟢 <b>3+ продаж:</b> {p3}  |  🥇 <b>10+ продаж:</b> {p10}",
    ]
    a3 = data.get("a3")
    if a3:
        a3_line = f"✅ <b>Активных партнёров 3м+:</b> {a3['total']}"
        if a3.get("prev_total") is not None:
            diff = a3["total"] - a3["prev_total"]
            a3_line += f" ({'↑' if diff >= 0 else '↓'}{abs(diff)} vs {a3['prev_total']} в пред. мес.)"
        if not is_final:
            a3_line += " — месяц не закончен, цифра растёт"
        lines.append(a3_line)
        if a3.get("split"):
            lines.append(f"     из них 3 мес. подряд: <b>{a3['total'] - a3['adv']}</b> · авансом (новые и ожившие, 2 мес.): <b>{a3['adv']}</b>")

    fw = fraud_warning(fraud_pct)
    if fw:
        lines.append(f"🚨 <b>Фрод:</b> {fraud} активаций ({fraud_pct}%) — {fw}")
    else:
        lines.append(f"✅ <b>Фрод:</b> {fraud} акт. ({fraud_pct}%) — в норме")

    # Топ с похвалами
    lines += ["", "━━━━━━━━━━━━━━━━━━━━", "🏅 <b>ТОП торговых:</b>", ""]
    medals  = ["🥇", "🥈", "🥉"]
    eff     = data.get("efficiency", [])
    eff_map = {e["name"].split("(")[0].strip(): e for e in eff}

    for i, tp in enumerate(tp_list[:5]):
        name   = tp["name"].split("(")[0].strip()
        fp     = tp.get("fraud_pct", 0)
        fnote  = f" 🚨{fp}%" if fp > 10 else ""
        medal  = medals[i] if i < 3 else f"{i+1}."
        lines.append(f"{medal} <b>{name}</b> — {tp['acts']} акт. | {tp['partners']} партн.{fnote}")
        eff_data = eff_map.get(name)
        grade    = eff_data["grade"] if eff_data else ("A" if i == 0 else "B")
        praise   = get_praise(i + 1, grade, name)
        if praise:
            lines.append(f"   <i>{praise}</i>")

    # Фрод
    fraud_tp = sorted([t for t in tp_list if t.get("fraud", 0) > 0],
                      key=lambda x: -x.get("fraud_pct", 0))
    if fraud_tp:
        lines += ["", "━━━━━━━━━━━━━━━━━━━━", "🚨 <b>Внимание — фрод у ТП:</b>", ""]
        for tp in fraud_tp[:3]:
            name = tp["name"].split("(")[0].strip()
            lines.append(f"• <b>{tp['fraud']}</b> фрод ({tp['fraud_pct']}%) → {name}")

    # Эффективность
    if eff:
        lines += ["", "━━━━━━━━━━━━━━━━━━━━", "⭐ <b>Рейтинг эффективности:</b>", ""]
        for item in eff[:5]:
            name = item["name"].split("(")[0].strip()
            lines.append(f"{grade_emoji(item['grade'])} <b>{item['grade']}</b> {name} — {item['score']} очков")

    # Выводы
    insights = build_insights(data)
    if insights:
        lines += ["", "━━━━━━━━━━━━━━━━━━━━", "💡 <b>Выводы:</b>", ""]
        for ins in insights:
            lines.append(ins)

    if DASHBOARD_URL and "ваш-дашборд" not in DASHBOARD_URL:
        lines += ["", "━━━━━━━━━━━━━━━━━━━━",
                  f"📱 <a href='{DASHBOARD_URL}'>Открыть полный дашборд →</a>"]

    return "\n".join(lines)

def build_personal_report(tp_data, month_label, rank):
    name      = tp_data["name"].split("(")[0].strip()
    grade     = tp_data.get("grade", "B")
    score     = tp_data.get("score", 0)
    acts      = tp_data["acts"]
    partners  = tp_data["partners"]
    p3        = tp_data.get("p3", 0)
    p10       = tp_data.get("p10", 0)
    fraud     = tp_data.get("fraud", 0)
    fraud_pct = tp_data.get("fraud_pct", 0)
    phrases = {
        "S": ["🏆 Машина продаж! Держи темп!", "🚀 Ты ракета этого месяца!", "💎 Абсолютный топ команды!"],
        "A": ["🔥 Горишь! Так держать!", "💪 Крепкий результат, продолжай!", "📈 Растёшь — это видно!"],
        "B": ["👍 Стабильно, но есть куда расти", "🎯 Ровный темп, давай прибавим?", "📊 Хорошая база, нужен рывок"],
        "C": ["⚠️ Нужно прибавить, поговорим?", "🔧 Есть над чем поработать", "💬 Давай разберём что мешает"]
    }
    phrase = random.choice(phrases.get(grade, phrases["B"]))
    lines = [
        f"<b>👋 {name}, отчёт за {month_label}</b>", "",
        phrase, "",
        f"📍 Место в рейтинге: <b>#{rank}</b>  |  Оценка: <b>{grade} ({score} очков)</b>", "",
        f"⚡ Активаций: <b>{acts}</b>",
        f"👥 Партнёров: <b>{partners}</b>  (3+: {p3} | 10+: {p10})",
        f"🚨 Фрод: <b>{fraud}</b> акт. ({fraud_pct}%) — обрати внимание!" if fraud > 0 else "✅ Фрода нет — чисто!",
    ]
    if DASHBOARD_URL and "ваш-дашборд" not in DASHBOARD_URL:
        lines += ["", f"📱 <a href='{DASHBOARD_URL}'>Полный дашборд</a>"]
    return "\n".join(lines)

# ── РАЗБОР ПОЛЁТОВ ───────────────────────────────────────────

# ── ФЁДОР И ВАЛЕРА ───────────────────────────────────────────

TRANSFORM_PHRASES = [
    "😤 Фёдор прочитал отчёт...\n🔄 Фёдор трансформируется...\n💥 <b>ВАЛЕРА АКТИВИРОВАН!</b>",
    "😒 Фёдор посмотрел на цифры...\n⚡ Внутри что-то щёлкнуло...\n🦁 <b>ВАЛЕРА ВЫШЕЛ НА ОХОТУ!</b>",
    "🖊️ Фёдор достал красную ручку...\n🌀 Началась трансформация...\n🔥 <b>ВАЛЕРА УЖЕ ЗДЕСЬ!</b>",
    "📊 Фёдор изучил таблицу...\n😡 Брови сдвинулись...\n💢 <b>ВАЛЕРА БЕРЁТ СЛОВО!</b>",
]

VALERA_INTRO = [
    "Привет, это Валера. Настало моё время. 😈",
    "Валера на связи. Поговорим? 😤",
    "Это Валера. Я прочитал. Мне есть что сказать. 🗣️",
    "Валера здесь. И Валера не в восторге. 😠",
]

# Похвала за рост прогноза (без фрода) — разные варианты, чтобы не приедалось
GROWTH_PRAISE = [
    "💪 Команда жжёт! Фёдор доволен. Держим темп!",
    "🎉 Вот это разгон! Фёдор аж прослезился от радости.",
    "🚀 Так держать! Фёдор уже хвастается цифрами перед зеркалом.",
    "🔥 Огонь, а не темп! Фёдор доволен, Валера может отдыхать.",
    "👏 Отличная динамика! Фёдор ставит команде лайк.",
]

# Похвала за стабильный, нормальный темп (без явного роста/падения)
STEADY_PRAISE = [
    "Фёдор следит за динамикой 👀",
    "Фёдор кивает — стабильно, но без сюрпризов 🙂",
    "Ровный темп, Фёдор одобряет 👍",
    "Идём по плану, Фёдор спокоен ☕",
]

def mention_for(name, contacts):
    """Возвращает кликабельное упоминание агента в Telegram, если известен
    его chat_id (после того как он один раз написал боту/прошёл регистрацию).
    Приоритет: @username (Telegram сам подсвечивает такой текст как ссылку),
    иначе — упоминание по id (работает, даже если у агента нет юзернейма)."""
    display = clean_tp_name(name)
    contact = contacts.get(name)
    if not contact:
        return display
    username = contact.get("username")
    uid = contact.get("id")
    if username:
        return f"{display} (@{username})"
    if uid:
        return f'<a href="tg://user?id={uid}">{display}</a>'
    return display

FRAUD_RANTS = [
    "{name}, это Валера. {fraud} фрод-активаций — {pct}%! Ты вообще партнёров проверяешь?! 🚨",
    "Слушай, {name}! Валера смотрит: {fraud} фродов. Это не случайность — это халтура! Разберись! 😡",
    "{name}! {fraud} фродов ({pct}%) — Валера так не договаривался! Объяснений жду сегодня! 🔴",
    "Валера открыл твой раздел, {name}. {fraud} фрод-активаций. Валера закрыл. Валера снова открыл. Всё ещё {fraud}. 😶 Объясняй! 📋",
]

DROP_RANTS = [
    "{name}! Прошлый месяц было {prev}, при текущем темпе прогноз на этот — {cur}. Минус {diff} активаций ({pct}%)! Валера слушает объяснения! 📉",
    "Валера смотрит на тебя, {name}. По прогнозу выйдешь на {cur} вместо {prev} в прошлом месяце — минус {diff}. Партнёры разбежались? Отвечай! 🤔",
    "{name}, по текущему темпу падение на {pct}% к прошлому месяцу — это не рабочий момент, это провал! Валера ждёт план восстановления! 📋",
    "Слушай {name}, при таком темпе к концу месяца потеряем {diff} активаций к прошлому! Валера хочет знать — почему и что делаем! 😤",
]

PRIVL_RANTS = [
    "{name}! Валера смотрит на привлечение: {count} всего, уникальных {uniq}. Где новые партнёры?! 😤",
    "{name}, {count} привлечений за месяц — это серьёзно мало! Валера ожидал большего от тебя! 📊",
    "Слушай {name}, {uniq} уникальных — клиентская база не растёт! Валера не доволен! 🔻",
]
# Этот вариант правдив, только если субдилеры реально есть, и они не единственный
# вид привлечения — иначе получается абсурд вида "Одни субдилеры!" при 0 из 0
PRIVL_RANT_SUBDEALERS_ONLY = "{name}! Одни субдилеры! {uniq} уникальных из {count}. Валера хочет видеть новые лица в базе! 👥"

def pick_privl_rant(name, count, uniq, subs):
    candidates = list(PRIVL_RANTS)
    if subs > 0 and uniq < count:
        candidates.append(PRIVL_RANT_SUBDEALERS_ONLY)
    return random.choice(candidates).format(name=name, count=count, uniq=uniq)

VALERA_VACATION = [
    "😌 Фёдор изучил отчёт...\n✅ Цифры в норме...\n🏖️ <b>Валера сегодня в отпуске!</b>\n\nВсё чисто, команда! Фёдор доволен. Так держать! 💚",
    "😊 Фёдор проверил данные...\n🎉 Нарушений нет...\n🌴 <b>Валера отдыхает — заслужили!</b>\n\nОтличная работа, команда! Фёдор аплодирует! 👏",
    "🧐 Фёдор всё проверил...\n✨ Чисто, как слеза...\n🏄 <b>Валера на пляже, его сегодня не ждите!</b>\n\nТак держать! Фёдор гордится командой! 🏆",
]

PRAISE_PUBLIC = [
    "💚 И пока Валера отдыхает — отдельный респект <b>{name}</b>!\nПо прогнозу на месяц {acts} активаций — это машина продаж! 🚀",
    "💚 Кстати, <b>{name}</b> снова топ по прогнозу месяца!\n{acts} акт. — Фёдор доволен! 👏",
    "💚 <b>{name}</b> показывает как надо!\nПрогноз {acts} активаций — берите пример! 🏆",
]

# ── Дополнительные фразы (разнообразие, чтобы не приедалось) ──
TRANSFORM_PHRASES += [
    "😶 Фёдор молча посмотрел на цифры...\n🔄 Что-то внутри щёлкнуло...\n💥 <b>ВАЛЕРА ПРОСНУЛСЯ!</b>",
    "☕ Фёдор отпил чай и поморщился...\n⚡ Лицо стало серьёзным...\n😈 <b>ВАЛЕРА УЖЕ НА ПОДХОДЕ!</b>",
    "📉 Фёдор увидел график...\n🌀 Терпение закончилось...\n🔥 <b>НА СЦЕНУ ВЫХОДИТ ВАЛЕРА!</b>",
]
VALERA_INTRO += [
    "Валера на месте. И у Валеры вопросы. 🧐",
    "Привет, это Валера. Я посмотрел отчёт. Поговорим? 😠",
    "Валера в здании. Расслабляться рано. 😈",
]
GROWTH_PRAISE += [
    "📈 Темп растёт, команда молодцы! Фёдор доволен.",
    "🏆 Вот так надо работать! Фёдор достал блокнот и записывает рекорды.",
    "💚 Красота, а не цифры! Фёдор хвалит всех сразу.",
    "⚡ Команда в ударе! Фёдор даже чай забыл допить.",
    "🎯 В точку! Растём — Фёдор доволен, Валера скучает.",
    "🌟 Так держать! Фёдор готов повесить цифры на стену.",
    "🥳 Прогноз радует! Фёдор объявляет минуту аплодисментов.",
]
STEADY_PRAISE += [
    "Фёдор смотрит на цифры и кивает 🙂",
    "Без обвалов и без фейерверков — Фёдор спокоен 😌",
    "Месяц идёт по плану, Фёдор не волнуется 🧘",
    "Ровно и стабильно, Фёдор попивает чай ☕",
    "Фёдор приглядывает за динамикой, пока всё в порядке 👌",
]
FRAUD_RANTS += [
    "{name}, Валера открыл отчёт и закрыл. Открыл снова: {fraud} фродов ({pct}%). Ничего не изменилось! Объясняй! 🚨",
    "{name}! {fraud} фрод-активаций — это {pct}%! Валера хочет знать, кто эти партнёры и почему ты их не проверил! 🔍",
    "Слышь, {name}, {pct}% фрода — это не опечатка. Валера ждёт разбор сегодня! 😠",
    "{name}, {fraud} фродов. Валера не злой, Валера просто очень разочарован. И злой тоже! 🔴",
    "{name}, партнёры с фродом — твоя зона ответственности. {fraud} шт., {pct}%. Валера ждёт план! 📋",
    "{name}! Фрод {pct}% — Валера вызывает на ковёр! Приходи с объяснениями и списком партнёров! 🧾",
]
DROP_RANTS += [
    "{name}, было {prev}, по темпу выйдет {cur}. Минус {diff}! Валера хочет понять, куда делись активации! 📉",
    "{name}! Падение на {pct}% к прошлому месяцу — это не просадка, это обвал. Валера ждёт объяснений! 😤",
    "Валера смотрит на твой прогноз, {name}: {cur} против {prev}. Что случилось с партнёрами? Отвечай! 🕵️",
    "{name}, минус {diff} активаций к прошлому месяцу при таком темпе. Валера не молчит — расскажи, что делаем! 🛠️",
    "{name}! {prev} → {cur}. Валера считал три раза, получилось то же самое. Объясни! 🧮",
    "Слушай, {name}: темп упал на {pct}%. Валера хочет план, а не «так вышло»! 📋",
]
PRIVL_RANTS += [
    "{name}, {count} привлечений за месяц, из них уникальных {uniq}. Валера ждал больше! 😒",
    "{name}! Новых партнёров почти нет: {uniq} уникальных. База сама не растёт, Валера напоминает! 🌱",
    "Валера открыл привлечение, {name}, и загрустил: всего {count}. Где новые лица? 👀",
    "{name}, {uniq} уникальных за месяц — маловато. Валера ждёт, что ты возьмёшься за привлечение! 📲",
    "{name}! С такими цифрами ({count} всего) нового не вырастет. Валера хочет видеть рывок! 🚀",
]
VALERA_VACATION += [
    "😌 Фёдор изучил отчёт...\n✅ Всё в пределах нормы...\n🏝️ <b>Валера уехал в отпуск, сегодня не придёт!</b>\n\nМолодцы, команда! Фёдор доволен. 💚",
    "🧐 Фёдор проверил каждую строчку...\n✨ Придраться не к чему...\n🛌 <b>Валера спит — будить не будем!</b>\n\nТак держать, Фёдор гордится! 🏆",
    "😊 Фёдор открыл отчёт...\n👍 Цифры радуют...\n🎣 <b>Валера ушёл на рыбалку и сегодня не вернётся!</b>\n\nОтличная работа! Фёдор хлопает. 👏",
]
PRAISE_PUBLIC += [
    "💚 А вот <b>{name}</b> в этом месяце молодец!\nПрогноз {acts} активаций — Фёдор гордится! 🏅",
    "💚 Отдельное спасибо <b>{name}</b>!\n{acts} активаций по прогнозу — так держать! 💪",
    "💚 <b>{name}</b> задаёт планку: прогноз {acts} акт. Берите пример! 🌟",
    "💚 Респект <b>{name}</b>!\nПрогноз {acts} активаций — Фёдор аплодирует стоя! 👏",
]

def build_forecast_callout(d, dp, show_transform=True):
    """Вызов/похвала на основе прогноза. Решение хвалить или ругать
    принимается по прогнозу БЕЗ ФРОДА (forecast_no_fraud) — иначе торговый
    мог бы получить похвалу просто нафродив активаций. За сам фрод
    отдельно ругает build_fraud_callout. Возвращает (текст, была_ли_трансформация)."""
    forecast_all = d.get("forecast")
    forecast = d.get("forecast_no_fraud", forecast_all)  # если старые данные без поля — fallback на обычный
    last_date = d.get("last_date", "")
    total_all = d.get("total", 0)
    total = d.get("total_no_fraud", total_all)

    if not forecast or not last_date:
        return None, False

    day = int(last_date.split("-")[2]) if last_date else 0
    pct = round(total/forecast*100) if forecast else 0

    prev_total_all = dp.get("total", 0) if dp else 0
    prev_total = dp.get("total_no_fraud", prev_total_all) if dp else 0

    lines = ["", "━━━━━━━━━━━━━━━━━━━━"]
    is_bad = False

    if prev_total and forecast >= prev_total * 1.1:
        # Прогноз (без фрода) превышает прошлый месяц на 10%+
        growth = round((forecast - prev_total) / prev_total * 100)
        lines += [
            f"🚀 <b>ПРОГНОЗ МЕСЯЦА</b>",
            "",
            f"При текущем темпе выйдем на <b>{forecast:,} активаций</b> (без учёта фрода)".replace(",", " "),
            f"Это <b>+{growth}%</b> к прошлому месяцу ({prev_total:,})!".replace(",", " "),
            f"Данные по {day}-е числу — {pct}% выполнения.",
            "",
            random.choice(GROWTH_PRAISE),
        ]
    elif prev_total and forecast < prev_total * 0.9:
        # Прогноз (без фрода) ниже прошлого месяца на 10%+
        is_bad = True
        drop = round((prev_total - forecast) / prev_total * 100)
        if show_transform:
            lines += [f"{random.choice(TRANSFORM_PHRASES)}", "", f"<i>{random.choice(VALERA_INTRO)}</i>", ""]
        lines += [
            f"📉 <b>ПРОГНОЗ НИЖЕ ПРОШЛОГО МЕСЯЦА</b>",
            "",
            f"При текущем темпе выйдем на <b>{forecast:,} акт.</b> (без учёта фрода)".replace(",", " "),
            f"Прошлый месяц был <b>{prev_total:,}</b> — падение на <b>{drop}%</b>!".replace(",", " "),
            f"Данные по {day}-е числу — осталось {100-pct}% месяца.",
            "",
            "Валера ждёт объяснений и план действий! 📋",
        ]
    elif pct < 40 and day > 15:
        # После середины месяца выполнено меньше 40% (от прогноза без фрода)
        is_bad = True
        if show_transform:
            lines += [f"{random.choice(TRANSFORM_PHRASES)}", "", f"<i>{random.choice(VALERA_INTRO)}</i>", ""]
        lines += [
            f"⚠️ <b>ТЕМП СЛАБЫЙ</b>",
            "",
            f"По {day}-е числу факт (без фрода) <b>{total:,} акт.</b> — только {pct}% от прогноза.".replace(",", " "),
            f"Прогноз на месяц: <b>{forecast:,} акт.</b>".replace(",", " "),
            "",
            "Валера смотрит и хмурится. Нужно прибавить! 💢",
        ]
    else:
        # Всё нормально
        lines += [
            f"📊 <b>ПРОГНОЗ МЕСЯЦА</b>",
            "",
            f"При текущем темпе: <b>{forecast:,} акт.</b> (без учёта фрода)".replace(",", " "),
            f"Данные по {day}-е числу — {pct}% выполнения.",
            random.choice(STEADY_PRAISE),
        ]

    return "\n".join(lines), is_bad


def get_fraud_offenders(tp_list, threshold_pct=15, threshold_abs=10):
    return [t for t in tp_list
            if t.get('fraud', 0) >= threshold_abs and t.get('fraud_pct', 0) >= threshold_pct
            and not any(ex in t["name"] for ex in EXCLUDED_FROM_REPORT)]

def build_fraud_callout(tp_list, threshold_pct=15, threshold_abs=10, show_transform=True, contacts=None):
    """Вызов за фрод"""
    contacts = contacts or {}
    offenders = get_fraud_offenders(tp_list, threshold_pct, threshold_abs)
    if not offenders:
        return None

    lines = ["", "━━━━━━━━━━━━━━━━━━━━"]
    if show_transform:
        lines += [f"<b>{random.choice(TRANSFORM_PHRASES)}</b>", ""]
    lines += [
        "🚨 <b>ФРОД — РАЗБОР ПОЛЁТОВ</b>",
        "",
    ]
    for tp in sorted(offenders, key=lambda x: -x.get('fraud_pct', 0)):
        name = mention_for(tp['name'], contacts)
        rant = random.choice(FRAUD_RANTS).format(
            name=name,
            fraud=tp['fraud'],
            pct=tp['fraud_pct']
        )
        lines.append(f"👆 {rant}")
        lines.append("")

    lines.append("Фёдор ждёт объяснений в личке. ⏰")
    return "\n".join(lines)


def get_drop_offenders(tp_list_cur, tp_list_prev, last_date=None, days_in_month=None, threshold_pct=20):
    if not tp_list_prev:
        return []
    days_passed, days_in_month_calc = days_passed_for_forecast(last_date)
    # Сравниваем без фрода с обеих сторон — иначе фродовый прошлый месяц
    # или фродовый текущий темп искажали бы картину падения/роста.
    prev_map = {t['name']: t['acts'] - t.get('fraud', 0) for t in tp_list_prev}
    offenders = []
    for t in tp_list_cur:
        if any(ex in t["name"] for ex in EXCLUDED_FROM_REPORT):
            continue
        prev = prev_map.get(t['name'], 0)
        if prev == 0:
            continue
        acts_no_fraud = t['acts'] - t.get('fraud', 0)
        # Сравниваем не "факт на сегодня" с "фактом за весь прошлый месяц" (это всегда
        # выглядит как обвал в начале месяца), а прогнозируемый темп ТП на весь месяц —
        # тем же способом, каким считается общий прогноз по компании.
        if days_passed and days_in_month_calc and days_passed > 0:
            forecast_acts = round(acts_no_fraud / days_passed * days_in_month_calc)
        else:
            forecast_acts = acts_no_fraud
        diff = forecast_acts - prev
        drop_pct = round(abs(diff) / max(prev, 1) * 100)
        if diff < 0 and drop_pct >= threshold_pct:
            offenders.append({**t, 'prev': prev, 'diff': abs(diff), 'drop_pct': drop_pct, 'forecast_acts': forecast_acts})
    return offenders

def build_drop_callout(tp_list_cur, tp_list_prev, last_date=None, days_in_month=None, threshold_pct=20, show_transform=True, contacts=None):
    """Вызов за падение активаций (по прогнозу темпа, не по сырому факту)"""
    contacts = contacts or {}
    offenders = get_drop_offenders(tp_list_cur, tp_list_prev, last_date, days_in_month, threshold_pct)
    if not offenders:
        return None

    lines = ["", "━━━━━━━━━━━━━━━━━━━━"]
    if show_transform:
        lines += [f"<b>{random.choice(TRANSFORM_PHRASES)}</b>", ""]
    lines += [
        "📉 <b>ПАДЕНИЕ АКТИВАЦИЙ (ПО ПРОГНОЗУ) — РАЗБОР ПОЛЁТОВ</b>",
        "",
    ]
    for tp in sorted(offenders, key=lambda x: -x['drop_pct']):
        name = mention_for(tp['name'], contacts)
        rant = random.choice(DROP_RANTS).format(
            name=name,
            diff=tp['diff'],
            pct=tp['drop_pct'],
            prev=tp['prev'],
            cur=tp['forecast_acts']
        )
        lines.append(f"👆 {rant}")
        lines.append("")

    lines.append("Фёдор ждёт план восстановления. 📋")
    return "\n".join(lines)


def get_privl_offenders(tp_list, privl, threshold_count=3, threshold_uniq=2):
    privl_map = {p['n']: p for p in privl}
    offenders = []
    for t in tp_list:
        if any(ex in t["name"] for ex in EXCLUDED_FROM_REPORT):
            continue
        name = t['name'].split('(')[0].strip()
        pm = None
        for k, v in privl_map.items():
            if name.split()[0] in k or k.split()[0] in name:
                pm = v
                break
        if pm is None:
            pm = {'v': 0, 'u': 0, 's': 0}  # нет записей вообще — значит буквально ноль привлечений
        if pm['v'] <= threshold_count or pm['u'] <= threshold_uniq:
            offenders.append({**t, 'privl': pm})
    return offenders

def build_privl_callout(tp_list, privl, threshold_count=3, threshold_uniq=2, show_transform=True, contacts=None):
    """Вызов за мало привлечений"""
    contacts = contacts or {}
    offenders = get_privl_offenders(tp_list, privl, threshold_count, threshold_uniq)
    if not offenders:
        return None

    lines = ["", "━━━━━━━━━━━━━━━━━━━━"]
    if show_transform:
        lines += [f"<b>{random.choice(TRANSFORM_PHRASES)}</b>", ""]
    lines += [
        "👥 <b>МАЛО ПРИВЛЕЧЕНИЙ — РАЗБОР ПОЛЁТОВ</b>",
        "",
    ]
    for tp in sorted(offenders, key=lambda x: (x['privl']['v'], x['privl']['u']))[:5]:
        name = mention_for(tp['name'], contacts)
        pm = tp['privl']
        rant = pick_privl_rant(name, pm['v'], pm['u'], pm.get('s', 0))
        lines.append(f"👆 {rant}")
        lines.append("")

    lines.append("Фёдор ждёт новых партнёров в базе. 📲")
    return "\n".join(lines)


def build_public_praise(tp_list, has_bad=False, last_date=None, days_in_month=None, contacts=None):
    """Похвала топа — по прогнозируемому темпу на месяц (не по сырому факту на сегодня),
    и в сравнении с остальными ТП. Или Валера в отпуске, если всё хорошо."""
    contacts = contacts or {}
    candidates = [t for t in tp_list if not any(ex in t["name"] for ex in EXCLUDED_FROM_REPORT)]
    if not candidates:
        return None

    days_passed, days_in_month_calc = days_passed_for_forecast(last_date)
    def forecast_for(t):
        acts_no_fraud = t['acts'] - t.get('fraud', 0)
        if days_passed and days_in_month_calc and days_passed > 0:
            return round(acts_no_fraud / days_passed * days_in_month_calc)
        return acts_no_fraud

    top = max(candidates, key=forecast_for)
    top_forecast = forecast_for(top)
    name = mention_for(top['name'], contacts)
    praise = random.choice(PRAISE_PUBLIC).format(name=name, acts=top_forecast)
    if not has_bad:
        vacation = random.choice(VALERA_VACATION)
        return f"\n━━━━━━━━━━━━━━━━━━━━\n{vacation}\n\n{praise}"
    else:
        return f"\n━━━━━━━━━━━━━━━━━━━━\n💚 <b>НО ЕСТЬ И ХОРОШИЕ НОВОСТИ!</b>\n\n{praise}\nФёдор гордится! 💪"


# ── «АКТИВНЫЕ ПАРТНЁРЫ 3м+» — то же правило, что в дашборде ───────
# Партнёр засчитан в месяце M, если у него есть хотя бы 1 активация (без фрода)
# и в M, и в предыдущем календарном месяце. Считаем только с июля 2026.
A3_START = "2026-07"

def _a3_rt_map(db):
    m = {}
    for mk in sorted(db.get("months", {})):
        for p in db["months"][mk].get("partners", []):
            rt = (p.get("rt") or "").strip().upper()
            if rt:
                m[norm_name(p.get("r"))] = rt
    return m

def _a3_key(p, rtmap):
    rt = (p.get("rt") or "").strip().upper()
    if rt:
        return rt
    n = norm_name(p.get("r"))
    return rtmap.get(n) or ("n:" + n)

def _a3_month_map(db, mk, rtmap):
    res = {}
    for p in db.get("months", {}).get(mk, {}).get("partners", []):
        nf = (p.get("acts") or 0) - (p.get("fraud") or 0)
        if nf <= 0:
            continue
        e = res.setdefault(_a3_key(p, rtmap), {"tp": {}})
        e["tp"][p.get("t")] = e["tp"].get(p.get("t"), 0) + nf
    return res

def compute_a3(db, mk):
    """{"total": N, "byTp": {торговый: N}} или None, если для месяца
    не посчитать (раньше июля 2026 или нет прошлого месяца)."""
    pk = _shift_month(mk, -1)
    months = db.get("months", {})
    if mk < A3_START or pk < A3_START or mk not in months or pk not in months:
        return None
    rtmap = _a3_rt_map(db)
    cur, prev = _a3_month_map(db, mk, rtmap), _a3_month_map(db, pk, rtmap)
    # позапрошлый месяц — для разбивки: «3 мес. подряд» и «авансом» (только 2 подряд)
    pk2 = _shift_month(pk, -1)
    prev2 = _a3_month_map(db, pk2, rtmap) if pk2 in months else None
    by_tp, adv_by_tp, total, adv = {}, {}, 0, 0
    for k, e in cur.items():
        if k in prev:
            tp = max(e["tp"], key=lambda t: e["tp"][t])
            by_tp[tp] = by_tp.get(tp, 0) + 1
            total += 1
            if prev2 is not None and k not in prev2:
                adv_by_tp[tp] = adv_by_tp.get(tp, 0) + 1
                adv += 1
    return {"total": total, "byTp": by_tp, "split": prev2 is not None, "adv": adv, "advByTp": adv_by_tp}

def calc_efficiency(d, privl, a3=None):
    """Рейтинг эффективности — те же веса, что в дашборде. 25% веса — «активные
    партнёры 3м+» (a3 из compute_a3); если для месяца их не посчитать — старое «3+ продаж»."""
    privl_map  = {p["n"]: p for p in privl}
    tp_list    = d.get("tp", [])
    if not tp_list:
        return []
    def p3_of(t):
        return a3["byTp"].get(t["name"], 0) if a3 is not None else t["p3"]
    max_acts   = max((t["acts"] for t in tp_list), default=1)
    max_p3     = max(max((p3_of(t) for t in tp_list), default=1), 1)
    max_privl  = max((privl_map.get(t["name"], {}).get("u", 0) for t in tp_list), default=1)
    max_privl  = max(max_privl, 1)  # защита от деления на ноль
    result = []
    for t in tp_list:
        pm    = privl_map.get(t["name"], {})
        score = max(0, round(
            (t["acts"]/max_acts)*40 +
            (p3_of(t)/max_p3)*25 +
            (pm.get("u", 0)/max_privl)*20 -
            (t.get("fraud_pct", 0))*0.3
        ))
        grade = "S" if score>=75 else "A" if score>=50 else "B" if score>=30 else "C"
        result.append({**t, "score": score, "grade": grade})
    return sorted(result, key=lambda x: -x["score"])

# ── ОТСЛЕЖИВАНИЕ ОТВЕТОВ НА РАЗБОР ВАЛЕРЫ ───────────────────

CALLOUT_REASON_TEXT = {
    "fraud": "высокий процент фрода",
    "drop": "заметное падение активаций по сравнению с прошлым месяцем",
    "privl": "мало привлечённых партнёров в этом месяце",
    "territory": "чек-ин вне закреплённой территории",
}

def send_personal_callouts(db, offenders_by_reason):
    """Кроме общего поста в группе с тегами — личное сообщение каждому
    нарушителю в директ (если известен его chat_id), с перечислением
    всех поводов разом, если их несколько."""
    contacts = db.get("tp_contacts", {})
    reasons_by_name = {}
    for reason, names in offenders_by_reason.items():
        for name in names:
            reasons_by_name.setdefault(name, []).append(reason)

    for name, reasons in reasons_by_name.items():
        contact = contacts.get(name)
        if not contact or not contact.get("id"):
            continue  # не зарегистрирован в боте — личку послать некому
        if not tp_notifiable(db, name):
            continue  # выходной или отпуск — не беспокоим, напомнит check_reminders в рабочий день
        reason_lines = "\n".join(f"• {CALLOUT_REASON_TEXT.get(r, r)}" for r in reasons)
        send_message(
            f"⚠️ Валера вызывает тебя на разбор:\n\n{reason_lines}\n\n"
            f"Напиши, пожалуйста, объяснение прямо сюда.",
            chat_id=contact["id"]
        )

def register_pending_calls(db, offenders_by_reason):
    """offenders_by_reason: {reason_code: [tp_name, ...]}
    Добавляет новых нарушителей в db['pending_calls'], не трогая тех,
    кто уже там ждёт ответа (чтобы не сбрасывать таймер напоминания)."""
    now_iso = now_msk().isoformat()
    pending = db.setdefault("pending_calls", {})
    for reason, names in offenders_by_reason.items():
        for name in names:
            entry = pending.get(name)
            if entry is None:
                pending[name] = {"since": now_iso, "reasons": [reason], "reminded": False}
            elif reason not in entry.get("reasons", []):
                entry["reasons"].append(reason)

REASON_SUMMARY_HEADERS = {
    "fraud": "🚨 ФРОД",
    "drop": "📉 ПАДЕНИЕ АКТИВАЦИЙ",
    "privl": "👥 МАЛО ПРИВЛЕЧЕНИЙ",
}

def build_answers_summary(db):
    """Собирает свод ответов, когда все вызванные на разбор ответили —
    сгруппированный по причине (сначала все по фроду, потом все по
    падению и т.д.), а не единым плоским списком."""
    answered = db.get("answered_calls", [])
    if not answered:
        return None

    by_reason = {}
    for a in answered:
        for r in (a.get("reasons") or ["other"]):
            by_reason.setdefault(r, []).append(a)

    lines = [
        "<b>📋 Свод ответов по разбору Валеры</b>",
        f"<i>Все {len(answered)} ответили</i>", "",
        "━━━━━━━━━━━━━━━━━━━━",
    ]
    # Сначала известные категории по порядку, потом всё остальное
    ordered_reasons = list(REASON_SUMMARY_HEADERS.keys()) + [r for r in by_reason if r not in REASON_SUMMARY_HEADERS]
    for r in ordered_reasons:
        if r not in by_reason:
            continue
        header = REASON_SUMMARY_HEADERS.get(r, r.upper())
        names_list = ", ".join(clean_tp_name(a["name"]) for a in by_reason[r])
        lines.append(f"<b>{header} — замечены: {names_list}</b>")
        lines.append("")
        for a in by_reason[r]:
            lines += [f"👤 {clean_tp_name(a['name'])}", f"💬 {a['text']}", ""]
    return "\n".join(lines)

def check_reminders():
    """Раз в N минут проверяет, кто не ответил Валере дольше REMINDER_HOURS,
    и шлёт напоминание — в личку, если знаем tg id, иначе в группу с тегом по имени."""
    try:
        _n = now_msk()
        if _n.weekday() >= 5 or _n.hour < 9 or _n.hour >= 20:
            return  # выходные и нерабочие часы — не шлём
        db = load_db()
        pending = db.get("pending_calls", {})
        if not pending:
            return
        now = now_msk()
        changed = False
        for name, info in pending.items():
            if info.get("reminded"):
                continue
            if not tp_notifiable(db, name):
                continue  # в отпуске — не напоминаем
            try:
                since = datetime.fromisoformat(info["since"])
            except Exception:
                continue
            if now - since < timedelta(hours=REMINDER_HOURS):
                continue
            display_name = clean_tp_name(name)
            reasons = info.get("reasons", [])
            reason_lines = "\n".join(f"• {CALLOUT_REASON_TEXT.get(r, r)}" for r in reasons) or "• (причина не указана)"
            contact = db.get("tp_contacts", {}).get(name)
            if contact and contact.get("id"):
                send_message(
                    f"⏰ {display_name.split()[0]}, Валера всё ещё ждёт твой ответ на разбор по пункту(-ам):\n\n"
                    f"{reason_lines}\n\n"
                    f"Напиши объяснение прямо сюда, я передам руководителю.",
                    chat_id=contact["id"]
                )
            else:
                send_message(
                    f"⏰ <b>{display_name}</b> — Валера уже {REMINDER_HOURS:.0f}ч ждёт ответа на разбор "
                    f"по пункту(-ам):\n\n{reason_lines}\n\n"
                    f"а связаться в личку не вышло. Напиши боту @SV_AS_FedorBot напрямую!"
                )
            info["reminded"] = True
            changed = True
        if changed:
            save_db(db)
            logging.info("Reminders sent")
    except Exception as e:
        logging.error(f"check_reminders error: {e}")

def build_reactivation_stats(db):
    """Считает статистику по всем заявкам на отработку партнёров:
    сколько всего передано, сколько договорились/отказ/в работе/ещё
    не ответили, сколько закреплено и сколько из закреплённых реально
    ожило (acts > 0 по данным активаций). Разбивка — общая и по ТП."""
    reactivation = db.get("reactivation", {})
    total = {
        "given": 0, "agreed": 0, "declined": 0,
        "in_progress": 0, "no_answer": 0, "pending": 0, "tracking": 0, "revived": 0,
    }
    by_tp = {}

    for req in reactivation.values():
        status = req.get("status")
        tp_name = clean_tp_name(req.get("tp", "?"))
        row = by_tp.setdefault(tp_name, dict(total))  # копия нулей той же формы
        for bucket in (total, row):
            bucket["given"] += 1
            if status == "tp_agreed":
                bucket["agreed"] += 1
            elif status == "tp_declined":
                bucket["declined"] += 1
            elif status == "in_progress":
                bucket["in_progress"] += 1
            elif status == "no_answer":
                bucket["no_answer"] += 1
            elif status == "pending_tp":
                bucket["pending"] += 1
            elif status == "tracking":
                bucket["tracking"] += 1
                if req.get("revived"):
                    bucket["revived"] += 1

    return total, by_tp

def check_reactivation_reminders():
    """Раз в N минут проверяет партнёров на отработке:
    - pending_tp/in_progress без решения дольше REACTIVATION_REMINDER_HOURS —
      напоминаем один раз (обычный сценарий "не забыл ли ты про партнёра").
    - no_answer ("не дозвонился") — это не отказ, просто пока не вышло
      связаться, поэтому напоминание повторяется каждые NO_ANSWER_REMINDER_DAYS
      дней ("попробуй ещё раз"), а не один раз — пока статус не сменится."""
    try:
        # Торговые по выходным не работают — в сб/вс напоминания не шлём.
        # Время отсчёта не сдвигаем, поэтому всё, что "выпало" на выходные,
        # уйдёт в понедельник после 9:00 по Москве (а не ночью в 00:00).
        _n = now_msk()
        if _n.weekday() >= 5 or _n.hour < 9 or _n.hour >= 20:
            return
        db = load_db()
        reactivation = db.get("reactivation", {})
        if not reactivation:
            return
        now = now_msk()
        changed = False
        sent_per_tp = {}
        # Самые давние — первыми, чтобы при лимите на торгового никто не залёживался
        ordered = sorted(reactivation.items(),
                         key=lambda kv: kv[1].get("last_touched_at") or kv[1].get("assigned_at") or "")
        for req_id, req in ordered:
            status = req.get("status")
            if status not in ("pending_tp", "in_progress", "no_answer"):
                continue

            is_no_answer = status == "no_answer"
            # Все три статуса теперь повторяются; is_repeat — это 2-е и далее напоминание
            is_repeat = (not is_no_answer) and bool(req.get("reminded"))

            touched_at = req.get("last_touched_at") or req.get("assigned_at")
            try:
                since = datetime.fromisoformat(touched_at)
            except Exception:
                continue
            if is_no_answer:
                threshold = timedelta(days=NO_ANSWER_REMINDER_DAYS)
            elif is_repeat:
                threshold = timedelta(days=REACTIVATION_REPEAT_DAYS)
            else:
                threshold = timedelta(hours=REACTIVATION_REMINDER_HOURS)
            if now - since < threshold:
                continue

            # В отпуске не напоминаем; таймер двигаем на "сейчас", чтобы после
            # возвращения не прилетела вся накопившаяся пачка разом
            if not tp_notifiable(db, req.get("tp")):
                req["last_touched_at"] = now.isoformat()
                changed = True
                continue

            # Разносим: не больше MAX_REMINDERS_PER_TP_RUN напоминаний одному торговому
            # за один запуск (раз в 30 мин). Остальные остаются "просроченными"
            # и уйдут при следующих запусках — так в понедельник не придёт всё разом.
            if sent_per_tp.get(req.get("tp"), 0) >= MAX_REMINDERS_PER_TP_RUN:
                continue
            sent_per_tp[req.get("tp")] = sent_per_tp.get(req.get("tp"), 0) + 1

            partner = req["partner"]
            partner_display = req.get("partner_full", partner)
            tp_display = clean_tp_name(req["tp"])
            contact = db.get("tp_contacts", {}).get(req["tp"])

            if is_no_answer:
                tp_text = f"📵 Попробуй ещё раз дозвониться до партнёра:\n<b>{partner_display}</b>"
                owner_text_with_contact = (
                    f"⏰ Напомнил <b>{tp_display}</b> попробовать дозвониться до партнёра «{partner}» ещё раз "
                    f"(прошло {NO_ANSWER_REMINDER_DAYS:.0f}+ дней с последней попытки)."
                )
                owner_text_no_contact = (
                    f"⏰ Партнёр «{partner}» у <b>{tp_display}</b> так и не дозвонился "
                    f"{NO_ANSWER_REMINDER_DAYS:.0f}+ дней, а связаться с ним самим не вышло — напомни сам."
                )
            else:
                tp_text = f"⏰ Напоминаю про партнёра — до сих пор нет финального результата:\n<b>{partner_display}</b>\n\nОтметь, пожалуйста, результат:"
                owner_text_with_contact = (
                    f"⏰ Напомнил <b>{tp_display}</b> про партнёра «{partner}» — висит без решения "
                    f"уже {REACTIVATION_REMINDER_HOURS:.0f}ч+."
                )
                owner_text_no_contact = (
                    f"⏰ Партнёр «{partner}» у <b>{tp_display}</b> висит без решения "
                    f"{REACTIVATION_REMINDER_HOURS:.0f}ч+, а связаться с ним в личку не вышло — напомни сам."
                )

            if contact and contact.get("id"):
                url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
                payload = {
                    "chat_id": contact["id"],
                    "text": tp_text,
                    "parse_mode": "HTML",
                    "reply_markup": {"inline_keyboard": [[
                        {"text": "✅ Договорился", "callback_data": f"react:{req_id}:agree"},
                        {"text": "❌ Отказ", "callback_data": f"react:{req_id}:decline"},
                    ], [
                        {"text": "⏳ Ещё в работе", "callback_data": f"react:{req_id}:progress"},
                        {"text": "📵 Не дозвонился", "callback_data": f"react:{req_id}:no_answer"},
                    ]]}
                }
                payload["reply_markup"]["inline_keyboard"] = _with_territory(req_id, req, payload["reply_markup"]["inline_keyboard"])
                try:
                    requests.post(url, json=payload, timeout=10)
                except Exception as e:
                    logging.error(f"check_reactivation_reminders tp notify error: {e}")
                if not is_repeat:  # владельцу повторы не дублируем, чтобы не засорять чат
                    send_message(owner_text_with_contact, chat_id=OWNER_ID)
            else:
                send_message(owner_text_no_contact, chat_id=OWNER_ID)

            # Сдвигаем точку отсчёта на "сейчас" — следующее напоминание придёт
            # через NO_ANSWER_REMINDER_DAYS (не дозвонился) или REACTIVATION_REPEAT_DAYS
            req["last_touched_at"] = now.isoformat()
            if not is_no_answer:
                req["reminded"] = True
            changed = True
        if changed:
            save_db(db)
            logging.info("Reactivation reminders sent")
    except Exception as e:
        logging.error(f"check_reactivation_reminders error: {e}")

def maybe_send_summary(db):
    """Если очередь разборов опустела — шлём владельцу свод и очищаем её"""
    if not db.get("pending_calls") and db.get("answered_calls"):
        summary = build_answers_summary(db)
        if summary:
            send_message(summary, chat_id=OWNER_ID)
            logging.info("Answers summary sent to owner")
        db["answered_calls"] = []

# ── ENDPOINTS ─────────────────────────────────────────────────

@app.route("/tg-webhook", methods=["POST"])
def tg_webhook():
    """Принимает сообщения от пользователей боту и пересылает владельцу"""
    try:
        with db_lock():
            data = request.json

            # Нажатие на inline-кнопку выбора имени при регистрации
            callback_query = data.get("callback_query")
            if callback_query:
                cq_data = callback_query.get("data", "")
                if cq_data.startswith("reg:"):
                    handle_registration_callback(callback_query)
                elif cq_data.startswith("terrreq:"):
                    handle_territory_request_callback(callback_query)
                elif cq_data.startswith("terrapp:"):
                    handle_territory_approval_callback(callback_query)
                elif cq_data.startswith("rtp:"):
                    handle_reactivation_tp_pick_callback(callback_query)
                elif cq_data.startswith("react:"):
                    handle_reactivation_tp_response_callback(callback_query)
                elif cq_data.startswith("reactconfirm:"):
                    handle_reactivation_admin_confirm_callback(callback_query)
                elif cq_data.startswith("reactreassignto:"):
                    handle_reactivation_reassign_pick_callback(callback_query)
                elif cq_data.startswith("reactreassign:"):
                    handle_reactivation_reassign_callback(callback_query)
                elif cq_data.startswith("reactterrto:"):
                    handle_territory_pick_callback(callback_query)
                elif cq_data.startswith("reactterr:"):
                    handle_territory_start_callback(callback_query)
                elif cq_data == "reactterrx":
                    handle_territory_cancel_callback(callback_query)
                elif cq_data.startswith("batchoff:"):
                    handle_batch_office_toggle_callback(callback_query)
                elif cq_data == "batchgo":
                    handle_batch_go_callback(callback_query)
                return jsonify({"ok": True})

            msg = data.get("message", {})
            if not msg:
                return jsonify({"ok": True})

            # Реагируем ТОЛЬКО на личные сообщения боту.
            # Всё, что происходит в группе (в т.ч. ваши собственные сообщения,
            # обсуждения торговых между собой и т.д.) — полностью игнорируем.
            if msg.get("chat", {}).get("type") != "private":
                return jsonify({"ok": True})

            from_user = msg.get("from", {})
            text = msg.get("text", "")
            user_name = (from_user.get("first_name", "") + " " + from_user.get("last_name", "")).strip()
            username = from_user.get("username", "")
            user_id = from_user.get("id", "")

            # Геолокация (чек-ин) — обрабатываем отдельно и сразу выходим
            if "location" in msg:
                db = load_db()
                handle_checkin(msg, db)
                return jsonify({"ok": True})

            # Фото после чек-ина — тоже отдельно и сразу выходим
            if "photo" in msg:
                db = load_db()
                handle_checkin_photo(msg, db)
                return jsonify({"ok": True})

            # Документ от владельца — это список спящих (sleeping_list.json)
            if "document" in msg and str(user_id) == str(OWNER_ID):
                if "phones" in ((msg.get("document", {}) or {}).get("file_name") or "").lower():
                    handle_phones_upload(msg, user_id)
                else:
                    handle_sleeping_upload(msg, user_id)
                return jsonify({"ok": True})

            if not text or text.startswith("/"):
                # Отвечаем на /start — сразу просим явно выбрать своё имя из списка,
                # вместо ненадёжного угадывания по first name (тёзки, разные написания)
                if text == "/start":
                    db = load_db()
                    send_message(
                        "👋 Привет! Это бот АС — партнёрский дашборд.\n\nЕсли Валера вызвал тебя на разбор — пиши объяснение прямо сюда, я передам руководителю.",
                        chat_id=user_id
                    )
                    send_registration_keyboard(user_id, db)
                elif text == "/whoami" or text == "/register":
                    # На случай, если агент сменил телефон/аккаунт и надо перерегистрироваться
                    db = load_db()
                    send_registration_keyboard(user_id, db)
                elif text == "/reactivate" and str(user_id) == str(OWNER_ID):
                    db = load_db()
                    start_reactivation_flow(user_id, db)
                elif text.split()[0].split("@")[0] == "/digest" and str(user_id) == str(OWNER_ID):
                    arg = text.split()[1:2]
                    preview = bool(arg and arg[0].lower() in ("me", "я", "test", "тест"))
                    send_message("⏳ Собираю сводку…", chat_id=user_id)
                    threading.Thread(target=run_digest_now, args=(user_id, preview), daemon=True).start()
                elif text.split()[0].split("@")[0] == "/batch" and str(user_id) == str(OWNER_ID):
                    db = load_db()
                    parts = text.split()
                    n = BATCH_DEFAULT_SIZE
                    if len(parts) > 1 and parts[1].isdigit():
                        n = max(1, min(int(parts[1]), 200))
                    start_batch_flow(user_id, db, n)
                return jsonify({"ok": True})

            # Владелец сейчас вводит ФИО партнёра на отработку — перехватываем
            # раньше общей логики, это не сообщение от ТП.
            if str(user_id) == str(OWNER_ID):
                db = load_db()
                if db.get("admin_state", {}).get("action") == "await_reactivation_name":
                    handle_reactivation_name_input(text, user_id, db)
                    return jsonify({"ok": True})

            db = load_db()

            # Сопоставляем с теми, кого ждём на разборе — чтобы закрыть вопрос,
            # даже если человек ответил текстом, а не через кнопку регистрации.
            # ВАЖНО: больше не записываем это угадывание в tp_contacts —
            # регистрация (chat_id ↔ имя) происходит ТОЛЬКО через явный выбор
            # кнопкой при /start (см. handle_registration_callback). Раньше тут
            # было автоматическое угадывание по любому сообщению — из-за него
            # люди попадали в контакты, даже не подтвердив, кто они.
            pending = db.get("pending_calls", {})
            matched_key = match_tp_name(user_name, pending.keys()) if pending else None

            if matched_key and matched_key in pending:
                # Это ответ на разбор Валеры — закрываем вопрос по этому ТП.
                info = pending.pop(matched_key)
                reasons = info.get("reasons", [])

                if "territory" in reasons:
                    # Территория — особый случай: шлём владельцу сразу же,
                    # отдельно от общего свода (не копим в answered_calls,
                    # чтобы не задваивалось при финальной сводке).
                    send_message(
                        f"📍 <b>Ответ по территории:</b>\n\n"
                        f"👤 {clean_tp_name(matched_key)}\n\n"
                        f"💬 {text}",
                        chat_id=OWNER_ID
                    )
                else:
                    db.setdefault("answered_calls", []).append({
                        "name": matched_key,
                        "text": text,
                        "answered_at": now_msk().isoformat(),
                        "reasons": reasons,
                    })

                send_message("✅ Спасибо! Передал руководителю.", chat_id=user_id)
                maybe_send_summary(db)
                save_db(db)
                logging.info(f"Reply to Valera's callout matched to {matched_key}")
                return jsonify({"ok": True})

            # Не связано с конкретным разбором — обычная пересылка владельцу
            save_db(db)
            forward_text = (
                f"📩 <b>Сообщение от торгового:</b>\n\n"
                f"👤 {user_name}"
                + (f" (@{username})" if username else "")
                + f"\n\n💬 {text}"
            )
            send_message(forward_text, chat_id=OWNER_ID)
            send_message("✅ Твоё сообщение получено и передано руководителю!", chat_id=user_id)

            logging.info(f"Message forwarded from {user_name} to owner")
            return jsonify({"ok": True})
    except Exception as e:
        logging.error(f"Webhook error: {e}")
        return jsonify({"ok": True})


@app.route("/ping")
def ping():
    db = load_db()
    return jsonify({
        "status": "ok",
        "bot": "АС Партнёрский бот",
        "months_stored": list(db["months"].keys()),
        "privl_count": len(db.get("privl", []))
    })

# Дашборд тянет все данные при открытии
@app.route("/data")
def get_data():
    db = load_db()
    if check_auth():
        return jsonify(db)
    # Без секрета отдаём только то, что нужно дашборду для цифр: активации и
    # привлечение. Контакты Telegram, чек-ины, отпуска, территории — закрыты.
    public = {k: db[k] for k in ("months", "privl", "privl_total", "privl_months") if k in db}
    return jsonify(public)

# Дашборд заливает данные активаций за месяц
@app.route("/upload/activations", methods=["POST"])
def upload_activations():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    payload = request.json
    month   = payload.get("month")
    data    = payload.get("data")
    if not month or not data:
        return jsonify({"error": "month and data required"}), 400

    db      = load_db()

    db["months"][month] = data
    save_db(db)
    logging.info(f"Saved activations {month}: {data.get('total')} acts, {data.get('fraud')} fraud")

    # Сверяем реактивацию "спящих" и общую динамику по всем партнёрам —
    # шлём ТП/владельцу только то, что реально новое (см. дедуп внутри функций)
    try:
        all_keys = sorted(db["months"].keys())
        idx = all_keys.index(month)
        prev_key = all_keys[idx - 1] if idx > 0 else None
        reconcile_reactivations(db, month)
        if month == all_keys[-1]:
            reconcile_partner_quiet(db, month)
    except Exception as e:
        logging.error(f"reconcile after upload_activations error: {e}")

    return jsonify({"status": "ok", "month": month, "total": data.get("total")})

# Дашборд заливает данные привлечения
@app.route("/upload/privl", methods=["POST"])
def upload_privl():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    payload = request.json
    db      = load_db()
    # Новый формат: privl_months: {month: {privl:[...], tot:{...}}}
    privl_months = payload.get("privl_months", {})
    if privl_months:
        if "privl_months" not in db:
            db["privl_months"] = {}
        # Перезаписываем только те месяцы что пришли
        for m, data in privl_months.items():
            db["privl_months"][m] = data
            logging.info(f"Saved privl month {m}: {data.get('tot',{}).get('v',0)} entries")
        # Для совместимости: общий privl = данные последнего месяца
        last_m = sorted(db["privl_months"].keys())[-1]
        db["privl"]       = db["privl_months"][last_m].get("privl", [])
        db["privl_total"] = db["privl_months"][last_m].get("tot", {})
    else:
        # Старый формат — просто сохраняем
        db["privl"]       = payload.get("privl", [])
        db["privl_total"] = payload.get("privl_total", {})
    save_db(db)
    return jsonify({"status": "ok", "months": list(privl_months.keys()) or ["legacy"]})

# Новые субдилеры — уведомляем торгового лично (от Валеры), только про тех,
# о ком ещё не сообщали раньше (дедупликация по ТП + имени субдилера).
# ТП теперь приходит НАПРЯМУЮ из отчёта по привлечению (столбец с ТП) —
# не ищем через активации: партнёр мог быть только что привлечён и ещё
# ничего не активировать, тогда в данных активаций его попросту нет.
# "creator" — тот, кто создал суба в системе: может совпадать с самим ТП
# (тогда "у тебя новый субдилер"), а может быть его партнёром (тогда
# "у твоего партнёра X появился суб Y") — используется только для текста
# сообщения, не для поиска адресата.
@app.route("/new-subdealers", methods=["POST"])
def new_subdealers():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    payload = request.json or {}
    incoming = payload.get("subdealers", [])
    notified = 0
    with db_lock():
        db = load_db()
        seen = set(db.setdefault("seen_subdealers", []))
        contacts = db.get("tp_contacts", {})
        all_tp_names = get_all_tp_names(db, include_inactive=True)
        tp_by_norm = {norm_name(n): n for n in all_tp_names}
        for item in incoming:
            tp_raw = (item.get("tp") or "").strip()
            creator = (item.get("creator") or item.get("torgovy") or "").strip()
            name = (item.get("name") or "").strip()
            if not tp_raw or not name:
                continue
            key = f"{tp_raw}|||{name}"
            if key in seen:
                continue

            tp_canonical = tp_by_norm.get(norm_name(tp_raw), tp_raw)
            contact = contacts.get(tp_canonical)
            if not contact:
                matched = match_tp_name(tp_canonical, contacts.keys())
                contact = contacts.get(matched) if matched else None
            if not (contact and contact.get("id")):
                continue
            if not tp_notifiable(db, tp_canonical):
                continue  # выходной/отпуск: не помечаем как "видели" — придёт при следующей заливке

            if norm_name(creator) == norm_name(tp_raw):
                text = f"🆕 Валера сообщает: у тебя новый субдилер — <b>{name}</b>. Свяжись с ним!"
            else:
                text = f"🆕 Валера сообщает: у твоего партнёра <b>{creator}</b> появился суб — <b>{name}</b>. Свяжись с ним!"
            send_message(text, chat_id=contact["id"])
            notified += 1
            seen.add(key)  # помечаем только после успешной отправки — иначе,
            # если контакт не найден, торговый никогда не получит это уведомление
            # задним числом, даже когда зарегистрируется в боте

        db["seen_subdealers"] = list(seen)
        save_db(db)
    return jsonify({"status": "ok", "received": len(incoming), "notified": notified})

# Ручной запуск рассылки запроса геолокации (кнопка на дашборде, помимо расписания)
@app.route("/checkin/request", methods=["POST"])
def checkin_request_endpoint():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    sent = request_all_checkins()
    return jsonify({"status": "ok", "sent": sent})

# Дашборд забирает точки чек-инов за дату (YYYY-MM-DD)
@app.route("/checkins/<date>", methods=["GET"])
def get_checkins(date):
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    db = load_db()
    points  = db.get("checkins", {}).get(date, {})
    requests_ = db.get("checkin_requests", {}).get(date, {})
    contacts = db.get("tp_contacts", {})
    on_vacation = [n for n in contacts.keys() if is_on_vacation(db, n, date)]
    return jsonify({"date": date, "checkins": points, "requests": requests_, "on_vacation": on_vacation})

# Прокси для фото чек-ина — не отдаём токен бота напрямую в браузер,
# скачиваем файл от имени бота и отдаём уже готовые байты картинки
@app.route("/checkin-photo/<file_id>", methods=["GET"])
def get_checkin_photo(file_id):
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    try:
        info = requests.get(
            f"https://api.telegram.org/bot{BOT_TOKEN}/getFile",
            params={"file_id": file_id}, timeout=10
        ).json()
        if not info.get("ok"):
            return jsonify({"error": "Telegram file not found"}), 404
        file_path = info["result"]["file_path"]
        file_resp = requests.get(
            f"https://api.telegram.org/file/bot{BOT_TOKEN}/{file_path}", timeout=15
        )
        return Response(file_resp.content, mimetype="image/jpeg")
    except Exception as e:
        logging.error(f"get_checkin_photo error: {e}")
        return jsonify({"error": "Failed to fetch photo"}), 500

# Территории: закреплённые города по каждому ТП
@app.route("/territories", methods=["GET"])
def get_territories():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    db = load_db()
    return jsonify(db.get("territories", {}))

@app.route("/territories", methods=["POST"])
def set_territories():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    data = request.json or {}
    with db_lock():
        db = load_db()
        db["territories"] = data.get("territories", {})
        save_db(db)
    return jsonify({"status": "ok"})

# Контакты ТП — кто реально зарегистрирован в боте (chat_id известен),
# чтобы владелец мог видеть/актуализировать список и убрать ошибочные записи
@app.route("/tp-contacts", methods=["GET"])
def get_tp_contacts():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    db = load_db()
    all_names = get_all_tp_names(db, include_inactive=True)  # тут показываем всех, включая уволенных — чтобы можно было управлять
    contacts = db.get("tp_contacts", {})
    inactive = db.get("inactive_tp", [])
    return jsonify({"all_names": all_names, "contacts": contacts, "inactive": inactive})

@app.route("/tp-inactive", methods=["POST"])
def set_tp_inactive():
    """Помечает торгового уволенным/активным — скрывает из бота и территорий,
    но НЕ трогает статистику по активациям."""
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    data = request.json or {}
    name = data.get("name")
    inactive = bool(data.get("inactive"))
    if not name:
        return jsonify({"error": "name required"}), 400
    with db_lock():
        db = load_db()
        lst = db.setdefault("inactive_tp", [])
        if inactive and name not in lst:
            lst.append(name)
        elif not inactive and name in lst:
            lst.remove(name)
        save_db(db)
    return jsonify({"status": "ok"})

@app.route("/tp-contacts/remove", methods=["POST"])
def remove_tp_contact():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    data = request.json or {}
    name = data.get("name")
    with db_lock():
        db = load_db()
        contacts = db.get("tp_contacts", {})
        if name in contacts:
            del contacts[name]
            save_db(db)
            return jsonify({"status": "ok"})
    return jsonify({"status": "not_found"}), 404

# Отпуска — график по каждому торговому, чтобы бот не дёргал его
# запросами геолокации и не считал пропуском, пока человек отдыхает
@app.route("/vacations", methods=["GET"])
def get_vacations():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    db = load_db()
    return jsonify(db.get("vacations", {}))

@app.route("/vacations", methods=["POST"])
def set_vacations():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    data = request.json or {}
    with db_lock():
        db = load_db()
        db["vacations"] = data.get("vacations", {})
        save_db(db)
    return jsonify({"status": "ok"})

# Триггер отчёта в TG (вызывается дашбордом после загрузки)
@app.route("/send-report", methods=["POST"])
def send_report():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    try:
        payload     = request.json or {}

        # Берём данные с сервера
        db          = load_db()
        months      = db.get("months", {})
        if not months:
            return jsonify({"error": "no data on server"}), 400

        sorted_keys = sorted(months.keys())
        cur_key     = sorted_keys[-1]
        prev_key    = sorted_keys[-2] if len(sorted_keys) > 1 else None

        # month_label — всегда берём из реальных данных, не из payload
        def fmt_month(m):
            y, mo = m.split("-")
            names = ["","Янв","Фев","Мар","Апр","Май","Июн","Июл","Авг","Сен","Окт","Ноя","Дек"]
            return names[int(mo)] + " " + y
        month_label = fmt_month(cur_key)

        # Если залитый месяц уже не текущий календарный — значит это
        # заливка "постфактум" (например, 1-2 числа следующего месяца
        # добивают итоги предыдущего), и отчёт стоит подать как ИТОГИ
        # месяца, а не как промежуточный прогноз/факт-на-число.
        real_cur_m = f"{now_msk().year}-{str(now_msk().month).zfill(2)}"
        is_final_month = cur_key != real_cur_m

        def privl_for_month(month_key):
            """Привлечение строго за тот же месяц, что и активации в отчёте —
            а не просто 'последний когда-либо залитый месяц привлечения',
            чтобы не смешивать разные месяцы в эффективности/разборе."""
            pm = db.get("privl_months", {}).get(month_key)
            if pm is not None:
                return pm.get("privl", [])
            # Нет помесячных данных за этот месяц — старый формат/фолбэк
            return db.get("privl", [])

        a3_cur  = compute_a3(db, cur_key)
        a3_prev = compute_a3(db, _shift_month(cur_key, -1))
        eff = calc_efficiency(months[cur_key], privl_for_month(cur_key), a3_cur)

        data = {
            "current":    months[cur_key],
            "prev":       months[prev_key] if prev_key else None,
            "efficiency": eff[:5],
            "a3": ({"total": a3_cur["total"], "prev_total": a3_prev["total"] if a3_prev else None,
                    "split": a3_cur["split"], "adv": a3_cur["adv"]}
                   if a3_cur else None)
        }
        text   = build_report(data, month_label, is_final=is_final_month)
        result = send_message(text)
        logging.info(f"TG report sent: {result.get('ok')}")

        # Разбор полётов — отдельные сообщения после основного отчёта
        import time
        tp_cur  = months[cur_key].get("tp", [])
        tp_prev = months[prev_key].get("tp", []) if prev_key else []
        privl   = privl_for_month(cur_key)
        contacts = db.get("tp_contacts", {})

        last_date     = months[cur_key].get("last_date", "")
        days_in_month = calendar.monthrange(*[int(x) for x in cur_key.split("-")])[1]

        # Валера трансформируется один раз за весь отчёт — в первом же сообщении,
        # где реально есть плохие новости. Дальше просто продолжает ругаться без
        # повторного "Фёдор трансформируется..." в каждом следующем сообщении.
        forecast_msg, transformed = build_forecast_callout(
            months[cur_key], months[prev_key] if prev_key else None
        )

        fraud_msg = build_fraud_callout(tp_cur, show_transform=not transformed, contacts=contacts)
        if fraud_msg:
            transformed = True

        drop_msg = build_drop_callout(
            tp_cur, tp_prev, last_date=last_date, days_in_month=days_in_month,
            show_transform=not transformed, contacts=contacts
        )
        if drop_msg:
            transformed = True

        privl_msg = build_privl_callout(tp_cur, privl, show_transform=not transformed, contacts=contacts)
        if privl_msg:
            transformed = True

        has_bad = any([fraud_msg, drop_msg, privl_msg])

        # Ставим нарушителей "на разбор" — чтобы отследить, кто ответил Валере
        offenders_by_reason = {
            "fraud": [t["name"] for t in get_fraud_offenders(tp_cur)],
            "drop":  [t["name"] for t in get_drop_offenders(tp_cur, tp_prev, last_date=last_date, days_in_month=days_in_month)],
            "privl": [t["name"] for t in get_privl_offenders(tp_cur, privl)],
        }
        if any(offenders_by_reason.values()):
            db = load_db()
            register_pending_calls(db, offenders_by_reason)
            try:
                send_personal_callouts(db, offenders_by_reason)
            except Exception as e:
                logging.error(f"send_personal_callouts error: {e}")
            save_db(db)
        praise_msg   = build_public_praise(tp_cur, has_bad=has_bad, last_date=last_date, days_in_month=days_in_month, contacts=contacts)
        callouts = [forecast_msg, fraud_msg, drop_msg, privl_msg, praise_msg]
        sent = 0
        for msg in callouts:
            if msg:
                time.sleep(1)
                res_c = send_message(msg)
                if res_c.get("ok"):
                    sent += 1
                    logging.info("Callout sent")
                else:
                    logging.error(f"Callout не отправлен: {res_c}")

        return jsonify({"status": "ok", "tg_ok": result.get("ok"),
                        "month": cur_key, "callouts_sent": sent})
    except Exception as e:
        logging.error(f"send_report error: {e}")
        return jsonify({"status": "error", "message": str(e)}), 500

@app.route("/reactivation/<req_id>", methods=["DELETE"])
def delete_reactivation(req_id):
    """Удаляет запись о партнёре на отработке — для чистки дублей/тестовых записей."""
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    db = load_db()
    if req_id in db.get("reactivation", {}):
        del db["reactivation"][req_id]
        save_db(db)
        return jsonify({"status": "deleted"})
    return jsonify({"error": "not found"}), 404

@app.route("/reactivation/dedupe", methods=["POST"])
def dedupe_reactivation():
    """Автоматически чистит дубли: если по одному партнёру несколько
    записей (например, из-за тестов), оставляет только самую 'старшую'
    по статусу (tracking > tp_agreed > in_progress > pending_tp > tp_declined),
    а при равенстве — самую свежую по времени выдачи. Остальные удаляет.
    Ничего, кроме настоящих дублей, не трогает — точечно партнёра выбрать нельзя."""
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    db = load_db()
    reactivation = db.get("reactivation", {})

    priority = {"tracking": 5, "tp_agreed": 4, "in_progress": 3, "no_answer": 2, "pending_tp": 1, "tp_declined": 0}
    groups = {}
    for rid, req in reactivation.items():
        # RT-код у каждого партнёра уникален — сверяем по нему; если RT нет, по имени
        rt = str(req.get("rt_code", "")).strip().upper()
        key = ("rt:" + rt) if rt else ("n:" + norm_name(req.get("partner", "")))
        groups.setdefault(key, []).append((rid, req))

    removed = 0
    for key, items in groups.items():
        if len(items) <= 1:
            continue
        # Оставляем запись с более продвинутым статусом; при равном статусе —
        # ту, что выдана раньше (торговый уже с ней работает)
        items.sort(key=lambda x: (-priority.get(x[1].get("status"), -1), x[1].get("assigned_at") or ""))
        for rid, _ in items[1:]:
            del reactivation[rid]
            removed += 1

    if removed:
        save_db(db)
    return jsonify({"status": "ok", "removed": removed})

@app.route("/reactivation-stats")
def reactivation_stats():
    """Отдаёт данные для вкладки 'Реактивация' в дашборде: построчно
    по каждому партнёру на отработке (торговый, партнёр, статус, ожил ли,
    сколько активаций) + сводку по команде и по каждому торговому."""
    db = load_db()
    reactivation = db.get("reactivation", {})

    STATUS_LABELS = {
        "pending_tp": "Без ответа",
        "in_progress": "В работе",
        "no_answer": "Не дозвонился",
        "tp_agreed": "Договорились",
        "tp_declined": "Отказ",
        "tracking": "Договорились",  # закреплено = уже было "Договорился", просто дальше отслеживаем
    }

    is_admin = check_auth()  # телефоны и RT видны только с секретом (админ в дашборде)
    rows = []
    for req_id, req in reactivation.items():
        status = req.get("status", "")
        rows.append({
            "id": req_id,
            "tp": clean_tp_name(req.get("tp", "")),
            "partner": req.get("partner", ""),
            "partner_full": req.get("partner_full", req.get("partner", "")) if is_admin else req.get("partner", ""),
            "phone": req.get("phone", "") if is_admin else "",
            "rt_code": req.get("rt_code", "") if is_admin else "",
            "status": status,
            "status_label": STATUS_LABELS.get(status, status),
            "tracked": status == "tracking",
            "revived": bool(req.get("revived")) if status == "tracking" else None,
            "acts": req.get("last_acts", 0) if status == "tracking" else None,
            "assigned_at": req.get("assigned_at"),
        })
    rows.sort(key=lambda r: r.get("assigned_at") or "", reverse=True)

    total, by_tp = build_reactivation_stats(db)
    return jsonify({"rows": rows, "total": total, "by_tp": by_tp})

# Персональный отчёт (опционально)
@app.route("/send-personal", methods=["POST"])
def send_personal():
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    try:
        data             = request.json
        personal_chat_id = data.get("personal_chat_id")
        if not personal_chat_id:
            return jsonify({"status": "skip", "reason": "no personal_chat_id"})
        text   = build_personal_report(data["tp_data"], data["month_label"], data["rank"])
        result = send_message(text, chat_id=personal_chat_id)
        return jsonify({"status": "ok", "tg_result": result})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

def setup_webhook():
    """Регистрируем webhook в Telegram"""
    if not BOT_TOKEN or BOT_TOKEN == "YOUR_TOKEN_HERE":
        logging.warning("BOT_TOKEN не задан — webhook не регистрирую")
        return
    webhook_url = "https://proud-beauty-production.up.railway.app/tg-webhook"
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/setWebhook",
            json={"url": webhook_url}, timeout=10
        )
        logging.info(f"Webhook set: {r.json()}")
    except Exception as e:
        logging.error(f"setup_webhook error: {e}")

def setup_bot_commands():
    """Регистрируем меню команд (кнопка '/' в Telegram) — только владельцу.
    У торговых меню быть не должно вообще (default scope — пустой список),
    /start и /whoami у них по-прежнему работают, просто без подсказки в UI."""
    if not BOT_TOKEN or BOT_TOKEN == "YOUR_TOKEN_HERE":
        return
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/setMyCommands"

    try:
        r = requests.post(url, json={"commands": []}, timeout=10)
        logging.info(f"Default commands cleared: {r.json()}")
    except Exception as e:
        logging.error(f"setup_bot_commands default error: {e}")

    owner_commands = [
        {"command": "start", "description": "Начать / зарегистрироваться в боте"},
        {"command": "whoami", "description": "Перерегистрироваться (выбрать себя заново)"},
        {"command": "reactivate", "description": "Отдать спящего партнёра торговому на отработку"},
        {"command": "batch", "description": "Раздать пачку спящих партнёров торговым"},
        {"command": "digest", "description": "Сводки торговым сейчас: ушли в ноль, просели, новые без продаж (/digest me — предпросмотр)"},
    ]
    try:
        r = requests.post(url, json={
            "commands": owner_commands,
            "scope": {"type": "chat", "chat_id": OWNER_ID}
        }, timeout=10)
        logging.info(f"Owner commands set: {r.json()}")
    except Exception as e:
        logging.error(f"setup_bot_commands owner error: {e}")

def migrate_reactivation_records():
    """Одноразовая (но безопасно повторяемая при каждом рестарте) чистка
    старых записей реактивации, созданных до того, как бот научился
    вытаскивать чистое ФИО/телефон/RT-код из карточки партнёра. Раньше
    в поле 'partner' могла целиком осесть вся карточка ('ФИО\\nтелефон /
    RT-код\\nИсточник') — из-за этого имя не совпадало с колонкой в отчёте
    по активациям. Разбираем заново то, что уже сохранено, без участия
    владельца и без повторной выдачи партнёров торговым."""
    try:
        db = load_db()
        reactivation = db.get("reactivation", {})
        if not reactivation:
            return
        changed = False
        for req in reactivation.values():
            raw = req.get("partner_full") or req.get("partner", "")
            info = extract_partner_info(raw)
            if not info["fio"]:
                continue
            if req.get("partner") != info["fio"]:
                req["partner"] = info["fio"]
                changed = True
            if not req.get("partner_full"):
                req["partner_full"] = info["full"]
                changed = True
            if not req.get("phone") and info["phone"]:
                req["phone"] = info["phone"]
                changed = True
            if not req.get("rt_code") and info["rt_code"]:
                req["rt_code"] = info["rt_code"]
                changed = True
        if changed:
            save_db(db)
            logging.info("Reactivation records migrated (cleaned old dirty names)")
    except Exception as e:
        logging.error(f"migrate_reactivation_records error: {e}")

@app.route("/reset-seen-subdealers", methods=["POST"])
def reset_seen_subdealers():
    """Сбрасывает память о том, кому уже отправляли уведомление про суба —
    на случай, если запись когда-то попала в 'уже видели' из-за старого
    бага (не находился контакт/ТП), а сама отправка так и не прошла.
    После сброса следующая заливка отчёта по привлечению пришлёт
    уведомления заново по всем актуальным записям в файле."""
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    db = load_db()
    count = len(db.get("seen_subdealers", []))
    db["seen_subdealers"] = []
    save_db(db)
    return jsonify({"status": "ok", "cleared": count})

@app.route("/setup-webhook")
def setup_webhook_endpoint():
    """Ручная перерегистрация webhook, на случай если авторегистрация при старте не сработала"""
    if not check_auth():
        return jsonify({"error": "Unauthorized"}), 401
    setup_webhook()
    setup_bot_commands()
    return jsonify({"status": "ok"})

# ── СТАРТ ────────────────────────────────────────────────────
# Выполняется при импорте модуля — то есть и при обычном запуске (`python bot.py`),
# и при запуске через gunicorn (который __main__ не вызывает и раньше пропускал этот шаг,
# из-за чего webhook приходилось регистрировать руками после каждого рестарта).
setup_webhook()
setup_bot_commands()
migrate_reactivation_records()

# Railway по умолчанию крутится в UTC — без явного часового пояса
# CHECKIN_HOURS считались бы по серверному времени, а не по Москве
_scheduler = BackgroundScheduler(timezone=MOSCOW_TZ)
_scheduler.add_job(check_reminders, "interval", minutes=15, id="valera_reminders")
_scheduler.add_job(check_reactivation_reminders, "interval", minutes=30, id="reactivation_reminders")

# Автоматическая рассылка запроса геолокации в заданные часы (CHECKIN_HOURS),
# только по будням — по выходным у ребят законный отдых, дёргать не нужно
_scheduler.add_job(
    request_all_checkins, "cron",
    day_of_week=CHECKIN_WORKDAYS, hour=CHECKIN_HOURS, minute=0, id="checkin_requests"
)
# Проверка пропущенных чек-инов
_scheduler.add_job(check_missed_checkins, "interval", minutes=10, id="checkin_missed")
_scheduler.add_job(
    send_daily_checkin_summary, "cron",
    day_of_week=CHECKIN_WORKDAYS, hour=DAILY_SUMMARY_HOUR, minute=0, id="daily_checkin_summary"
)

_scheduler.add_job(
    weekly_partner_digest, "cron",
    day_of_week="mon", hour=WEEKLY_DIGEST_HOUR, minute=0, id="weekly_partner_digest",
    misfire_grace_time=3600, coalesce=True
)

_scheduler.start()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
