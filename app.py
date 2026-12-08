"""Small Wildberries FBS stock synchronizer and status page."""
from __future__ import annotations

import csv
from collections import deque
import hashlib
import html
import io
import json
import logging
import os
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parent
POLL_SECONDS = 60
FILE_POLL_SECONDS = 1
STABLE_POLLS = 2
STALE_SECONDS = 3600
MAX_WORKERS = 20
MAX_BATCH = 1000


def load_env() -> dict[str, str]:
    values = dict(os.environ)
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values.setdefault(key.strip(), value.strip().strip("\"'"))
    return values


ENV = load_env()
DATA_DIR = Path(ENV.get("DATA_DIR", str(ROOT))).expanduser()
DATA_DIR.mkdir(parents=True, exist_ok=True)
STATE_FILE = DATA_DIR / "state.json"
LOG_FILE = DATA_DIR / "stocks.log"
INVALID_LOG_FILE = DATA_DIR / "stocks-invalid.log"
UNMATCHED_LOG_FILE = DATA_DIR / "stocks-unmatched.log"
CONFLICT_LOG_FILE = DATA_DIR / "stocks-conflicts.log"
FILE_EVENTS_FILE = DATA_DIR / "file-sync-events.jsonl"
SETTINGS_FILE = DATA_DIR / "settings.json"
TOKEN = ENV.get("WB_TOKEN", "").strip()
CONTENT_BASE = ENV.get("API_CONTENT", "https://content-api.essentq.ru").rstrip("/")
MARKET_BASE = ENV.get("URL_MARKETPLACE", "https://marketplace-api.essentq.ru").rstrip("/")
METHODS_BASE = ENV.get("API_METHODS", ENV.get("API_METHOTDS", "https://common-api.essentq.ru")).rstrip("/")
CSV_PATH = Path(ENV.get("STOCKS_FILE", str(ROOT / "stocks.csv"))).expanduser()
WAREHOUSE_ID = ""
WAREHOUSE_TOKEN = ""
WAREHOUSE_NAME = "Основной склад"
AUTO_SYNC_ENABLED = False
SYNC_STOP = threading.Event()
PASS_LOCK = threading.Lock()
AUTO_SYNC_THREAD: threading.Thread | None = None
HOST = ENV.get("HOST", "127.0.0.1")
PORT = int(ENV.get("PORT", "8001"))
HTTP_TIMEOUT_SECONDS = float(ENV.get("HTTP_TIMEOUT_SECONDS", "10"))
STOCK_REQUESTS_PER_SECOND = max(float(ENV.get("WB_STOCK_REQUESTS_PER_SECOND", "0.5")), 0.01)
STOCK_REQUEST_BURST = max(int(ENV.get("WB_STOCK_REQUEST_BURST", "1")), 1)
STOCK_MAX_IN_FLIGHT = max(int(ENV.get("WB_STOCK_MAX_IN_FLIGHT", "1")), 1)
STOCK_WINDOW_LIMIT = max(int(ENV.get("WB_STOCK_WINDOW_LIMIT", "1")), 1)
STOCK_WINDOW_SECONDS = max(float(ENV.get("WB_STOCK_WINDOW_SECONDS", "1")), 0.01)


class RequestRateLimiter:
    def __init__(self, requests_per_second: float, burst: int, max_in_flight: int, window_limit: int, window_seconds: float):
        self.rate = requests_per_second
        self.burst = burst
        self.window_limit = window_limit
        self.window_seconds = window_seconds
        self.tokens = float(burst)
        self.last_refill = time.monotonic()
        self.blocked_until = 0.0
        self.started_requests: deque[float] = deque()
        self.lock = threading.Lock()
        self.in_flight = threading.BoundedSemaphore(max_in_flight)

    def acquire(self) -> float:
        self.in_flight.acquire()
        started = time.monotonic()
        try:
            while True:
                with self.lock:
                    now = time.monotonic()
                    self.tokens = min(self.burst, self.tokens + (now - self.last_refill) * self.rate)
                    self.last_refill = now
                    while self.started_requests and now - self.started_requests[0] >= self.window_seconds:
                        self.started_requests.popleft()

                    wait_seconds = max(0.0, self.blocked_until - now)
                    if self.tokens < 1:
                        wait_seconds = max(wait_seconds, (1 - self.tokens) / self.rate)
                    if len(self.started_requests) >= self.window_limit:
                        wait_seconds = max(wait_seconds, self.window_seconds - (now - self.started_requests[0]))
                    if wait_seconds <= 0:
                        self.tokens -= 1
                        self.started_requests.append(now)
                        return now - started
                time.sleep(max(wait_seconds, 0.01))
        except BaseException:
            self.in_flight.release()
            raise

    def release(self) -> None:
        self.in_flight.release()

    def defer(self, seconds: float) -> None:
        with self.lock:
            self.blocked_until = max(self.blocked_until, time.monotonic() + max(seconds, 0.0))


STOCK_REQUEST_LIMITER = RequestRateLimiter(
    STOCK_REQUESTS_PER_SECOND,
    STOCK_REQUEST_BURST,
    STOCK_MAX_IN_FLIGHT,
    STOCK_WINDOW_LIMIT,
    STOCK_WINDOW_SECONDS,
)

try:
    saved_settings = json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
    CONTENT_BASE = str(saved_settings.get("content", CONTENT_BASE)).rstrip("/")
    MARKET_BASE = str(saved_settings.get("market", MARKET_BASE)).rstrip("/")
    METHODS_BASE = str(saved_settings.get("common", METHODS_BASE)).rstrip("/")
except (OSError, ValueError):
    pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8"), logging.StreamHandler()],
)
log = logging.getLogger("stocks")
http_log = logging.getLogger("stocks.http")
http_log.setLevel(logging.INFO)
http_log.propagate = False
http_log.addHandler(logging.FileHandler(DATA_DIR / "http.log", encoding="utf-8"))
request_context = threading.local()
invalid_log = logging.getLogger("invalid-stocks")
invalid_log.setLevel(logging.WARNING)
invalid_log.propagate = False
invalid_log.addHandler(logging.FileHandler(INVALID_LOG_FILE, encoding="utf-8"))
unmatched_log = logging.getLogger("unmatched-stocks")
unmatched_log.setLevel(logging.WARNING)
unmatched_log.propagate = False
unmatched_log.addHandler(logging.FileHandler(UNMATCHED_LOG_FILE, encoding="utf-8"))
conflict_log = logging.getLogger("conflicting-stocks")
conflict_log.setLevel(logging.WARNING)
conflict_log.propagate = False
conflict_log.addHandler(logging.FileHandler(CONFLICT_LOG_FILE, encoding="utf-8"))

lock = threading.RLock()
event_lock = threading.Lock()
status: dict = {
    "started_at": datetime.now(timezone.utc).isoformat(),
    "last_pass_at": None,
    "last_success_at": None,
    "last_source_mtime": None,
    "last_source_sha256": None,
    "last_source_bytes": None,
    "last_source": None,
    "last_pass_id": None,
    "last_pass_state": "idle",
    "last_pass_started_at": None,
    "last_pass_finished_at": None,
    "last_file_sha256": None,
    "last_file_bytes": None,
    "last_verified_at": None,
    "products_total": 0,
    "products_updated": 0,
    "products_verified": 0,
    "products_failed": 0,
    "products_skipped_unmatched": 0,
    "products_skipped_conflicts": 0,
    "rows_skipped": 0,
    "invalid_rows": [],
    "unmatched_items": [],
    "conflict_items": [],
    "failed_items": [],
    "last_error": None,
    "last_warning": None,
    "running": False,
    "sync_enabled": False,
    "check_state": "idle",
    "check_stage": None,
    "check_started_at": None,
    "check_elapsed_ms": None,
    "check_error": None,
    "check_warning": None,
    "check_ready": False,
    "attempt": 0,
}
known_rows: list[dict[str, int | str]] = []
BARCODE_MAP: dict[str, int] = {}


def _read_state() -> None:
    global known_rows, BARCODE_MAP, AUTO_SYNC_ENABLED
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        rows = data.get("rows", [])
        if isinstance(rows, list):
            known_rows = rows
            status["last_source_mtime"] = data.get("source_mtime")
            status["last_source_sha256"] = data.get("source_sha256")
            status["last_source_bytes"] = data.get("source_bytes")
        cached_map = data.get("barcode_map", {})
        if isinstance(cached_map, dict):
            BARCODE_MAP = {str(k): int(v) for k, v in cached_map.items()}
        AUTO_SYNC_ENABLED = bool(data.get("sync_enabled", False))
        status["sync_enabled"] = AUTO_SYNC_ENABLED
    except (OSError, ValueError):
        pass


def _save_state(rows: list[dict], source_mtime: float | None, sync_enabled: bool | None = None, source_sha256: str | None = None, source_bytes: int | None = None) -> None:
    if sync_enabled is None:
        sync_enabled = AUTO_SYNC_ENABLED
    if source_sha256 is None:
        source_sha256 = status.get("last_source_sha256")
    if source_bytes is None:
        source_bytes = status.get("last_source_bytes")
    temp = STATE_FILE.with_suffix(".tmp")
    temp.write_text(json.dumps({"rows": rows, "source_mtime": source_mtime, "source_sha256": source_sha256, "source_bytes": source_bytes, "sync_enabled": sync_enabled, "barcode_map": BARCODE_MAP}, ensure_ascii=False), encoding="utf-8")
    temp.replace(STATE_FILE)


def _save_api_settings(data: dict[str, str]) -> None:
    temp = SETTINGS_FILE.with_suffix(".tmp")
    temp.write_text(json.dumps({"content": data["content"], "market": data["market"], "common": data["common"]}), encoding="utf-8")
    temp.replace(SETTINGS_FILE)


def parse_csv(path: Path) -> tuple[list[dict[str, int | str]], list[dict[str, str | int]], str, int]:
    started = time.monotonic()
    trace_id = getattr(request_context, "id", "-")
    # Read a single byte snapshot and reject it if the file changed during the read.
    before = path.stat()
    raw = path.read_bytes()
    after = path.stat()
    signature_before = (before.st_size, before.st_mtime_ns)
    signature_after = (after.st_size, after.st_mtime_ns)
    if signature_before != signature_after or len(raw) != after.st_size:
        raise RuntimeError("CSV изменился во время чтения; отложил обработку")
    source_text = raw.decode("utf-8-sig")
    f = io.StringIO(source_text, newline="")
    sample = source_text[:4096]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=";,\t")
    except csv.Error:
        dialect = csv.excel
        dialect.delimiter = ";"
    reader = csv.reader(f, dialect)
    rows = list(reader)
    if not rows:
        raise ValueError("CSV пустой")
    header = [re.sub(r"\s+", "", cell).lower() for cell in rows[0]]
    barcode_idx = next((i for i, x in enumerate(header) if x in {"баркод", "barcode", "штрихкод", "sku"}), None)
    amount_idx = next((i for i, x in enumerate(header) if x in {"остаток", "количество", "amount", "stock", "qty"}), None)
    start = 1 if barcode_idx is not None and amount_idx is not None else 0
    barcode_idx = 0 if barcode_idx is None else barcode_idx
    amount_idx = 1 if amount_idx is None else amount_idx
    result: dict[str, int] = {}
    invalid_rows: list[dict[str, str | int]] = []
    for line_no, row in enumerate(rows[start:], start + 1):
        if not row or len(row) <= max(barcode_idx, amount_idx):
            continue
        barcode = row[barcode_idx].strip()
        if not barcode:
            continue
        raw_amount = row[amount_idx].strip()
        try:
            amount = int(raw_amount)
        except ValueError:
            invalid_rows.append({"line": line_no, "barcode": barcode, "amount": raw_amount, "reason": "остаток не является целым числом"})
            continue
        if amount < 0:
            invalid_rows.append({"line": line_no, "barcode": barcode, "amount": raw_amount, "reason": "отрицательный остаток"})
            continue
        result[barcode] = amount
    products = [{"barcode": barcode, "amount": amount} for barcode, amount in result.items()]
    file_sha256 = hashlib.sha256(raw).hexdigest()
    log.info("trace=%s stage=csv_parse.complete elapsed_ms=%d file_bytes=%d csv_rows=%d unique_valid=%d skipped=%d sha256=%s", trace_id, int((time.monotonic() - started) * 1000), len(raw), len(rows) - start, len(products), len(invalid_rows), file_sha256)
    return products, invalid_rows, file_sha256, len(raw)


def record_invalid_rows(rows: list[dict[str, str | int]]) -> None:
    for row in rows:
        invalid_log.warning("line=%s barcode=%s amount=%r reason=%s", row["line"], row["barcode"], row["amount"], row["reason"])


def record_unmatched_items(items: list[dict[str, str]]) -> None:
    trace_id = getattr(request_context, "id", "-")
    for item in items:
        unmatched_log.warning("trace=%s barcode=%s reason=%s", trace_id, item["barcode"], item["reason"])


def record_conflict_items(items: list[dict]) -> None:
    trace_id = getattr(request_context, "id", "-")
    for item in items:
        conflict_log.warning("trace=%s chrtId=%s barcodes=%s amounts=%s reason=%s", trace_id, item["chrtId"], item["barcodes"], item["amounts"], item["reason"])


def record_file_event(event: str, pass_info: dict, **fields) -> None:
    record = {
        "event": event,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **pass_info,
        **fields,
    }
    try:
        with event_lock:
            with FILE_EVENTS_FILE.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
                handle.flush()
    except OSError:
        log.exception("file_event_log_write_failed event=%s pass_id=%s", event, pass_info.get("pass_id"))
    log.info("file_event=%s pass_id=%s sha256=%s details=%s", event, pass_info.get("pass_id"), pass_info.get("file_sha256"), json.dumps(fields, ensure_ascii=False, sort_keys=True))


def wait_for_stable_file(timeout: float = 10.0) -> None:
    started = time.monotonic()
    trace_id = getattr(request_context, "id", "-")
    log.info("trace=%s stage=file_stability.start path=%s timeout_seconds=%.1f", trace_id, CSV_PATH, timeout)
    deadline = time.monotonic() + timeout
    previous = None
    stable = 0
    while time.monotonic() < deadline:
        current = _file_signature()
        if current not in (None, (-1, -1)) and current == previous:
            stable += 1
            if stable >= STABLE_POLLS:
                log.info("trace=%s stage=file_stability.ok elapsed_ms=%d size=%d mtime_ns=%d", trace_id, int((time.monotonic() - started) * 1000), current[0], current[1])
                return
        else:
            stable = 1 if current not in (None, (-1, -1)) else 0
        previous = current
        time.sleep(FILE_POLL_SECONDS)
    elapsed_ms = int((time.monotonic() - started) * 1000)
    log.error("trace=%s stage=file_stability.failed elapsed_ms=%d last_signature=%s", trace_id, elapsed_ms, previous)
    raise TimeoutError(f"CSV не стал стабильным за {elapsed_ms} мс")


def request_json(url: str, method: str, body: dict | None = None, label: str = "WB") -> tuple[int, str]:
    started = time.monotonic()
    trace_id = getattr(request_context, "id", "-")
    pass_id = getattr(request_context, "pass_id", "-")
    batch_no = getattr(request_context, "batch_no", "-")
    headers = {"Authorization": TOKEN, "Content-Type": "application/json", "Accept": "application/json"}
    payload = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
    # Full diagnostic headers are recorded except the bearer token.
    logged_headers = {**headers, "Authorization": "<redacted>"}
    http_log.info("trace=%s pass_id=%s batch=%s request label=%s method=%s url=%s headers=%s body=%s", trace_id, pass_id, batch_no, label, method, url, json.dumps(logged_headers), payload.decode("utf-8") if payload else "")
    log.info("trace=%s pass_id=%s batch=%s stage=http.start label=%s method=%s url=%s timeout_seconds=%.1f request_bytes=%d", trace_id, pass_id, batch_no, label, method, url, HTTP_TIMEOUT_SECONDS, len(payload or b""))
    req = Request(url, data=payload, headers=headers, method=method)
    try:
        with urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as response:
            text = response.read().decode("utf-8", errors="replace")
            elapsed_ms = int((time.monotonic() - started) * 1000)
            http_log.info("trace=%s pass_id=%s batch=%s response label=%s status=%s headers=%s body=%s", trace_id, pass_id, batch_no, label, response.status, dict(response.headers), text)
            log.info("trace=%s pass_id=%s batch=%s stage=http.complete label=%s status=%s elapsed_ms=%d response_bytes=%d", trace_id, pass_id, batch_no, label, response.status, elapsed_ms, len(text.encode("utf-8")))
            return response.status, text
    except HTTPError as exc:
        text = exc.read().decode("utf-8", errors="replace")
        if label in {"stock update", "stock verification"} and exc.code == 429:
            retry_values = []
            for name in ("X-Ratelimit-Retry", "X-Ratelimit-Reset", "Retry-After"):
                try:
                    retry_values.append(float(exc.headers.get(name, "0")))
                except (TypeError, ValueError):
                    continue
            STOCK_REQUEST_LIMITER.defer(max(max(retry_values, default=0.0), 1.0))
        elapsed_ms = int((time.monotonic() - started) * 1000)
        http_log.error("trace=%s pass_id=%s batch=%s response label=%s status=%s headers=%s body=%s", trace_id, pass_id, batch_no, label, exc.code, dict(exc.headers), text)
        log.error("trace=%s pass_id=%s batch=%s stage=http.http_error label=%s status=%s elapsed_ms=%d response_bytes=%d", trace_id, pass_id, batch_no, label, exc.code, elapsed_ms, len(text.encode("utf-8")))
        return exc.code, text
    except (URLError, TimeoutError, OSError) as exc:
        elapsed_ms = int((time.monotonic() - started) * 1000)
        reason = getattr(exc, "reason", exc)
        log.error("trace=%s pass_id=%s batch=%s stage=http.transport_error label=%s url=%s elapsed_ms=%d error_type=%s reason=%s", trace_id, pass_id, batch_no, label, url, elapsed_ms, type(exc).__name__, reason)
        raise


def get_fbs_warehouses() -> list[dict[str, str | int]]:
    code, text = request_json(f"{MARKET_BASE}/api/v3/warehouses", "GET", label="read seller warehouses")
    if code != 200:
        raise RuntimeError(f"Не удалось прочитать список складов: HTTP {code}: {text[:500]}")
    data = json.loads(text or "[]")
    if not isinstance(data, list):
        raise RuntimeError("WB вернул неожиданный формат списка складов")
    result = []
    for item in data:
        try:
            is_fbs = int(item.get("deliveryType", 0)) == 1
            is_regular_cargo = int(item.get("cargoType", 1)) != 2
            is_active = not item.get("isDeleting", False)
            warehouse_id = int(item["id"])
        except (KeyError, TypeError, ValueError):
            continue
        if is_fbs and is_regular_cargo and is_active:
            name = str(item.get("name") or f"Склад {warehouse_id}")
            detail = str(item.get("address") or item.get("city") or "").strip()
            result.append({"id": warehouse_id, "name": f"{name} — {detail}" if detail else name})
    return result


def load_barcode_map() -> dict[str, int]:
    """Fetch all WB cards and map seller barcodes (skus) to size chrtIds."""
    started = time.monotonic()
    mapping: dict[str, int] = {}
    cursor: dict = {"limit": 100}
    page_number = 0
    card_count = 0
    while True:
        page_number += 1
        page_started = time.monotonic()
        log.info("trace=%s stage=barcode_mapping.page.start page=%d cursor=%s", getattr(request_context, "id", "-"), page_number, cursor)
        body = {"settings": {"cursor": cursor, "filter": {"withPhoto": -1}}}
        code, text = request_json(f"{CONTENT_BASE}/content/v2/get/cards/list", "POST", body, "content cards")
        if code < 200 or code >= 300:
            raise RuntimeError(f"Не удалось загрузить карточки WB: HTTP {code}: {text[:500]}")
        data = json.loads(text or "{}")
        cards = data.get("cards", [])
        card_count += len(cards)
        for card in cards:
            for size in card.get("sizes", []):
                chrt = size.get("chrtID", size.get("chrtId"))
                if chrt is None:
                    continue
                for sku in size.get("skus", []):
                    mapping[str(sku).strip()] = int(chrt)
        next_cursor = data.get("cursor", {})
        log.info("trace=%s stage=barcode_mapping.page.complete page=%d cards=%d mapped_barcodes=%d elapsed_ms=%d", getattr(request_context, "id", "-"), page_number, len(cards), len(mapping), int((time.monotonic() - page_started) * 1000))
        if len(cards) < cursor["limit"] or not next_cursor.get("updatedAt") or not next_cursor.get("nmID"):
            break
        cursor = {"limit": 100, "updatedAt": next_cursor["updatedAt"], "nmID": next_cursor["nmID"]}
    if not mapping:
        raise RuntimeError("WB не вернул сопоставлений баркод → chrtId")
    log.info("trace=%s stage=barcode_mapping.complete pages=%d cards=%d mapped_barcodes=%d elapsed_ms=%d", getattr(request_context, "id", "-"), page_number, card_count, len(mapping), int((time.monotonic() - started) * 1000))
    return mapping


def batches(rows: list[dict], id_map: dict[str, int]) -> tuple[list[list[dict]], list[dict], list[dict]]:
    errors = []
    by_chrt: dict[int, list[dict]] = {}
    for row in rows:
        chrt = id_map.get(str(row["barcode"]))
        if chrt is None:
            errors.append({"barcode": row["barcode"], "reason": "Баркод отсутствует в карточках WB"})
        else:
            by_chrt.setdefault(chrt, []).append(row)
    stocks = []
    conflicts = []
    for chrt, mapped_rows in by_chrt.items():
        amounts = {int(row["amount"]) for row in mapped_rows}
        if len(amounts) > 1:
            conflicts.append({
                "chrtId": chrt,
                "barcodes": [str(row["barcode"]) for row in mapped_rows],
                "amounts": sorted(amounts),
                "reason": "Разные остатки у баркодов, сопоставленных одному chrtId",
            })
            continue
        stocks.append({"chrtId": chrt, "amount": amounts.pop()})
    return [stocks[i:i + MAX_BATCH] for i in range(0, len(stocks), MAX_BATCH)], errors, conflicts


def _rate_limited_stock_request(method: str, body: dict, label: str, request_meta: dict | None) -> tuple[int, str]:
    if not WAREHOUSE_ID:
        raise RuntimeError("Не задан ID основного склада")
    old_pass_id = getattr(request_context, "pass_id", None)
    old_batch = getattr(request_context, "batch_no", None)
    request_context.pass_id = (request_meta or {}).get("pass_id", "-")
    request_context.batch_no = (request_meta or {}).get("batch_no", "-")
    wait_seconds = STOCK_REQUEST_LIMITER.acquire()
    try:
        if wait_seconds >= 0.05:
            log.info("trace=%s pass_id=%s stage=stock_rate_limit.wait elapsed_ms=%d", getattr(request_context, "id", "-"), request_context.pass_id, int(wait_seconds * 1000))
        return request_json(f"{MARKET_BASE}/api/v3/stocks/{WAREHOUSE_ID}", method, body, label)
    finally:
        STOCK_REQUEST_LIMITER.release()
        if old_pass_id is None:
            request_context.__dict__.pop("pass_id", None)
        else:
            request_context.pass_id = old_pass_id
        if old_batch is None:
            request_context.__dict__.pop("batch_no", None)
        else:
            request_context.batch_no = old_batch


def send_batch(batch: list[dict], pass_id: str, batch_no: int) -> tuple[bool, str]:
    try:
        code, body = _rate_limited_stock_request(
            "PUT", {"stocks": batch}, "stock update", {"pass_id": pass_id, "batch_no": batch_no}
        )
        return (code == 204, "" if code == 204 else f"HTTP {code}: {body[:500]}")
    except Exception as exc:
        return False, str(exc)


def verify_stock_batch(batch: list[dict], pass_id: str, batch_no: int) -> tuple[bool, str]:
    expected: dict[int, int] = {int(item["chrtId"]): int(item["amount"]) for item in batch}
    try:
        code, text = _rate_limited_stock_request(
            "POST", {"chrtIds": list(expected)}, "stock verification", {"pass_id": pass_id, "batch_no": batch_no}
        )
    except Exception as exc:
        return False, str(exc)
    if code != 200:
        return False, f"Проверка остатков HTTP {code}: {text[:300]}"
    try:
        payload = json.loads(text or "{}")
        actual = {int(item["chrtId"]): int(item["amount"]) for item in payload.get("stocks", [])}
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        return False, f"Не удалось разобрать ответ проверки остатков: {exc}"
    mismatches = [
        {"chrtId": chrt_id, "expected": amount, "actual": actual.get(chrt_id, 0)}
        for chrt_id, amount in expected.items()
        if actual.get(chrt_id, 0) != amount
    ]
    if mismatches:
        return False, f"Проверка не совпала для {len(mismatches)} размеров: {json.dumps(mismatches[:10], ensure_ascii=False)}"
    return True, ""


def send_full_pass(rows: list[dict], pass_info: dict) -> None:
    global known_rows, BARCODE_MAP
    pass_id = pass_info["pass_id"]
    missing: list[dict[str, str]] = []
    known_rows = rows
    _save_state(rows, status.get("last_source_mtime"))
    with lock:
        status["running"] = True
        status["last_pass_id"] = pass_id
        status["last_pass_state"] = "sending"
        status["last_pass_started_at"] = pass_info["started_at"]
        status["last_pass_finished_at"] = None
        status["last_file_sha256"] = pass_info.get("file_sha256")
        status["last_file_bytes"] = pass_info.get("file_bytes")
        status["last_verified_at"] = None
        status["products_total"] = len(rows)
        status["products_updated"] = 0
        status["products_verified"] = 0
        status["products_failed"] = 0
        status["products_skipped_unmatched"] = 0
        status["products_skipped_conflicts"] = 0
        status["unmatched_items"] = []
        status["conflict_items"] = []
        status["failed_items"] = []
        status["last_error"] = None
        status["last_warning"] = None
    request_context.pass_id = pass_id
    record_file_event("FILE_PASS_STARTED", pass_info, products_total=len(rows), invalid_rows=pass_info.get("invalid_rows", 0))
    try:
        if not WAREHOUSE_ID:
            raise RuntimeError("Сначала нажмите «Проверка» и выберите склад FBS")
        log.info("trace=%s stage=stock_pass.start source=%s products=%d warehouse_name=%s", getattr(request_context, "id", "-"), status.get("last_source"), len(rows), WAREHOUSE_NAME)
        if not BARCODE_MAP:
            BARCODE_MAP = load_barcode_map()
        grouped, missing, conflicts = batches(rows, BARCODE_MAP)
        if missing:
            BARCODE_MAP = load_barcode_map()
            grouped, missing, conflicts = batches(rows, BARCODE_MAP)
        _save_state(rows, status.get("last_source_mtime"))
        record_unmatched_items(missing)
        record_conflict_items(conflicts)
        with lock:
            status["products_skipped_unmatched"] = len(missing)
            status["products_skipped_conflicts"] = len(conflicts)
            status["unmatched_items"] = missing[:500]
            status["conflict_items"] = conflicts[:500]
            warnings = []
            if missing:
                warnings.append(f"Пропущено баркодов без карточек WB: {len(missing)}")
            if conflicts:
                warnings.append(f"Пропущено конфликтов остатков для размеров WB: {len(conflicts)}")
            status["last_warning"] = "; ".join(warnings) or None
            status["products_failed"] = 0
            status["failed_items"] = []
        mapped_count = sum(len(batch) for batch in grouped)
        pass_info["products_mapped"] = mapped_count
        pass_info["skipped_unmatched"] = len(missing)
        pass_info["skipped_conflicts"] = len(conflicts)
        pass_info["skipped_invalid"] = pass_info.get("invalid_rows", 0)
        record_file_event("FILE_PASS_MAPPED", pass_info, batches=len(grouped), skipped_conflicts=conflicts)
        if not grouped:
            error = "Нет сопоставленных баркодов; остатки не отправлялись"
            with lock:
                status["last_pass_at"] = datetime.now(timezone.utc).isoformat()
                status["last_pass_finished_at"] = status["last_pass_at"]
                status["last_pass_state"] = "failed"
                status["last_error"] = error
            record_file_event("FILE_PASS_FAILED", pass_info, error=error)
            log.error("trace=%s pass_id=%s stage=stock_pass.empty matched=0 skipped_unmatched=%d", getattr(request_context, "id", "-"), pass_id, len(missing))
            return
        attempt = 0
        log.info(
            "trace=%s stage=stock_batches.ready batches=%d batch_size_max=%d workers=%d max_in_flight=%d rate_per_second=%.3f burst=%d window_limit=%d window_seconds=%.1f",
            getattr(request_context, "id", "-"), len(grouped), MAX_BATCH, min(MAX_WORKERS, len(grouped)), STOCK_MAX_IN_FLIGHT,
            STOCK_REQUESTS_PER_SECOND, STOCK_REQUEST_BURST, STOCK_WINDOW_LIMIT, STOCK_WINDOW_SECONDS,
        )
        while True:
            if SYNC_STOP.is_set():
                error = "Проход остановлен пользователем"
                with lock:
                    status["last_pass_state"] = "stopped"
                    status["last_pass_finished_at"] = datetime.now(timezone.utc).isoformat()
                    status["last_error"] = error
                record_file_event("FILE_PASS_STOPPED", pass_info, attempt=attempt, error=error)
                break
            attempt += 1
            with lock:
                status["attempt"] = attempt
            batch_errors: list[dict] = []
            failed_stage = "upload"
            with ThreadPoolExecutor(max_workers=min(MAX_WORKERS, len(grouped))) as pool:
                futures = {pool.submit(send_batch, batch, pass_id, index): index for index, batch in enumerate(grouped, 1)}
                for future in as_completed(futures):
                    index = futures[future]
                    ok, error = future.result()
                    if not ok:
                        batch_errors.append({"batch": index, "reason": error})
            if not batch_errors:
                record_file_event("FILE_PUTS_ACCEPTED", pass_info, attempt=attempt, batches=len(grouped), products=mapped_count)
                with lock:
                    status["last_pass_state"] = "verifying"
                    status["products_updated"] = mapped_count
                verification_errors: list[dict] = []
                verified_count = 0
                with ThreadPoolExecutor(max_workers=min(MAX_WORKERS, len(grouped))) as pool:
                    futures = {pool.submit(verify_stock_batch, batch, pass_id, index): index for index, batch in enumerate(grouped, 1)}
                    for future in as_completed(futures):
                        index = futures[future]
                        ok, error = future.result()
                        if not ok:
                            verification_errors.append({"batch": index, "reason": error})
                        else:
                            verified_count += len(grouped[index - 1])
                            with lock:
                                status["products_verified"] = verified_count
                if not verification_errors:
                    completed_at = datetime.now(timezone.utc).isoformat()
                    with lock:
                        status["products_updated"] = mapped_count
                        status["products_verified"] = mapped_count
                        status["products_failed"] = 0
                        status["failed_items"] = []
                        status["last_pass_at"] = completed_at
                        status["last_pass_finished_at"] = completed_at
                        status["last_pass_state"] = "success"
                        status["last_success_at"] = completed_at
                        status["last_verified_at"] = completed_at
                        status["last_error"] = None
                    record_file_event(
                        "FILE_SYNC_SUCCESS", pass_info, attempt=attempt, batches=len(grouped),
                        products_sent=mapped_count, products_verified=mapped_count,
                        skipped_unmatched=len(missing), skipped_conflicts=len(conflicts),
                        skipped_invalid=pass_info.get("invalid_rows", 0),
                    )
                    break
                batch_errors = verification_errors
                failed_stage = "verification"

            with lock:
                status["last_pass_state"] = "retrying"
                status["products_updated"] = 0
                status["products_verified"] = 0
                status["products_failed"] = sum(len(batch) for batch in grouped)
                status["failed_items"] = batch_errors
                status["last_error"] = "; ".join(x["reason"] for x in batch_errors[:5])
            delay = min(60, attempt * 5)
            log.error("trace=%s pass_id=%s stage=stock_pass.retry phase=%s attempt=%d failed_batches=%d next_retry_seconds=%d", getattr(request_context, "id", "-"), pass_id, failed_stage, attempt, len(batch_errors), delay)
            record_file_event("FILE_SYNC_RETRY", pass_info, phase=failed_stage, attempt=attempt, failed_batches=batch_errors, next_retry_seconds=delay)
            if SYNC_STOP.wait(delay):
                continue
        log.info("trace=%s pass_id=%s stage=stock_pass.complete attempt=%d sent=%d verified=%d failed=%d state=%s", getattr(request_context, "id", "-"), pass_id, attempt, status.get("products_updated"), status.get("products_verified"), status.get("products_failed"), status.get("last_pass_state"))
    except Exception as exc:
        with lock:
            status["last_error"] = str(exc)
            status["products_failed"] = max(0, len(rows) - len(missing))
            status["failed_items"] = [{"reason": str(exc)}]
            status["last_pass_state"] = "failed"
            status["last_pass_finished_at"] = datetime.now(timezone.utc).isoformat()
        record_file_event("FILE_PASS_FAILED", pass_info, error=str(exc), products_failed=status.get("products_failed"))
        log.exception("Pass failed")
    finally:
        with lock:
            status["running"] = False
        if hasattr(request_context, "pass_id"):
            del request_context.pass_id


def run_once() -> None:
    pass_info = {
        "pass_id": uuid.uuid4().hex,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "file_name": CSV_PATH.name,
        "source": "csv",
        "file_sha256": None,
        "file_bytes": None,
        "source_mtime": None,
        "fingerprint_kind": "source_file",
    }
    source_mtime = None
    rows = None
    invalid_rows: list[dict] = []
    source = "csv"
    source_sha256 = None
    source_bytes = None
    try:
        if CSV_PATH.exists():
            source_mtime = CSV_PATH.stat().st_mtime
            if time.time() - source_mtime <= STALE_SECONDS:
                wait_for_stable_file()
                rows, invalid_rows, source_sha256, source_bytes = parse_csv(CSV_PATH)
                record_invalid_rows(invalid_rows)
                with lock:
                    status["rows_skipped"] = len(invalid_rows)
                    status["invalid_rows"] = invalid_rows[:500]
                # Save the latest valid data before contacting WB; fallback remains available on outage.
                with lock:
                    status["last_source_mtime"] = source_mtime
                    status["last_source_sha256"] = source_sha256
                    status["last_source_bytes"] = source_bytes
                _save_state(rows, source_mtime, source_sha256=source_sha256, source_bytes=source_bytes)
            else:
                source = "stale fallback: amount=1"
                source_sha256 = status.get("last_source_sha256")
                source_bytes = status.get("last_source_bytes")
                if source_sha256 is None:
                    pass_info["fingerprint_kind"] = "cached_snapshot"
        else:
            source = "missing-file fallback: amount=1"
            source_sha256 = status.get("last_source_sha256")
            source_bytes = status.get("last_source_bytes")
            if source_sha256 is None:
                pass_info["fingerprint_kind"] = "cached_snapshot"
    except Exception as exc:
        pass_info.update({"source": source, "source_mtime": source_mtime, "finished_at": datetime.now(timezone.utc).isoformat()})
        with lock:
            status["last_pass_at"] = datetime.now(timezone.utc).isoformat()
            status["last_error"] = f"CSV не отправлен: {exc}"
            status["products_failed"] = 0
            status["failed_items"] = [{"reason": str(exc)}]
            status["last_pass_id"] = pass_info["pass_id"]
            status["last_pass_state"] = "rejected"
            status["last_pass_started_at"] = pass_info["started_at"]
            status["last_pass_finished_at"] = pass_info["finished_at"]
            status["last_file_sha256"] = None
        record_file_event("FILE_PASS_REJECTED", pass_info, error=str(exc))
        log.exception("CSV read failed; update skipped")
        return
    if source_sha256 is None:
        source_sha256 = hashlib.sha256(json.dumps(rows or known_rows, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()
        pass_info["fingerprint_kind"] = "cached_snapshot"
    pass_info.update({
        "source": source,
        "source_mtime": source_mtime if source_mtime is not None else status.get("last_source_mtime"),
        "file_sha256": source_sha256,
        "file_bytes": source_bytes,
        "invalid_rows": len(invalid_rows),
    })
    if rows == []:
        error = "В CSV нет корректных строк для отправки; API не вызывался"
        pass_info["finished_at"] = datetime.now(timezone.utc).isoformat()
        with lock:
            status["last_pass_at"] = datetime.now(timezone.utc).isoformat()
            status["last_error"] = error
            status["last_pass_id"] = pass_info["pass_id"]
            status["last_pass_state"] = "rejected"
            status["last_pass_started_at"] = pass_info["started_at"]
            status["last_pass_finished_at"] = pass_info["finished_at"]
            status["last_file_sha256"] = source_sha256
            status["last_file_bytes"] = source_bytes
        record_file_event("FILE_PASS_REJECTED", pass_info, error=error)
        return
    if rows is None:
        if not known_rows:
            error = "Нет CSV и нет сохранённого списка товаров для аварийной отправки остатка 1"
            pass_info["finished_at"] = datetime.now(timezone.utc).isoformat()
            with lock:
                status["last_pass_at"] = datetime.now(timezone.utc).isoformat()
                status["last_error"] = error
                status["last_pass_id"] = pass_info["pass_id"]
                status["last_pass_state"] = "rejected"
                status["last_pass_started_at"] = pass_info["started_at"]
                status["last_pass_finished_at"] = pass_info["finished_at"]
                status["last_file_sha256"] = source_sha256
                status["last_file_bytes"] = source_bytes
            record_file_event("FILE_PASS_REJECTED", pass_info, error=error)
            log.error("No source file or cached product list available")
            return
        rows = [{"barcode": row["barcode"], "amount": 1} for row in known_rows]
    with lock:
        status["last_source"] = source
    log.info("Starting stock pass source=%s products=%d", source, len(rows))
    send_full_pass(rows, pass_info)


def _file_signature() -> tuple[int, int] | None:
    try:
        stat = CSV_PATH.stat()
        return stat.st_size, stat.st_mtime_ns
    except FileNotFoundError:
        return None
    except OSError as exc:
        log.warning("Не удалось проверить CSV: %s", exc)
        return (-1, -1)


def _file_digest() -> str | None:
    try:
        before = CSV_PATH.stat()
        raw = CSV_PATH.read_bytes()
        after = CSV_PATH.stat()
    except OSError:
        return None
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns) or len(raw) != after.st_size:
        return None
    return hashlib.sha256(raw).hexdigest()


def _run_serialized() -> bool:
    if not PASS_LOCK.acquire(blocking=False):
        return False
    previous_trace = getattr(request_context, "id", "-")
    request_context.id = uuid.uuid4().hex[:10]
    try:
        log.info("trace=%s stage=auto_pass.start", request_context.id)
        run_once()
        return True
    finally:
        log.info("trace=%s stage=auto_pass.finish", request_context.id)
        request_context.id = previous_trace
        PASS_LOCK.release()


def _start_auto_sync() -> None:
    global AUTO_SYNC_ENABLED, AUTO_SYNC_THREAD
    if AUTO_SYNC_THREAD is not None and AUTO_SYNC_THREAD.is_alive():
        if not SYNC_STOP.is_set():
            return
        AUTO_SYNC_THREAD.join(timeout=2)
    with lock:
        AUTO_SYNC_ENABLED = True
        status["sync_enabled"] = True
    _save_state(known_rows, status.get("last_source_mtime"), sync_enabled=True)
    SYNC_STOP.clear()
    AUTO_SYNC_THREAD = threading.Thread(target=_auto_sync_loop, name="stocks-file-poller", daemon=True)
    AUTO_SYNC_THREAD.start()
    log.info("Automatic stock sync enabled; polling the exchange directory")


def _stop_auto_sync() -> None:
    global AUTO_SYNC_ENABLED
    with lock:
        AUTO_SYNC_ENABLED = False
        status["sync_enabled"] = False
    SYNC_STOP.set()
    _save_state(known_rows, status.get("last_source_mtime"), sync_enabled=False)
    log.info("Automatic stock sync disabled")


def _auto_sync_loop() -> None:
    processed_signature = _file_signature()
    last_digest = _file_digest()
    candidate_signature = None
    stable_count = 0
    last_reconcile = time.monotonic()
    signature = processed_signature
    initial_stale = signature is None
    if signature not in (None, (-1, -1)):
        try:
            initial_stale = time.time() - CSV_PATH.stat().st_mtime > STALE_SECONDS
        except OSError:
            initial_stale = True
    fallback_applied = initial_stale

    while not SYNC_STOP.wait(FILE_POLL_SECONDS):
        current = _file_signature()
        if current == (-1, -1):
            continue
        try:
            stale = current is None or time.time() - CSV_PATH.stat().st_mtime > STALE_SECONDS
        except OSError:
            stale = current is None

        if stale:
            candidate_signature = None
            stable_count = 0
            if not fallback_applied:
                if _run_serialized():
                    processed_signature = current
                    fallback_applied = True
                    last_digest = _file_digest()
            continue

        fallback_applied = False
        if current != processed_signature:
            if current == candidate_signature:
                stable_count += 1
            else:
                candidate_signature = current
                stable_count = 1
            if stable_count >= STABLE_POLLS:
                if _run_serialized():
                    processed_signature = current
                    last_digest = _file_digest()
                candidate_signature = None
                stable_count = 0
        else:
            candidate_signature = None
            stable_count = 0

        if time.monotonic() - last_reconcile >= POLL_SECONDS:
            last_reconcile = time.monotonic()
            digest = _file_digest()
            if digest is not None and digest != last_digest and not status.get("running"):
                if _run_serialized():
                    processed_signature = _file_signature()
                    last_digest = _file_digest()


def _resume_auto_sync() -> None:
    global WAREHOUSE_ID, WAREHOUSE_TOKEN
    if not TOKEN:
        with lock:
            status["last_error"] = "Автосинхронизация включена, но WB_TOKEN отсутствует в .env"
        return
    try:
        matches = [w for w in get_fbs_warehouses() if str(w["name"]).casefold() == WAREHOUSE_NAME.casefold()]
        if len(matches) != 1:
            raise RuntimeError(f"Не найден ровно один склад «{WAREHOUSE_NAME}»")
        WAREHOUSE_ID = str(matches[0]["id"])
        WAREHOUSE_TOKEN = TOKEN
        if _run_serialized():
            _start_auto_sync()
    except Exception as exc:
        log.exception("Could not resume automatic stock sync")
        with lock:
            status["last_error"] = str(exc)


def _set_check_stage(stage: str) -> None:
    trace_id = getattr(request_context, "id", "-")
    with lock:
        status["check_stage"] = stage
    log.info("trace=%s check.stage=%s", trace_id, stage)


PAGE = """<!doctype html><html lang=ru><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>
<title>WB Stocks</title><style>body{font:16px system-ui;max-width:960px;margin:32px auto;padding:0 20px;background:#f6f7fb;color:#172033}h1{margin-bottom:8px}.muted{color:#667085}form,.card{background:white;padding:18px;border-radius:12px;box-shadow:0 2px 10px #10205012;margin:14px 0}label{display:block;margin:10px 0 4px}input{box-sizing:border-box;width:100%;padding:10px;border:1px solid #ccd2df;border-radius:7px}button{padding:10px 16px;margin:14px 8px 0 0;border:0;border-radius:7px;background:#5536c8;color:white;font-weight:600;cursor:pointer}button:disabled{opacity:.5}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:12px}.value{font-size:20px;font-weight:650;margin-top:8px}.success{background:#e8f7ed;color:#146c36;padding:18px;border-radius:12px;border:1px solid #9ed5ae;font-weight:650;line-height:1.7}code{overflow-wrap:anywhere}pre{white-space:pre-wrap;background:white;padding:16px;border-radius:12px;max-height:320px;overflow:auto}</style>
<h1>Остатки Wildberries</h1><p class=muted>При открытии страницы API не вызывается. «Проверка» читает CSV, список складов и карточки. Первый проход отправляет только сопоставленные остатки; не найденные баркоды и ошибки учёта показываются отдельно.</p>
<form id=config><p class=muted>Токен берётся из WB_TOKEN в .env и на странице не отображается.</p>
<label>Content API</label><input id=content value='__CONTENT_BASE__' required>
<label>Marketplace API</label><input id=market value='__MARKET_BASE__' required>
<label>Common API</label><input id=common value='__METHODS_BASE__' required>
<label>Склад FBS</label><div class=card id=warehouse>Основной склад — будет найден по имени через API при проверке</div>
<button type=button id=check onclick="submitAction('/api/check')">Проверка</button><button type=button id=run disabled onclick="submitAction('/api/run')">Первый проход и включить сервис</button><button type=button id=stop disabled onclick="submitAction('/api/stop')">Остановить автосинхронизацию</button><span id=message class=muted></span></form>
<div id=app></div><script>
function config(){return {content:document.getElementById('content').value,market:document.getElementById('market').value,common:document.getElementById('common').value}}
let preflightReady=false;
async function submitAction(path){const msg=document.getElementById('message');msg.textContent='Выполняю…';if(path==='/api/check'){preflightReady=false;document.getElementById('run').disabled=true}if(path==='/api/run')document.getElementById('run').disabled=true;const r=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(config())});const d=await r.json();msg.textContent=d.message||d.error||'Готово';if(path==='/api/check')preflightReady=r.ok&&d.ready;if(path==='/api/stop')preflightReady=false;load()}
async function load(){
 const s=await(await fetch('/api/status')).json();
 document.getElementById('stop').disabled=!s.sync_enabled&&!s.running;
 document.getElementById('check').disabled=s.sync_enabled||s.running||s.check_state==='running';
 document.getElementById('run').disabled=!preflightReady||s.sync_enabled||s.running||s.check_state==='running';
 const checkValue=s.check_state==='running'?`${s.check_stage||'запуск'}…`:s.check_state==='ready'?`готово, ${s.check_elapsed_ms} мс`:s.check_state==='failed'?`ошибка, ${s.check_elapsed_ms} мс`:s.check_state;
 const stateLabel={sending:'Отправка',verifying:'Сверка с WB',retrying:'Повтор всего файла',success:'Успешно подтверждён',failed:'Ошибка',rejected:'Отклонён',stopped:'Остановлен',idle:'Ожидание'}[s.last_pass_state]||s.last_pass_state||'Ожидание';
 const identity=s.last_pass_id?`<p><b>ID прохода:</b> <code>${s.last_pass_id}</code><br><b>SHA-256 файла:</b> <code>${s.last_file_sha256||'нет'}</code><br><b>Размер:</b> ${s.last_file_bytes??'неизвестен'} байт</p>`:'<p>Загрузок ещё не было.</p>';
 const success=s.last_pass_state==='success'?`<div class=success>✓ Остатки этой загрузки подтверждены чтением из WB<br>Проход <code>${s.last_pass_id}</code> · проверено ${s.products_verified} позиций · ${s.last_verified_at||''}</div>`:'';
 document.getElementById('app').innerHTML=`${success}<div class=grid>${[['Проверка',checkValue],['Режим',s.sync_enabled?'Автосинхронизация включена':'Ожидание запуска'],['Состояние прохода',stateLabel],['Источник',s.last_source||'—'],['Последний проход',s.last_pass_at||'—'],['Последний успех',s.last_success_at||'—'],['Отправлено WB',s.products_updated],['Подтверждено чтением',s.products_verified],['Сбоев отправки',s.products_failed],['Баркодов не найдены и пропущены',s.products_skipped_unmatched],['Конфликтных размеров пропущено',s.products_skipped_conflicts],['Строк ошибок учёта',s.rows_skipped],['Попытка',s.attempt]].map(x=>`<div class=card><span class=muted>${x[0]}</span><div class=value>${x[1]}</div></div>`).join('')}</div><h2>Идентификатор последней загрузки</h2>${identity}<h2>Ошибки проверки и отправки</h2><pre>${JSON.stringify({checkError:s.check_error,checkWarning:s.check_warning,lastWarning:s.last_warning,error:s.last_error,items:s.failed_items},null,2)}</pre><h2>Конфликтные размеры WB, пропущенные до отправки</h2><pre>${JSON.stringify(s.conflict_items,null,2)}</pre><h2>Баркоды, пропущенные как не найденные в WB</h2><pre>${JSON.stringify(s.unmatched_items,null,2)}</pre><h2>Строки CSV, пропущенные как ошибки учёта</h2><pre>${JSON.stringify(s.invalid_rows,null,2)}</pre>`
}
load();setInterval(load,2000);
</script></html>"""
PAGE = PAGE.replace("__CONTENT_BASE__", html.escape(CONTENT_BASE, quote=True))
PAGE = PAGE.replace("__MARKET_BASE__", html.escape(MARKET_BASE, quote=True))
PAGE = PAGE.replace("__METHODS_BASE__", html.escape(METHODS_BASE, quote=True))


class Handler(BaseHTTPRequestHandler):
    def _json(self, code: int, data: dict) -> None:
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _read_config(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        if length > 16384:
            raise ValueError("Слишком большой запрос")
        data = json.loads(self.rfile.read(length) or b"{}")
        token = ENV.get("WB_TOKEN", "").strip()
        content = str(data.get("content", "")).strip().rstrip("/")
        market = str(data.get("market", "")).strip().rstrip("/")
        common = str(data.get("common", "")).strip().rstrip("/")
        if not token:
            raise ValueError("В .env не задан WB_TOKEN")
        for label, value in (("Content API", content), ("Marketplace API", market), ("Common API", common)):
            parsed = urlparse(value)
            if parsed.scheme != "https" or not parsed.netloc:
                raise ValueError(f"Некорректный адрес {label}")
        return {"token": token, "content": content, "market": market, "common": common}

    def _apply_config(self, data: dict) -> None:
        global TOKEN, CONTENT_BASE, MARKET_BASE, METHODS_BASE
        TOKEN = data["token"]
        CONTENT_BASE = data["content"]
        MARKET_BASE = data["market"]
        METHODS_BASE = data["common"]

    def do_GET(self):
        if self.path == "/api/status":
            with lock:
                data = json.dumps(status, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)
            return
        if self.path == "/" or self.path.startswith("/?"):
            data = PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(data)
            return
        self.send_error(404)

    def do_POST(self):
        global WAREHOUSE_ID, WAREHOUSE_TOKEN, BARCODE_MAP
        if self.path not in {"/api/check", "/api/run", "/api/stop"}:
            self.send_error(404)
            return
        if self.path == "/api/stop":
            _stop_auto_sync()
            self._json(200, {"message": "Остановка запрошена; текущий HTTP-запрос завершится, повторы остановятся."})
            return
        trace_id = uuid.uuid4().hex[:10]
        request_context.id = trace_id
        started = time.monotonic()
        stage = "config"
        is_check = self.path == "/api/check"
        if is_check:
            with lock:
                if status["sync_enabled"] or status["check_state"] == "running":
                    request_context.id = "-"
                    self._json(409, {"error": "Остановите синхронизацию или дождитесь текущей проверки"})
                    return
                status["check_state"] = "running"
                status["check_stage"] = stage
                status["check_started_at"] = datetime.now(timezone.utc).isoformat()
                status["check_elapsed_ms"] = None
                status["check_error"] = None
                status["check_warning"] = None
                status["check_ready"] = False
                status["last_warning"] = None
                status["unmatched_items"] = []
                status["products_skipped_unmatched"] = 0
                status["products_failed"] = 0
                status["failed_items"] = []
            log.info("trace=%s check.start", trace_id)

        def finish_check(state: str, error: str | None = None) -> None:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            with lock:
                status["check_state"] = state
                status["check_stage"] = None
                status["check_elapsed_ms"] = elapsed_ms
                status["check_error"] = error
                status["check_ready"] = state == "ready"
            log.info("trace=%s check.finish state=%s elapsed_ms=%d error=%s", trace_id, state, elapsed_ms, error or "-")

        try:
            data = self._read_config()
            self._apply_config(data)
            if is_check:
                stage = "file_stability"
                _set_check_stage("file_stability")
                wait_for_stable_file()
                stage = "csv_parse"
                _set_check_stage("csv_parse")
                rows, invalid, check_file_sha256, check_file_bytes = parse_csv(CSV_PATH)
                record_invalid_rows(invalid)
                log.info("trace=%s stage=csv_parse.complete valid_rows=%d skipped_rows=%d", trace_id, len(rows), len(invalid))
                _save_api_settings(data)
                stage = "seller_warehouses"
                _set_check_stage("seller_warehouses")
                warehouses = get_fbs_warehouses()
                matches = [w for w in warehouses if str(w["name"]).casefold() == WAREHOUSE_NAME.casefold()]
                WAREHOUSE_ID = str(matches[0]["id"]) if len(matches) == 1 else ""
                WAREHOUSE_TOKEN = data["token"] if WAREHOUSE_ID else ""
                missing = []
                conflicts = []
                groups = []
                if WAREHOUSE_ID and rows:
                    stage = "barcode_mapping"
                    _set_check_stage("barcode_mapping")
                    BARCODE_MAP = load_barcode_map()
                    groups, missing, conflicts = batches(rows, BARCODE_MAP)
                with lock:
                    status["rows_skipped"] = len(invalid)
                    status["invalid_rows"] = invalid[:500]
                    status["products_skipped_unmatched"] = len(missing)
                    status["unmatched_items"] = missing[:500]
                    status["products_skipped_conflicts"] = len(conflicts)
                    status["conflict_items"] = conflicts[:500]
                if len(matches) != 1:
                    reason = "не найден" if not matches else "найден несколько раз"
                    finish_check("failed", f"Склад «{WAREHOUSE_NAME}» {reason}")
                    self._json(200, {"message": f"Склад «{WAREHOUSE_NAME}» {reason}; запуск остатков заблокирован.", "ready": False})
                    return
                if not rows:
                    finish_check("failed", "В CSV нет корректных строк")
                    self._json(200, {"message": "В CSV нет корректных строк для отправки.", "ready": False})
                    return
                record_unmatched_items(missing)
                record_conflict_items(conflicts)
                if not groups:
                    reason = f"Нет однозначных остатков для отправки; не сопоставлено {len(missing)}, конфликтных размеров {len(conflicts)}"
                    finish_check("failed", reason)
                    self._json(200, {"message": reason, "ready": False})
                    return
                warnings = []
                if missing:
                    warnings.append(f"{len(missing)} баркодов не найдены в карточках WB и будут пропущены")
                if conflicts:
                    warnings.append(f"{len(conflicts)} конфликтных размеров будут пропущены")
                if warnings:
                    warning = "; ".join(warnings)
                    with lock:
                        status["check_warning"] = warning
                        status["last_warning"] = warning
                else:
                    with lock:
                        status["check_warning"] = None
                        status["last_warning"] = None
                _save_state(known_rows, status.get("last_source_mtime"))
                finish_check("ready")
                matched_count = sum(len(batch) for batch in groups)
                message = f"CSV проверен: {matched_count} уникальных размеров будут отправлены; {len(missing)} баркодов не найдены, {len(conflicts)} конфликтных размеров и {len(invalid)} строк ошибок учёта будут пропущены. Склад «{WAREHOUSE_NAME}» найден."
                self._json(200, {"message": message, "ready": True, "skipped_unmatched": len(missing), "skipped_conflicts": len(conflicts)})
                return
            if data["token"] != WAREHOUSE_TOKEN or not WAREHOUSE_ID:
                raise ValueError("Сначала нажмите «Проверка» и найдите целевой склад")
            with lock:
                if status["running"]:
                    self._json(409, {"error": "Проход уже выполняется"})
                    return
                status["running"] = True
            SYNC_STOP.clear()
            threading.Thread(target=self._manual_run, args=(trace_id,), name="manual-stock-pass", daemon=True).start()
            self._json(202, {"message": "Первый проход запущен; после полного успеха включится автосинхронизация"})
        except Exception as exc:
            if is_check:
                finish_check("failed", f"{stage}: {exc}")
            log.exception("trace=%s request.failed route=%s stage=%s", trace_id, self.path, stage)
            message = f"Проверка остановилась на этапе {stage} (код {trace_id}): {exc}" if is_check else str(exc)
            self._json(400, {"error": message})
        finally:
            request_context.id = "-"

    def _manual_run(self, trace_id: str = "-") -> None:
        request_context.id = trace_id
        previous_success = status.get("last_success_at")
        success = False
        acquired = PASS_LOCK.acquire(blocking=False)
        if not acquired:
            with lock:
                status["last_error"] = "Другой проход уже выполняется"
                status["running"] = False
            return
        try:
            run_once()
            with lock:
                success = status.get("last_success_at") != previous_success and status.get("products_failed") == 0
        except Exception as exc:
            log.exception("Manual stock pass failed")
            with lock:
                status["last_error"] = str(exc)
        finally:
            PASS_LOCK.release()
            with lock:
                status["running"] = False
        if success:
            _start_auto_sync()

    def log_message(self, fmt, *args):
        log.info("Dashboard %s - %s", self.client_address[0], fmt % args)


if __name__ == "__main__":
    _read_state()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    log.info("Dashboard listening on http://%s:%s", HOST, PORT)
    if AUTO_SYNC_ENABLED:
        threading.Thread(target=_resume_auto_sync, name="resume-stock-sync", daemon=True).start()
    server.serve_forever()
