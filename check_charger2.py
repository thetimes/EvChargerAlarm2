from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from http.client import HTTPException
import json
import os
import re
import signal
import time
import urllib.error
import urllib.parse
import urllib.request

KST = timezone(timedelta(hours=9))

API_KEY = os.environ.get("CHARGER_API_KEY", "").strip()
BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
STATE_FILE = os.environ.get("STATE_FILE", "charger2_state.json").strip() or "charger2_state.json"
DEFAULT_TARGETS = os.environ.get("DEFAULT_TARGETS", "").strip()

POLL_INTERVAL_SEC = int(os.environ.get("POLL_INTERVAL_SEC", "30"))
MAX_RUNTIME_SEC = int(os.environ.get("MAX_RUNTIME_SEC", "0"))
# 0 이하이면 반복하지 않고 1회만 확인 (워크플로를 외부 cron이 5분마다 실행하는 방식)
RUN_ONCE = MAX_RUNTIME_SEC <= 0
SEARCH_ROWS_PER_PAGE = min(1000, max(100, int(os.environ.get("SEARCH_ROWS_PER_PAGE", "1000"))))
SEARCH_MAX_ROWS_PER_PAGE = 4000
SEARCH_MIN_ROWS_PER_PAGE = 125
SEARCH_MAX_CALLS = max(1, min(50, int(os.environ.get("SEARCH_MAX_CALLS", "20"))))
SEARCH_TIME_BUDGET_SEC = float(os.environ.get("SEARCH_TIME_BUDGET_SEC", "90"))
SEARCH_CACHE_TTL_SEC = float(os.environ.get("SEARCH_CACHE_TTL_SEC", "300"))
MAX_SEARCH_DISPLAY = 10

BASE_URL = "https://apis.data.go.kr/B552584/EvCharger"
RETRYABLE_EXCEPTIONS = (
    HTTPException,
    urllib.error.URLError,
    TimeoutError,
    ConnectionError,
    json.JSONDecodeError,
)

REGION_ZCODE_MAP = {
    "서울": "11",
    "서울시": "11",
    "서울특별시": "11",
    "부산": "26",
    "부산시": "26",
    "부산광역시": "26",
    "대구": "27",
    "대구시": "27",
    "대구광역시": "27",
    "인천": "28",
    "인천시": "28",
    "인천광역시": "28",
    "광주": "29",
    "광주시": "29",
    "광주광역시": "29",
    "대전": "30",
    "대전시": "30",
    "대전광역시": "30",
    "울산": "31",
    "울산시": "31",
    "울산광역시": "31",
    "세종": "36",
    "세종시": "36",
    "세종특별자치시": "36",
    "경기": "41",
    "경기도": "41",
    "강원": "42",
    "강원도": "42",
    "강원특별자치도": "42",
    "충북": "43",
    "충청북도": "43",
    "충남": "44",
    "충청남도": "44",
    "전북": "45",
    "전라북도": "45",
    "전북특별자치도": "45",
    "전남": "46",
    "전라남도": "46",
    "경북": "47",
    "경상북도": "47",
    "경남": "48",
    "경상남도": "48",
    "제주": "50",
    "제주도": "50",
    "제주특별자치도": "50",
}

# 특별자치도 전환으로 바뀐 시도 코드. 기존 코드로 결과가 없으면 새 코드로 다시 조회
ALTERNATE_ZCODES = {"42": "51", "45": "52"}

STATUS_LABELS = {
    "0": "알수없음",
    "1": "통신이상",
    "2": "충전대기",
    "3": "충전중",
    "4": "운영중지",
    "5": "점검중",
    "6": "예약중",
    "9": "상태미확인",
}

MAX_PENDING_ALERTS = 20


class ForcedStop(BaseException):
    """GitHub Actions의 취소/시간 초과 등 외부에서 강제 종료 신호를 받았을 때 발생."""


class ApiError(RuntimeError):
    """충전소 API 오류. user_msg는 텔레그램에 그대로 보여줄 설명."""

    def __init__(self, user_msg: str, detail: str = "", can_shrink: bool = False) -> None:
        super().__init__(f"{user_msg} | {detail}" if detail else user_msg)
        self.user_msg = user_msg
        # 한 번에 받는 양을 줄이면 성공할 가능성이 있는 오류인지 여부
        self.can_shrink = can_shrink


_SEARCH_CACHE: dict[str, tuple[float, tuple[list[dict], bool, str]]] = {}
# 이 시각 이후에는 오래 걸리는 검색을 하지 않음 (GitHub 단계 시간 제한 초과 방지)
_run_hard_deadline: float | None = None


def now_kst_str() -> str:
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S (KST)")


def normalize_chger_id(chger_id: str) -> str:
    val = str(chger_id).strip()
    return val.zfill(2) if val.isdigit() else val


def parse_target_token(token: str) -> tuple[str, str | None]:
    clean = token.strip()
    if ":" in clean:
        stat_id, chger_id = clean.split(":", 1)
        return stat_id.strip(), (normalize_chger_id(chger_id) if chger_id.strip() else None)
    return clean, None


def format_target_key(stat_id: str, chger_id: str | None) -> str:
    return f"{stat_id}:{normalize_chger_id(chger_id)}" if chger_id else f"{stat_id}:ALL"


def is_retryable_error(exc: Exception) -> bool:
    # HTTPError는 URLError의 하위 클래스이므로 먼저 검사해야 4xx를 불필요하게 재시도하지 않음
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code == 429 or exc.code >= 500
    return isinstance(exc, RETRYABLE_EXCEPTIONS)


def urlopen_with_retry(
    req: urllib.request.Request,
    timeout: int = 20,
    retries: int = 3,
    base_delay: float = 1.0,
) -> bytes:
    last_exc: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except Exception as exc:
            last_exc = exc
            if not is_retryable_error(exc):
                raise
            print(f"[{now_kst_str()}] 네트워크/API 요청 재시도 ({attempt}/{retries}): {type(exc).__name__}: {exc}")
            if attempt < retries:
                time.sleep(base_delay * attempt)
    assert last_exc is not None
    raise last_exc


def load_state() -> dict:
    default_targets: list[dict] = []
    for raw in DEFAULT_TARGETS.split(","):
        if not raw.strip():
            continue
        stat_id, chger_id = parse_target_token(raw)
        default_targets.append({
            "statId": stat_id,
            "chgerId": chger_id,
            "statNm": stat_id,
        })

    if not os.path.exists(STATE_FILE):
        return {
            "targets": default_targets,
            "statuses": {},
            "last_update_id": 0,
            "last_search": [],
            "start_notified": False,
            "pending_alerts": [],
            "last_failure": "",
        }

    with open(STATE_FILE, "r", encoding="utf-8") as f:
        data = json.load(f)

    if not isinstance(data, dict):
        data = {}

    return {
        "targets": data.get("targets") if isinstance(data.get("targets"), list) else default_targets,
        "statuses": data.get("statuses") if isinstance(data.get("statuses"), dict) else {},
        "last_update_id": int(data.get("last_update_id", 0) or 0),
        "last_search": data.get("last_search") if isinstance(data.get("last_search"), list) else [],
        # 최초 1회 안내를 이미 보냈는지 여부
        "start_notified": bool(data.get("start_notified", False)),
        # 발송에 실패해 다시 보내야 하는 상태 변경 알림
        "pending_alerts": data.get("pending_alerts") if isinstance(data.get("pending_alerts"), list) else [],
        # 같은 오류가 5분마다 반복될 때 안내를 한 번만 보내기 위한 기록
        "last_failure": str(data.get("last_failure", "") or ""),
    }


def save_state(state: dict) -> None:
    # 저장 도중 강제 종료되어도 파일이 깨지지 않도록 임시 파일에 쓴 뒤 교체
    tmp_path = f"{STATE_FILE}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, STATE_FILE)


def build_request_url(operation: str, params: dict[str, str]) -> str:
    clean_op = operation.strip("/")
    encoded_key = API_KEY if "%" in API_KEY else urllib.parse.quote(API_KEY, safe="")
    query_str = urllib.parse.urlencode(params)
    return f"{BASE_URL}/{clean_op}?serviceKey={encoded_key}&{query_str}"


def make_gateway_error(code: str, detail: str) -> ApiError:
    """공공데이터포털 오류 코드를 알아보기 쉬운 설명으로 변환."""
    if code == "22":
        return ApiError("충전소 API의 하루 조회 한도를 초과했습니다. 내일 다시 시도하거나 공공데이터포털에서 트래픽 증설을 신청하세요. (코드 22)", detail)
    if code == "23":
        return ApiError("짧은 시간에 조회가 너무 많았습니다. 잠시 후 다시 시도하세요. (코드 23)", detail)
    if code in ("20", "30", "31", "32"):
        return ApiError(f"충전소 API 인증키 문제입니다. 활용신청 승인, 인증키 값, 사용 기한을 확인하세요. (코드 {code})", detail)
    if code == "29":
        return ApiError("충전소 API가 GitHub 서버의 IP를 차단했습니다. (코드 29)", detail)
    return ApiError(f"충전소 API가 오류를 보냈습니다. (코드 {code or '없음'})", detail, can_shrink=True)


def parse_api_response(raw: bytes) -> dict:
    text = raw.decode("utf-8", errors="replace").strip()
    if text.startswith("<"):
        found = re.search(r"<(?:returnReasonCode|resultCode)>\s*(\w+)", text)
        raise make_gateway_error(found.group(1) if found else "", text[:300])
    try:
        # strict=False: 주소 등에 줄바꿈/탭 문자가 그대로 들어 있어도 허용
        data = json.loads(text, strict=False)
    except json.JSONDecodeError:
        try:
            data = json.loads(re.sub(r'\\(?!["\\/bfnrtu])', r"\\\\", text), strict=False)
        except json.JSONDecodeError as exc:
            if "quota" in text[:300].lower():
                raise make_gateway_error("22", text[:300]) from exc
            raise ApiError("충전소 API가 읽을 수 없는 응답을 보냈습니다.", f"{exc} | {text[:200]!r}", can_shrink=True) from exc
    if not isinstance(data, dict):
        raise ApiError("충전소 API가 예상과 다른 형식으로 응답했습니다.", text[:200], can_shrink=True)
    if data.get("OpenAPI_ServiceResponse"):
        detail = json.dumps(data["OpenAPI_ServiceResponse"], ensure_ascii=False)
        found = re.search(r'"returnReasonCode"\s*:\s*"?(\w+)', detail)
        raise make_gateway_error(found.group(1) if found else "", detail[:300])
    return data


def fetch_charger_page(
    params: dict[str, str],
    page_no: str = "1",
    num_of_rows: str = "100",
    timeout: int = 20,
    retries: int = 2,
) -> tuple[list[dict], int]:
    safe_page = str(max(1, int(str(page_no).strip() or "1")))
    safe_rows = str(max(10, min(9999, int(str(num_of_rows).strip() or "100"))))
    clean_params = {k: str(v).strip() for k, v in params.items() if v is not None and str(v).strip() != ""}

    query = {"pageNo": safe_page, "numOfRows": safe_rows, "dataType": "JSON", **clean_params}
    url = build_request_url("getChargerInfo", query)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Connection": "close"})

    try:
        raw = urlopen_with_retry(req, timeout=timeout, retries=retries, base_delay=1.0)
    except urllib.error.HTTPError as exc:
        err_body = ""
        try:
            err_body = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        detail = f"HTTP {exc.code} ({exc.reason}) | body={err_body} | params={query}"
        if exc.code == 429:
            raise ApiError("충전소 API의 조회 한도를 초과했습니다. 하루 조회 한도를 확인하세요. (HTTP 429)", detail) from exc
        if exc.code in (401, 403):
            raise ApiError(f"충전소 API가 접근을 거부했습니다. 인증키와 활용신청 승인을 확인하세요. (HTTP {exc.code})", detail) from exc
        raise ApiError(f"충전소 API 서버 오류입니다. (HTTP {exc.code})", detail, can_shrink=exc.code >= 500) from exc
    except RETRYABLE_EXCEPTIONS as exc:
        raise ApiError(
            "충전소 API가 제시간에 응답하지 않았습니다.",
            f"{type(exc).__name__}: {exc} | params={query}",
            can_shrink=True,
        ) from exc

    data = parse_api_response(raw)
    try:
        total_count = int(data.get("totalCount", 0) or 0)
    except (TypeError, ValueError):
        total_count = 0

    # 결과가 없을 때 items가 "" 또는 null로 오는 경우도 처리
    container = data.get("items")
    items = container.get("item") if isinstance(container, dict) else container
    if isinstance(items, dict):
        items = [items]
    items = [x for x in items if isinstance(x, dict)] if isinstance(items, list) else []

    result_code = str(data.get("resultCode", "") or "").strip()
    if not items and result_code not in ("", "0", "00", "03"):
        raise make_gateway_error(result_code, str(data.get("resultMsg", "")))
    return items, total_count


def describe_error(exc: Exception) -> str:
    if isinstance(exc, ApiError):
        return exc.user_msg
    if isinstance(exc, urllib.error.HTTPError):
        return f"텔레그램 발송 오류입니다. (HTTP {exc.code})"
    if isinstance(exc, RETRYABLE_EXCEPTIONS):
        return "통신이 원활하지 않습니다."
    return f"프로그램 내부 오류입니다. ({type(exc).__name__})"


def telegram_api(method: str, params: dict | None = None, retries: int = 2, timeout: int = 15) -> dict:
    if not BOT_TOKEN:
        return {"ok": False, "result": []}
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    data = urllib.parse.urlencode(params or {}).encode("utf-8") if params else None
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET")
    raw = urlopen_with_retry(req, timeout=timeout, retries=retries, base_delay=0.8)
    return json.loads(raw.decode("utf-8"))


def send_telegram(
    message: str,
    reply_markup: dict | None = None,
    chat_id: str | None = None,
    timeout: int = 15,
    retries: int = 2,
) -> None:
    target_chat = (chat_id or CHAT_ID).strip()
    if not BOT_TOKEN or not target_chat:
        print("텔레그램 설정이 없어 발송을 건너뜁니다.")
        return
    safe_text = message if len(message) <= 3800 else (message[:3780] + "\n...(내용 일부 생략)")
    payload: dict[str, str] = {"chat_id": target_chat, "text": safe_text}
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup, ensure_ascii=False)
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    body = urllib.parse.urlencode(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, method="POST")
    urlopen_with_retry(req, timeout=timeout, retries=retries, base_delay=0.8)
    print(f"[{now_kst_str()}] 텔레그램 발송 완료")


def answer_callback(callback_query_id: str, text: str) -> None:
    if not BOT_TOKEN or not callback_query_id:
        return
    safe_text = text[:180]
    try:
        telegram_api("answerCallbackQuery", {"callback_query_id": callback_query_id, "text": safe_text}, retries=1)
    except Exception as exc:
        print(f"[{now_kst_str()}] answerCallbackQuery 생략/실패(무시): {type(exc).__name__}: {exc}")


def normalize_region_token(token: str) -> tuple[str | None, str]:
    t = token.strip().lower()
    if t in REGION_ZCODE_MAP:
        zcode = REGION_ZCODE_MAP[t]
        base_region = t
        for suffix in ("특별자치시", "특별자치도", "광역시", "특별시", "자치시", "자치도", "시", "도"):
            if base_region.endswith(suffix) and len(base_region) > len(suffix):
                base_region = base_region[: -len(suffix)]
                break
        return zcode, base_region
    return None, t


def extract_zcode_and_keywords(raw_query: str) -> tuple[str | None, list[str], str]:
    cleaned = raw_query.replace('"', " ").replace("'", " ").strip().lower()
    parts = [p.strip() for p in cleaned.split() if p.strip()]
    zcode: str | None = None
    keywords: list[str] = []

    for part in parts:
        mapped_zcode, norm_tok = normalize_region_token(part)
        if mapped_zcode and not zcode:
            # 지역은 API가 걸러 주므로 키워드에서 제외 ('충남'과 주소의 '충청남도'처럼 표기가 달라 누락되는 것 방지)
            zcode = mapped_zcode
            continue
        if norm_tok and norm_tok not in keywords:
            keywords.append(norm_tok)

    canonical_key = f"zcode={zcode or 'ALL'}|kw={'+'.join(sorted(keywords))}"
    return zcode, keywords, canonical_key


def scan_region(
    zcode: str | None,
    collect: Callable[[list[dict]], None],
    is_enough: Callable[[], bool],
) -> str:
    """지역 전체를 나눠 받아 확인. 빠르면 받는 양을 늘리고, 실패하면 줄여서 다시 시도."""
    time_limit = time.monotonic() + SEARCH_TIME_BUDGET_SEC
    if _run_hard_deadline is not None:
        time_limit = max(time.monotonic() + 20, min(time_limit, _run_hard_deadline))

    rows = SEARCH_ROWS_PER_PAGE
    offset = 0
    total = 0
    had_failure = False
    last_error: ApiError | None = None

    for _ in range(SEARCH_MAX_CALLS):
        remaining = time_limit - time.monotonic()
        if remaining < 3:
            break
        call_start = time.monotonic()
        try:
            items, count = fetch_charger_page(
                {"zcode": zcode} if zcode else {},
                page_no=str(offset // rows + 1),
                num_of_rows=str(rows),
                timeout=int(min(25, remaining)),
                retries=1,
            )
        except ApiError as exc:
            print(f"[{now_kst_str()}] 검색 조회 실패 (위치={offset}, 개수={rows}): {exc}")
            last_error = exc
            had_failure = True
            if not exc.can_shrink or rows // 2 < SEARCH_MIN_ROWS_PER_PAGE:
                break
            rows //= 2
            continue

        last_error = None
        if not items:
            if offset == 0 and zcode in ALTERNATE_ZCODES:
                zcode = ALTERNATE_ZCODES[zcode]
                continue
            return ""
        total = max(total, count)
        collect(items)
        offset += rows
        if is_enough() or (total > 0 and offset >= total) or (total == 0 and len(items) < rows):
            return ""
        # 빠르게 응답하면 다음에는 두 배로 받아 호출 횟수를 줄임
        fast = time.monotonic() - call_start < 5
        if fast and not had_failure and rows * 2 <= SEARCH_MAX_ROWS_PER_PAGE and offset % (rows * 2) == 0:
            rows *= 2

    if offset == 0:
        raise last_error or ApiError("충전소 API가 제시간에 응답하지 않았습니다.")
    total_text = f"전체 {total:,}건 중 " if total else ""
    hint = "" if zcode else " 검색어에 시/도를 넣으면 더 정확합니다."
    return f"⚠️ {total_text}{offset:,}건까지만 확인한 결과입니다.{hint}"


def search_chargers(keyword: str) -> tuple[list[dict], bool, str]:
    """(결과, 추가 결과 존재 여부, 일부만 확인했을 때의 안내문)을 반환."""
    clean_kw = keyword.strip()
    if not clean_kw:
        return [], False, ""

    t0 = time.monotonic()
    zcode, keywords, canonical_key = extract_zcode_and_keywords(clean_kw)

    now_mono = time.monotonic()
    cached = _SEARCH_CACHE.get(canonical_key)
    if cached and (now_mono - cached[0]) <= SEARCH_CACHE_TTL_SEC:
        cached_items, cached_has_more, cached_note = cached[1]
        print(f"[{now_kst_str()}] 검색 캐시 적중: '{clean_kw}' -> {canonical_key}")
        return list(cached_items), cached_has_more, cached_note

    matched: list[dict] = []
    seen_keys: set[str] = set()
    has_more = False

    def collect_from_items(items: list[dict]) -> None:
        nonlocal has_more
        for item in items:
            stat_id = str(item.get("statId", "")).strip()
            chger_id = normalize_chger_id(str(item.get("chgerId", "")).strip())
            stat_nm = str(item.get("statNm", "")).strip()
            busi_nm = str(item.get("busiNm", "")).strip()
            addr = str(item.get("addr", "")).strip()
            stat_code = str(item.get("stat", "")).strip()
            key = f"{stat_id}:{chger_id}"
            if key in seen_keys:
                continue

            haystack = f"{stat_id} {stat_nm} {addr} {busi_nm} {item.get('location', '')}".lower()
            if all(kw in haystack for kw in keywords):
                seen_keys.add(key)
                if len(matched) < MAX_SEARCH_DISPLAY:
                    matched.append({
                        "statId": stat_id,
                        "chgerId": chger_id,
                        "statNm": stat_nm or stat_id,
                        "busiNm": busi_nm,
                        "addr": addr,
                        "stat": stat_code,
                    })
                else:
                    has_more = True
                    break

    partial_note = ""
    # 충전소 ID로 보이면 (예: PI700256) 해당 충전소만 바로 조회
    is_stat_id = (
        zcode is None
        and len(keywords) == 1
        and re.fullmatch(r"[a-z0-9]{6,10}", keywords[0]) is not None
        and any(c.isdigit() for c in keywords[0])
    )
    if is_stat_id:
        items, _ = fetch_charger_page({"statId": keywords[0].upper()}, num_of_rows="100", timeout=20, retries=2)
        collect_from_items(items)
    else:
        partial_note = scan_region(zcode, collect_from_items, lambda: has_more)

    count_label = f"{len(matched)}건 이상" if has_more else f"{len(matched)}건"
    print(
        f"[{now_kst_str()}] 검색 완료 ('{clean_kw}' -> {canonical_key}, "
        f"결과={count_label}, 소요={round(time.monotonic() - t0, 2)}초)"
    )
    _SEARCH_CACHE[canonical_key] = (time.monotonic(), (list(matched), has_more, partial_note))
    return matched, has_more, partial_note


def add_targets_by_tokens(state: dict, tokens: list[str]) -> tuple[list[str], list[str]]:
    existing = {format_target_key(t.get("statId", ""), t.get("chgerId")): t for t in state["targets"]}
    added_labels: list[str] = []
    already_labels: list[str] = []

    for tok in tokens:
        clean = tok.strip()
        if not clean:
            continue
        if clean.isdigit():
            idx = int(clean) - 1
            if 0 <= idx < len(state["last_search"]):
                cand = state["last_search"][idx]
                stat_id = cand["statId"]
                chger_id = cand["chgerId"]
                stat_nm = cand["statNm"]
            else:
                continue
        else:
            stat_id, chger_id = parse_target_token(clean)
            stat_nm = stat_id

        key = format_target_key(stat_id, chger_id)
        label = f"{stat_nm} ({key})"
        if key in existing:
            cur_nm = existing[key].get("statNm") or stat_nm
            already_labels.append(f"{cur_nm} ({key})")
        else:
            state["targets"].append({
                "statId": stat_id,
                "chgerId": chger_id,
                "statNm": stat_nm,
            })
            existing[key] = state["targets"][-1]
            added_labels.append(label)

    return added_labels, already_labels


def remove_targets_by_tokens(state: dict, tokens: list[str]) -> list[str]:
    removed_labels: list[str] = []
    numeric_indices: set[int] = set()
    explicit_keys: set[str] = set()

    for tok in tokens:
        clean = tok.strip()
        if not clean:
            continue
        if clean.isdigit():
            numeric_indices.add(int(clean) - 1)
        else:
            stat_id, chger_id = parse_target_token(clean)
            explicit_keys.add(format_target_key(stat_id, chger_id))

    kept: list[dict] = []
    for idx, tgt in enumerate(state["targets"]):
        key = format_target_key(tgt.get("statId", ""), tgt.get("chgerId"))
        label = f"{tgt.get('statNm', tgt.get('statId', ''))} ({key})"
        if idx in numeric_indices or key in explicit_keys:
            removed_labels.append(label)
            state["statuses"].pop(key, None)
        else:
            kept.append(tgt)

    state["targets"] = kept
    return removed_labels


def handle_help_command(chat_id: str) -> None:
    help_text = (
        f"📖 전기차 충전소 실시간 감시 봇 사용법 ({now_kst_str()})\n\n"
        "1️⃣ 충전소 검색 (시/도, 동, 사업자명 조합 가능)\n"
        "• /find [시/도] [동/구/로] [사업자명/충전소명]\n"
        "  - 예: /find 대전 둔산동 차지비\n"
        "  - 예: /find 대전시 둔산 차지비\n"
        "  - 예: /find PI700256\n\n"
        "2️⃣ 감시 대상 추가\n"
        "• /add 번호 또는 충전소ID:충전기번호\n"
        "  - 예: /add 1,2  또는  /add PI700256:02\n"
        "  - 검색 결과 아래의 [➕ 추가] 버튼을 눌러도 바로 등록됩니다.\n\n"
        "3️⃣ 감시 목록 확인\n"
        "• /list\n"
        "  - 현재 감시 중인 충전기 목록과 최근 확인 상태를 보여줍니다.\n\n"
        "4️⃣ 감시 대상 해제\n"
        "• /del 번호 또는 충전소ID:충전기번호\n"
        "  - 예: /del 1  또는  /del PI700256:02\n"
        "  - /list 아래의 [❌ 해제] 버튼을 눌러도 바로 해제됩니다.\n\n"
        "5️⃣ 도움말 다시 보기\n"
        "• /help\n"
        "  - 이 사용법 안내를 다시 표시합니다.\n\n"
        + (
            "ℹ️ 참고: 명령어는 5분마다 실행될 때 처리되므로 응답까지 최대 5분 정도 걸릴 수 있습니다."
            if RUN_ONCE
            else "ℹ️ 참고: 명령어에는 보통 몇 초 안에 응답합니다. 5분마다 실행이 교대되는 동안에는 1분 정도 늦을 수 있습니다."
        )
    )
    send_telegram(help_text, chat_id=chat_id)


def handle_find_command(state: dict, query: str, chat_id: str) -> None:
    if not query.strip():
        send_telegram("사용법: /find [시/도] [동/지역] [사업자명]\n예: /find 대전 둔산동 차지비", chat_id=chat_id)
        return
    send_telegram(f"🔍 '{query}' 검색 중입니다. 최대 1~2분 걸릴 수 있습니다.", chat_id=chat_id)
    results, has_more, partial_note = search_chargers(query)
    state["last_search"] = results
    if not results:
        no_result = f"🔍 '{query}' 검색 결과가 없습니다. (/find 대전 둔산동 처럼 범위를 넓혀 보세요.)"
        send_telegram(f"{no_result}\n{partial_note}".strip(), chat_id=chat_id)
        return

    count_text = f"{len(results)}건 이상" if has_more else f"{len(results)}건"
    lines = [f"🔍 '{query}' 검색 결과 ({count_text}, 상위 {len(results)}건 표시) - {now_kst_str()}"]
    if has_more:
        lines.append("💡 검색 결과가 10건 이상 있습니다. 동·건물명·사업자명 등 키워드를 추가해 검색어를 구체화해 보세요.")

    if partial_note:
        lines.append(partial_note)

    buttons: list[list[dict]] = []
    for idx, item in enumerate(results, start=1):
        stat_label = STATUS_LABELS.get(item["stat"], item["stat"] or "없음")
        key = f"{item['statId']}:{item['chgerId']}"
        busi_part = f" | {item['busiNm']}" if item.get("busiNm") else ""
        lines.append(
            f"\n{idx}. {item['statNm']} [{key}]{busi_part}\n"
            f"   - 상태: {item['stat']}({stat_label}) | {item['addr']}"
        )
        buttons.append([{
            "text": f"➕ 추가 {idx}: {item['statNm'][:14]} ({item['chgerId']})",
            "callback_data": f"add:{idx}",
        }])

    lines.append("\n버튼을 누르거나 /add 1,2 형식으로 감시 대상을 추가하세요.")
    send_telegram("\n".join(lines), reply_markup={"inline_keyboard": buttons}, chat_id=chat_id)


def handle_list_command(state: dict, chat_id: str) -> None:
    targets = state["targets"]
    if not targets:
        send_telegram(f"📋 현재 감시 중인 충전소가 없습니다. ({now_kst_str()})\n/find 키워드로 검색 후 추가해 보세요.", chat_id=chat_id)
        return

    lines = [f"📋 현재 감시 목록 ({len(targets)}건) - {now_kst_str()}"]
    buttons: list[list[dict]] = []
    for idx, tgt in enumerate(targets, start=1):
        stat_id = tgt.get("statId", "")
        chger_id = tgt.get("chgerId")
        stat_nm = tgt.get("statNm", stat_id)
        key = format_target_key(stat_id, chger_id)
        cur_stat = state["statuses"].get(key, "")
        cur_label = STATUS_LABELS.get(cur_stat, cur_stat or "미확인")
        lines.append(f"{idx}. {stat_nm} [{key}] - {cur_stat}({cur_label})")
        buttons.append([{
            "text": f"❌ 해제 {idx}: {stat_nm[:16]}",
            "callback_data": f"del:{idx}",
        }])

    send_telegram("\n".join(lines), reply_markup={"inline_keyboard": buttons}, chat_id=chat_id)


def process_telegram_updates(state: dict, wait_sec: int = 0) -> bool:
    if not BOT_TOKEN:
        return False
    # wait_sec > 0이면 롱 폴링: 새 메시지가 오는 즉시, 없으면 wait_sec초 뒤에 응답이 돌아옴
    res = telegram_api(
        "getUpdates",
        {"offset": state["last_update_id"] + 1, "timeout": wait_sec},
        timeout=wait_sec + 15,
    )
    updates = res.get("result") if isinstance(res, dict) else []
    if not isinstance(updates, list) or not updates:
        return False

    state_changed = False
    for upd in updates:
        update_id = int(upd.get("update_id", 0))
        if update_id >= state["last_update_id"]:
            state["last_update_id"] = update_id
            state_changed = True

        if "message" in upd and isinstance(upd["message"], dict):
            msg = upd["message"]
            msg_chat_id = str(msg.get("chat", {}).get("id", "")).strip()
            if CHAT_ID and msg_chat_id != CHAT_ID:
                continue
            text = str(msg.get("text", "")).strip()
            if not text.startswith("/"):
                continue

            parts = text.split(maxsplit=1)
            cmd = parts[0].split("@")[0].lower()
            arg = parts[1].strip() if len(parts) > 1 else ""

            try:
                if cmd in ("/help", "/start"):
                    handle_help_command(msg_chat_id)
                elif cmd == "/find":
                    handle_find_command(state, arg, msg_chat_id)
                    state_changed = True
                elif cmd == "/add":
                    tokens = [x.strip() for x in arg.replace(" ", ",").split(",") if x.strip()]
                    added, already = add_targets_by_tokens(state, tokens)
                    msgs: list[str] = []
                    if added:
                        msgs.append(f"✅ 감시 대상 추가 ({now_kst_str()}):\n- " + "\n- ".join(added))
                        state_changed = True
                    if already:
                        msgs.append(f"ℹ️ 이미 감시 중인 대상 ({now_kst_str()}):\n- " + "\n- ".join(already))
                    if msgs:
                        send_telegram("\n\n".join(msgs), chat_id=msg_chat_id)
                    else:
                        send_telegram("추가할 대상을 찾지 못했습니다. /find 후 /add 1 또는 /add 충전소ID:01로 입력하세요.", chat_id=msg_chat_id)
                elif cmd == "/del":
                    tokens = [x.strip() for x in arg.replace(" ", ",").split(",") if x.strip()]
                    removed = remove_targets_by_tokens(state, tokens)
                    if removed:
                        send_telegram(f"🗑️ 감시 대상 해제 ({now_kst_str()}):\n- " + "\n- ".join(removed), chat_id=msg_chat_id)
                        state_changed = True
                    else:
                        send_telegram("해제할 대상을 찾지 못했습니다. /list 번호 또는 충전소ID:01을 확인해 주세요.", chat_id=msg_chat_id)
                elif cmd == "/list":
                    handle_list_command(state, msg_chat_id)
            except Exception as exc:
                print(f"[{now_kst_str()}] 명령({cmd}) 처리 중 오류: {type(exc).__name__}: {exc}")
                try:
                    send_telegram(f"⚠️ '{cmd}' 명령을 처리하지 못했습니다.\n- 이유: {describe_error(exc)}", chat_id=msg_chat_id)
                except Exception as send_exc:
                    print(f"[{now_kst_str()}] 오류 안내 발송 실패(무시): {send_exc}")

        elif "callback_query" in upd and isinstance(upd["callback_query"], dict):
            cq = upd["callback_query"]
            cq_id = str(cq.get("id", ""))
            msg = cq.get("message") if isinstance(cq.get("message"), dict) else {}
            cq_chat_id = str(msg.get("chat", {}).get("id", "")).strip()
            if CHAT_ID and cq_chat_id != CHAT_ID:
                continue
            data_str = str(cq.get("data", "")).strip()
            if ":" in data_str:
                action, raw_val = data_str.split(":", 1)
                try:
                    if action == "add":
                        added, already = add_targets_by_tokens(state, [raw_val])
                        if added:
                            answer_callback(cq_id, "감시 대상에 추가했습니다.")
                            text_out = f"✅ 감시 대상 추가 ({now_kst_str()}):\n- " + "\n- ".join(added)
                            if already:
                                text_out += "\n\nℹ️ 이미 감시 중:\n- " + "\n- ".join(already)
                            send_telegram(text_out, chat_id=cq_chat_id)
                            state_changed = True
                        elif already:
                            answer_callback(cq_id, "이미 감시 중인 충전소입니다.")
                            send_telegram(f"ℹ️ 이미 감시 중인 대상입니다 ({now_kst_str()}):\n- " + "\n- ".join(already), chat_id=cq_chat_id)
                        else:
                            answer_callback(cq_id, "추가할 항목을 찾지 못했습니다.")
                    elif action == "del":
                        removed = remove_targets_by_tokens(state, [raw_val])
                        if removed:
                            answer_callback(cq_id, "감시 대상에서 해제했습니다.")
                            send_telegram(f"🗑️ 감시 대상 해제 ({now_kst_str()}):\n- " + "\n- ".join(removed), chat_id=cq_chat_id)
                            state_changed = True
                        else:
                            answer_callback(cq_id, "해제할 항목을 찾지 못했습니다.")
                except Exception as exc:
                    print(f"[{now_kst_str()}] 버튼({action}) 처리 중 오류: {type(exc).__name__}: {exc}")
                    answer_callback(cq_id, "일시 오류로 처리하지 못했습니다.")

    return state_changed


def flush_pending_alerts(state: dict) -> bool:
    """대기 중인 상태 변경 알림을 발송. 실패하면 남겨 두었다가 다음 주기에 다시 시도."""
    pending = state["pending_alerts"]
    if not pending:
        return False
    try:
        send_telegram("\n\n".join(pending))
    except Exception as exc:
        print(f"[{now_kst_str()}] 상태 변경 알림 발송 실패(다음 주기에 재시도): {type(exc).__name__}: {exc}")
        state["pending_alerts"] = pending[-MAX_PENDING_ALERTS:]
        return False
    state["pending_alerts"] = []
    return True


def poll_targets_once(state: dict, deadline: float | None = None) -> bool:
    targets = state["targets"]
    if not targets:
        return False

    grouped: dict[str, list[dict]] = {}
    for tgt in targets:
        stat_id = str(tgt.get("statId", "")).strip()
        if stat_id:
            grouped.setdefault(stat_id, []).append(tgt)

    changed = False

    for stat_id, tgt_list in grouped.items():
        if deadline is not None and time.monotonic() >= deadline:
            print(f"[{now_kst_str()}] 실행 시간이 끝나 남은 충전소는 다음 회차에 확인합니다.")
            break

        watch_all = any(not t.get("chgerId") for t in tgt_list)
        wanted_chgers = {normalize_chger_id(str(t["chgerId"])) for t in tgt_list if t.get("chgerId")}

        try:
            items, _ = fetch_charger_page({"statId": stat_id}, page_no="1", num_of_rows="100", timeout=20, retries=2)
        except Exception as exc:
            print(f"[{now_kst_str()}] [{stat_id}] 조회 실패(다음 주기에 재시도): {type(exc).__name__}: {exc}")
            continue

        for item in items:
            norm_chger = normalize_chger_id(str(item.get("chgerId", "")).strip())
            if not watch_all and norm_chger not in wanted_chgers:
                continue

            key = f"{stat_id}:{norm_chger}"
            prev_stat = state["statuses"].get(key)
            curr_stat = str(item.get("stat", "")).strip()
            stat_nm = str(item.get("statNm", stat_id)).strip()

            for t in tgt_list:
                if not t.get("chgerId") or normalize_chger_id(str(t["chgerId"])) == norm_chger:
                    if t.get("statNm") != stat_nm:
                        t["statNm"] = stat_nm
                        changed = True

            prev_label = STATUS_LABELS.get(prev_stat, prev_stat or "없음")
            curr_label = STATUS_LABELS.get(curr_stat, curr_stat or "없음")
            print(f"[{now_kst_str()}] [{key}] {stat_nm} | {prev_stat}({prev_label}) -> {curr_stat}({curr_label})")

            if prev_stat != curr_stat:
                state["statuses"][key] = curr_stat
                changed = True
                if prev_stat is not None:
                    state["pending_alerts"].append(
                        f"🔄 충전기 상태 변경 ({now_kst_str()})\n"
                        f"- 충전소: {stat_nm}\n"
                        f"- 충전기: {norm_chger} ({key})\n"
                        f"- 상태: {prev_stat}({prev_label}) → {curr_stat}({curr_label})"
                    )

    return changed


def handle_stop_signal(signum: int, _frame: object) -> None:
    # 안내 발송 중에 후속 신호로 다시 끊기지 않도록 이후 신호는 무시
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    raise ForcedStop(signal.Signals(signum).name)


def notify_first_start(state: dict) -> None:
    """맨 처음 실행할 때 한 번만 시작 안내를 발송."""
    if state["start_notified"]:
        return
    try:
        send_telegram(
            f"🚀 [프로젝트2] 충전소 실시간 감시 시작\n"
            f"- 시작 시각: {now_kst_str()}\n"
            f"- 감시 대상 수: {len(state['targets'])}건 | 확인 간격: {'약 5분' if RUN_ONCE else f'{POLL_INTERVAL_SEC}초'}\n"
            f"- 이후에는 충전기 상태가 바뀔 때만 알려드립니다.\n"
            f"- 도움말: /help"
        )
    except Exception as exc:
        print(f"[{now_kst_str()}] 시작 안내 발송 실패(다음 회차에 재시도): {type(exc).__name__}: {exc}")
        return
    state["start_notified"] = True
    save_state(state)


def notify_abort(reason: str) -> bool:
    """비정상 종료 안내. 강제 종료 시 남은 시간이 몇 초뿐이라 짧게 한 번만 시도."""
    try:
        send_telegram(
            f"⛔ [프로젝트2] 감시를 더 이상 수행하지 않고 종료합니다.\n"
            f"- 사유: {reason}\n"
            f"- 종료 시각: {now_kst_str()}\n"
            f"- 다음 예약 실행이 정상적으로 시작되면 감시가 자동으로 재개됩니다.",
            timeout=5,
            retries=1,
        )
        return True
    except Exception as exc:
        print(f"[{now_kst_str()}] 종료 안내 발송 실패: {type(exc).__name__}: {exc}")
        return False


def check_telegram(state: dict, wait_sec: int = 0) -> bool:
    """텔레그램 명령 확인. 일시적인 통신 오류로 감시 전체가 멈추지 않게 함."""
    try:
        return process_telegram_updates(state, wait_sec)
    except RETRYABLE_EXCEPTIONS as exc:
        print(f"[{now_kst_str()}] 텔레그램 명령 확인 실패(다음 주기에 재시도): {type(exc).__name__}: {exc}")
        return False


def wait_for_commands(state: dict, until: float) -> None:
    """다음 충전기 확인 시각까지 기다리면서, 그 사이 들어온 명령은 바로 처리."""
    while (remaining := until - time.monotonic()) > 0:
        if remaining < 1:
            time.sleep(remaining)
            return
        started = time.monotonic()
        if check_telegram(state, wait_sec=min(25, int(remaining))):
            save_state(state)
        elif time.monotonic() - started < 1:
            # 통신 오류 등으로 바로 돌아온 경우 과도한 반복 호출 방지
            time.sleep(min(3, max(0.0, until - time.monotonic())))


def run_once(state: dict) -> None:
    """명령 확인 → 충전기 1회 확인 → 알림 발송 → 그 사이 들어온 명령 확인 후 종료."""
    global _run_hard_deadline
    _run_hard_deadline = time.monotonic() + 90
    if check_telegram(state):
        save_state(state)
    if poll_targets_once(state):
        save_state(state)
    if flush_pending_alerts(state):
        save_state(state)
    if check_telegram(state):
        save_state(state)


def run_loop(state: dict) -> None:
    global _run_hard_deadline
    deadline = time.monotonic() + MAX_RUNTIME_SEC
    _run_hard_deadline = deadline + 60
    # 실행이 교대되는 사이에 들어온 명령부터 처리
    if check_telegram(state):
        save_state(state)

    while True:
        next_poll = min(deadline, time.monotonic() + POLL_INTERVAL_SEC)
        if poll_targets_once(state, deadline):
            save_state(state)
        if flush_pending_alerts(state):
            save_state(state)

        wait_for_commands(state, next_poll)
        if time.monotonic() >= deadline:
            break

    check_telegram(state)


def main() -> None:
    signal.signal(signal.SIGINT, handle_stop_signal)
    signal.signal(signal.SIGTERM, handle_stop_signal)

    start_mono = time.monotonic()
    print(f"[{now_kst_str()}] 감시 회차 시작")
    state: dict | None = None

    try:
        state = load_state()
        if not API_KEY:
            raise RuntimeError("CHARGER_API_KEY 환경변수가 비어 있습니다.")
        notify_first_start(state)
        if RUN_ONCE:
            run_once(state)
        else:
            run_loop(state)
        state["last_failure"] = ""
        save_state(state)
        print(f"[{now_kst_str()}] 감시 회차 정상 종료 ({round(time.monotonic() - start_mono, 1)}초)")
    except ForcedStop as exc:
        print(f"[{now_kst_str()}] 강제 종료 신호 수신: {exc}")
        if state is not None:
            save_state(state)
        notify_abort("강제 종료 (실행 취소 또는 시간 초과)")
        raise SystemExit(1)
    except Exception as exc:
        reason = f"오류 발생 ({type(exc).__name__}: {str(exc)[:300]})"
        if state is None:
            notify_abort(reason)
        else:
            # 같은 오류가 회차마다 반복되면 처음 한 번만 안내 (정상 종료되면 초기화)
            if state["last_failure"] != reason and notify_abort(reason):
                state["last_failure"] = reason
            save_state(state)
        raise


if __name__ == "__main__":
    main()
