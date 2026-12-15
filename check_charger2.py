from datetime import datetime, timedelta, timezone
import json
import os
import time
import urllib.parse
import urllib.request

KST = timezone(timedelta(hours=9))

API_KEY = os.environ.get("CHARGER_API_KEY", "").strip()
BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
STATE_FILE = os.environ.get("STATE_FILE", "charger_state_tg.json").strip() or "charger_state_tg.json"
DEFAULT_TARGETS = os.environ.get("DEFAULT_TARGETS", "").strip()

POLL_INTERVAL_SEC = int(os.environ.get("POLL_INTERVAL_SEC", "30"))
MAX_RUNTIME_SEC = int(os.environ.get("MAX_RUNTIME_SEC", "270"))

BASE_URL = "https://apis.data.go.kr/B552584/EvCharger"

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
    }


def save_state(state: dict) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)


def build_request_url(operation: str, params: dict[str, str]) -> str:
    clean_op = operation.strip("/")
    encoded_key = API_KEY if "%" in API_KEY else urllib.parse.quote(API_KEY, safe="")
    query_str = urllib.parse.urlencode(params)
    return f"{BASE_URL}/{clean_op}?serviceKey={encoded_key}&{query_str}"


def fetch_charger_items(params: dict[str, str]) -> list[dict]:
    query = {"pageNo": "1", "numOfRows": "100", "dataType": "JSON", **params}
    url = build_request_url("getChargerInfo", query)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    if isinstance(data, dict) and data.get("OpenAPI_ServiceResponse"):
        raise RuntimeError(f"OpenAPI 오류 응답: {data['OpenAPI_ServiceResponse']}")

    items = data.get("items", {}).get("item", []) if isinstance(data, dict) else []
    if isinstance(items, dict):
        return [items]
    return list(items or [])


def telegram_api(method: str, params: dict | None = None) -> dict:
    if not BOT_TOKEN:
        return {"ok": False, "result": []}
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    data = urllib.parse.urlencode(params or {}).encode("utf-8") if params else None
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET")
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def send_telegram(message: str, reply_markup: dict | None = None, chat_id: str | None = None) -> None:
    target_chat = (chat_id or CHAT_ID).strip()
    if not BOT_TOKEN or not target_chat:
        print("텔레그램 설정이 없어 발송을 건너뜁니다.")
        return
    payload: dict[str, str] = {"chat_id": target_chat, "text": message}
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup, ensure_ascii=False)
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    body = urllib.parse.urlencode(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, method="POST")
    with urllib.request.urlopen(req, timeout=15) as resp:
        print(f"텔레그램 발송 완료 (상태코드: {resp.status})")


def answer_callback(callback_query_id: str, text: str) -> None:
    if not BOT_TOKEN or not callback_query_id:
        return
    telegram_api("answerCallbackQuery", {"callback_query_id": callback_query_id, "text": text})


def search_chargers(keyword: str) -> list[dict]:
    clean_kw = keyword.strip()
    if not clean_kw:
        return []
    # 공공데이터포털 getChargerInfo는 statId 검색을 직접 지원하므로 ID 형식이면 우선 조회
    items: list[dict] = []
    if len(clean_kw) <= 10 and clean_kw.replace("-", "").isalnum():
        items = fetch_charger_items({"statId": clean_kw.upper()})
    if not items:
        items = fetch_charger_items({})

    kw_lower = clean_kw.lower()
    matched: list[dict] = []
    for item in items:
        stat_id = str(item.get("statId", "")).strip()
        chger_id = normalize_chger_id(str(item.get("chgerId", "")).strip())
        stat_nm = str(item.get("statNm", "")).strip()
        addr = str(item.get("addr", "")).strip()
        stat_code = str(item.get("stat", "")).strip()
        if kw_lower in stat_id.lower() or kw_lower in stat_nm.lower() or kw_lower in addr.lower():
            matched.append({
                "statId": stat_id,
                "chgerId": chger_id,
                "statNm": stat_nm or stat_id,
                "addr": addr,
                "stat": stat_code,
            })
        if len(matched) >= 10:
            break
    return matched


def add_targets_by_tokens(state: dict, tokens: list[str]) -> list[str]:
    existing = {format_target_key(t.get("statId", ""), t.get("chgerId")) for t in state["targets"]}
    added_labels: list[str] = []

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
        if key not in existing:
            state["targets"].append({
                "statId": stat_id,
                "chgerId": chger_id,
                "statNm": stat_nm,
            })
            existing.add(key)
            added_labels.append(f"{stat_nm} ({key})")

    return added_labels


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


def handle_find_command(state: dict, query: str, chat_id: str) -> None:
    if not query.strip():
        send_telegram("사용법: /find [지역] 충전소명\n예: /find 강남역", chat_id=chat_id)
        return
    results = search_chargers(query)
    state["last_search"] = results
    if not results:
        send_telegram(f"🔍 '{query}' 검색 결과가 없습니다.", chat_id=chat_id)
        return

    lines = [f"🔍 '{query}' 검색 결과 ({now_kst_str()})"]
    buttons: list[list[dict]] = []
    for idx, item in enumerate(results, start=1):
        stat_label = STATUS_LABELS.get(item["stat"], item["stat"] or "없음")
        key = f"{item['statId']}:{item['chgerId']}"
        lines.append(
            f"{idx}. {item['statNm']} [{key}]\n"
            f"   - 상태: {item['stat']}({stat_label}) | {item['addr']}"
        )
        buttons.append([{
            "text": f"➕ 추가 {idx}: {item['statNm'][:14]} ({item['chgerId']})",
            "callback_data": f"add:{idx}",
        }])

    lines.append("\n버튼을 누르거나 `/add 1,2` 형식으로 감시 대상을 추가하세요.")
    send_telegram("\n".join(lines), reply_markup={"inline_keyboard": buttons}, chat_id=chat_id)


def handle_list_command(state: dict, chat_id: str) -> None:
    targets = state["targets"]
    if not targets:
        send_telegram(f"📋 현재 감시 중인 충전소가 없습니다. ({now_kst_str()})\n`/find 키워드`로 검색 후 추가해 보세요.", chat_id=chat_id)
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


def process_telegram_updates(state: dict) -> bool:
    if not BOT_TOKEN:
        return False
    res = telegram_api("getUpdates", {"offset": state["last_update_id"] + 1, "timeout": 0})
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

            if cmd == "/find":
                handle_find_command(state, arg, msg_chat_id)
                state_changed = True
            elif cmd == "/add":
                tokens = [x.strip() for x in arg.replace(" ", ",").split(",") if x.strip()]
                added = add_targets_by_tokens(state, tokens)
                if added:
                    send_telegram(f"✅ 감시 대상 추가 ({now_kst_str()}):\n- " + "\n- ".join(added), chat_id=msg_chat_id)
                    state_changed = True
                else:
                    send_telegram("추가할 대상을 찾지 못했습니다. `/find` 후 `/add 1` 또는 `/add 충전소ID:01`로 입력하세요.", chat_id=msg_chat_id)
            elif cmd == "/del":
                tokens = [x.strip() for x in arg.replace(" ", ",").split(",") if x.strip()]
                removed = remove_targets_by_tokens(state, tokens)
                if removed:
                    send_telegram(f"🗑️ 감시 대상 해제 ({now_kst_str()}):\n- " + "\n- ".join(removed), chat_id=msg_chat_id)
                    state_changed = True
                else:
                    send_telegram("해제할 대상을 찾지 못했습니다. `/list` 번호 또는 `충전소ID:01`을 확인해 주세요.", chat_id=msg_chat_id)
            elif cmd == "/list":
                handle_list_command(state, msg_chat_id)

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
                if action == "add":
                    added = add_targets_by_tokens(state, [raw_val])
                    if added:
                        answer_callback(cq_id, "감시 대상에 추가했습니다.")
                        send_telegram(f"✅ 감시 대상 추가 ({now_kst_str()}):\n- " + "\n- ".join(added), chat_id=cq_chat_id)
                        state_changed = True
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

    return state_changed


def poll_targets_once(state: dict) -> bool:
    targets = state["targets"]
    if not targets:
        return False

    grouped: dict[str, list[dict]] = {}
    for tgt in targets:
        stat_id = str(tgt.get("statId", "")).strip()
        if stat_id:
            grouped.setdefault(stat_id, []).append(tgt)

    changed = False
    alerts: list[str] = []

    for stat_id, tgt_list in grouped.items():
        watch_all = any(not t.get("chgerId") for t in tgt_list)
        wanted_chgers = {normalize_chger_id(str(t["chgerId"])) for t in tgt_list if t.get("chgerId")}

        items = fetch_charger_items({"statId": stat_id})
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
                    alerts.append(
                        f"🔄 충전기 상태 변경 ({now_kst_str()})\n"
                        f"- 충전소: {stat_nm}\n"
                        f"- 충전기: {norm_chger} ({key})\n"
                        f"- 상태: {prev_stat}({prev_label}) → {curr_stat}({curr_label})"
                    )

    if alerts:
        send_telegram("\n\n".join(alerts))

    return changed


def main() -> None:
    if not API_KEY:
        send_telegram(f"⚠️ [프로젝트2] 시작 실패 ({now_kst_str()}): CHARGER_API_KEY 환경변수가 비어 있습니다.")
        raise RuntimeError("CHARGER_API_KEY 환경변수가 비어 있습니다.")

    start_wall = now_kst_str()
    start_mono = time.monotonic()
    run_status = "정상 종료"

    state = load_state()
    send_telegram(
        f"🚀 [프로젝트2] 충전소 실시간 감시 시작\n"
        f"- 시작 시각: {start_wall}\n"
        f"- 감시 대상 수: {len(state['targets'])}건 | 루프 간격: {POLL_INTERVAL_SEC}초"
    )

    try:
        while True:
            updated_tg = process_telegram_updates(state)
            updated_poll = poll_targets_once(state)
            if updated_tg or updated_poll:
                save_state(state)

            elapsed = time.monotonic() - start_mono
            if elapsed >= MAX_RUNTIME_SEC:
                break

            sleep_for = min(POLL_INTERVAL_SEC, max(0.0, MAX_RUNTIME_SEC - (time.monotonic() - start_mono)))
            if sleep_for > 0:
                time.sleep(sleep_for)

        # 루프 종료 직전 한 번 더 텔레그램 명령 및 상태 저장
        if process_telegram_updates(state):
            save_state(state)
    except Exception as exc:
        run_status = f"오류 종료 ({type(exc).__name__}: {exc})"
        raise
    finally:
        save_state(state)
        elapsed_sec = round(time.monotonic() - start_mono, 1)
        end_wall = now_kst_str()
        send_telegram(
            f"🏁 [프로젝트2] 충전소 실시간 감시 종료\n"
            f"- 상태: {run_status}\n"
            f"- 종료 시각: {end_wall}\n"
            f"- 소요 시간: {elapsed_sec}초"
        )


if __name__ == "__main__":
    main()
