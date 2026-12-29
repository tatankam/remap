import json
import os
from datetime import datetime, timezone
from typing import Optional

import httpx
from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, ValidationError

from app.api.routes import create_event_map
from app.models.schemas import RouteRequest

router = APIRouter()

NL_API_KEY = os.getenv("NL_LLM_API_KEY")
NL_BASE_URL = os.getenv("NL_LLM_BASE_URL") or "https://openrouter.ai/api/v1"
NL_MODEL = os.getenv("NL_LLM_MODEL") or "openai/gpt-4o-mini"
DAILY_QUOTA = int(os.getenv("NL_DAILY_QUOTA", "10"))

# --- Quota in-memory per device ---
_quota: dict[str, dict] = {}


def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _quota_view(device_id: str) -> dict:
    today = _today()
    e = _quota.get(device_id)
    if not e or e["date"] != today:
        e = {"date": today, "used": 0}
        _quota[device_id] = e
    return {
        "limit": DAILY_QUOTA,
        "used": e["used"],
        "remaining": max(0, DAILY_QUOTA - e["used"]),
        "reset_at": f"{today}T23:59:59Z",
    }


def _consume(device_id: str) -> bool:
    today = _today()
    e = _quota.setdefault(device_id, {"date": today, "used": 0})
    if e["date"] != today:
        e["date"], e["used"] = today, 0
    if e["used"] >= DAILY_QUOTA:
        return False
    e["used"] += 1
    return True


class NLRequest(BaseModel):
    sentence: str
    previous_params: Optional[dict] = None


def _system_prompt() -> str:
    today = datetime.now(timezone.utc).date().isoformat()
    return f"""Sei un estrattore di parametri per ReMap, un servizio di ricerca eventi.
Restituisci SOLO un oggetto JSON valido, nessun testo extra, nessun markdown.

Schema:
{{
  "origin_address": string,
  "destination_address": string | null,
  "buffer_distance": number,
  "startinputdate": string,
  "endinputdate": string,
  "query_text": string,
  "numevents": integer,
  "profile_choice": "driving-car"|"cycling-regular"|"foot-walking"
}}

Oggi è {today} (UTC).

Regole:
- "intorno a X", "vicino a X", "a X" senza seconda città → destination_address = null
- "da X a Y", "lungo il percorso X-Y", "tra X e Y" → origin=X, destination=Y
- buffer_distance: raggio in km. Se non specificato → 30. Se "entro N km" → N.
- profile_choice: "in bici" → cycling-regular; "a piedi" → foot-walking; altrimenti driving-car.
- numevents: SEMPRE intero >= 1. Se l'utente non specifica un numero, usa 100 (NON 10).
- query_text: SOLO parole chiave tematiche specifiche ("concerto", "mostra", "Natale",
  "Capodanno", "jazz", "mercato", "teatro"). NON mettere MAI parole generiche come
  "eventi", "cose da fare", "bici", "weekend", il nome della città, o il mezzo di
  trasporto. Se non ci sono temi specifici → query_text = "".
- Date: ISO 8601 UTC con suffisso Z.
  - "il 6 gennaio" → startinputdate="2027-01-06T00:00:00Z", endinputdate="2027-01-06T23:59:59Z"
  - "tra il 31/12 e il 6/01" → startinputdate="2026-12-31T00:00:00Z", endinputdate="2027-01-06T23:59:59Z"
  - "questo weekend" → sabato e domenica, NON il venerdì
  - Se manca qualsiasi data → oggi 00:00:00Z e oggi+4 giorni 23:59:59Z
- Se manca la località: {{"clarification_needed": true, "message": "Per quale città?"}}
- Se previous_params è presente, aggiorna SOLO i campi menzionati.
"""


def _strip_fences(text: str) -> str:
    s = text.strip()
    if s.startswith("```"):
        parts = s.split("```", 2)
        if len(parts) >= 2:
            s = parts[1]
            if s.lower().startswith("json"):
                s = s[4:]
    return s.strip()


def _parse_iso(s: str) -> datetime:
    s = (s or "").strip()
    if not s:
        raise ValueError("empty date")
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        for fmt in ("%d/%m/%Y %H:%M", "%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
            try:
                dt = datetime.strptime(s, fmt)
                break
            except ValueError:
                continue
        else:
            raise
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _norm(raw: dict) -> dict:
    p = dict(raw)

    origin = (p.get("origin_address") or "").strip() if isinstance(p.get("origin_address"), str) else ""
    p["origin_address"] = origin

    dest = p.get("destination_address")
    dest = dest.strip() if isinstance(dest, str) else None
    if dest == "":
        dest = None
    if dest and origin and dest.casefold() == origin.casefold():
        dest = None
    p["destination_address"] = dest

    try:
        buf = float(p.get("buffer_distance", 30.0))
    except (TypeError, ValueError):
        buf = 30.0
    p["buffer_distance"] = buf if buf > 0 else 30.0

    if p.get("profile_choice") not in ("driving-car", "cycling-regular", "foot-walking"):
        p["profile_choice"] = "driving-car"

    try:
        ne = int(p.get("numevents") or 0)
    except (TypeError, ValueError):
        ne = 0
    if ne < 1 or ne > 500:
        ne = 100
    p["numevents"] = ne

    qt = p.get("query_text")
    p["query_text"] = qt.strip() if isinstance(qt, str) else ""

    now = datetime.now(timezone.utc)
    try:
        start = _parse_iso(p.get("startinputdate", ""))
    except Exception:
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)

    try:
        end = _parse_iso(p.get("endinputdate", ""))
    except Exception:
        end = start.replace(hour=23, minute=59, second=59, microsecond=0)

    if end.hour == 0 and end.minute == 0 and end.second == 0 and end.microsecond == 0:
        end = end.replace(hour=23, minute=59, second=59)

    if end <= start:
        end = start.replace(hour=23, minute=59, second=59, microsecond=0)

    p["startinputdate"] = start.isoformat().replace("+00:00", "Z")
    p["endinputdate"] = end.isoformat().replace("+00:00", "Z")
    return p


@router.get("/nl_quota")
async def nl_quota(x_device_id: str = Header(..., alias="X-Device-Id")):
    """Stato quota senza consumare. L'app lo chiama all'apertura."""
    return {"quota": _quota_view(x_device_id)}


@router.post("/nl_search")
async def nl_search(
    req: NLRequest,
    x_device_id: str = Header(..., alias="X-Device-Id"),
):
    quota = _quota_view(x_device_id)

    # 1) Quota esaurita → non chiamare l'LLM
    if not _consume(x_device_id):
        return {
            "ok": False,
            "error": "quota_exhausted",
            "quota": _quota_view(x_device_id),
        }

    if not NL_API_KEY:
        return {"ok": False, "error": "server_misconfigured",
                "detail": "NL_LLM_API_KEY non configurata",
                "quota": _quota_view(x_device_id)}

    # 2) LLM
    user_content = req.sentence
    if req.previous_params:
        user_content = (
            f"Parametri precedenti: {json.dumps(req.previous_params, ensure_ascii=False)}\n"
            f"Nuova richiesta: {req.sentence}\n"
            "Restituisci l'oggetto JSON aggiornato."
        )

    llm_payload = {
        "model": NL_MODEL,
        "messages": [
            {"role": "system", "content": _system_prompt()},
            {"role": "user", "content": user_content},
        ],
        "temperature": 0.0,
        "response_format": {"type": "json_object"},
    }
    llm_headers = {
        "Authorization": f"Bearer {NL_API_KEY}",
        "Content-Type": "application/json",
        "HTTP-Referer": "https://remap.freeddns.org",
        "X-Title": "ReMap NL",
    }

    try:
        async with httpx.AsyncClient(timeout=25) as client:
            r = await client.post(
                f"{NL_BASE_URL.rstrip('/')}/chat/completions",
                headers=llm_headers,
                json=llm_payload,
            )
    except Exception as e:
        return {"ok": False, "error": "llm_unreachable", "detail": str(e)[:300],
                "quota": _quota_view(x_device_id)}

    if r.status_code == 429:
        return {"ok": False, "error": "llm_rate_limit", "detail": r.text[:300],
                "quota": _quota_view(x_device_id)}
    if r.status_code != 200:
        return {"ok": False, "error": f"llm_http_{r.status_code}", "detail": r.text[:300],
                "quota": _quota_view(x_device_id)}

    # 3) Parse
    try:
        content = r.json()["choices"][0]["message"]["content"]
        raw = json.loads(_strip_fences(content))
    except Exception as e:
        return {"ok": False, "error": "llm_invalid_json", "detail": str(e)[:300],
                "quota": _quota_view(x_device_id)}

    # 4) Clarification
    if raw.get("clarification_needed"):
        return {"ok": False, "error": "clarification_needed",
                "message": raw.get("message", "Specifica meglio la richiesta."),
                "quota": _quota_view(x_device_id)}

    # 5) Normalizza + valida
    params = _norm(raw)
    if not params["origin_address"]:
        return {"ok": False, "error": "clarification_needed",
                "message": "Per quale città o luogo vuoi cercare eventi?",
                "quota": _quota_view(x_device_id)}

    try:
        route_req = RouteRequest(**params)
    except ValidationError as e:
        return {"ok": False, "error": "invalid_params",
                "detail": e.errors(), "params_norm": params, "params_raw": raw,
                "quota": _quota_view(x_device_id)}

    # 6) Ricerca
    try:
        result = await create_event_map(route_req)
    except HTTPException as e:
        return {"ok": False, "error": "search_failed", "detail": e.detail,
                "params": route_req.model_dump(mode="json"),
                "quota": _quota_view(x_device_id)}
    except Exception as e:
        return {"ok": False, "error": "search_failed", "detail": str(e)[:300],
                "params": route_req.model_dump(mode="json"),
                "quota": _quota_view(x_device_id)}

    return {
        "ok": True,
        "params": route_req.model_dump(mode="json"),
        "result": result,
        "quota": _quota_view(x_device_id),
    }