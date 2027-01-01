import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional

import httpx
from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, ValidationError

from app.api.routes import create_event_map
from app.models.schemas import RouteRequest

logger = logging.getLogger(__name__)

router = APIRouter()

DAILY_QUOTA = int(os.getenv("NL_DAILY_QUOTA", "10"))


# ---------- Providers config (primary + fallback) ----------

def _build_providers() -> list[dict]:
    providers: list[dict] = []
    primary_key = os.getenv("NL_LLM_API_KEY")
    if primary_key:
        providers.append({
            "name": "primary",
            "api_key": primary_key,
            "base_url": os.getenv("NL_LLM_BASE_URL") or "https://openrouter.ai/api/v1",
            "model": os.getenv("NL_LLM_MODEL") or "openai/gpt-4o-mini",
        })
    fb_key = os.getenv("NL_FALLBACK_API_KEY")
    if fb_key:
        providers.append({
            "name": "fallback",
            "api_key": fb_key,
            "base_url": os.getenv("NL_FALLBACK_BASE_URL") or "https://openrouter.ai/api/v1",
            "model": os.getenv("NL_FALLBACK_MODEL") or "nvidia/nemotron-3.5-lightning:free",
        })
    return providers


_PROVIDERS = _build_providers()

if not _PROVIDERS:
    logger.warning("Nessun provider LLM configurato: /nl_search non funzionerà")
else:
    logger.info(
        "LLM providers: %s",
        " | ".join(f"{p['name']}={p['model']}@{p['base_url']}" for p in _PROVIDERS),
    )


class LLMCallError(Exception):
    def __init__(self, code: str, detail: str):
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}")


async def _call_llm_with_fallback(
    messages: list,
    response_format: dict,
) -> tuple[str, str, dict]:
    last_error: Optional[tuple[str, str]] = None

    for prov in _PROVIDERS:
        payload = {
            "model": prov["model"],
            "messages": messages,
            "temperature": 0.0,
            "response_format": response_format,
        }
        headers = {
            "Authorization": f"Bearer {prov['api_key']}",
            "Content-Type": "application/json",
        }
        if "openrouter.ai" in prov["base_url"]:
            headers["HTTP-Referer"] = "https://remap.freeddns.org"
            headers["X-Title"] = "ReMap NL"

        try:
            async with httpx.AsyncClient(timeout=25) as client:
                r = await client.post(
                    f"{prov['base_url'].rstrip('/')}/chat/completions",
                    headers=headers,
                    json=payload,
                )
        except Exception as e:
            logger.warning("LLM provider=%s unreachable: %s", prov["name"], e)
            last_error = ("llm_unreachable", f"{prov['name']}: {str(e)[:200]}")
            continue

        if r.status_code == 200:
            try:
                data = r.json()
                msg = data["choices"][0]["message"]
                if "content" not in msg or msg["content"] is None:
                    raise ValueError("message senza content")
                logger.info("LLM OK provider=%s model=%s", prov["name"], prov["model"])
                return prov["name"], prov["model"], msg
            except Exception as e:
                logger.warning(
                    "LLM provider=%s risposta malformata: %s | body=%r",
                    prov["name"], e, r.text[:300],
                )
                last_error = ("llm_invalid_json", f"{prov['name']}: {str(e)[:200]}")
                continue

        if r.status_code == 429:
            logger.warning("LLM provider=%s rate-limited", prov["name"])
            last_error = ("llm_rate_limit", f"{prov['name']}: {r.text[:200]}")
            continue

        logger.warning(
            "LLM provider=%s HTTP %s: %s", prov["name"], r.status_code, r.text[:200]
        )
        last_error = (f"llm_http_{r.status_code}", f"{prov['name']}: {r.text[:200]}")

    code, detail = last_error or ("llm_unreachable", "nessun provider configurato")
    raise LLMCallError(code, detail)


# ---------- Quota in-memory per device ----------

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


def _refund(device_id: str) -> None:
    """Rimborsa 1 quota (usato quando la risposta è clarification_needed)."""
    today = _today()
    e = _quota.get(device_id)
    if e and e["date"] == today and e["used"] > 0:
        e["used"] -= 1


# ---------- Request / helpers ----------

class NLRequest(BaseModel):
    sentence: str
    previous_params: Optional[dict] = None
    user_location_hint: Optional[str] = None
    debug: bool = False


_PLACEHOLDERS = {
    "attuale", "posizione attuale", "posizione", "posizione corrente",
    "current", "current location", "current position", "location",
    "my location", "my position", "near me", "me",
    "vicino a me", "intorno a me", "qui", "here", "dove sono",
}


def _clean_place(v) -> Optional[str]:
    if not isinstance(v, str):
        return None
    s = v.strip()
    if not s:
        return None
    if s.lower() in _PLACEHOLDERS:
        return None
    return s


def _system_prompt(location_hint: Optional[str] = None) -> str:
    today = datetime.now(timezone.utc).date().isoformat()

    if location_hint:
        hint_rules = f"""
- Posizione fornita dal dispositivo: {location_hint}
  - Se la frase non nomina alcuna località (es. "vicino a me", "intorno a me",
    "nel raggio di 10 km", "eventi questo weekend", "concerti") →
    origin_address = "{location_hint}", destination_address = null.
  - Se la frase nomina SOLO una destinazione (es. "voglio andare a Jesolo",
    "fino a Jesolo in bicicletta", "verso Verona") →
    destination_address = Jesolo (o la città nominata),
    origin_address = "{location_hint}" (route mode), profile in base al mezzo.
  - Se la frase nomina sia partenza che destinazione (es. "da Vicenza a Verona")
    → usa quelle, ignora la posizione fornita.
  - Se la frase nomina solo l'origine e manca la destinazione → point mode con
    origin_address = città nominata.
"""
    else:
        hint_rules = """
- Se manca la località di partenza →
  {"clarification_needed": true, "message": "Per quale città?"}
"""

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
- "intorno a X", "vicino a X", "a X" senza seconda città → origin=X, destination=null
- "da X a Y", "lungo il percorso X-Y", "tra X e Y" → origin=X, destination=Y
- Frasi con SOLO destinazione ("voglio andare a Y", "fino a Y", "verso Y") →
  destination=Y, origin vuoto (se non c'è posizione del dispositivo).
- buffer_distance: raggio in km. Se non specificato → 30. Se "entro N km" → N.
- profile_choice: "in bici"/"in bicicletta" → cycling-regular; "a piedi" →
  foot-walking; altrimenti driving-car.
- numevents: SEMPRE intero >= 1. Se l'utente non specifica un numero, usa 100 (NON 10).
- query_text: SOLO parole chiave tematiche specifiche ("concerto", "mostra",
  "Natale", "Capodanno", "jazz", "mercato", "teatro"). NON mettere MAI parole
  generiche come "eventi", "cose da fare", "bici", "weekend", il nome della città,
  o il mezzo di trasporto. Se non ci sono temi specifici → query_text = "".
- Date: ISO 8601 UTC con suffisso Z.
  - "il 6 gennaio" → startinputdate="2027-01-06T00:00:00Z", endinputdate="2027-01-06T23:59:59Z"
  - "tra il 31/12 e il 6/01" → startinputdate="2026-12-31T00:00:00Z", endinputdate="2027-01-06T23:59:59Z"
  - "questo weekend" → sabato e domenica, NON il venerdì
  - "domani" → startinputdate = domani 00:00:00Z, endinputdate = domani 23:59:59Z
  - Se manca qualsiasi data → oggi 00:00:00Z e oggi+4 giorni 23:59:59Z
- Se previous_params è presente, aggiorna SOLO i campi menzionati.
- NON usare MAI come origin_address o destination_address parole segnaposto come
  "attuale", "posizione attuale", "current", "current location", "my location",
  "qui", "here", "me", "near me", "vicino a me", "intorno a me", "dove sono".
  Se l'utente non nomina una città, lascia il campo vuoto.
{hint_rules}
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

    origin = _clean_place(p.get("origin_address")) or ""
    p["origin_address"] = origin

    dest = _clean_place(p.get("destination_address"))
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


# ---------- Endpoints ----------

@router.get("/nl_quota")
async def nl_quota(x_device_id: str = Header(..., alias="X-Device-Id")):
    return {"quota": _quota_view(x_device_id)}


@router.post("/nl_search")
async def nl_search(
    req: NLRequest,
    x_device_id: str = Header(..., alias="X-Device-Id"),
):
    t0 = time.time()

    if not _PROVIDERS:
        return {
            "ok": False,
            "error": "server_misconfigured",
            "detail": "Nessun provider LLM configurato (NL_LLM_API_KEY / NL_FALLBACK_API_KEY)",
            "quota": _quota_view(x_device_id),
        }

    if not _consume(x_device_id):
        return {
            "ok": False,
            "error": "quota_exhausted",
            "quota": _quota_view(x_device_id),
        }

    location_hint = (req.user_location_hint or "").strip().replace("\n", " ")[:120] or None

    user_content = req.sentence
    if req.previous_params:
        user_content = (
            f"Parametri precedenti: {json.dumps(req.previous_params, ensure_ascii=False)}\n"
            f"Nuova richiesta: {req.sentence}\n"
            "Restituisci l'oggetto JSON aggiornato."
        )

    messages = [
        {"role": "system", "content": _system_prompt(location_hint)},
        {"role": "user", "content": user_content},
    ]

    try:
        provider_name, model_used, msg = await _call_llm_with_fallback(
            messages, {"type": "json_object"}
        )
    except LLMCallError as e:
        return {
            "ok": False,
            "error": e.code,
            "detail": e.detail[:300],
            "quota": _quota_view(x_device_id),
        }

    content = msg.get("content") or ""
    reasoning = msg.get("reasoning")

    try:
        raw = json.loads(_strip_fences(content))
    except Exception as e:
        logger.warning("LLM content non-JSON: %s | content=%r", e, content[:500])
        return {
            "ok": False,
            "error": "llm_invalid_json",
            "detail": str(e)[:300],
            "raw_content": content[:500],
            "quota": _quota_view(x_device_id),
        }

    logger.info("LLM raw → %s", json.dumps(raw, ensure_ascii=False))
    if reasoning:
        logger.info("LLM reasoning → %s", reasoning[:2000])

    if raw.get("clarification_needed"):
        _refund(x_device_id)
        return {
            "ok": False,
            "error": "clarification_needed",
            "message": raw.get("message", "Specifica meglio la richiesta."),
            "llm_raw": raw if req.debug else None,
            "quota": _quota_view(x_device_id),
        }

    params = _norm(raw)
    if not params["origin_address"]:
        _refund(x_device_id)
        return {
            "ok": False,
            "error": "clarification_needed",
            "message": "Per quale città o luogo vuoi cercare eventi?",
            "llm_raw": raw if req.debug else None,
            "quota": _quota_view(x_device_id),
        }

    try:
        route_req = RouteRequest(**params)
    except ValidationError as e:
        return {
            "ok": False,
            "error": "invalid_params",
            "detail": e.errors(),
            "params_norm": params,
            "params_raw": raw,
            "quota": _quota_view(x_device_id),
        }

    try:
        result = await create_event_map(route_req)
    except HTTPException as e:
        return {
            "ok": False,
            "error": "search_failed",
            "detail": e.detail,
            "params": route_req.model_dump(mode="json"),
            "quota": _quota_view(x_device_id),
        }
    except Exception as e:
        return {
            "ok": False,
            "error": "search_failed",
            "detail": str(e)[:300],
            "params": route_req.model_dump(mode="json"),
            "quota": _quota_view(x_device_id),
        }

    out = {
        "ok": True,
        "params": route_req.model_dump(mode="json"),
        "result": result,
        "quota": _quota_view(x_device_id),
    }

    if req.debug:
        out["_debug"] = {
            "provider": provider_name,
            "model": model_used,
            "llm_raw": raw,
            "params_norm": params,
            "llm_content": content,
            "llm_reasoning": reasoning,
            "elapsed_ms": int((time.time() - t0) * 1000),
            "location_hint": location_hint,
        }

    return out