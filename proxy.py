import asyncio
import os
import logging
import time
from typing import Dict, Any, List, Tuple, Optional
from dataclasses import dataclass, field as dc_field
import yaml
from aiohttp import web

# ---------------- Logging ----------------
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("deye-proxy-http")

# ---------------- Env (Modbus TCP) ----------------
MB_HOST     = os.getenv("MB_HOST", "192.168.1.50")
MB_PORT     = int(os.getenv("MB_PORT", "8080"))
MB_SLAVE_ID = int(os.getenv("MB_SLAVE_ID", "2"))

# tempi
SOCKET_TIMEOUT   = float(os.getenv("SOCKET_TIMEOUT", "3.0"))   # connect handshake
REQUEST_TIMEOUT  = float(os.getenv("REQUEST_TIMEOUT", "0.8"))  # timeout per lettura singolo blocco
POLL_INTERVAL_S  = float(os.getenv("POLL_INTERVAL_S", "5.0"))  # minimo 5s
CYCLE_BUDGET_S   = float(os.getenv("CYCLE_BUDGET_S", "3.5"))   # tempo massimo speso in un ciclo

# batching & pacing (per “lentezza”/robustezza)
BLOCK_MAX_QTY    = int(os.getenv("BLOCK_MAX_QTY", "2"))        # max word per blocco (2=molto prudente)
BLOCK_GAP_ALLOW  = int(os.getenv("BLOCK_GAP_ALLOW", "0"))      # gap consentito per merge (0 = solo contigui)
SLEEP_BETWEEN_BLKS = float(os.getenv("SLEEP_BETWEEN_BLKS", "0.12"))  # 120ms tra blocchi
MAX_READ_RETRIES = int(os.getenv("MAX_READ_RETRIES", "1"))     # retry extra per blocco (oltre al primo)
BACKOFF_BASE_MS  = int(os.getenv("BACKOFF_BASE_MS", "200"))    # backoff esponenziale base

# output
ROUND_DECIMALS: Optional[int] = (
    int(os.getenv("ROUND_DECIMALS")) if os.getenv("ROUND_DECIMALS") not in (None, "", "None") else None
)

# breaker
CB_FAIL_LIMIT   = int(os.getenv("CB_FAIL_LIMIT", "3"))
CB_OPEN_SECONDS = float(os.getenv("CB_OPEN_SECONDS", "30"))

# server
LISTEN_HOST = os.getenv("LISTEN_HOST", "0.0.0.0")
LISTEN_PORT = int(os.getenv("LISTEN_PORT", "8080"))
YAML_PATH   = os.getenv("REG_TABLE", "deye-modbus-registers.yaml")

# health
LAST_ERROR: Optional[str] = None

# ---------------- Data ----------------
@dataclass
class RegSpec:
    id: str
    address: int
    count: int = 1
    func: str = "holding"              # holding=input=FC4
    dtype: str = "uint16"              # uint16,int16,uint32,int32
    byte_order: str = "AB"             # AB, ABCD, CDAB, DCBA (a livello di WORD)
    multiply: float = 1.0
    offset: float = 0.0
    measurement: str = "deye"
    field_name: str = ""
    tags: Dict[str,str] = dc_field(default_factory=dict)

@dataclass
class AppState:
    regs: List[RegSpec] = dc_field(default_factory=list)
    cache: Dict[str, Dict[str, Any]] = dc_field(default_factory=dict)
    cache_ts: float = 0.0
    cache_lock: asyncio.Lock = dc_field(default_factory=asyncio.Lock)
    breaker_failures: int = 0
    breaker_open_until: float = 0.0
    txid: int = 1
    # round-robin cursori per gruppi
    rr_idx_holding: int = 0
    rr_idx_input: int = 0

STATE = AppState()

# ---------------- Helpers ----------------
def parse_yaml(path: str) -> List[RegSpec]:
    with open(path, "r", encoding="utf-8") as f:
        doc = yaml.safe_load(f)
    items = []
    defaults = doc.get("defaults", {})
    for item in doc.get("registers", []):
        m = {**defaults, **item}
        items.append(RegSpec(
            id=m["id"],
            address=int(m["address"]),
            count=int(m.get("count", 1)),
            func=str(m.get("function", m.get("func", "holding"))).lower(),
            dtype=str(m.get("type", m.get("dtype","uint16"))).lower(),
            byte_order=str(m.get("byte_order", "AB")).upper(),
            multiply=float(m.get("multiply", m.get("scale", 1.0))),
            offset=float(m.get("offset", 0.0)),
            measurement=str(m.get("measurement", "deye")),
            field_name=str(m.get("field", m.get("name", m["id"]))),
            tags=dict(m.get("tags", {})),
        ))
    return items

def combine_words(words: List[int], dtype: str, byte_order: str) -> int:
    if len(words) == 1:
        val = words[0] & 0xFFFF
        if dtype == "int16" and (val & 0x8000): val -= 0x10000
        return val
    w0, w1 = words[0] & 0xFFFF, words[1] & 0xFFFF
    if byte_order == "CDAB":
        hi, lo = w1, w0
    elif byte_order == "DCBA":
        hi, lo = w0, w1
    else:
        hi, lo = w0, w1
    val = (hi << 16) | lo
    if dtype == "int32" and (val & 0x80000000): val -= 0x100000000
    return val

def apply_scale_offset(raw: float, multiply: float, offset: float) -> float:
    return float(raw) * float(multiply) + float(offset)

def split_ranges(specs: List[RegSpec]) -> List[Tuple[int,int,List[RegSpec]]]:
    """Merge prudente + spezzettamento per qty <= BLOCK_MAX_QTY e gap <= BLOCK_GAP_ALLOW."""
    out: List[Tuple[int,int,List[RegSpec]]] = []
    specs_sorted = sorted(specs, key=lambda s: s.address)
    # merge prudente
    i = 0
    while i < len(specs_sorted):
        start = specs_sorted[i].address
        end = start + specs_sorted[i].count - 1
        group = [specs_sorted[i]]
        i += 1
        while i < len(specs_sorted):
            nxt = specs_sorted[i]
            nxt_end = nxt.address + nxt.count - 1
            if nxt.address - end - 1 <= BLOCK_GAP_ALLOW:
                end = max(end, nxt_end); group.append(nxt); i += 1
            else:
                break
        # spezza in chunk da BLOCK_MAX_QTY
        cur = start
        while cur <= end:
            qty = min(BLOCK_MAX_QTY, end - cur + 1)
            out.append((cur, qty, group))  # group usato per sapere “a chi” appartiene il blocco
            cur += qty
    return out

async def open_cycle_connection() -> Tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    reader, writer = await asyncio.wait_for(asyncio.open_connection(MB_HOST, MB_PORT), timeout=SOCKET_TIMEOUT)
    return reader, writer

async def modbus_read_with_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                                unit_id: int, func: str, start: int, qty: int, timeout: float, txid: int) -> List[int]:
    if qty <= 0 or qty > 125: raise ValueError("qty must be 1..125")
    fc = 3 if func == "holding" else 4
    pdu = bytes([fc]) + start.to_bytes(2,"big") + qty.to_bytes(2,"big")
    mbap_len = 1 + len(pdu)
    mbap = txid.to_bytes(2,"big") + b"\x00\x00" + mbap_len.to_bytes(2,"big") + bytes([unit_id])
    writer.write(mbap + pdu)
    await writer.drain()
    hdr = await asyncio.wait_for(reader.readexactly(7), timeout=timeout)
    resp_len = int.from_bytes(hdr[4:6], "big")
    rest = await asyncio.wait_for(reader.readexactly(resp_len - 1), timeout=timeout)
    if rest[0] & 0x80:
        code = rest[1] if len(rest)>1 else 0
        raise RuntimeError(f"MB EXC fc={fc} code={code}")
    bc  = rest[1]; data = rest[2:]
    if bc != len(data): raise RuntimeError(f"MB bc mismatch got={len(data)} bc={bc}")
    if len(data) != qty*2: raise RuntimeError(f"MB size mismatch got={len(data)} exp={qty*2}")
    regs = [int.from_bytes(data[i:i+2],"big") & 0xFFFF for i in range(0,len(data),2)]
    return regs

async def read_block(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                     func: str, start: int, qty: int) -> List[int]:
    attempts = MAX_READ_RETRIES + 1
    last_err: Optional[str] = None
    for attempt in range(1, attempts+1):
        try:
            regs = await modbus_read_with_conn(reader, writer, MB_SLAVE_ID, func, start, qty, REQUEST_TIMEOUT, STATE.txid)
            STATE.txid = (STATE.txid + 1) & 0xFFFF or 1
            return regs
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            if attempt < attempts:
                await asyncio.sleep((BACKOFF_BASE_MS * (2 ** (attempt - 1))) / 1000.0)
            else:
                raise RuntimeError(f"{func} start={start} qty={qty} failed: {last_err}")

# ---------------- Round-robin pianificazione ----------------
def build_plans() -> Tuple[List[Tuple[int,int,List[RegSpec]]], List[Tuple[int,int,List[RegSpec]]]]:
    holding = [s for s in STATE.regs if s.func == "holding"]
    inputr  = [s for s in STATE.regs if s.func == "input"]
    return split_ranges(holding), split_ranges(inputr)

async def refresh_cache() -> None:
    now = asyncio.get_event_loop().time()
    if STATE.breaker_open_until > now:
        return

    plans_h, plans_i = build_plans()
    if not plans_h and not plans_i:
        return

    # round-robin: riprendi da dove eri rimasto, e rispetta un budget temporale
    start_time = time.time()
    new_words_h: Dict[int,int] = {}
    new_words_i: Dict[int,int] = {}

    try:
        reader, writer = await open_cycle_connection()
    except Exception as e:
        _fail(f"connect: {e}")
        return

    try:
        # funzione utility per scorrere i piani con cursore e budget
        async def run_plan(plans: List[Tuple[int,int,List[RegSpec]]], cursor_attr: str, store: Dict[int,int], func_name: str):
            if not plans: return
            idx = getattr(STATE, cursor_attr, 0) % len(plans)
            done = 0
            start_idx = idx
            while True:
                if time.time() - start_time >= CYCLE_BUDGET_S:
                    break
                start, qty, _ = plans[idx]
                try:
                    regs = await read_block(reader, writer, func_name, start, qty)
                    for k, v in enumerate(regs):
                        store[start + k] = v
                except Exception as e:
                    # warning sintetico
                    log.warning(str(e))
                finally:
                    if SLEEP_BETWEEN_BLKS > 0:
                        await asyncio.sleep(SLEEP_BETWEEN_BLKS)
                idx = (idx + 1) % len(plans)
                done += 1
                if idx == start_idx:  # abbiamo fatto un giro completo
                    break
            setattr(STATE, cursor_attr, idx)

        await run_plan(plans_h, "rr_idx_holding", new_words_h, "holding")
        await run_plan(plans_i, "rr_idx_input",   new_words_i, "input")

        # costruisci il nuovo snapshot con quello che hai letto (non bloccare se manca qualcosa)
        new_cache: Dict[str, Dict[str, Any]] = {}
        def fill_from(plan_specs: List[RegSpec], wordmap: Dict[int,int]):
            for spec in plan_specs:
                # prova a comporre il valore solo se abbiamo tutte le word richieste in questo ciclo,
                # altrimenti riusa il valore in cache se esiste
                have = all((spec.address + off) in wordmap for off in range(spec.count))
                value: Optional[float] = None
                if have:
                    words = [wordmap[spec.address + off] for off in range(spec.count)]
                    raw = combine_words(words, spec.dtype, spec.byte_order)
                    value = apply_scale_offset(raw, spec.multiply, spec.offset)
                else:
                    # riuso da cache precedente se presente
                    old = STATE.cache.get(spec.measurement, {}).get(spec.field_name or spec.id)
                    if old is not None:
                        value = float(old)
                if value is not None:
                    value = float(value) if ROUND_DECIMALS is None else round(float(value), ROUND_DECIMALS)
                    m = new_cache.setdefault(spec.measurement, {})
                    m[spec.field_name or spec.id] = value

        fill_from([s for s in STATE.regs if s.func == "holding"], new_words_h)
        fill_from([s for s in STATE.regs if s.func == "input"],   new_words_i)

        if new_cache:
            async with STATE.cache_lock:
                STATE.cache = new_cache
                STATE.cache_ts = asyncio.get_event_loop().time()
                STATE.breaker_failures = 0
        else:
            raise RuntimeError("No data gathered in this cycle")

    except Exception as e:
        _fail(str(e))
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

def _fail(msg: str):
    global LAST_ERROR
    LAST_ERROR = msg
    log.warning(f"refresh_cache error: {msg}")
    STATE.breaker_failures += 1
    if STATE.breaker_failures >= CB_FAIL_LIMIT:
        STATE.breaker_open_until = asyncio.get_event_loop().time() + CB_OPEN_SECONDS
        log.error(f"Circuit breaker OPEN for {CB_OPEN_SECONDS}s after {STATE.breaker_failures} failures. Serving stale cache.")

# ---------------- HTTP ----------------
async def handle_get(request: web.Request) -> web.Response:
    async with STATE.cache_lock:
        payload: List[Dict[str, Any]] = []
        for meas, fields in STATE.cache.items():
            obj = {"name": meas}; obj.update(fields); payload.append(obj)
    return web.json_response(payload)

async def handle_health(request: web.Request) -> web.Response:
    info = {
        "cache_age_s": (asyncio.get_event_loop().time() - STATE.cache_ts) if STATE.cache_ts else None,
        "cache_ts": STATE.cache_ts,
        "breaker_failures": STATE.breaker_failures,
        "breaker_open_until": STATE.breaker_open_until,
        "regs_loaded": len(STATE.regs),
        "mb_host": MB_HOST, "mb_port": MB_PORT, "mb_slave": MB_SLAVE_ID,
        "cycle_budget_s": CYCLE_BUDGET_S,
        "round_decimals": ROUND_DECIMALS,
        "last_error": LAST_ERROR,
        "block_max_qty": BLOCK_MAX_QTY,
        "sleep_between_blocks": SLEEP_BETWEEN_BLKS,
        "req_timeout": REQUEST_TIMEOUT,
    }
    return web.json_response(info)

# ---------------- App lifecycle ----------------
async def background_worker(app: web.Application):
    STATE.regs = parse_yaml(YAML_PATH)
    log.info(f"Loaded {len(STATE.regs)} register specs from {YAML_PATH}")
    while True:
        try:
            await refresh_cache()
        except Exception as e:
            # già sintetizzato
            pass
        await asyncio.sleep(POLL_INTERVAL_S)

async def on_startup(app: web.Application):
    app["bg_task"] = asyncio.create_task(background_worker(app))

async def on_cleanup(app: web.Application):
    task = app.get("bg_task")
    if task:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

def main():
    app = web.Application()
    app.router.add_get("/deye-registers", handle_get)
    app.router.add_get("/health", handle_health)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    log.info(f"Listening on http://{LISTEN_HOST}:{LISTEN_PORT}  (Modbus tcp://{MB_HOST}:{MB_PORT} slave={MB_SLAVE_ID})")
    web.run_app(app, host=LISTEN_HOST, port=LISTEN_PORT)

if __name__ == "__main__":
    main()
