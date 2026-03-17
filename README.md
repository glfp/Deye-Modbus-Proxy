# Deye-Modbus-Proxy

A small HTTP bridge that polls a Deye inverter over **Modbus TCP** and exposes the data as a simple JSON endpoint you can scrape from Telegraf, Grafana, Home Assistant, or anything else.

Unlike the previous project, [Deye-Modbus-Proxy-for-Solarman-Logger](https://github.com/glfp/Deye-Modbus-Proxy-for-Solarman-Logger), this version does **not** require any proprietary Solarman logger. You only need a standard **RS485-to-ModbusTCP gateway** connected to the inverter's Modbus/RS485 port. Check the manual for your exact Deye inverter model and firmware version for wiring and port details.

The proxy talks directly to the Modbus TCP gateway, serves an HTTP API with `aiohttp`, and reads a **YAML register map** so you can define exactly which registers to fetch and how to scale them. Values are returned as floats and can be rounded with `ROUND_DECIMALS`.

---

## Why this version?

* **No proprietary logger required**: no Solarman dongle, no vendor cloud dependency, no port `8899`.
* **Direct Modbus TCP polling**: connect through a normal RS485-to-Ethernet / Modbus TCP adapter.
* **YAML-driven register map**: add or edit registers without changing Python code.
* **Background polling + in-memory snapshot**: the API always serves the latest cached data and never blocks on read-on-request.
* **Conservative polling strategy**: small block reads, retry/backoff, cycle budget, and circuit breaker to cope with slower gateways.

---

## Typical setup

```text
Deye inverter RS485/Modbus port
        |
        v
RS485-to-ModbusTCP gateway
        |
        v
Deye-Modbus-Proxy
        |
        v
HTTP JSON endpoint (/deye-registers)
```

This project is meant for installations where the inverter exposes Modbus registers through its serial port and you want a lightweight HTTP bridge without relying on the Solarman ecosystem.

---

## How it works

* A background worker polls the Modbus TCP gateway every `POLL_INTERVAL_S` seconds.
* Registers are loaded from `deye-modbus-registers.yaml`.
* Reads are grouped into small Modbus blocks, with optional pause/retry behavior to avoid overloading slower gateways.
* Raw Modbus words are converted according to **type**, **byte order**, **multiply**, and **offset**.
* The result is stored as an in-memory **snapshot**.
* The HTTP API returns the latest snapshot immediately.

The proxy uses a few protections to stay stable:

* **Round-robin polling**: if the register map is large, the proxy keeps progressing across cycles instead of trying to do everything at once.
* **Cycle budget**: each refresh cycle has a time budget (`CYCLE_BUDGET_S`).
* **Circuit breaker**: after repeated failures, polling pauses for `CB_OPEN_SECONDS`, while the API keeps serving the last good snapshot.
* **Atomic cache swap**: clients either get the previous snapshot or the new one, never a half-built response.

---

## Endpoints

* `GET /deye-registers` -> Array of measurement objects:

  ```json
  [
    { "name": "deye_battery", "battery_voltage_v": 54.37, "battery_soc_percent": 83.0 },
    { "name": "deye_pv", "pv1_power_w": 1875.0, "pv2_power_w": 1623.0 }
  ]
  ```

* `GET /health` -> Basic proxy status:

  ```json
  {
    "cache_age_s": 1.4,
    "breaker_failures": 0,
    "regs_loaded": 63,
    "mb_host": "192.168.1.50",
    "mb_port": 8080,
    "mb_slave": 2,
    "cycle_budget_s": 3.5,
    "round_decimals": 2,
    "last_error": null
  }
  ```

Example calls:

```bash
curl http://<PROXY_HOST>:8080/deye-registers
curl http://<PROXY_HOST>:8080/health
```

---

## Cache semantics

You can rely on the following behavior:

* Requests never trigger a live Modbus read.
* If a refresh cycle is still in progress, the API serves the previous snapshot.
* If some registers are temporarily unavailable, the proxy tries to reuse the previous value for those fields.
* On repeated gateway errors, the API stays up and serves stale data until the breaker closes and polling resumes.

---

## The register map (`deye-modbus-registers.yaml`)

This file defines what to read and how to convert it.

```yaml
defaults:
  function: holding
  byte_order: AB
  multiply: 1.0
  offset: 0.0

registers:
  - id: deye_battery_voltage
    address: 587
    type: uint16
    multiply: 0.01
    measurement: deye_battery
    field: battery_voltage_v

  - id: deye_battery_total_discharge
    address: 518
    count: 2
    type: uint32
    byte_order: CDAB
    multiply: 0.1
    measurement: deye_energy
    field: battery_total_discharge_kwh
```

Tips:

* Use `count: 2` for 32-bit values.
* Use `byte_order: CDAB` where needed; many Deye energy totals use that layout.
* Use `multiply` and `offset` to convert raw registers into engineering units.
* Group output fields with `measurement` so the HTTP response is already shaped for ingestion tools.

The sample YAML included in this repository already covers battery, PV, grid, inverter, energy, generator, and load-related registers across 63 register definitions.

---

## Quick start

### Run locally with Python

```bash
pip install -r requirements.txt

export MB_HOST=<MODBUS_TCP_GATEWAY_IP>
export MB_PORT=8080
export MB_SLAVE_ID=2
export REG_TABLE=./deye-modbus-registers.yaml
export POLL_INTERVAL_S=5
export ROUND_DECIMALS=2

python proxy.py
```

The HTTP API will be available on:

```text
http://0.0.0.0:8080/deye-registers
```

### Docker

Build:

```bash
docker build -t deye-modbus-proxy .
```

Run:

```bash
docker run --rm -p 8080:8080 \
  -e MB_HOST=<MODBUS_TCP_GATEWAY_IP> \
  -e MB_PORT=8080 \
  -e MB_SLAVE_ID=2 \
  -e POLL_INTERVAL_S=5 \
  -e ROUND_DECIMALS=2 \
  -e REG_TABLE=/app/deye-modbus-registers.yaml \
  -v $(pwd)/deye-modbus-registers.yaml:/app/deye-modbus-registers.yaml:ro \
  deye-modbus-proxy
```

### Docker Compose

```yaml
services:
  deye-proxy:
    image: deye-modbus-proxy:latest
    ports:
      - "8080:8080"
    environment:
      MB_HOST: "<MODBUS_TCP_GATEWAY_IP>"
      MB_PORT: "8080"
      MB_SLAVE_ID: "2"
      POLL_INTERVAL_S: "5"
      ROUND_DECIMALS: "2"
      REG_TABLE: "/app/deye-modbus-registers.yaml"
    volumes:
      - ./deye-modbus-registers.yaml:/app/deye-modbus-registers.yaml:ro
```

> Edit your local `deye-modbus-registers.yaml` and restart the container when you want to add or adjust registers.

---

## Telegraf integration

Because the proxy returns an array where `"name"` is the measurement and the other keys are fields, Telegraf configuration stays simple:

```toml
[[inputs.http]]
  urls = ["http://<PROXY_HOST>:8080/deye-registers"]
  method = "GET"
  data_format = "json"
  json_name_key = "name"
  interval = "5s"
  timeout = "5s"
```

No byte-order handling or scaling logic is needed in Telegraf, because the proxy already returns processed values.

---

## Configuration

Environment variables currently supported by `proxy.py`:

### Modbus connection

* `MB_HOST` - Modbus TCP gateway IP or hostname
* `MB_PORT` - Modbus TCP port (default `8080`)
* `MB_SLAVE_ID` - Modbus unit/slave id (default `2`)

### Polling and timeouts

* `POLL_INTERVAL_S` - delay between refresh cycles (default `5.0`)
* `SOCKET_TIMEOUT` - TCP connect timeout (default `3.0`)
* `REQUEST_TIMEOUT` - per-block read timeout (default `0.8`)
* `CYCLE_BUDGET_S` - max time spent in a refresh cycle (default `3.5`)

### Read strategy

* `BLOCK_MAX_QTY` - max 16-bit words per Modbus read block (default `2`)
* `BLOCK_GAP_ALLOW` - allowed register gap when merging reads (default `0`)
* `SLEEP_BETWEEN_BLKS` - delay between read blocks in seconds (default `0.12`)
* `MAX_READ_RETRIES` - extra retries per block after the first attempt (default `1`)
* `BACKOFF_BASE_MS` - base delay for exponential backoff in milliseconds (default `200`)

### Output and API

* `ROUND_DECIMALS` - round output values to this many decimals; unset for raw float output
* `REG_TABLE` - path to the YAML register table
* `LISTEN_HOST` - HTTP bind address (default `0.0.0.0`)
* `LISTEN_PORT` - HTTP port (default `8080`)
* `LOG_LEVEL` - logging level (default `INFO`)

### Circuit breaker

* `CB_FAIL_LIMIT` - failures before opening the breaker (default `3`)
* `CB_OPEN_SECONDS` - how long polling stays paused after breaker open (default `30`)

---

## Example API output

```json
[
  {
    "name": "deye_battery",
    "battery_voltage_v": 54.37,
    "battery_output_current_a": 8.88,
    "battery_soc_percent": 83.0
  },
  {
    "name": "deye_pv",
    "pv1_power_w": 1875.0,
    "pv2_power_w": 1623.0
  },
  {
    "name": "deye_energy",
    "battery_total_discharge_kwh": 314.2
  }
]
```

---

## Dependencies

* `aiohttp`
* `PyYAML`

The Modbus TCP client logic is implemented directly in `proxy.py`; this project does not depend on `pysolarmanv5`.
