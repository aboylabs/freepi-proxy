# Freepi OpenAI-compatible Proxy

Proxy lokal yang membungkus akun Freepi (https://freepi.ai) jadi endpoint
OpenAI-compatible (`/v1/chat/completions`, `/v1/models`).

Fitur:
- Multi akun: login GitHub device-code dari web, atau import token CLI `free-pi-cli`
- Round-robin / least-used antar akun (1 akun Freepi = 1 request paralel, sisanya antre di queue)
- Rotasi proxy keluar round-robin (http/https/socks5)
- Web UI: dashboard, akun, model, proxy, log, pengaturan, API key

## Jalankan

    cd /home/asus/freepi-proxy
    ./start.sh     # background (detached), default http://127.0.0.1:20129
    ./stop.sh      # matikan
    ./run.sh       # foreground; ./run.sh --port 9000 --host 0.0.0.0

Kalau `.venv` hilang:

    python3 -m venv .venv && .venv/bin/pip install fastapi "uvicorn[standard]" httpx "httpx[socks]"

## Pakai dari client OpenAI

    curl http://127.0.0.1:20129/v1/chat/completions \
      -H "Content-Type: application/json" \
      -d '{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"halo"}],"stream":true}'

    from openai import OpenAI
    c = OpenAI(base_url="http://127.0.0.1:20129/v1", api_key="<api_key atau bebas>")
    r = c.chat.completions.create(model="deepseek-v4.1-flash", messages=[{"role":"user","content":"halo"}])

Kalau API key diisi di tab Pengaturan, client wajib kirim `Authorization: Bearer <key>`
(tanpa key = semua request diterima, cuma aman kalau bind 127.0.0.1).

## Model

Gratis unlimited: particle, deepseek-v4.1-flash, glm-5.3-flash. Model lain butuh
premium credits (ditolak 403 `model_requires_credits`). Nama model tak dikenal
otomatis diarahkan ke model default (ubah di tab Model).

## Data

State di `data/proxy.db` (SQLite): akun, token, proxy, log, settings.
Token akun disimpan plaintext di DB lokal — jangan expose port ke publik.
