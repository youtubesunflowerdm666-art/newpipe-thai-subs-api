# Thai Subtitles API

One endpoint that turns English caption lines into Thai. It exists so the NewPipe build
does not have to call Google straight from the phone: the phone talks to this service, the
service keeps a translation cache and rotates between public engines when one of them
starts throttling.

Built at the bench — Xezy.

Python standard library only. Nothing to `pip install`.

## Endpoints

| Method | Path | What it does |
|---|---|---|
| `GET` | `/health` | cache size, engines, which ones are cooling down |
| `POST` | `/translate` | translate an array of English lines |

### Request

```json
{
  "q": ["This is the Unstable SMP.", "Battles were fought over territory."],
  "to": "th"
}
```

`q` may be a single string or an array. Limits: 120 segments, 400 characters per segment,
20000 characters per request.

### Response

```json
{
  "t": ["นี่คือ Unstable SMP", "การสู้รบเกิดขึ้นเพื่อแย่งชิงดินแดน"],
  "engine": "google",
  "cached": 0,
  "ms": 1235
}
```

`engine` is the engine that produced the text, or `"cache"` when everything was already
translated. `cached` counts how many lines came from the cache.

## How it stays up

Three engines, tried in order:

1. **Google** (`client=at`, then `client=gtx`) — fast, whole batches per request.
2. **Bing** — one line per request, used when both Google buckets are throttled.
3. **MyMemory** — last resort.

An engine that answers 429 or 403 goes on a five minute cooldown, so the service stops
hammering a bucket that is refusing it and moves to the next one on its own.

Every translated line is written to `thai_cache.sqlite3`. Two people watching the same
video cost one translation. Restarting the service keeps the cache.

## Run locally

```bash
python main.py
# listening on 0.0.0.0:8080
python smoke_test.py http://127.0.0.1:8080
```

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `SERVER_PORT` | unset | port the panel forwards to; checked before `PORT` |
| `PORT` | `8080` | port to bind when the host has no `SERVER_PORT` |
| `API_TOKEN` | empty | when set, requests need `Authorization: Bearer <token>` |
| `CACHE_PATH` | `thai_cache.sqlite3` | where the translation cache lives |
| `DEFAULT_TARGET` | `th` | target language when the request omits `to` |

## Deploy on Wispbyte

1. Put these files in a Git repository (or upload them as a zip in the file manager).
2. Create a server on Wispbyte and pick the **Python** runtime.
3. Set the startup command to:

   ```bash
   python main.py
   ```

4. If the panel asks for a start file, use `main.py`.
5. Set `API_TOKEN` in the startup variables if you want the endpoint protected.
6. Open `https://<your-server>.wispbyte.com/health` — you should see `{"ok": true, ...}`.

`Procfile` and `Dockerfile` are included for hosts that read them instead.

### Keep it awake

Free panels often idle a server that gets no traffic. Point a free uptime pinger
(UptimeRobot, cron-job.org) at `https://<your-server>.wispbyte.com/health` every 5 minutes.

## Test

```bash
curl -s -X POST https://<your-server>.wispbyte.com/translate \
  -H "Content-Type: application/json" \
  -d '{"q":["This is the Unstable SMP.","Battles were fought over territory."],"to":"th"}'
```
