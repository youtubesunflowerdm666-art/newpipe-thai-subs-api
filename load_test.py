import json
import sys
import time
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8099"

SOURCE = (
    "The nether is a place where the rules are different, and the players who live there "
    "have learned to bend them. Every civilization on Unstable started with one person, "
    "a stack of blocks and a plan, and most of them ended the same way. "
)

lines = []
for index in range(40):
    lines.append(f"Part {index}: " + SOURCE.strip())

payload = {"q": lines, "to": "th"}
started = time.time()
request = urllib.request.Request(
    BASE + "/translate",
    data=json.dumps(payload).encode("utf-8"),
    headers={"Content-Type": "application/json"},
)
result = json.loads(urllib.request.urlopen(request, timeout=300).read().decode("utf-8"))
elapsed = int((time.time() - started) * 1000)
print(f"segments={len(lines)} chars={sum(len(x) for x in lines)} "
      f"engine={result['engine']} cached={result['cached']} wall_ms={elapsed}")
print("sample:", result["t"][0][:120])
print("all_filled:", all(bool(x.strip()) for x in result["t"]))
