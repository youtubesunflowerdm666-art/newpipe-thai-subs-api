import io
import json
import re
import sys
import time
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8099"

path = r"C:\Users\123456\Downloads\I_Explored_Beyond_the_Minecraft_Nether.txt"
raw = io.open(path, encoding="utf-8", errors="replace").read()

# The export interleaves a timestamp line and a blank spacer line; keep the text lines.
lines = []
for line in raw.split("\n"):
    stripped = line.strip()
    match = re.match(r"^(\d{2}:\d{2})\s+(.*)$", stripped)
    if match and match.group(2).strip():
        lines.append(match.group(2).strip())

print("caption lines", len(lines))

sample = [lines[i] for i in (0, 1, 2, 6, 9, 12, 15, 18)]

payload = {"q": sample, "to": "th"}
started = time.time()
request = urllib.request.Request(
    BASE + "/translate",
    data=json.dumps(payload).encode("utf-8"),
    headers={"Content-Type": "application/json"},
)
result = json.loads(urllib.request.urlopen(request, timeout=300).read().decode("utf-8"))

io.open("real_out.txt", "w", encoding="utf-8").write(
    "".join(f"EN: {en}\nTH: {th}\n\n" for en, th in zip(sample, result["t"]))
)
print("engine", result["engine"], "ms", result["ms"],
      "wall", int((time.time() - started) * 1000))
