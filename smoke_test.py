import json
import sys
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8099"

print(urllib.request.urlopen(BASE + "/health", timeout=10).read().decode("utf-8"))

payload = {
    "q": [
        "This is the Unstable SMP, the world's largest hardcore Minecraft server.",
        "On Unstable there are civilizations that span as far as the eye can see.",
        "Battles were fought over territory and resources.",
        "The nether is a place where the rules are different.",
    ],
    "to": "th",
}
request = urllib.request.Request(
    BASE + "/translate",
    data=json.dumps(payload).encode("utf-8"),
    headers={"Content-Type": "application/json"},
)
result = json.loads(urllib.request.urlopen(request, timeout=180).read().decode("utf-8"))
print("engine=" + result["engine"], "cached=" + str(result["cached"]),
      "ms=" + str(result["ms"]))
for index, line in enumerate(result["t"]):
    print(f"  [{index}] {line}")

print("--- second call, should be fully cached")
request = urllib.request.Request(
    BASE + "/translate",
    data=json.dumps(payload).encode("utf-8"),
    headers={"Content-Type": "application/json"},
)
again = json.loads(urllib.request.urlopen(request, timeout=60).read().decode("utf-8"))
print("engine=" + again["engine"], "cached=" + str(again["cached"]),
      "ms=" + str(again["ms"]))
