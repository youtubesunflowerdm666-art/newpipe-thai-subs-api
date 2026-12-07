import io
import re
from collections import Counter

path = r"C:\Users\123456\Downloads\I_Explored_Beyond_the_Minecraft_Nether.txt"
raw = io.open(path, encoding="utf-8", errors="replace").read()

lines = []
for line in raw.split("\n"):
    match = re.match(r"^(\d{2}:\d{2})\s+(.*)$", line.strip())
    if match and match.group(2).strip():
        lines.append(match.group(2).strip())

STOP = set("""a an the i we you he she it they this that these those there here what when
where who why how and but or so because if then than now just not one two three four five
first last next day days night time times everything everyone nothing something someone
somebody nobody everybody anyone people money food water game games world way thing things
place still even only also very much many good bad best worst real true sure okay ok yes no
god mom dad mum guy guys man men boy girl minecraft youtube discord twitch english thai yeah
wow hey hi oh ah but i'm i've it's that's don't can't didn't doesn't isn't won't""".split())

counts = Counter()
for line in lines:
    for match in re.finditer(r"\b[A-Z][a-zA-Z0-9_]{1,15}\b", line):
        word = match.group(0)
        if word.lower() in STOP:
            continue
        behind = match.start() - 1
        while behind >= 0 and line[behind] == " ":
            behind -= 1
        if behind < 0 or line[behind] in ".!?\"'()[]:;-*":
            continue
        counts[word] += 1

print("lines", len(lines))
print("distinct mid sentence capitals", len(counts))
for word, count in counts.most_common(45):
    print(f"{count:4d}  {word}")
