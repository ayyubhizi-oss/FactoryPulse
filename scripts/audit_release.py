"""Check tracked files and reachable Git history before sharing a release."""

import re
import subprocess
from pathlib import Path


def git(*args):
    return subprocess.check_output(["git", *args])


patterns = re.compile(
    rb"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----|(?:gh[pousr]_|github_pat_|dapi)[A-Za-z0-9_]{24,}|AKIA[A-Z0-9]{16}|https?://[^/\s:]+:[^/\s]+@|(?i:password|api_key|access_token)\s*=\s*[\"'][^$\"']{12,}[\"']"
)
unsafe = re.compile(r"(^|/)(\.env|secrets\.toml|databrickscfg)$|\.(pem|pfx|key)$|^snapshots/")
seen = set()
errors = []
for ref in git("rev-list", "--all").decode().splitlines():
    for line in git("ls-tree", "-r", ref).decode().splitlines():
        details, path = line.split("\t", 1)
        blob = details.split()[-1]
        if unsafe.search(path):
            errors.append(path)
        if blob in seen:
            continue
        seen.add(blob)
        if patterns.search(git("cat-file", "blob", blob)):
            errors.append(path)
for file in [Path("README.md"), *Path("docs").glob("*.md")]:
    for link in re.findall(r"\]\(([^)#]+)", file.read_text(encoding="utf-8")):
        if "://" not in link and not (file.parent / link).exists():
            errors.append(str(file) + " -> " + link)
if errors:
    raise SystemExit("Review these files: " + str(sorted(set(errors))))
print(f"Checked {len(seen)} Git blobs and local documentation links")
