"""Check the exact version records shipped by the pinned split SDKs."""
import json
from pathlib import Path
import sys


stamp, *packages = sys.argv[1:]
for version_file, expected in zip(packages[::2], packages[1::2], strict=True):
    actual = json.loads(Path(version_file).read_text(encoding="utf-8"))["version"]
    if actual != expected:
        sys.exit(f"{version_file}: expected {expected}, found {actual}")
Path(stamp).touch()
