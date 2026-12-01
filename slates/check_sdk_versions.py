"""Check the exact version records shipped by the pinned split SDKs."""
from pathlib import Path
import re
import sys


stamp, *packages = sys.argv[1:]
for version_file, expected in zip(packages[::2], packages[1::2], strict=True):
    metadata = Path(version_file).read_text(encoding="utf-8")
    match = re.search(r'^set\(PACKAGE_VERSION "([^"]+)"\)$', metadata, re.MULTILINE)
    if not match or match[1] != expected:
        actual = match[1] if match else "missing PACKAGE_VERSION"
        sys.exit(f"{version_file}: expected {expected}, found {actual}")
Path(stamp).touch()
