"""Embed the canonical node schema as a NUL-terminated C string."""
from pathlib import Path
import sys


schema, header = map(Path, sys.argv[1:])
# Match the schema parser's text input on checkouts with LF or CRLF endings.
text = schema.read_text(encoding="utf-8")
escaped = text.replace("\\", "\\\\").replace('"', '\\"').replace("?", "\\?")
lines = escaped.replace("\n", '\\n"\n"')
header.write_text(f'static const char tr_node_schema[] =\n"{lines}";\n', encoding="utf-8")
