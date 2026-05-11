import re
from pathlib import Path
import sys

# usage: python count_rows.py your_file.xml

xml_file = sys.argv[1]
content = Path(xml_file).read_text(encoding="utf-8")

# --- count CALL blocks ---
call_blocks = len(re.findall(r"\bCALL\s*\{", content))

# --- count UNWIND rows (if present) ---
unwind_rows = 0
for m in re.finditer(r"UNWIND\s*\[(.*?)\]\s*AS\s+row", content, re.S):
    array_text = m.group(1)
    unwind_rows += len(re.findall(r"\{[^{}]*\}", array_text))

# --- count individual row-style operations (post-split files) ---
# each MATCH/MERGE of cde:term = 1 row
cde_rows = len(re.findall(r"\bMATCH\s*\(cde:term\s*\{", content))

# fallback if using MERGE instead
cde_rows += len(re.findall(r"\bMERGE\s*\(cde:term\s*\{", content))

# --- decide final row count ---
if unwind_rows > 0:
    data_rows = unwind_rows
else:
    data_rows = cde_rows

print("File:", xml_file)
print("CALL blocks:", call_blocks)
print("Data rows:", data_rows)