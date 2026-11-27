"""Builds docs/SkyPulse-report-draft.docx from docs/report-draft.md.

Usage (from the repository root, needs pandoc):
    python3 docs/build-docx.py

Styling comes from docs/reference.docx (Calibri 11 pt, bordered tables with a shaded header).
After conversion, every table is stretched to the full text width.
"""
import os
import re
import subprocess
import sys
import zipfile

ROOT = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(ROOT, "report-draft.md")
REF = os.path.join(ROOT, "reference.docx")
OUT = os.path.join(ROOT, "SkyPulse-report-draft.docx")

subprocess.run(["pandoc", SRC, "-f", "gfm", "-t", "docx", f"--reference-doc={REF}", "-o", OUT], check=True)

with zipfile.ZipFile(OUT) as z:
    files = {n: z.read(n) for n in z.namelist() if not n.endswith("/")}

doc = files["word/document.xml"].decode("utf-8")
doc = re.sub(r'<w:tblW [^>]*/>', '<w:tblW w:type="pct" w:w="5000" />', doc)   # 100 % width
files["word/document.xml"] = doc.encode("utf-8")

with zipfile.ZipFile(OUT, "w", zipfile.ZIP_DEFLATED) as z:
    for name, data in files.items():
        z.writestr(name, data)
print(f"wrote {OUT}", file=sys.stderr)
