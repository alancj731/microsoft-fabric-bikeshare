"""Convert notebooks/*.py (percent format) into Fabric-importable .ipynb files in dist/notebooks/.

Cell markers:
    # %%               code cell
    # %% [markdown]    markdown cell (leading "# " stripped from each line)
    # %% [parameters]  code cell tagged as the Fabric/papermill parameters cell

Usage:
    python scripts/build_notebooks.py
"""
import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "notebooks"
OUT = ROOT / "dist" / "notebooks"
MARKER = re.compile(r"^# %%\s*(?:\[(\w+)\])?\s*$")


def parse(text):
    cells, kind, buf = [], None, []

    def flush():
        if kind is None:
            return
        lines = buf[:]
        while lines and not lines[-1].strip():
            lines.pop()
        while lines and not lines[0].strip():
            lines.pop(0)
        if kind == "markdown":
            lines = [re.sub(r"^# ?", "", ln) for ln in lines]
        cells.append((kind, lines))

    for line in text.splitlines():
        m = MARKER.match(line)
        if m:
            flush()
            kind, buf = (m.group(1) or "code"), []
        else:
            buf.append(line)
    flush()
    return cells


def to_ipynb(cells):
    nb_cells = []
    for kind, lines in cells:
        source = [ln + "\n" for ln in lines]
        if source:
            source[-1] = source[-1].rstrip("\n")
        if kind == "markdown":
            nb_cells.append({"cell_type": "markdown", "metadata": {}, "source": source})
        else:
            meta = {"tags": ["parameters"]} if kind == "parameters" else {}
            nb_cells.append({"cell_type": "code", "metadata": meta, "source": source,
                             "execution_count": None, "outputs": []})
    return {
        "nbformat": 4,
        "nbformat_minor": 2,
        "metadata": {
            "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark", "language": "Python"},
            "language_info": {"name": "python"},
        },
        "cells": nb_cells,
    }


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    for path in sorted(SRC.glob("nb_*.py")):
        nb = to_ipynb(parse(path.read_text(encoding="utf-8")))
        target = OUT / (path.stem + ".ipynb")
        target.write_text(json.dumps(nb, indent=1), encoding="utf-8")
        print(f"{path.relative_to(ROOT)} -> {target.relative_to(ROOT)} ({len(nb['cells'])} cells)")


if __name__ == "__main__":
    main()
