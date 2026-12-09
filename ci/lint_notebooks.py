"""Ruff nos notebooks do Fabric (formato notebook-content.py).

Os notebooks usam `%run nb_fw_utils`, que não é Python. Este script:
- troca cada linha mágica (`%run`, `%pip`, ...) por `pass` (mantém a numeração das linhas);
- passa ao ruff, como builtins, os nomes que o `%run nb_fw_utils` injeta (funções, constantes e imports do
  nb_fw_utils) e os do runtime do Fabric (`spark`, `display`, `notebookutils`), para que nome indefinido de
  verdade continue sendo apontado.

Uso: python ci/lint_notebooks.py
"""

from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FABRIC = ROOT / "fabric"
UTILS = FABRIC / "nb_fw_utils.Notebook" / "notebook-content.py"
RUNTIME_NAMES = {"spark", "sc", "display", "notebookutils", "mssparkutils"}
MAGIC = re.compile(r"^\s*%")


def strip_magics(source: str) -> str:
    return "\n".join("pass  # " + line.strip() if MAGIC.match(line) else line for line in source.splitlines()) + "\n"


def top_level_names(source: str) -> set[str]:
    names: set[str] = set()
    for node in ast.parse(strip_magics(source)).body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            names.update((alias.asname or alias.name).split(".")[0] for alias in node.names)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names.update(t.id for t in targets if isinstance(t, ast.Name))
    return names


def main() -> int:
    notebooks = sorted(FABRIC.glob("*.Notebook/notebook-content.py"))
    builtins = sorted(RUNTIME_NAMES | top_level_names(UTILS.read_text(encoding="utf-8")))
    with tempfile.TemporaryDirectory() as tmp:
        files = []
        for notebook in notebooks:
            target = Path(tmp) / f"{notebook.parent.name}.py"
            target.write_text(strip_magics(notebook.read_text(encoding="utf-8")), encoding="utf-8")
            files.append(str(target))
        command = [
            sys.executable, "-m", "ruff", "check",
            "--config", str(ROOT / "pyproject.toml"),
            "--config", f"builtins = {json.dumps(builtins)}",
            # Células de notebook: imports em células seguintes (E402) e linhas longas de SQL/markdown (E501)
            # são do formato; o nb_fw_utils importa para reexportar via %run (F401).
            "--config", 'lint.ignore = ["E402", "E501", "B905", "I001"]',
            "--config", 'lint.per-file-ignores = {"nb_fw_utils.Notebook.py" = ["F401"]}',
            *files,
        ]
        print(f"ruff em {len(files)} notebooks ({len(builtins)} nomes do %run nb_fw_utils e do runtime como builtins)")
        return subprocess.call(command)


if __name__ == "__main__":
    sys.exit(main())
