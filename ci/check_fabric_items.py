"""Validação estática dos itens do Fabric, sem capacidade nem acesso ao serviço.

1. Todo arquivo JSON do repositório (PBIR, .platform, .pbir, .pbism, .pbip, pipeline, notebooks .ipynb) é JSON válido.
2. TMDL: verificação estrutural (não é o parser oficial, que só existe em .NET):
   - indentação só com tabs, cada arquivo de tabela declara `table <nome>` igual ao nome do arquivo,
   - `ref table` do model.tmdl aponta para tabelas existentes,
   - nomes de coluna e medida únicos por tabela,
   - `sortByColumn`, relacionamentos e referências `Tabela[Campo]` do DAX apontam para objetos existentes.
3. Relatório PBIR: todo campo (coluna ou medida) usado pelos visuais existe no modelo semântico.

Uso: python ci/check_fabric_items.py  (código de saída 1 se houver erro)
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FABRIC = ROOT / "fabric"
MODEL = FABRIC / "Olist Vendas e Perdas.SemanticModel" / "definition"
REPORT = FABRIC / "Olist Vendas e Perdas.Report"

SKIP_DIRS = {".git", ".venv", "venv", ".pytest_cache", ".ruff_cache", "node_modules"}
JSON_SUFFIXES = {".json", ".platform", ".pbir", ".pbism", ".pbip", ".ipynb"}
OBJECT_KEYWORDS = {"column", "measure", "partition", "hierarchy", "annotation", "calculationGroup"}
NAME = r"(?:'(?:[^']|'')+'|[^\s=']+)"
DAX_REF = re.compile(r"('(?:[^']|'')+'|[A-Za-zÀ-ÿ_][\wÀ-ÿ]*)\[([^\]]+)\]")


def unquote(name: str) -> str:
    name = name.strip()
    if name.startswith("'") and name.endswith("'"):
        return name[1:-1].replace("''", "'")
    return name


def check_json(errors: list[str]) -> int:
    count = 0
    for path in sorted(ROOT.rglob("*")):
        if SKIP_DIRS & set(path.relative_to(ROOT).parts) or not path.is_file() or path.suffix not in JSON_SUFFIXES:
            continue
        count += 1
        try:
            json.loads(path.read_text(encoding="utf-8-sig"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            errors.append(f"{path.relative_to(ROOT)}: JSON inválido ({exc})")
    return count


def parse_tables(errors: list[str]) -> dict[str, dict]:
    """{tabela: {"columns": set, "measures": set, "sort_by": [(coluna, alvo)], "dax": [texto]}}"""
    tables: dict[str, dict] = {}
    for path in sorted((MODEL / "tables").glob("*.tmdl")):
        rel = path.relative_to(ROOT)
        lines = path.read_text(encoding="utf-8-sig").splitlines()
        table = None
        info = {"columns": set(), "measures": set(), "sort_by": [], "dax": []}
        current = None
        for number, line in enumerate(lines, 1):
            if not line.strip() or line.lstrip().startswith("///"):
                continue
            indent = len(line) - len(line.lstrip("\t"))
            if line[indent:indent + 1] == " " and indent < 2:
                errors.append(f"{rel}:{number}: indentação com espaço em vez de tab")
            body = line.strip()
            if indent == 0:
                match = re.fullmatch(rf"table ({NAME})", body)
                if not match:
                    errors.append(f"{rel}:{number}: esperado 'table <nome>', encontrado {body!r}")
                    continue
                table = unquote(match.group(1))
                if table != path.stem:
                    errors.append(f"{rel}: tabela {table!r} difere do nome do arquivo {path.stem!r}")
                continue
            if table is None:
                errors.append(f"{rel}:{number}: conteúdo antes da declaração 'table'")
                continue
            if indent == 1:
                keyword = body.split(" ", 1)[0]
                if re.fullmatch(r"[A-Za-z]+(:.*)?", body) and keyword not in OBJECT_KEYWORDS:
                    current = None  # propriedade da tabela (dataCategory: Time, isHidden, ...)
                    continue
                if keyword not in OBJECT_KEYWORDS:
                    errors.append(f"{rel}:{number}: objeto desconhecido {keyword!r}")
                    current = None
                    continue
                match = re.match(rf"{keyword} ({NAME})\s*(=\s*(.*))?$", body)
                if not match:
                    errors.append(f"{rel}:{number}: declaração inválida {body!r}")
                    continue
                name = unquote(match.group(1))
                current = (keyword, name)
                if keyword in ("column", "measure"):
                    bucket = info["columns" if keyword == "column" else "measures"]
                    if name in info["columns"] or name in info["measures"]:
                        errors.append(f"{rel}:{number}: nome duplicado {name!r}")
                    bucket.add(name)
                    if keyword == "measure" and match.group(3):
                        info["dax"].append((number, match.group(3)))
            elif current and current[0] == "measure" and indent >= 3:
                info["dax"].append((number, body))
            elif current and current[0] == "column" and body.startswith("sortByColumn:"):
                info["sort_by"].append((number, current[1], unquote(body.split(":", 1)[1])))
        if table is None:
            errors.append(f"{rel}: arquivo sem 'table'")
            continue
        info["file"] = rel
        tables[table] = info
    return tables


def check_model(tables: dict[str, dict], errors: list[str]) -> None:
    model_text = (MODEL / "model.tmdl").read_text(encoding="utf-8-sig")
    referenced = {unquote(n) for n in re.findall(rf"^ref table ({NAME})\s*$", model_text, re.M)}
    for name in sorted(referenced ^ set(tables)):
        errors.append(f"model.tmdl: 'ref table' e pasta tables/ divergem em {name!r}")

    def field_exists(table: str, field: str) -> bool:
        info = tables.get(table)
        return bool(info) and (field in info["columns"] or field in info["measures"])

    for info in tables.values():
        for number, column, target in info["sort_by"]:
            if target not in info["columns"]:
                errors.append(f"{info['file']}:{number}: sortByColumn de {column!r} aponta para {target!r} inexistente")
        for number, dax in info["dax"]:
            for ref_table, ref_field in DAX_REF.findall(dax):
                if not field_exists(unquote(ref_table), ref_field):
                    errors.append(f"{info['file']}:{number}: DAX referencia {ref_table}[{ref_field}] inexistente")

    rel_text = (MODEL / "relationships.tmdl").read_text(encoding="utf-8-sig")
    for side, ref in re.findall(rf"^\t(fromColumn|toColumn): ({NAME}\.{NAME})\s*$", rel_text, re.M):
        table, column = re.match(rf"({NAME})\.({NAME})", ref).groups()
        table, column = unquote(table), unquote(column)
        if table not in tables or column not in tables[table]["columns"]:
            errors.append(f"relationships.tmdl: {side} {ref} não existe no modelo")


def report_fields(node, found: list) -> None:
    if isinstance(node, dict):
        source = node.get("Expression", {}).get("SourceRef", {}) if isinstance(node.get("Expression"), dict) else {}
        if "Property" in node and "Entity" in source:
            found.append((source["Entity"], node["Property"]))
        for value in node.values():
            report_fields(value, found)
    elif isinstance(node, list):
        for value in node:
            report_fields(value, found)


def check_report(tables: dict[str, dict], errors: list[str]) -> int:
    count = 0
    for path in sorted((REPORT / "definition").rglob("*.json")):
        found: list = []
        report_fields(json.loads(path.read_text(encoding="utf-8-sig")), found)
        for entity, field in found:
            count += 1
            info = tables.get(entity)
            if not info or (field not in info["columns"] and field not in info["measures"]):
                errors.append(f"{path.relative_to(ROOT)}: campo {entity}[{field}] não existe no modelo")
    return count


def main() -> int:
    errors: list[str] = []
    json_files = check_json(errors)
    tables = parse_tables(errors)
    check_model(tables, errors)
    fields = check_report(tables, errors)
    columns = sum(len(t["columns"]) for t in tables.values())
    measures = sum(len(t["measures"]) for t in tables.values())
    print(f"JSON: {json_files} arquivos | TMDL: {len(tables)} tabelas, {columns} colunas, {measures} medidas"
          f" | PBIR: {fields} referências de campo")
    for error in errors:
        print(f"ERRO {error}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
