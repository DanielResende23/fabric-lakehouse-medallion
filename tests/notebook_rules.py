"""Leitura das regras de qualidade direto do código dos notebooks, sem executar PySpark nem Fabric.

As regras `DqRule(nome, expressão SQL, severidade)` ficam nas chamadas `publish(...)` e `apply_dq(...)` do
nb_silver_load_commercial. Este módulo lê o notebook com `ast`, avalia só as listas de regras (com as constantes
literais do próprio notebook, como ORDER_STATUS) e devolve {tabela: [DqRule]}. Assim o teste usa as expressões
que vão para produção, não uma cópia.

`apply_dq_local` reproduz em DuckDB a semântica do `apply_dq` do nb_fw_utils:
- a regra vale `true` para a linha válida, e resultado NULL conta como válido (`coalesce(regra, true)`);
- reprovada em regra `error`: a linha vai para a quarentena com `dq_failed_rules`;
- reprovada só em `warn`: a linha segue e a reprovação só é contada.
As expressões são Spark SQL; o sqlglot traduz para o dialeto do DuckDB (ex.: RLIKE).
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pandas as pd
import sqlglot

ROOT = Path(__file__).resolve().parents[1]
SILVER_NOTEBOOK = ROOT / "fabric" / "nb_silver_load_commercial.Notebook" / "notebook-content.py"


@dataclass(frozen=True)
class DqRule:
    """Mesma assinatura do DqRule do nb_fw_utils."""

    name: str
    expression: str
    severity: str = "error"


def _parse(path: Path) -> ast.Module:
    lines = path.read_text(encoding="utf-8").splitlines()
    # `%run nb_fw_utils` não é Python: vira comentário, mantendo a numeração das linhas
    return ast.parse("\n".join("# " + line if line.lstrip().startswith("%") else line for line in lines))


def load_silver_rules(path: Path = SILVER_NOTEBOOK) -> dict[str, list[DqRule]]:
    tree = _parse(path)
    namespace: dict = {"DqRule": DqRule}
    # Constantes literais de nível de módulo (ORDER_STATUS, PAYMENT_TYPES...) usadas nas f-strings das regras
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            try:
                namespace[node.targets[0].id] = ast.literal_eval(node.value)
            except ValueError:
                pass

    rules: dict[str, list[DqRule]] = {}
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)):
            continue
        if node.func.id == "publish":  # publish(df, "tabela", chaves, [regras])
            table_arg, rules_arg = node.args[1], node.args[3]
        elif node.func.id == "apply_dq":  # apply_dq(df, "tabela", [regras], batch_id)
            table_arg, rules_arg = node.args[1], node.args[2]
        else:
            continue
        if not isinstance(table_arg, ast.Constant) or not isinstance(rules_arg, ast.List):
            continue
        expression = ast.Expression(body=rules_arg)
        rules[table_arg.value] = eval(compile(expression, str(path), "eval"), namespace)  # noqa: S307 - só a lista de DqRule
    return rules


def to_duckdb(spark_sql: str) -> str:
    return sqlglot.transpile(spark_sql, read="spark", write="duckdb")[0]


@dataclass
class DqOutcome:
    valid: pd.DataFrame
    quarantine: pd.DataFrame
    failed_count: dict[str, int]
    checked_count: int


def apply_dq_local(df: pd.DataFrame, rules: list[DqRule]) -> DqOutcome:
    con = duckdb.connect()
    con.register("src", df)
    flags = ", ".join(f"coalesce(({to_duckdb(r.expression)}), true) AS \"_dq_{r.name}\"" for r in rules)
    flagged = con.execute(f"SELECT *, {flags} FROM src").df()
    dq_columns = [f"_dq_{r.name}" for r in rules]
    failed_count = {r.name: int((~flagged[f"_dq_{r.name}"].astype(bool)).sum()) for r in rules}

    error_columns = [f"_dq_{r.name}" for r in rules if r.severity == "error"]
    is_valid = flagged[error_columns].all(axis=1) if error_columns else pd.Series(True, index=flagged.index)
    quarantine = flagged[~is_valid].copy()
    quarantine["dq_failed_rules"] = [
        [r.name for r in rules if r.severity == "error" and not row[f"_dq_{r.name}"]] for _, row in quarantine.iterrows()
    ]
    return DqOutcome(
        valid=flagged[is_valid].drop(columns=dq_columns).reset_index(drop=True),
        quarantine=quarantine.drop(columns=dq_columns).reset_index(drop=True),
        failed_count=failed_count,
        checked_count=len(flagged),
    )
