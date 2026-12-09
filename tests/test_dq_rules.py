"""Regras de qualidade da Silver (DqRule) aplicadas a uma amostra mínima no formato do Olist.

Testa a lógica das regras e da separação válido / quarentena. Não executa Spark nem Fabric: as expressões
vêm do notebook e rodam no DuckDB (ver notebook_rules.py).
"""

from datetime import datetime

import pandas as pd
import pytest

from notebook_rules import apply_dq_local, load_silver_rules, to_duckdb

RULES = load_silver_rules()


def test_notebook_declares_rules_for_every_silver_table():
    expected = {"sales_order", "sales_order_item", "order_payment", "order_review", "customer", "seller",
                "product", "zip_code_location", "geolocation_point"}
    assert set(RULES) == expected
    for table, rules in RULES.items():
        assert rules, table
        assert {r.severity for r in rules} <= {"error", "warn"}, table
        assert len({r.name for r in rules}) == len(rules), f"nome de regra repetido em {table}"


@pytest.mark.parametrize("table", sorted(RULES))
def test_every_rule_is_valid_sql(table):
    for rule in RULES[table]:
        assert to_duckdb(rule.expression)


def test_sales_order_status_domain_and_warnings():
    ts = datetime(2018, 1, 10, 9, 0)
    orders = pd.DataFrame({
        "order_id": ["o1", "o2", "o3", None, "o5"],
        "customer_id": ["c1", "c2", "c3", "c4", "c5"],
        "order_status": ["delivered", "canceled", "lost_in_space", "created", "delivered"],
        "purchase_ts": [ts] * 5,
        "approved_ts": [ts, ts, ts, ts, datetime(2018, 1, 9)],  # o5 aprovado antes da compra
        "delivered_customer_ts": [datetime(2018, 1, 20), None, None, None, None],  # o5 entregue sem data
    })
    out = apply_dq_local(orders, RULES["sales_order"])

    assert sorted(out.valid["order_id"]) == ["o1", "o2", "o5"]
    quarantined = dict(zip(out.quarantine["order_status"], out.quarantine["dq_failed_rules"], strict=True))
    assert quarantined == {"lost_in_space": ["order_status_domain"], "created": ["order_id_not_null"]}
    assert out.failed_count["delivered_has_delivery_ts"] == 1  # warn: o5 segue para a Silver
    assert out.failed_count["approved_after_purchase"] == 1
    # comparação com nulo (o2 sem entrega) dá NULL, que conta como válido
    assert out.failed_count["delivered_after_purchase"] == 0


def test_sales_order_item_amounts():
    items = pd.DataFrame({
        "order_id": ["o1", "o1", "o2", "o3", "o4"],
        "order_item_number": [1, 2, 1, 1, None],
        "product_id": ["p1", "p2", "p1", None, "p1"],
        "seller_id": ["s1", "s1", "s2", "s1", "s1"],
        "item_price_amount": [59.9, 0.0, -10.0, 15.0, 20.0],
        "freight_amount": [8.72, 0.0, 5.0, 3.0, None],
    })
    out = apply_dq_local(items, RULES["sales_order_item"])

    assert list(zip(out.valid["order_id"], out.valid["order_item_number"], strict=True)) == [("o1", 1), ("o1", 2)]
    failed = {row.order_id: row.dq_failed_rules for row in out.quarantine.itertuples()}
    assert failed == {
        "o2": ["price_not_negative"],
        "o3": ["product_seller_not_null"],
        "o4": ["keys_not_null"],  # frete nulo não reprova freight_not_negative (NULL conta como válido)
    }
    assert out.failed_count["price_positive"] == 2  # warn: preço zero (o1/2) e negativo (o2); o1/2 segue
    assert out.checked_count == 5


def test_order_payment_type_warnings_do_not_quarantine():
    payments = pd.DataFrame({
        "order_id": ["o1", "o2", "o3", "o4"],
        "payment_sequential": [1, 1, 1, 1],
        "payment_type": ["credit_card", "not_defined", "pix", "boleto"],
        "payment_amount": [68.62, 0.0, 10.0, -1.0],
    })
    out = apply_dq_local(payments, RULES["order_payment"])

    assert sorted(out.valid["order_id"]) == ["o1", "o2", "o3"]
    assert out.quarantine["dq_failed_rules"].tolist() == [["payment_not_negative"]]
    assert out.failed_count["payment_type_domain"] == 1  # pix fora do domínio: só aviso
    assert out.failed_count["payment_type_defined"] == 1


def test_review_score_range():
    reviews = pd.DataFrame({
        "review_id": ["r1", "r2", None, "r4"],
        "order_id": ["o1", "o2", "o3", "o4"],
        "review_score": [5, 6, 3, 1],
    })
    out = apply_dq_local(reviews, RULES["order_review"])
    assert out.valid["review_id"].tolist() == ["r1", "r4"]
    assert sorted(sum(out.quarantine["dq_failed_rules"], [])) == ["review_id_not_null", "review_score_range"]


def test_customer_state_code_is_warning_only():
    customers = pd.DataFrame({
        "customer_id": ["c1", "c2", None],
        "customer_unique_id": ["u1", None, "u3"],
        "state_code": ["SP", "S1", "RJ"],
    })
    out = apply_dq_local(customers, RULES["customer"])
    assert out.valid["customer_id"].tolist() == ["c1", "c2"]
    assert out.failed_count == {"customer_id_not_null": 1, "customer_unique_id_not_null": 1, "state_code_format": 1}


def test_geolocation_outside_brazil_goes_to_quarantine():
    points = pd.DataFrame({
        "zip_code_prefix": ["01037", "01037", "28595", None],
        "latitude": [-23.5456, 42.1847, -21.7621, -22.9],   # 2º ponto: coordenada na Europa
        "longitude": [-46.6393, -8.7232, -41.3192, -43.2],
    })
    out = apply_dq_local(points, RULES["geolocation_point"])
    assert out.valid["zip_code_prefix"].tolist() == ["01037", "28595"]
    assert sorted(sum(out.quarantine["dq_failed_rules"], [])) == ["inside_brazil", "zip_code_not_null"]


def test_zip_code_format():
    locations = pd.DataFrame({"zip_code_prefix": ["01037", "1037", "AB123"]})
    out = apply_dq_local(locations, RULES["zip_code_location"])
    assert out.valid["zip_code_prefix"].tolist() == ["01037"]
