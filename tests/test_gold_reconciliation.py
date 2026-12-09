"""Reconciliação Gold x Silver numa amostra mínima no formato do Olist.

`build_facts` reproduz em pandas a montagem de fact_order e fact_sales do nb_gold_build_star_schema (flags de
entrega e perda, agregação por pedido, membro desconhecido -1) e `reconcile` aplica as mesmas verificações
que o notebook faz antes de publicar. É um teste da lógica, não do PySpark nem do Fabric: se o notebook mudar,
esta reimplementação precisa acompanhar.
"""

from datetime import date, datetime

import pandas as pd
import pytest

UNKNOWN_KEY = -1


@pytest.fixture
def silver():
    orders = pd.DataFrame({
        "order_id": ["o1", "o2", "o3", "o4"],
        "customer_id": ["c1", "c2", "c1", "c9"],  # c9 não existe na dim_customer
        "order_status": ["delivered", "delivered", "canceled", "shipped"],
        "purchase_ts": [datetime(2018, 1, 2, 10), datetime(2018, 1, 3, 11), datetime(2018, 1, 4), datetime(2018, 1, 5)],
        "delivered_customer_ts": [datetime(2018, 1, 9, 15), datetime(2018, 1, 30, 8), None, None],
        "estimated_delivery_date": [date(2018, 1, 20), date(2018, 1, 25), date(2018, 1, 22), date(2018, 1, 28)],
    })
    items = pd.DataFrame({
        "order_id": ["o1", "o1", "o2", "o3", "o4"],
        "order_item_number": [1, 2, 1, 1, 1],
        "product_id": ["p1", "p2", "p1", "p3", "p_novo"],  # p_novo sem cadastro
        "seller_id": ["s1", "s1", "s2", "s1", "s2"],
        "item_price_amount": [100.0, 50.0, 80.0, 30.0, 20.0],
        "freight_amount": [10.0, 10.0, 15.0, 5.0, 7.5],
    })
    payments = pd.DataFrame({
        "order_id": ["o1", "o1", "o2", "o3", "o4"],
        "payment_sequential": [1, 2, 1, 1, 1],
        "payment_amount": [120.0, 50.0, 95.0, 35.0, 27.5],
    })
    # Silver já deduplicada: uma avaliação por pedido
    reviews = pd.DataFrame({"order_id": ["o1", "o2"], "review_score": [5, 1]})
    dims = {
        "customer": pd.DataFrame({"customer_id": ["c1", "c2"], "customer_key": [11, 12]}),
        "product": pd.DataFrame({"product_id": ["p1", "p2", "p3"], "product_key": [21, 22, 23]}),
        "seller": pd.DataFrame({"seller_id": ["s1", "s2"], "seller_key": [31, 32]}),
    }
    return orders, items, payments, reviews, dims


def build_facts(orders, items, payments, reviews, dims):
    base = orders.copy()
    base["is_delivered"] = (base["order_status"] == "delivered") & base["delivered_customer_ts"].notna()
    delivered_date = pd.to_datetime(base["delivered_customer_ts"]).dt.normalize()
    delay = (delivered_date - pd.to_datetime(base["estimated_delivery_date"])).dt.days
    base["delay_days"] = delay.where(base["is_delivered"])
    base["is_late"] = (base["delay_days"] > 0).fillna(False).astype(bool)
    base["is_lost"] = base["order_status"].isin(["canceled", "unavailable"])
    base = base.merge(dims["customer"], on="customer_id", how="left")
    base["customer_key"] = base["customer_key"].fillna(UNKNOWN_KEY).astype(int)

    per_order = items.groupby("order_id").agg(
        item_count=("order_item_number", "count"),
        items_amount=("item_price_amount", "sum"),
        freight_amount=("freight_amount", "sum"),
    )
    paid = payments.groupby("order_id").agg(payment_amount=("payment_amount", "sum"))
    fact_order = (
        base.merge(per_order, on="order_id", how="left")
        .merge(paid, on="order_id", how="left")
        .merge(reviews, on="order_id", how="left")
        .fillna({"item_count": 0, "items_amount": 0.0, "freight_amount": 0.0, "payment_amount": 0.0})
    )
    fact_order["order_amount"] = fact_order["items_amount"] + fact_order["freight_amount"]

    fact_sales = (
        items.merge(base[["order_id", "customer_key", "is_delivered", "is_late", "is_lost"]], on="order_id", how="left")
        .merge(dims["product"], on="product_id", how="left")
        .merge(dims["seller"], on="seller_id", how="left")
    )
    for key in ["customer_key", "product_key", "seller_key"]:
        fact_sales[key] = fact_sales[key].fillna(UNKNOWN_KEY).astype(int)
    fact_sales["gross_amount"] = fact_sales["item_price_amount"] + fact_sales["freight_amount"]
    return fact_order, fact_sales


def reconcile(fact_order, fact_sales, fact_payment, orders, items, payments):
    """As mesmas verificações da célula 'Testes antes de publicar' do notebook Gold."""
    checks = [
        ("fact_order rows = sales_order rows", len(fact_order), len(orders)),
        ("fact_sales rows = sales_order_item rows", len(fact_sales), len(items)),
        ("fact_payment rows = order_payment rows", len(fact_payment), len(payments)),
        ("fact_sales price = silver price", fact_sales["item_price_amount"].sum(), items["item_price_amount"].sum()),
        ("fact_payment amount = silver amount", fact_payment["payment_amount"].sum(), payments["payment_amount"].sum()),
    ]
    for check, gold_value, silver_value in checks:
        if gold_value != pytest.approx(silver_value):
            raise AssertionError(f"Reconciliação falhou: {check} ({gold_value} <> {silver_value})")


def test_gold_reconciles_with_silver(silver):
    orders, items, payments, reviews, dims = silver
    fact_order, fact_sales = build_facts(orders, items, payments, reviews, dims)
    reconcile(fact_order, fact_sales, payments, orders, items, payments)

    assert fact_order["order_amount"].sum() == pytest.approx(fact_sales["gross_amount"].sum())
    order = fact_order.set_index("order_id")
    assert order.loc["o1", "payment_amount"] == pytest.approx(170.0)  # dois pagamentos somados no pedido
    assert order.loc["o1", "item_count"] == 2


def test_delivery_and_loss_flags(silver):
    fact_order, fact_sales = build_facts(*silver)
    order = fact_order.set_index("order_id")
    assert order["is_late"].to_dict() == {"o1": False, "o2": True, "o3": False, "o4": False}
    assert order.loc["o2", "delay_days"] == 5
    assert order["is_lost"].to_dict() == {"o1": False, "o2": False, "o3": True, "o4": False}
    assert pd.isna(order.loc["o4", "delay_days"])  # em trânsito: fora de prazo e atraso
    # as flags do pedido descem para os itens (atraso por vendedor e categoria sem relação fato-fato)
    assert fact_sales.groupby("order_id")["is_late"].first().to_dict() == order["is_late"].to_dict()


def test_unknown_members_keep_rows_instead_of_dropping(silver):
    fact_order, fact_sales = build_facts(*silver)
    assert fact_order.set_index("order_id").loc["o4", "customer_key"] == UNKNOWN_KEY
    assert fact_sales.set_index("product_id").loc["p_novo", "product_key"] == UNKNOWN_KEY
    assert fact_sales[["customer_key", "product_key", "seller_key"]].notna().all().all()


def test_reconciliation_catches_duplicated_reviews(silver):
    """Sem a deduplicação da Silver, a junção com avaliações multiplica pedidos e a Gold não publica."""
    orders, items, payments, reviews, dims = silver
    duplicated = pd.concat([reviews, pd.DataFrame({"order_id": ["o2"], "review_score": [4]})])
    fact_order, fact_sales = build_facts(orders, items, payments, duplicated, dims)
    with pytest.raises(AssertionError, match="fact_order rows = sales_order rows"):
        reconcile(fact_order, fact_sales, payments, orders, items, payments)
