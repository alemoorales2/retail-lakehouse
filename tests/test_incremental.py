"""Deliveries that arrive one after another, written by hand."""
import json
from pathlib import Path

import pytest

from retail_lakehouse import pipeline, quality

STEPS = ("bronze", "silver", "gate", "gold")


class Shop:
    def __init__(self, spark, landing, checkpoints):
        self.spark, self.landing, self.checkpoints, self.deliveries = spark, landing, checkpoints, 0

    def deliver(self, tickets=(), products=()):
        self.deliveries += 1
        self._write("tickets", "json", [json.dumps(t) for t in tickets])
        self._write("products", "csv", ["product_id,name,category,supplier,list_price,changed_at",
                                        *(f"{p},Milk,Dairy,S1,{price},{day}" for p, price, day in products)])
        self._write("customers", "csv", ["customer_id,full_name,email,phone,birth_date,postal_code,updated_at"])
        self._write("stores", "csv", ["store_id,name,city,region", "S1,Shop,Málaga,Andalucía"])
        pipeline.run(self.spark, self.landing, self.checkpoints, STEPS, run_id=f"run-{self.deliveries}")

    def _write(self, source, extension, lines):
        path = Path(self.landing, source, f"{self.deliveries}.{extension}")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    def sales(self):
        return {r.ticket_id: (str(r.amount), str(r.list_amount))
                for r in self.spark.table("gold.fact_sales").collect()}


def ticket(number, day, amount="1.00", product="P1"):
    return {"ticket_id": number, "store_id": "S1", "customer_id": None, "sold_at": f"2026-07-{day:02d}T10:00:00",
            "type": "SALE", "lines": [{"line_id": 1, "product_id": product, "quantity": 1, "amount": amount}]}


@pytest.fixture
def shop(spark, new_lake):
    return Shop(spark, *new_lake())


def test_new_files_are_added_and_resent_tickets_are_not(spark, shop):
    shop.deliver([ticket("T1", 5)], [("P1", "1.00", "2026-07-01")])
    shop.deliver([ticket("T1", 5), ticket("T2", 6)])
    assert shop.sales().keys() == {"T1", "T2"}
    assert [r.duplicated for r in spark.table("silver.quality_log").orderBy("batch_id").collect()] == [0, 1]


def test_late_price_change_corrects_past_sales(shop):
    shop.deliver([ticket("T1", 5), ticket("T2", 15), ticket("T3", 25)],
                 [("P1", "1.00", "2026-07-01"), ("P1", "1.30", "2026-07-20")])
    assert [price for _, price in sorted(shop.sales().values(), key=lambda v: v[1])] == ["1.00", "1.00", "1.30"]
    shop.deliver([ticket("T4", 26)], [("P1", "1.10", "2026-07-10")])
    assert {t: price for t, (_, price) in shop.sales().items()} == {
        "T1": "1.00", "T2": "1.10", "T3": "1.30", "T4": "1.30"}


def test_gate_protects_gold_until_good_data_arrives(spark, shop):
    shop.deliver([ticket("T1", 5)], [("P1", "1.00", "2026-07-01")])
    with pytest.raises(quality.QualityGateError):
        shop.deliver([ticket("T2", 6), ticket("T3", 6, amount="-1.00")])
    assert shop.sales().keys() == {"T1"}
    with pytest.raises(quality.QualityGateError):       # nothing new: the warning stays
        pipeline.run(spark, shop.landing, shop.checkpoints, STEPS, run_id="retry")
    shop.deliver([ticket("T4", 7)])
    assert shop.sales().keys() == {"T1", "T2", "T4"}
