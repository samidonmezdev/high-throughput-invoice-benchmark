import json
import time
from src.utils import calculate_invoice_taxes, generate_synthetic_invoices_tsv, ThroughputTracker

def test_calculate_invoice_taxes_match():
    # 2 items: 100 * 2 with 20% tax = 200 net + 40 tax = 240
    # 1 item: 50 * 1 with 10% tax = 50 net + 5 tax = 55
    # Total = 295.00
    items = [
        {"item_id": 1, "quantity": 2, "unit_price": 100.0, "tax_rate": 20},
        {"item_id": 2, "quantity": 1, "unit_price": 50.0, "tax_rate": 10},
    ]
    status, net, tax = calculate_invoice_taxes(items, total_amount=295.0)
    assert status == "PROCESSED"
    assert net == 250.0
    assert tax == 45.0

def test_calculate_invoice_taxes_match_json_string():
    items = [
        {"item_id": 1, "quantity": 1, "unit_price": 100.0, "tax_rate": 20},
    ]
    status, net, tax = calculate_invoice_taxes(json.dumps(items), total_amount=120.0)
    assert status == "PROCESSED"
    assert net == 100.0
    assert tax == 20.0

def test_calculate_invoice_taxes_mismatch():
    items = [
        {"item_id": 1, "quantity": 1, "unit_price": 100.0, "tax_rate": 20},
    ]
    status, net, tax = calculate_invoice_taxes(items, total_amount=999.0)
    assert status == "MISMATCH_FLAGGED"
    assert net == 100.0
    assert tax == 20.0

def test_generate_synthetic_invoices_tsv():
    tsv_data = generate_synthetic_invoices_tsv(count=10)
    lines = [l for l in tsv_data.strip().split("\n") if l]
    assert len(lines) == 10
    cols = lines[0].split("\t")
    # id, customer_id, invoice_no, total_amount, currency, status, items
    assert len(cols) == 7
    assert cols[4] in ("TRY", "USD", "EUR")
    assert cols[5] == "PENDING"
    parsed_items = json.loads(cols[6])
    assert len(parsed_items) >= 1

def test_throughput_tracker():
    tracker = ThroughputTracker(target_total=100)
    stats1 = tracker.update(50)
    assert stats1["processed"] == 50
    assert stats1["total"] == 100
    assert stats1["progress_pct"] == 50.0

    time.sleep(0.01)
    stats2 = tracker.update(50)
    assert stats2["processed"] == 100
    assert stats2["progress_pct"] == 100.0
    assert stats2["avg_ops"] > 0
