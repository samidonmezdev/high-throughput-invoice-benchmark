import io
import json
import random
import time
import uuid
from typing import Any, List, Tuple

FAST_CURRENCIES = ["TRY", "TRY", "TRY", "USD", "EUR"]
FAST_TAX_RATES = [1, 10, 20]


def calculate_invoice_taxes(items_input: Any, total_amount: float) -> Tuple[str, float, float]:
    if isinstance(items_input, str):
        items = json.loads(items_input)
    else:
        items = items_input

    computed_net = 0.0
    computed_tax = 0.0

    for it in items:
        qty = float(it.get("quantity", 1))
        price = float(it.get("unit_price", 0.0))
        rate = float(it.get("tax_rate", 0))

        subtotal = round(qty * price, 2)
        tax = round(subtotal * (rate / 100.0), 2)

        computed_net += subtotal
        computed_tax += tax

    computed_net = round(computed_net, 2)
    computed_tax = round(computed_tax, 2)
    computed_total = round(computed_net + computed_tax, 2)

    if abs(computed_total - float(total_amount)) < 0.02:
        status = "PROCESSED"
    else:
        status = "MISMATCH_FLAGGED"

    return status, computed_net, computed_tax


def generate_synthetic_invoices_tsv(count: int) -> str:
    buf = io.StringIO()
    base_ts = int(time.time())

    for _ in range(count):
        inv_id = uuid.uuid4().hex
        cust_id = uuid.uuid4().hex
        inv_no = f"INV-{base_ts}-{random.randint(100000, 999999)}"
        currency = random.choice(FAST_CURRENCIES)

        # Generate 1 to 3 items
        num_items = random.randint(1, 3)
        items = []
        net_sum = 0.0
        tax_sum = 0.0
        for item_idx in range(1, num_items + 1):
            qty = random.randint(1, 5)
            unit_price = round(random.uniform(10.0, 500.0), 2)
            tax_rate = random.choice(FAST_TAX_RATES)
            subtotal = round(qty * unit_price, 2)
            tax = round(subtotal * (tax_rate / 100.0), 2)

            net_sum += subtotal
            tax_sum += tax
            items.append({
                "item_id": item_idx,
                "description": f"Product #{random.randint(100, 999)}",
                "quantity": qty,
                "unit_price": unit_price,
                "tax_rate": tax_rate
            })

        total_amount = round(net_sum + tax_sum, 2)
        items_json = json.dumps(items)

        # Columns: id, customer_id, invoice_no, total_amount, currency, status, items
        buf.write(f"{inv_id}\t{cust_id}\t{inv_no}\t{total_amount:.2f}\t{currency}\tPENDING\t{items_json}\n")

    return buf.getvalue()


class ThroughputTracker:
    def __init__(self, target_total: int):
        self.target_total = target_total
        self.start_time = time.time()
        self.last_check_time = self.start_time
        self.processed_count = 0
        self.last_check_count = 0

    def update(self, count: int) -> dict:
        self.processed_count += count
        now = time.time()
        elapsed = now - self.start_time
        window_elapsed = now - self.last_check_time

        current_ops = (count / window_elapsed) if window_elapsed > 0 else 0
        avg_ops = (self.processed_count / elapsed) if elapsed > 0 else 0
        remaining = max(0, self.target_total - self.processed_count)
        eta_seconds = (remaining / avg_ops) if avg_ops > 0 else 0

        self.last_check_time = now
        self.last_check_count = self.processed_count

        return {
            "processed": self.processed_count,
            "total": self.target_total,
            "current_ops": current_ops,
            "avg_ops": avg_ops,
            "elapsed": elapsed,
            "eta": eta_seconds,
            "progress_pct": (self.processed_count / self.target_total) * 100 if self.target_total > 0 else 100
        }
