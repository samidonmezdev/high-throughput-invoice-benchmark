import io
import json
import os
import random
import threading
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


class ResourceMonitor:
    def __init__(self, interval: float = 0.05):
        self.interval = interval
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._monitor, daemon=True)
        self.peak_memory_mb = 0.0
        self.cpu_samples: list[float] = []
        self.parent_pid = os.getpid()

    def start(self):
        self.thread.start()

    def stop(self) -> tuple[float, float]:
        self.stop_event.set()
        self.thread.join(timeout=2.0)
        avg_cpu = (sum(self.cpu_samples) / len(self.cpu_samples)) if self.cpu_samples else 0.0
        return self.peak_memory_mb, avg_cpu

    def _monitor(self):
        try:
            import psutil
            parent = psutil.Process(self.parent_pid)
            while not self.stop_event.is_set():
                try:
                    procs = [parent] + parent.children(recursive=True)
                    total_rss = sum(p.memory_info().rss for p in procs) / (1024 * 1024)
                    if total_rss > self.peak_memory_mb:
                        self.peak_memory_mb = total_rss

                    total_cpu = sum(p.cpu_percent(interval=None) for p in procs)
                    if total_cpu > 0:
                        self.cpu_samples.append(total_cpu)
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
                time.sleep(self.interval)
        except ImportError:
            pass


def apply_cpu_constraint(max_cpus: int) -> int:
    """Restricts execution to max_cpus CPU cores."""
    if max_cpus <= 0:
        return os.cpu_count() or 4

    available = os.cpu_count() or max_cpus
    target = min(max_cpus, available)
    try:
        os.sched_setaffinity(0, list(range(target)))
    except Exception:
        pass
    return target

