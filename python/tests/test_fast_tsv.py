import json
from src.utils import generate_synthetic_invoices_tsv


def test_tsv_format_and_row_count():
    batch = 100
    tsv = generate_synthetic_invoices_tsv(batch)
    lines = tsv.strip().split("\n")
    assert len(lines) == batch
    cols = lines[0].split("\t")
    assert len(cols) == 7
    assert cols[5] == "PENDING"


def test_tsv_hex_ids_and_compact_json():
    batch = 10
    tsv = generate_synthetic_invoices_tsv(batch)
    lines = tsv.strip().split("\n")
    for line in lines:
        cols = line.split("\t")
        inv_id = cols[0]
        cust_id = cols[1]
        items_json = cols[6]
        # 16 bytes hex is 32 hex chars
        assert len(inv_id) == 32
        assert len(cust_id) == 32
        int(inv_id, 16)  # valid hex
        int(cust_id, 16)  # valid hex
        assert ": " not in items_json
        assert ", " not in items_json
        parsed = json.loads(items_json)
        assert isinstance(parsed, list)
        assert len(parsed) >= 1
