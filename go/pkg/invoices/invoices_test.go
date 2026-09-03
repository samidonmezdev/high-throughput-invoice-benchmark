package invoices

import (
	"encoding/json"
	"testing"
	"time"
)

func testItems() []byte {
	items := []InvoiceItem{
		{ItemID: 1, Quantity: 2, UnitPrice: 100.0, TaxRate: 20}, // net 200, tax 40 => 240
		{ItemID: 2, Quantity: 1, UnitPrice: 50.0, TaxRate: 10},  // net 50, tax 5 => 55
	}
	b, _ := json.Marshal(items)
	return b
}

func TestCalculateInvoiceTaxes_Match(t *testing.T) {
	itemsJSON := testItems()
	status, net, tax := CalculateInvoiceTaxes(itemsJSON, 295.0)

	if status != "PROCESSED" {
		t.Fatalf("expected status PROCESSED, got %s", status)
	}
	if net != 250.0 {
		t.Fatalf("expected net 250.0, got %f", net)
	}
	if tax != 45.0 {
		t.Fatalf("expected tax 45.0, got %f", tax)
	}
}

func TestCalculateInvoiceTaxes_Mismatch(t *testing.T) {
	itemsJSON := testItems()
	status, net, tax := CalculateInvoiceTaxes(itemsJSON, 999.0)

	if status != "MISMATCH_FLAGGED" {
		t.Fatalf("expected status MISMATCH_FLAGGED, got %s", status)
	}
	if net != 250.0 {
		t.Fatalf("expected net 250.0, got %f", net)
	}
	if tax != 45.0 {
		t.Fatalf("expected tax 45.0, got %f", tax)
	}
}

func TestGenerateBatch(t *testing.T) {
	batch := GenerateBatch(10)
	if len(batch) != 10 {
		t.Fatalf("expected 10 invoices, got %d", len(batch))
	}

	for _, inv := range batch {
		if inv.TotalAmount <= 0 {
			t.Errorf("expected positive total amount, got %f", inv.TotalAmount)
		}
		if inv.Status != "PENDING" {
			t.Errorf("expected PENDING status, got %s", inv.Status)
		}
		var items []InvoiceItem
		if err := json.Unmarshal(inv.Items, &items); err != nil {
			t.Errorf("failed to parse items JSON: %v", err)
		}
		if len(items) == 0 {
			t.Errorf("expected at least 1 item")
		}
	}
}

func TestInvoiceCopySource(t *testing.T) {
	batch := GenerateBatch(5)
	src := NewInvoiceCopySource(batch)

	count := 0
	for src.Next() {
		vals, err := src.Values()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(vals) != 7 {
			t.Fatalf("expected 7 columns, got %d", len(vals))
		}
		count++
	}

	if count != 5 {
		t.Fatalf("expected 5 rows read, got %d", count)
	}
	if src.Err() != nil {
		t.Fatalf("expected nil Err, got %v", src.Err())
	}
}

func TestThroughputTracker(t *testing.T) {
	tracker := NewThroughputTracker(100)
	stats1 := tracker.Update(50)

	if stats1.Processed != 50 {
		t.Errorf("expected 50 processed, got %d", stats1.Processed)
	}
	if stats1.ProgressPct != 50.0 {
		t.Errorf("expected 50%% progress, got %f", stats1.ProgressPct)
	}

	time.Sleep(10 * time.Millisecond)
	stats2 := tracker.Update(50)
	if stats2.Processed != 100 {
		t.Errorf("expected 100 processed, got %d", stats2.Processed)
	}
	if stats2.ProgressPct != 100.0 {
		t.Errorf("expected 100%% progress, got %f", stats2.ProgressPct)
	}
	if stats2.AvgOps <= 0 {
		t.Errorf("expected positive AvgOps, got %f", stats2.AvgOps)
	}
}
