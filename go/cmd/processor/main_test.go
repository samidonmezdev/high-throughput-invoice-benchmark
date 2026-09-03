package main

import (
	"testing"

	"github.com/jackc/pgx/v5"
)

// Ensure TempInvoiceBatchSource implements pgx.CopyFromSource at compile time.
var _ pgx.CopyFromSource = (*TempInvoiceBatchSource)(nil)

func TestTempInvoiceBatchSource_Empty(t *testing.T) {
	src := &TempInvoiceBatchSource{rows: nil, idx: 0}
	if src.Next() {
		t.Fatal("expected Next() to be false for empty source")
	}
	if src.Err() != nil {
		t.Fatalf("expected nil Err(), got %v", src.Err())
	}
}

func TestTempInvoiceBatchSource_Iterate(t *testing.T) {
	rows := []TempInvoiceRow{
		{
			ID:        "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
			Status:    "PROCESSED",
			NetAmount: 250.0,
			TaxAmount: 45.0,
		},
		{
			ID:        "b2c3d4e5-f6a7-8901-bcde-f12345678901",
			Status:    "MISMATCH_FLAGGED",
			NetAmount: 100.0,
			TaxAmount: 20.0,
		},
	}

	src := &TempInvoiceBatchSource{rows: rows, idx: 0}

	// First row
	if !src.Next() {
		t.Fatal("expected Next() to be true for first row")
	}
	vals, err := src.Values()
	if err != nil {
		t.Fatalf("unexpected error on row 1: %v", err)
	}
	if len(vals) != 4 {
		t.Fatalf("expected 4 columns, got %d", len(vals))
	}
	if vals[0] != rows[0].ID || vals[1] != rows[0].Status || vals[2] != rows[0].NetAmount || vals[3] != rows[0].TaxAmount {
		t.Fatalf("unexpected values for row 1: %v", vals)
	}

	// Second row
	if !src.Next() {
		t.Fatal("expected Next() to be true for second row")
	}
	vals, err = src.Values()
	if err != nil {
		t.Fatalf("unexpected error on row 2: %v", err)
	}
	if len(vals) != 4 {
		t.Fatalf("expected 4 columns, got %d", len(vals))
	}
	if vals[0] != rows[1].ID || vals[1] != rows[1].Status || vals[2] != rows[1].NetAmount || vals[3] != rows[1].TaxAmount {
		t.Fatalf("unexpected values for row 2: %v", vals)
	}

	// End of rows
	if src.Next() {
		t.Fatal("expected Next() to return false after exhausting rows")
	}
	if src.Err() != nil {
		t.Fatalf("expected nil Err(), got %v", src.Err())
	}
}
