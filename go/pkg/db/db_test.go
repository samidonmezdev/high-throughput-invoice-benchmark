package db

import (
	"strings"
	"testing"
)

func TestGeneratePartitionDDL(t *testing.T) {
	ddls := GeneratePartitionDDL(4)
	if len(ddls) != 4 {
		t.Fatalf("expected 4 DDLs, got %d", len(ddls))
	}

	if !strings.Contains(ddls[0], "invoices_p0") || !strings.Contains(ddls[0], "MODULUS 4, REMAINDER 0") {
		t.Errorf("unexpected DDL for partition 0: %s", ddls[0])
	}
	if !strings.Contains(ddls[3], "invoices_p3") || !strings.Contains(ddls[3], "MODULUS 4, REMAINDER 3") {
		t.Errorf("unexpected DDL for partition 3: %s", ddls[3])
	}
}
