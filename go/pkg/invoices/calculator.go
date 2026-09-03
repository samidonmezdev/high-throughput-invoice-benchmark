package invoices

import (
	"encoding/json"
	"math"
)

func CalculateInvoiceTaxes(itemsJSON []byte, totalAmount float64) (string, float64, float64) {
	var items []InvoiceItem
	if err := json.Unmarshal(itemsJSON, &items); err != nil {
		return "MISMATCH_FLAGGED", 0, 0
	}

	var computedNet, computedTax float64
	for _, it := range items {
		subtotal := math.Round(float64(it.Quantity)*it.UnitPrice*100) / 100
		tax := math.Round(subtotal*(float64(it.TaxRate)/100.0)*100) / 100

		computedNet += subtotal
		computedTax += tax
	}

	computedNet = math.Round(computedNet*100) / 100
	computedTax = math.Round(computedTax*100) / 100
	computedTotal := math.Round((computedNet+computedTax)*100) / 100

	status := "MISMATCH_FLAGGED"
	if math.Abs(computedTotal-totalAmount) < 0.02 {
		status = "PROCESSED"
	}

	return status, computedNet, computedTax
}
