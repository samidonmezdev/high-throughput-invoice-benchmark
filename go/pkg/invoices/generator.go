package invoices

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
)

var (
	fastCurrencies = []string{"TRY", "TRY", "TRY", "USD", "EUR"}
	fastTaxRates   = []int{1, 10, 20}
)

func GenerateBatch(count int) []InvoiceRow {
	rows := make([]InvoiceRow, count)
	baseTime := time.Now().Unix()

	for i := 0; i < count; i++ {
		invID := uuid.New()
		custID := uuid.New()
		invNo := fmt.Sprintf("INV-%d-%06d", baseTime, rand.IntN(900000)+100000)
		currency := fastCurrencies[rand.IntN(len(fastCurrencies))]

		numItems := rand.IntN(3) + 1
		items := make([]InvoiceItem, numItems)
		var netSum, taxSum float64

		for itemIdx := 0; itemIdx < numItems; itemIdx++ {
			qty := rand.IntN(5) + 1
			unitPrice := float64(rand.IntN(49000)+1000) / 100.0 // 10.00 to 500.00
			taxRate := fastTaxRates[rand.IntN(len(fastTaxRates))]

			subtotal := float64(qty) * unitPrice
			subtotal = float64(int(subtotal*100+0.5)) / 100.0

			tax := subtotal * float64(taxRate) / 100.0
			tax = float64(int(tax*100+0.5)) / 100.0

			netSum += subtotal
			taxSum += tax

			items[itemIdx] = InvoiceItem{
				ItemID:      itemIdx + 1,
				Description: fmt.Sprintf("Product #%d", rand.IntN(900)+100),
				Quantity:    qty,
				UnitPrice:   unitPrice,
				TaxRate:     taxRate,
			}
		}

		totalAmount := float64(int((netSum+taxSum)*100+0.5)) / 100.0
		itemsJSON, _ := json.Marshal(items)

		rows[i] = InvoiceRow{
			ID:          invID,
			CustomerID:  custID,
			InvoiceNo:   invNo,
			TotalAmount: totalAmount,
			Currency:    currency,
			Status:      "PENDING",
			Items:       itemsJSON,
		}
	}

	return rows
}
