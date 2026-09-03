package invoices

import (
	"github.com/google/uuid"
)

type InvoiceItem struct {
	ItemID      int     `json:"item_id"`
	Description string  `json:"description"`
	Quantity    int     `json:"quantity"`
	UnitPrice   float64 `json:"unit_price"`
	TaxRate     int     `json:"tax_rate"`
}

type InvoiceRow struct {
	ID          uuid.UUID
	CustomerID  uuid.UUID
	InvoiceNo   string
	TotalAmount float64
	Currency    string
	Status      string
	Items       []byte
}

type InvoiceCopySource struct {
	rows []InvoiceRow
	idx  int
}

func NewInvoiceCopySource(rows []InvoiceRow) *InvoiceCopySource {
	return &InvoiceCopySource{
		rows: rows,
		idx:  -1,
	}
}

func (s *InvoiceCopySource) Next() bool {
	s.idx++
	return s.idx < len(s.rows)
}

func (s *InvoiceCopySource) Values() ([]any, error) {
	r := s.rows[s.idx]
	return []any{
		r.ID,
		r.CustomerID,
		r.InvoiceNo,
		r.TotalAmount,
		r.Currency,
		r.Status,
		r.Items,
	}, nil
}

func (s *InvoiceCopySource) Err() error {
	return nil
}
