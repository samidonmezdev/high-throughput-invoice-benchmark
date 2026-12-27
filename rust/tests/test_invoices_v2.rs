use invoice_system::invoices_v2::{calculate_invoice_taxes_v2, generate_synthetic_invoices_tsv_into_v2, InvoiceItemLite};

#[test]
fn test_v2_generation_and_calculation() {
    let mut buf = String::with_capacity(100 * 250);
    generate_synthetic_invoices_tsv_into_v2(&mut buf, 100);
    let lines: Vec<&str> = buf.trim().split('\n').collect();
    assert_eq!(lines.len(), 100);

    for line in lines {
        let cols: Vec<&str> = line.split('\t').collect();
        assert_eq!(cols.len(), 7, "Each TSV line must have 7 columns");
        assert_eq!(cols[5], "PENDING");
        assert!(cols[2].starts_with("INV-"));

        let total_amount: f64 = cols[3].parse().expect("total_amount should be valid float");
        let items: Vec<InvoiceItemLite> = serde_json::from_str(cols[6]).expect("items must be valid JSON");
        assert!(!items.is_empty() && items.len() <= 3);

        let (status, net, tax) = calculate_invoice_taxes_v2(&items, total_amount);
        assert_eq!(status, "PROCESSED");
        assert!(net > 0.0);
        assert!(tax > 0.0);
    }
}
