use invoice_system::invoices::{
    calculate_invoice_taxes, generate_synthetic_invoices_tsv, generate_synthetic_invoices_tsv_into,
};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde_json::json;
use std::str::FromStr;

#[test]
fn test_calculate_invoice_taxes_match() {
    let items = json!([
        {"item_id": 1, "quantity": 2.0, "unit_price": 100.0, "tax_rate": 20},
        {"item_id": 2, "quantity": 1.0, "unit_price": 50.0, "tax_rate": 10}
    ]);
    let (status, net, tax) = calculate_invoice_taxes(&items, 295.0);
    assert_eq!(status, "PROCESSED");
    assert_eq!(net, 250.0);
    assert_eq!(tax, 45.0);
}

#[test]
fn test_calculate_invoice_taxes_mismatch() {
    let items = json!([
        {"item_id": 1, "quantity": 1.0, "unit_price": 100.0, "tax_rate": 20}
    ]);
    let (status, net, tax) = calculate_invoice_taxes(&items, 999.0);
    assert_eq!(status, "MISMATCH_FLAGGED");
    assert_eq!(net, 100.0);
    assert_eq!(tax, 20.0);
}

#[test]
fn test_calculate_invoice_taxes_invalid_rate() {
    let items = json!([
        {"item_id": 1, "quantity": 1.0, "unit_price": 100.0, "tax_rate": 5}
    ]);
    let (status, net, tax) = calculate_invoice_taxes(&items, 105.0);
    assert_eq!(status, "MISMATCH_FLAGGED");
    assert_eq!(net, 0.0);
    assert_eq!(tax, 0.0);
}

#[test]
fn test_generate_synthetic_invoices_tsv() {
    let tsv = generate_synthetic_invoices_tsv(5);
    let lines: Vec<&str> = tsv.lines().collect();
    assert_eq!(lines.len(), 5);
    for line in lines {
        let cols: Vec<&str> = line.split('\t').collect();
        assert_eq!(cols.len(), 7);
        assert_eq!(cols[5], "PENDING");
    }
}

#[test]
fn test_buffer_reuse_synthetic_invoices_tsv() {
    let mut buf = String::with_capacity(1000);
    generate_synthetic_invoices_tsv_into(&mut buf, 3);
    assert_eq!(buf.lines().count(), 3);

    buf.clear();
    generate_synthetic_invoices_tsv_into(&mut buf, 2);
    assert_eq!(buf.lines().count(), 2);
}

#[test]
fn test_decimal_to_f64_optimization() {
    let dec = Decimal::from_str("1234.56").unwrap();
    let f = dec.to_f64().unwrap();
    assert!((f - 1234.56).abs() < 1e-6);
}
