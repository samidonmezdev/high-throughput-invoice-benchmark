use rand::Rng;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const FAST_CURRENCIES: [&str; 5] = ["TRY", "TRY", "TRY", "USD", "EUR"];
pub const VALID_TAX_RATES: [i32; 3] = [1, 10, 20];

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct InvoiceItem {
    pub item_id: i32,
    pub description: String,
    pub quantity: i32,
    pub unit_price: f64,
    pub tax_rate: i32,
}

pub fn calculate_invoice_taxes(items_raw: &serde_json::Value, total_amount: f64) -> (&'static str, f64, f64) {
    let mut calculated_net = 0.0;
    let mut calculated_tax = 0.0;

    if let Some(items) = items_raw.as_array() {
        for item in items {
            let tax_rate = item.get("tax_rate").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
            let qty = item.get("quantity").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let unit_price = item.get("unit_price").and_then(|v| v.as_f64()).unwrap_or(0.0);

            if !VALID_TAX_RATES.contains(&tax_rate) {
                return ("MISMATCH_FLAGGED", 0.0, 0.0);
            }

            let item_net = qty * unit_price;
            let item_tax = (item_net * (tax_rate as f64)) / 100.0;

            calculated_net += item_net;
            calculated_tax += item_tax;
        }
    } else {
        return ("MISMATCH_FLAGGED", 0.0, 0.0);
    }

    let calculated_net = (calculated_net * 100.0).round() / 100.0;
    let calculated_tax = (calculated_tax * 100.0).round() / 100.0;
    let calculated_total = calculated_net + calculated_tax;

    if (calculated_total - total_amount).abs() < 0.02 {
        ("PROCESSED", calculated_net, calculated_tax)
    } else {
        ("MISMATCH_FLAGGED", calculated_net, calculated_tax)
    }
}

pub fn generate_synthetic_invoices_tsv(count: usize) -> String {
    let mut buf = String::with_capacity(count * 350);
    generate_synthetic_invoices_tsv_into(&mut buf, count);
    buf
}

pub fn generate_synthetic_invoices_tsv_into(buf: &mut String, count: usize) {
    use std::fmt::Write;
    let mut rng = rand::thread_rng();

    for _ in 0..count {
        let inv_id = Uuid::new_v4();
        let cust_id = Uuid::new_v4();
        let inv_no = format!("INV-{}-{}", rng.gen_range(1000..9999), rng.gen_range(100000..999999));
        let currency = FAST_CURRENCIES[rng.gen_range(0..FAST_CURRENCIES.len())];

        let num_items = rng.gen_range(1..=3);
        let mut net_sum = 0.0;
        let mut tax_sum = 0.0;

        let mut items = Vec::with_capacity(num_items);
        for item_idx in 1..=num_items {
            let tax_rate = VALID_TAX_RATES[rng.gen_range(0..VALID_TAX_RATES.len())];
            let qty = rng.gen_range(1..=5);
            let unit_price = (rng.gen_range(1000..50000) as f64) / 100.0;

            let item_net = (qty as f64) * unit_price;
            let item_tax = (item_net * (tax_rate as f64)) / 100.0;

            net_sum += item_net;
            tax_sum += item_tax;

            items.push(InvoiceItem {
                item_id: item_idx as i32,
                description: format!("Product #{}", rng.gen_range(100..999)),
                quantity: qty,
                unit_price,
                tax_rate,
            });
        }

        let total_amount = ((net_sum + tax_sum) * 100.0).round() / 100.0;
        let items_json = serde_json::to_string(&items).unwrap_or_else(|_| "[]".to_string());

        let _ = writeln!(
            buf,
            "{}\t{}\t{}\t{:.2}\t{}\tPENDING\t{}",
            inv_id, cust_id, inv_no, total_amount, currency, items_json
        );
    }
}

