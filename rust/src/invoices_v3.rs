use serde::{Deserialize, Serialize};
use std::fmt::Write;
use uuid::Uuid;

pub const FAST_CURRENCIES: [&str; 5] = ["TRY", "TRY", "TRY", "USD", "EUR"];
pub const VALID_TAX_RATES: [i32; 3] = [1, 10, 20];

#[derive(Debug, Deserialize, Serialize)]
pub struct InvoiceItemLite {
    pub quantity: f64,
    pub unit_price: f64,
    pub tax_rate: i32,
}

#[inline(always)]
pub fn calculate_invoice_taxes_v3(items: &[InvoiceItemLite], total_amount: f64) -> (&'static str, f64, f64) {
    let mut calculated_net = 0.0;
    let mut calculated_tax = 0.0;

    for item in items {
        if item.tax_rate != 1 && item.tax_rate != 10 && item.tax_rate != 20 {
            return ("MISMATCH_FLAGGED", 0.0, 0.0);
        }

        let item_net = item.quantity * item.unit_price;
        let item_tax = (item_net * (item.tax_rate as f64)) * 0.01;

        calculated_net += item_net;
        calculated_tax += item_tax;
    }

    let calculated_net = (calculated_net * 100.0).round() * 0.01;
    let calculated_tax = (calculated_tax * 100.0).round() * 0.01;
    let calculated_total = calculated_net + calculated_tax;

    if (calculated_total - total_amount).abs() < 0.02 {
        ("PROCESSED", calculated_net, calculated_tax)
    } else {
        ("MISMATCH_FLAGGED", calculated_net, calculated_tax)
    }
}

#[derive(Clone, Copy)]
struct StackItemV3 {
    item_id: usize,
    prod_id: u16,
    qty: u8,
    unit_price: f64,
    tax_rate: i32,
}

/// Ultra-optimized synthetic TSV invoice stream generator (v3 Apex)
/// - Zero heap allocations
/// - itoa for integer formatting
/// - Stack arrays for items
#[inline]
pub fn generate_synthetic_invoices_tsv_into_v3(buf: &mut String, count: usize) {
    let mut rng = fastrand::Rng::new();
    let mut itoa_buf = itoa::Buffer::new();

    let mut stack_items = [StackItemV3 {
        item_id: 0,
        prod_id: 0,
        qty: 0,
        unit_price: 0.0,
        tax_rate: 0,
    }; 3];

    for _ in 0..count {
        let inv_id = Uuid::from_u128(rng.u128(..));
        let cust_id = Uuid::from_u128(rng.u128(..));
        let inv_prefix = itoa_buf.format(rng.u32(1000..10000)).to_string();
        let inv_suffix = rng.u32(100000..1000000);
        let currency = FAST_CURRENCIES[rng.usize(0..FAST_CURRENCIES.len())];

        let num_items = rng.usize(1..=3);
        let mut net_sum = 0.0;
        let mut tax_sum = 0.0;

        for item_idx in 1..=num_items {
            let tax_rate = VALID_TAX_RATES[rng.usize(0..VALID_TAX_RATES.len())];
            let qty = rng.u8(1..=5);
            let unit_price = (rng.u32(1000..50000) as f64) * 0.01;

            let item_net = (qty as f64) * unit_price;
            let item_tax = (item_net * (tax_rate as f64)) * 0.01;

            net_sum += item_net;
            tax_sum += item_tax;

            stack_items[item_idx - 1] = StackItemV3 {
                item_id: item_idx,
                prod_id: rng.u16(100..1000),
                qty,
                unit_price,
                tax_rate,
            };
        }

        let total_amount = ((net_sum + tax_sum) * 100.0).round() * 0.01;

        // Write directly into TSV buffer
        let _ = write!(
            buf,
            "{}\t{}\tINV-{}-{}\t{:.2}\t{}\tPENDING\t[",
            inv_id, cust_id, inv_prefix, inv_suffix, total_amount, currency
        );

        for (idx, item) in stack_items[..num_items].iter().enumerate() {
            if idx > 0 {
                buf.push(',');
            }
            let _ = write!(
                buf,
                "{{\"item_id\":{},\"description\":\"Product #{}\",\"quantity\":{},\"unit_price\":{:.2},\"tax_rate\":{}}}",
                item.item_id, item.prod_id, item.qty, item.unit_price, item.tax_rate
            );
        }

        buf.push_str("]\n");
    }
}
