use crate::crc16::calculate_crc16;
use crate::parser::{build_tlv_string, parse_tlv, Tlv};
use crate::validator::validate_qris;
use thiserror::Error;

#[derive(Debug, Clone, Copy)]
pub enum QrisFee {
    Fixed(u64),
    Percentage(f64),
}

#[derive(Debug, Error)]
pub enum QrisError {
    #[error("QRIS tidak valid: {0}")]
    InvalidQris(String),
    #[error("Nominal transaksi harus positif")]
    InvalidAmount,
}

/// Convert static QRIS string into dynamic QRIS with Tag 54 (amount in Rupiah) and recalculated CRC16.
pub fn convert_qris_static_to_dynamic(
    qris_string: &str,
    amount_rupiah: u64,
    fee: Option<QrisFee>,
) -> Result<String, QrisError> {
    if amount_rupiah == 0 {
        return Err(QrisError::InvalidAmount);
    }

    if let Err(errs) = validate_qris(qris_string) {
        return Err(QrisError::InvalidQris(errs.join("; ")));
    }

    let elements = parse_tlv(qris_string).map_err(QrisError::InvalidQris)?;
    let mut result: Vec<Tlv> = Vec::with_capacity(elements.len() + 3);
    let mut amount_inserted = false;

    for el in elements {
        if matches!(el.tag.as_str(), "54" | "55" | "56" | "57" | "63") {
            continue;
        }
        if el.tag == "01" {
            result.push(Tlv::new("01", "12"));
            continue;
        }
        if el.tag == "58" && !amount_inserted {
            insert_amount_and_fee(&mut result, amount_rupiah, fee);
            amount_inserted = true;
        }
        result.push(el);
    }

    if !amount_inserted {
        insert_amount_and_fee(&mut result, amount_rupiah, fee);
    }

    let without_crc = build_tlv_string(&result);
    let crc_input = format!("{without_crc}6304");
    let crc = calculate_crc16(&crc_input);
    Ok(format!("{crc_input}{crc}"))
}

fn insert_amount_and_fee(result: &mut Vec<Tlv>, amount: u64, fee: Option<QrisFee>) {
    result.push(Tlv::new("54", amount.to_string()));
    if let Some(f) = fee {
        match f {
            QrisFee::Fixed(val) => {
                result.push(Tlv::new("55", "02"));
                result.push(Tlv::new("56", val.to_string()));
            }
            QrisFee::Percentage(pct) => {
                result.push(Tlv::new("55", "03"));
                result.push(Tlv::new("57", pct.to_string()));
            }
        }
    }
}
