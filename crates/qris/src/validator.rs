use crate::crc16::calculate_crc16;
use crate::parser::parse_tlv;

const REQUIRED_TAGS: &[&str] = &["00", "01", "52", "53", "58", "59", "60", "63"];

pub fn validate_qris(qris: &str) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();

    if qris.len() < 20 {
        errors.push("String QRIS terlalu pendek.".to_string());
        return Err(errors);
    }

    if !qris.starts_with("000201") {
        errors.push("QRIS harus diawali dengan Payload Format Indicator 000201.".to_string());
    }

    // Verify CRC16 on last 4 chars (Tag 6304XXXX)
    if qris.len() >= 8 {
        let crc_marker_idx = qris.len() - 8;
        if &qris[crc_marker_idx..crc_marker_idx + 4] == "6304" {
            let payload = &qris[..crc_marker_idx + 4];
            let expected_crc = calculate_crc16(payload);
            let actual_crc = &qris[qris.len() - 4..];
            if !expected_crc.eq_ignore_ascii_case(actual_crc) {
                errors.push(format!(
                    "Checksum CRC16 tidak cocok: diharapkan {expected_crc}, ditemukan {actual_crc}."
                ));
            }
        } else {
            errors.push("Tag CRC16 (6304) tidak ditemukan di akhir string QRIS.".to_string());
        }
    }

    match parse_tlv(qris) {
        Ok(elements) => {
            for req in REQUIRED_TAGS {
                if !elements.iter().any(|e| e.tag == *req) {
                    errors.push(format!("Tag wajib {req} tidak ditemukan."));
                }
            }
            let has_merchant = elements.iter().any(|e| {
                e.tag.parse::<u32>()
                    .map(|n| (26..=51).contains(&n))
                    .unwrap_or(false)
            });
            if !has_merchant {
                errors.push("Data Merchant Account Information (Tag 26-51) tidak ditemukan.".to_string());
            }
        }
        Err(e) => errors.push(format!("Gagal mem-parse struktur TLV: {e}")),
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}
