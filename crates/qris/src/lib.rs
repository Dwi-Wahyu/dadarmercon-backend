pub mod converter;
pub mod crc16;
pub mod parser;
pub mod validator;

pub use converter::{convert_qris_static_to_dynamic, QrisError, QrisFee};
pub use crc16::calculate_crc16;
pub use parser::{build_tlv_string, parse_tlv, Tlv};
pub use validator::validate_qris;

#[cfg(test)]
mod tests {
    use super::*;

    fn make_sample_static_qris() -> String {
        let body = "00020101021126570011ID.DANA.WWW011893600915300000000102090000000010303UMI5204581253033605802ID5918Kantin DadarMercon6015Jakarta Selatan6304";
        let crc = calculate_crc16(body);
        format!("{body}{crc}")
    }

    #[test]
    fn converts_static_to_dynamic_and_validates() {
        let static_qris = make_sample_static_qris();
        assert!(validate_qris(&static_qris).is_ok());

        let dynamic_qris = convert_qris_static_to_dynamic(&static_qris, 25000, None).unwrap();
        assert!(validate_qris(&dynamic_qris).is_ok());
        assert!(dynamic_qris.contains("010212"));
        assert!(dynamic_qris.contains("540525000"));
    }
}
