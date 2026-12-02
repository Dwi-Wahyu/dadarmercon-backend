/// CRC16-CCITT (polynomial 0x1021, initial value 0xFFFF) per EMVCo / QRIS spec.
pub fn calculate_crc16(input: &str) -> String {
    let mut crc: u16 = 0xFFFF;
    for byte in input.as_bytes() {
        crc ^= (*byte as u16) << 8;
        for _ in 0..8 {
            if (crc & 0x8000) != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    format!("{:04X}", crc)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc16_matches_standard() {
        assert_eq!(calculate_crc16("123456789"), "29B1");
    }
}
