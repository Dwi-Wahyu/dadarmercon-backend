#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tlv {
    pub tag: String,
    pub value: String,
    pub children: Option<Vec<Tlv>>,
}

impl Tlv {
    pub fn new(tag: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            tag: tag.into(),
            value: value.into(),
            children: None,
        }
    }
}

fn is_nested_tag(tag: &str) -> bool {
    if tag == "62" {
        return true;
    }
    if let Ok(num) = tag.parse::<u32>() {
        return (26..=51).contains(&num);
    }
    false
}

/// Parse EMVCo TLV string into structured elements.
pub fn parse_tlv(data: &str) -> Result<Vec<Tlv>, String> {
    let mut result = Vec::new();
    let bytes = data.as_bytes();
    let mut pos = 0;

    while pos < bytes.len() {
        if pos + 4 > bytes.len() {
            return Err(format!("Truncated TLV header at offset {pos}"));
        }
        let tag = std::str::from_utf8(&bytes[pos..pos + 2])
            .map_err(|_| "Invalid UTF-8 in tag".to_string())?
            .to_string();
        let len_str = std::str::from_utf8(&bytes[pos + 2..pos + 4])
            .map_err(|_| "Invalid UTF-8 in length".to_string())?;
        let len: usize = len_str
            .parse()
            .map_err(|_| format!("Invalid TLV length '{len_str}' for tag {tag}"))?;
        pos += 4;

        if pos + len > bytes.len() {
            return Err(format!(
                "TLV length {len} exceeds remaining data for tag {tag}"
            ));
        }
        let value = std::str::from_utf8(&bytes[pos..pos + len])
            .map_err(|_| "Invalid UTF-8 in value".to_string())?
            .to_string();
        pos += len;

        let children = if is_nested_tag(&tag) {
            parse_tlv(&value).ok()
        } else {
            None
        };

        result.push(Tlv {
            tag,
            value,
            children,
        });
    }

    Ok(result)
}

/// Reconstruct TLV string from elements.
pub fn build_tlv_string(elements: &[Tlv]) -> String {
    elements
        .iter()
        .map(|el| {
            let value = match &el.children {
                Some(children) => build_tlv_string(children),
                None => el.value.clone(),
            };
            format!("{}{:02}{}", el.tag, value.len(), value)
        })
        .collect()
}
