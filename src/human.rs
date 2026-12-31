//! Numbers formatted for people, shared by the command line and `stats`.

/// Formats a count with comma thousands separators: `1234567` as `1,234,567`.
pub fn group_digits(number: u64) -> String {
    let digits = number.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

/// Formats a byte size with binary units; whole bytes below 1 KiB, one
/// decimal above. Takes a float because `stats` also reports a mean size.
pub fn format_bytes(bytes: f64) -> String {
    const UNITS: [&str; 4] = ["KiB", "MiB", "GiB", "TiB"];
    if bytes < 1024.0 {
        return format!("{bytes:.0} B");
    }
    let mut value = bytes / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digits_are_grouped_in_threes() {
        assert_eq!(group_digits(0), "0");
        assert_eq!(group_digits(999), "999");
        assert_eq!(group_digits(1_000), "1,000");
        assert_eq!(group_digits(1_204), "1,204");
        assert_eq!(group_digits(1_234_567), "1,234,567");
    }

    #[test]
    fn byte_sizes_use_binary_units_up_to_tebibytes() {
        const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
        assert_eq!(format_bytes(96.0), "96 B");
        assert_eq!(format_bytes(512.0), "512 B");
        assert_eq!(format_bytes(1229.0), "1.2 KiB");
        assert_eq!(format_bytes(1536.0), "1.5 KiB");
        assert_eq!(format_bytes(5.0 * 1024.0 * 1024.0), "5.0 MiB");
        assert_eq!(format_bytes(3.0 * GIB), "3.0 GiB");
        assert_eq!(format_bytes(1024.0 * GIB), "1.0 TiB");
        assert_eq!(format_bytes(2048.0 * 1024.0 * GIB), "2048.0 TiB");
    }
}
