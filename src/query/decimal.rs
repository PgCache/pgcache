//! An exact decimal number, read from text as PostgreSQL's `numeric` input
//! reads it. A decimal literal's value, a `numeric` column's wire text and a
//! `::numeric` cast's input all go through [`Decimal::parse`], so one reader
//! decides what text is a number and which number it is.

use std::cmp::Ordering;

/// `numeric_in` rejects an exponent beyond half the `i32` range.
const EXPONENT_LIMIT: i32 = i32::MAX / 2;

/// An exact decimal: sign, digits with the point removed, and the exponent
/// such that value = digits × 10^exponent. Normalised (no leading or trailing
/// zeros in `digits`) so equal values compare equal.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Decimal {
    negative: bool,
    digits: Vec<u8>,
    exponent: i32,
}

impl Decimal {
    pub(crate) fn from_int(n: i128) -> Self {
        let digits = n
            .unsigned_abs()
            .to_string()
            .bytes()
            .map(|b| b - b'0')
            .collect();
        Self::normalised(n < 0, digits, 0)
    }

    /// The number `text` denotes: whitespace around, a sign, then either a
    /// decimal with an optional fraction and exponent or a `0x`/`0o`/`0b`
    /// integer, single underscores between digits. The rules that widened in
    /// PostgreSQL 16 are applied in their widest form. `None` for anything
    /// else, `NaN` and the infinities included.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let trimmed = text.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\x0b');
        let (negative, unsigned) = match trimmed.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed)),
        };
        if let Some((radix, digits)) = radix_prefix_split(unsigned) {
            let digits = radix_digits_parse(digits, radix)?;
            return Some(Self::normalised(negative, digits, 0));
        }
        let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, exponent_parse(exponent)?),
            None => (unsigned, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        if whole.is_empty() && fraction.is_empty() {
            return None;
        }
        let mut digits = Vec::with_capacity(mantissa.len());
        decimal_digits_push(whole, &mut digits)?;
        let whole_len = digits.len();
        decimal_digits_push(fraction, &mut digits)?;
        let fraction_len = i32::try_from(digits.len() - whole_len).ok()?;
        Some(Self::normalised(
            negative,
            digits,
            exponent.checked_sub(fraction_len)?,
        ))
    }

    /// Strip leading and trailing zeros so equal values compare equal; zero
    /// is unsigned with exponent 0.
    fn normalised(negative: bool, mut digits: Vec<u8>, mut exponent: i32) -> Self {
        while digits.last() == Some(&0) {
            digits.pop();
            exponent = exponent.saturating_add(1);
        }
        let leading = digits.iter().take_while(|d| **d == 0).count();
        digits.drain(..leading);
        if digits.is_empty() {
            return Self {
                negative: false,
                digits,
                exponent: 0,
            };
        }
        Self {
            negative,
            digits,
            exponent,
        }
    }

    /// The integer this is, when it is one that fits.
    pub(crate) fn to_integer(&self) -> Option<i128> {
        let exponent = u32::try_from(self.exponent).ok()?;
        let magnitude = self.digits.iter().try_fold(0_i128, |acc, digit| {
            acc.checked_mul(10)?.checked_add(i128::from(*digit))
        })?;
        let magnitude = magnitude.checked_mul(10_i128.checked_pow(exponent)?)?;
        Some(if self.negative { -magnitude } else { magnitude })
    }

    /// -1, 0 or 1: the order of signs, zero between.
    fn sign(&self) -> i8 {
        match (self.digits.is_empty(), self.negative) {
            (true, _) => 0,
            (false, true) => -1,
            (false, false) => 1,
        }
    }

    /// The value in exponent notation, which the float parsers round once.
    fn exponent_text(&self) -> String {
        let digits: String = self.digits.iter().map(|d| char::from(b'0' + d)).collect();
        format!(
            "{}{}e{}",
            if self.negative { "-" } else { "" },
            if digits.is_empty() { "0" } else { &digits },
            self.exponent
        )
    }

    /// The nearest `f64`: exact for what fits, approximate beyond (an index
    /// key may over-return; the precise comparison stays exact).
    pub(crate) fn to_f64(&self) -> f64 {
        self.exponent_text().parse().unwrap_or(0.0)
    }

    /// This value as a `float8`: the nearest `f64`. `None` where the
    /// conversion fails on origin, beyond the `f64` range or a nonzero value
    /// too small for one.
    pub(crate) fn to_float8(&self) -> Option<f64> {
        let nearest = self.to_f64();
        let underflowed = nearest == 0.0 && !self.digits.is_empty();
        (nearest.is_finite() && !underflowed).then_some(nearest)
    }

    /// This value as a `float4`: the nearest `f32`, rounded once from the
    /// decimal. `None` where [`Self::to_float8`] is, at the `f32` range.
    #[cfg(feature = "proxy")]
    pub(crate) fn to_float4(&self) -> Option<f32> {
        let nearest: f32 = self.exponent_text().parse().ok()?;
        let underflowed = nearest == 0.0 && !self.digits.is_empty();
        (nearest.is_finite() && !underflowed).then_some(nearest)
    }

    /// Whether no digit sits beyond `scale` fractional digits, so rounding
    /// to that scale keeps the value. A negative scale counts whole digits.
    #[cfg(feature = "proxy")]
    pub(crate) fn fits_scale(&self, scale: i32) -> bool {
        self.digits.is_empty() || self.exponent >= scale.saturating_neg()
    }

    /// Position of the most significant digit relative to the point.
    fn magnitude(&self) -> i64 {
        i64::try_from(self.digits.len()).unwrap_or(i64::MAX) + i64::from(self.exponent)
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        let by_sign = self.sign().cmp(&other.sign());
        if by_sign != Ordering::Equal {
            return by_sign;
        }
        let magnitude = self
            .magnitude()
            .cmp(&other.magnitude())
            .then_with(|| self.digits.cmp(&other.digits));
        if self.negative {
            magnitude.reverse()
        } else {
            magnitude
        }
    }
}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// The integer `text` spells, when it is written as one: digits or a
/// `0x`/`0o`/`0b` form, no point and no exponent. `2.0` and `2e0` are
/// decimals to the type of an expression, whatever their value.
pub(crate) fn integer_spelled(text: &str) -> Option<i128> {
    let unsigned = text.trim_start_matches(['-', '+']);
    if radix_prefix_split(unsigned).is_none() && unsigned.contains(['.', 'e', 'E']) {
        return None;
    }
    Decimal::parse(text)?.to_integer()
}

/// `(radix, digits)` of a `0x`/`0o`/`0b` integer, the prefix removed.
fn radix_prefix_split(unsigned: &str) -> Option<(u32, &str)> {
    let mut chars = unsigned.chars();
    if chars.next() != Some('0') {
        return None;
    }
    let radix = match chars.next()? {
        'x' | 'X' => 16,
        'o' | 'O' => 8,
        'b' | 'B' => 2,
        _ => return None,
    };
    Some((radix, chars.as_str()))
}

/// Each digit of `text` in `radix`, single underscores between digits
/// skipped. `None` when there is no digit, an underscore trails or doubles,
/// or a character is no digit.
fn digits_each(text: &str, radix: u32, mut digit_push: impl FnMut(u32)) -> Option<()> {
    if text.is_empty() || text.ends_with('_') {
        return None;
    }
    let mut previous_underscore = false;
    for c in text.chars() {
        if c == '_' {
            if previous_underscore {
                return None;
            }
            previous_underscore = true;
            continue;
        }
        previous_underscore = false;
        digit_push(c.to_digit(radix)?);
    }
    Some(())
}

/// Append the decimal digits of one side of the point, which may be empty.
/// An underscore must sit between two digits.
fn decimal_digits_push(part: &str, digits: &mut Vec<u8>) -> Option<()> {
    if part.is_empty() {
        return Some(());
    }
    if part.starts_with('_') {
        return None;
    }
    digits_each(part, 10, |digit| {
        digits.push(u8::try_from(digit).unwrap_or(0));
    })
}

/// The decimal digits, most significant first, of an integer written in
/// `radix`. The prefix may be followed by one underscore.
fn radix_digits_parse(text: &str, radix: u32) -> Option<Vec<u8>> {
    let text = text.strip_prefix('_').unwrap_or(text);
    if text.starts_with('_') {
        return None;
    }
    // Least significant first while accumulating.
    let mut decimal: Vec<u8> = Vec::new();
    digits_each(text, radix, |digit| {
        let mut carry = digit;
        for slot in &mut decimal {
            let value = u32::from(*slot) * radix + carry;
            *slot = u8::try_from(value % 10).unwrap_or(0);
            carry = value / 10;
        }
        while carry > 0 {
            decimal.push(u8::try_from(carry % 10).unwrap_or(0));
            carry /= 10;
        }
    })?;
    decimal.reverse();
    Some(decimal)
}

/// A signed exponent within the range `numeric_in` accepts.
fn exponent_parse(text: &str) -> Option<i32> {
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    if unsigned.starts_with('_') {
        return None;
    }
    let mut magnitude: i32 = 0;
    digits_each(unsigned, 10, |digit| {
        magnitude = magnitude
            .saturating_mul(10)
            .saturating_add(i32::try_from(digit).unwrap_or(i32::MAX));
    })?;
    if magnitude > EXPONENT_LIMIT {
        return None;
    }
    Some(if negative { -magnitude } else { magnitude })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> Decimal {
        Decimal::parse(text).unwrap_or_else(|| panic!("{text} parses"))
    }

    #[test]
    fn test_parse_spellings_of_one_value_are_equal() {
        for (a, b) in [
            ("10.50", "10.5"),
            ("1e3", "1000"),
            ("1.5E-3", "0.0015"),
            (".5", "0.5"),
            ("5.", "5"),
            (" 7 ", "+7"),
            ("-0", "0"),
            ("1_000.000_5", "1000.0005"),
            ("1e1_0", "10000000000"),
            ("0x1F", "31"),
            ("-0o17", "-15"),
            ("0b_101", "5"),
            (
                "0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF",
                "87112285931760246646623899502532662132735",
            ),
        ] {
            assert_eq!(decimal(a), decimal(b), "{a} = {b}");
        }
    }

    #[test]
    fn test_parse_rejects_what_numeric_input_rejects() {
        for text in [
            "",
            ".",
            "-",
            "abc",
            "1.2.3",
            "1e",
            "e5",
            "1,5",
            "1.5 x",
            "--5",
            "_1",
            "1_",
            "1__0",
            "1._5",
            "1e_5",
            "0x",
            "0xG",
            "0x1.5",
            "NaN",
            "Infinity",
            "1e9999999999",
        ] {
            assert_eq!(Decimal::parse(text), None, "{text}");
        }
    }

    #[test]
    fn test_order_is_by_value() {
        let ascending = [
            "-1e30",
            "-10.5",
            "-0.001",
            "0",
            "0.10000000000000000001",
            "0.2",
            "9",
            "10",
            "12345678901234567890",
            "1e400",
        ];
        for pair in ascending.windows(2) {
            let [low, high] = pair else { continue };
            assert!(decimal(low) < decimal(high), "{low} < {high}");
        }
        assert_ne!(decimal("0.10000000000000000001"), decimal("0.1"));
    }

    #[test]
    fn test_integer_conversions() {
        assert_eq!(decimal("7.0").to_integer(), Some(7));
        assert_eq!(decimal("-1e3").to_integer(), Some(-1000));
        assert_eq!(decimal("7.5").to_integer(), None);
        assert_eq!(Decimal::from_int(-1200), decimal("-1200"));
        assert_eq!(Decimal::from_int(0), decimal("0"));
    }

    #[test]
    fn test_integer_spelled() {
        assert_eq!(integer_spelled("3000000000"), Some(3_000_000_000));
        assert_eq!(
            integer_spelled("-9007199254740993"),
            Some(-9_007_199_254_740_993)
        );
        assert_eq!(integer_spelled("0xE"), Some(14));
        assert_eq!(integer_spelled("1_000"), Some(1000));
        for decimal in ["2.0", "2e0", "2.", ".5", "abc"] {
            assert_eq!(integer_spelled(decimal), None, "{decimal}");
        }
    }

    /// `float8` holds the nearest double; its value is what it prints.
    #[test]
    fn test_to_float8() {
        assert_eq!(decimal("0.10000000000000000001").to_float8(), Some(0.1));
        assert_eq!(
            decimal("12345678901234567890").to_float8(),
            Some(12_345_678_901_234_567_000.0)
        );
        assert_eq!(decimal("0").to_float8(), Some(0.0));
        assert_eq!(decimal("1e400").to_float8(), None);
        assert_eq!(decimal("1e-400").to_float8(), None);
    }

    /// `float4` holds the nearest single, rounded from the decimal and not
    /// from its double.
    #[cfg(feature = "proxy")]
    #[test]
    fn test_fits_scale() {
        assert!(decimal("19.99").fits_scale(2));
        assert!(decimal("19.990").fits_scale(2));
        assert!(!decimal("1.005").fits_scale(2));
        assert!(decimal("1200").fits_scale(-2));
        assert!(!decimal("1234").fits_scale(-2));
        assert!(decimal("0.000").fits_scale(-2));
        assert!(!decimal("0.5").fits_scale(0));
    }

    #[cfg(feature = "proxy")]
    #[test]
    fn test_to_float4() {
        assert_eq!(decimal("0.1").to_float4(), Some(0.1_f32));
        assert_eq!(decimal("16777217").to_float4(), Some(16_777_216.0));
        // The double nearest this value is exactly halfway between two
        // singles and would round to the even one below.
        assert_eq!(
            decimal("1.00000017881393432617187500001").to_float4(),
            Some(1.000_000_2_f32)
        );
        assert_eq!(decimal("0").to_float4(), Some(0.0));
        assert_eq!(decimal("1e39").to_float4(), None);
        assert_eq!(decimal("1e-50").to_float4(), None);
    }
}
