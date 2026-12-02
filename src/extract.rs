//! Which fields of a reference document become FTDC metrics.
//!
//! The compressor walks the document in field order and appends a `u64`
//! for each value whose BSON type it knows how to store:
//!
//! * `double`, `int32`, `int64`, `decimal128`, `bool`, `datetime` — one
//!   `u64` each
//! * `timestamp` — two `u64`s, seconds then increment
//! * subdocuments — walked, in the order of their fields
//! * arrays — walked element by element. The index is the key, so an
//!   element's path is `parent.key.<index>.field`
//!
//! Strings, ObjectIds, binary, null, regex, JavaScript, symbol, undefined,
//! MinKey, MaxKey, and DBPointer are skipped. Two ObjectIds show up in real
//! `serverStatus` output and are the usual reason a hand-rolled walk is
//! longer than the chunk header: `repl.topologyVersion.processId` on every
//! sample, and `repl.electionId` after an election. The header's
//! `metric_count` is the length of the server's walk. Deltas are positional,
//! so a longer walk applies every later delta to the wrong series.
//!
//! Decimal128 is the 16 little-endian IEEE 754-2008 BID bytes. The
//! compressor calls `BSONElement::numberLong()`, which truncates toward
//! zero and saturates at the int64 limits. NaN becomes 0. Infinity becomes
//! `i64::MAX` or `i64::MIN` by sign. The int64 bit pattern is the metric.
//! A negative value is therefore a large unsigned number, which is what a
//! later wrapping delta expects. See [`decimal128_to_metric`].
//!
//! A double is squeezed into an int64 before that same bit cast. NaN
//! becomes 0. A value greater than or equal to 2^63, including +Infinity,
//! becomes `i64::MAX`. A value less than -2^63, including -Infinity,
//! becomes `i64::MIN`. Every other value is truncated toward zero. See
//! [`double_to_metric`].
//!
//! The path of a field is its own name at the root, and `parent.key` under
//! a document or an array element. Array elements use the decimal index as
//! the key (`members.0.health`). A timestamp's two metrics are `field_time`
//! and `field_increment`, seconds then increment.
//!
//! Each metric also keeps the rule that produced it ([`MetricKind`]). The
//! stored sample is still the `u64` bit pattern. The kind is how a caller
//! tells a counter, a truncated double, a boolean, and a timestamp apart.

use crate::errors::FileDecoderError;
use bson::{Bson, Document};

/// Which compressor rule produced a metric's `u64` bits.
///
/// int32 and int64 share [`MetricKind::Int`]: both are `numberLong`'s bit
/// pattern. Decimal128 is separate. It also ends as `numberLong`, but the
/// conversion is the decimal truncation, not the double arm and not an
/// integer load. A timestamp is two columns, seconds then increment, and
/// the two kinds stay in that order.
///
/// [`MetricKind::Number`] never comes from one reference document. It is
/// the kind of a column whose chunks disagree about which numeric type
/// the field is. The server's schema check lets any numeric type follow
/// any other without starting a new chunk, so one field can be an int in
/// one chunk's reference and a double in the next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    Double,
    Int,
    Decimal,
    /// More than one of `Double`, `Int`, and `Decimal`, across chunks.
    Number,
    Bool,
    Date,
    TimestampSeconds,
    TimestampIncrement,
}

impl MetricKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Double => "double",
            Self::Int => "int",
            Self::Decimal => "decimal",
            Self::Number => "number",
            Self::Bool => "bool",
            Self::Date => "date",
            Self::TimestampSeconds => "timestampSeconds",
            Self::TimestampIncrement => "timestampIncrement",
        }
    }

    /// A kind the server's schema check treats as numeric. Any numeric
    /// type may follow any other in the same field.
    pub fn is_numeric(self) -> bool {
        matches!(
            self,
            Self::Double | Self::Int | Self::Decimal | Self::Number
        )
    }
}

/// One decoded metric: the compressor's kind, and one sample per row.
///
/// `values` are the `u64` bit patterns. A missing sample is `None`. `kind`
/// is taken from the chunk that introduced the name. A later chunk that
/// gives the same name a different numeric kind turns the column into
/// [`MetricKind::Number`]. Any other change keeps the first kind, and a
/// warning is logged: the server closes the chunk on that schema change,
/// so the file is valid, but one kind cannot describe the whole column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricColumn {
    pub kind: MetricKind,
    pub values: Vec<Option<u64>>,
}

#[derive(Debug)]
pub(crate) struct MetricData {
    pub(crate) name: String,
    pub(crate) initial: u64,
    pub(crate) kind: MetricKind,
    /// Reconstructed samples for one chunk.
    ///
    /// Index 0 is the value taken from the reference document. Each later
    /// index is that value plus the deltas that follow it. The length is
    /// `sample_count + 1`, not `sample_count`: the header counts deltas,
    /// and the reference document is itself a sample. `None` means the
    /// caller rejected the name; the deltas were still consumed.
    pub(crate) data: Option<Vec<u64>>,
}

pub(crate) fn push_metric(name: &str, initial: u64, kind: MetricKind, out: &mut Vec<MetricData>) {
    out.push(MetricData {
        name: name.to_string(),
        initial,
        kind,
        data: None,
    });
}

/// Convert a Decimal128 the way `BSONElement::numberLong()` does.
///
/// The compressor does not have a special case for decimal. It calls
/// `numberLong()`, and `Decimal128::toLong()` truncates toward zero and
/// saturates at the int64 limits. NaN becomes 0. The int64 bit pattern
/// is then stored as the uint64 metric.
///
/// The 16 bytes are IEEE 754-2008 binary integer decimal, stored by BSON
/// in the opposite byte order from the spec. `u128::from_le_bytes` puts
/// the sign in bit 127. Bits 1 through 4 of that spec order, all set,
/// mark a special: bit 5 set is NaN, otherwise Infinity. A finite value
/// whose combination field starts with `11` carries a 14-bit exponent
/// from bit 3 and a coefficient prefixed by `100`. Otherwise the exponent
/// starts at bit 1 and the coefficient prefix is `0`. The exponent bias
/// is 6176. The coefficient is at most 34 digits. The metric is
/// `coefficient * 10^exponent`, truncated toward zero.
pub(crate) fn decimal128_to_metric(value: &bson::Decimal128) -> u64 {
    decimal128_bits_to_i64(value.bytes()) as u64
}

/// `index` counts from the high bit of `bits`, which is spec bit 0.
fn decimal_bit(bits: u128, index: usize) -> bool {
    (bits >> (127 - index)) & 1 == 1
}

fn decimal_field(bits: u128, start: usize, len: usize) -> u128 {
    let shift = 128 - start - len;
    (bits >> shift) & ((1u128 << len) - 1)
}

fn decimal128_bits_to_i64(bytes: [u8; 16]) -> i64 {
    let bits = u128::from_le_bytes(bytes);
    let negative = decimal_bit(bits, 0);
    // Bits 1..=4 all set: NaN or Infinity. A finite coefficient never
    // uses that combination.
    if decimal_field(bits, 1, 4) == 0b1111 {
        if decimal_bit(bits, 5) {
            return 0;
        }
        return if negative { i64::MIN } else { i64::MAX };
    }

    let (exponent_at, prefix) = if decimal_field(bits, 1, 2) == 0b11 {
        (3, 0b100u128)
    } else {
        (1, 0u128)
    };
    let exponent = decimal_field(bits, exponent_at, 14) as i32 - 6176;
    let suffix_at = exponent_at + 14;
    let suffix_len = 128 - suffix_at;
    let suffix = decimal_field(bits, suffix_at, suffix_len);
    let mut coefficient = (prefix << suffix_len) | suffix;
    // 34 digits is the format maximum. A wider coefficient is not a
    // number; the parser treats it as zero rather than saturating.
    const MAX_COEFFICIENT: u128 = 9_999_999_999_999_999_999_999_999_999_999_999;
    if coefficient > MAX_COEFFICIENT {
        coefficient = 0;
    }
    scale_decimal(coefficient, exponent, negative)
}

/// `coefficient * 10^exponent`, truncated toward zero, saturated at the
/// int64 limits. A negative zero stays zero.
fn scale_decimal(mut magnitude: u128, exponent: i32, negative: bool) -> i64 {
    if magnitude == 0 {
        return 0;
    }
    if exponent >= 0 {
        for _ in 0..exponent {
            if magnitude > (i64::MAX as u128) / 10 {
                return if negative { i64::MIN } else { i64::MAX };
            }
            magnitude *= 10;
        }
    } else {
        for _ in 0..(-exponent) {
            magnitude /= 10;
            if magnitude == 0 {
                return 0;
            }
        }
    }
    if magnitude > i64::MAX as u128 {
        return if negative { i64::MIN } else { i64::MAX };
    }
    let magnitude = magnitude as u64;
    if !negative {
        magnitude as i64
    } else if magnitude > i64::MAX as u64 {
        i64::MIN
    } else {
        -(magnitude as i64)
    }
}

/// The `Display` round-trip this decoder used to apply to Decimal128.
///
/// Kept so a test can check the bit walk against the strings `"42.9"`,
/// `"1.05E+3"`, `"NaN"`, and `"Infinity"`. The decoder does not call it.
#[cfg(test)]
pub(crate) fn decimal_text_to_i64(text: &str) -> i64 {
    match text {
        "NaN" | "nan" | "NAN" => return 0,
        "Infinity" | "+Infinity" => return i64::MAX,
        "-Infinity" => return i64::MIN,
        _ => {}
    }

    let negative = text.starts_with('-');
    let body = text.trim_start_matches(['+', '-']);
    let (coeff, exponent) = match body.split_once(['e', 'E']) {
        Some((coeff, exp)) => match exp.parse::<i32>() {
            Ok(exp) => (coeff, exp),
            Err(_) => return 0,
        },
        None => (body, 0),
    };
    let (int_digits, frac_digits) = match coeff.split_once('.') {
        Some((int_digits, frac_digits)) => (int_digits, frac_digits),
        None => (coeff, ""),
    };
    if int_digits.is_empty()
        || !int_digits.bytes().all(|b| b.is_ascii_digit())
        || !frac_digits.bytes().all(|b| b.is_ascii_digit())
    {
        return 0;
    }

    let digits = format!("{int_digits}{frac_digits}");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return 0;
    }

    // scale is the power of ten that turns the digit string into the
    // integer part. A negative scale means "drop digits", which is the
    // truncation toward zero.
    let scale = exponent - frac_digits.len() as i32;
    let mut magnitude = digits.to_string();
    if scale >= 0 {
        magnitude.extend(std::iter::repeat('0').take(scale as usize));
    } else {
        let drop = (-scale) as usize;
        if drop >= magnitude.len() {
            return 0;
        }
        magnitude.truncate(magnitude.len() - drop);
    }

    let parsed = match magnitude.parse::<u64>() {
        Ok(value) => value,
        // More digits than a u64. The int64 range is smaller still.
        Err(_) => return if negative { i64::MIN } else { i64::MAX },
    };
    if !negative {
        if parsed > i64::MAX as u64 {
            i64::MAX
        } else {
            parsed as i64
        }
    } else if parsed > i64::MAX as u64 {
        i64::MIN
    } else {
        -(parsed as i64)
    }
}

/// Join `key` onto `parent` the way the reference walk names a metric.
///
/// An empty parent means this field is at the root, so the name is `key`
/// itself. A leading dot used to be prefixed here and stripped again when
/// the column was published. `name.remove(0)` also deletes the first
/// character of a name that did not have that dot.
fn metric_path(parent: &str, key: &str) -> String {
    if parent.is_empty() {
        key.to_string()
    } else {
        format!("{parent}.{key}")
    }
}

/// Reduce a double the way `FTDCBSONUtil::extractMetricsFromDocument` does.
///
/// The server's comment on this conversion is the rule. Doubles that fall
/// outside int64 become:
///
/// * NaN → 0
/// * +Infinity, and any value `>= 2^63`, → `i64::MAX`
/// * -Infinity, and any value `< -2^63`, → `i64::MIN`
///
/// `2^63` is `BSONElement::kLongLongMaxPlusOneAsDouble`. The comparison in
/// the server is `!(value < kLongLongMaxPlusOneAsDouble)`, after NaN has
/// already been handled. `i64::MAX as f64` is that same `2^63`, because
/// `2^63 - 1` is not representable and rounds up.
///
/// Every remaining value is truncated toward zero (`static_cast<long long>`).
/// The int64 bit pattern is what gets stored in the `uint64_t` metric vector.
/// Casting the double straight to `u64` turns a negative into 0 and a value
/// past `2^63` into `u64::MAX` or the raw magnitude. Deltas were computed
/// from the int64 bits, so that reference is the wrong base.
pub(crate) fn double_to_metric(value: f64) -> u64 {
    if value.is_nan() {
        return 0;
    }
    let reduced = if !(value < i64::MAX as f64) {
        i64::MAX
    } else if value < i64::MIN as f64 {
        i64::MIN
    } else {
        value as i64
    };
    reduced as u64
}

/// Walk `root` in field order and append one [`MetricData`] per metric.
pub(crate) fn extract_metric_data_from_doc(
    doc_name: &str,
    root: Document,
    metric_data: &mut Vec<MetricData>,
) {
    for (key, value) in root {
        let path = metric_path(doc_name, &key);
        walk_value(&path, value, metric_data);
    }
}

/// One BSON value in the reference walk.
///
/// A document walks its fields. An array walks its elements with the
/// decimal index as the key (`members.0`, `members.1`). The element is
/// the value itself: a scalar is a metric, a document is walked, and a
/// nested array continues. Wrapping the element in a one-field document
/// built the same path and allocated a document per element to do it.
fn walk_value(path: &str, value: Bson, metric_data: &mut Vec<MetricData>) {
    match value {
        Bson::Double(v) => push_metric(path, double_to_metric(v), MetricKind::Double, metric_data),
        Bson::Int32(v) => push_metric(path, v as u64, MetricKind::Int, metric_data),
        Bson::Int64(v) => push_metric(path, v as u64, MetricKind::Int, metric_data),
        Bson::Decimal128(v) => {
            // `BSONElement::numberLong()` for NumberDecimal, which is
            // what the compressor calls. One uint64, not a sentinel.
            // The sentinel 999999999 used to be the base every delta
            // in this column was added to.
            push_metric(
                path,
                decimal128_to_metric(&v),
                MetricKind::Decimal,
                metric_data,
            );
        }
        Bson::Boolean(v) => push_metric(path, u64::from(v), MetricKind::Bool, metric_data),
        Bson::DateTime(v) => {
            push_metric(
                path,
                v.timestamp_millis() as u64,
                MetricKind::Date,
                metric_data,
            );
        }
        Bson::Timestamp(v) => {
            // Two metrics, seconds then increment. The names gain a
            // suffix so the two columns can be told apart; the order
            // is the order the compressor pushes them.
            push_metric(
                &format!("{path}_time"),
                u64::from(v.time),
                MetricKind::TimestampSeconds,
                metric_data,
            );
            push_metric(
                &format!("{path}_increment"),
                u64::from(v.increment),
                MetricKind::TimestampIncrement,
                metric_data,
            );
        }
        Bson::Document(sub_doc) => extract_metric_data_from_doc(path, sub_doc, metric_data),
        Bson::Array(items) => {
            for (index, item) in items.into_iter().enumerate() {
                let child = metric_path(path, &index.to_string());
                walk_value(&child, item, metric_data);
            }
        }
        // String, ObjectId, Null, Binary, Regex, JavaScript, Symbol,
        // Undefined, MinKey, MaxKey, DBPointer. Not metrics.
        _ => {}
    }
}

/// Parse the reference document at the front of an inflated chunk and walk it.
///
/// The reference document is a BSON document, so its own first four bytes
/// are its length. Bytes after that document are the chunk header and the
/// deltas; `Document::from_reader` stops at the end of the document.
pub(crate) fn extract_metric_meta_data(buffer: &[u8]) -> Result<Vec<MetricData>, FileDecoderError> {
    let mut base = buffer;

    match Document::from_reader(&mut base) {
        Ok(bson_doc) => {
            let mut ret_metrics: Vec<MetricData> = vec![];
            extract_metric_data_from_doc("", bson_doc, &mut ret_metrics);
            Ok(ret_metrics)
        }
        Err(e) => Err(FileDecoderError::format(e.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{Binary, Decimal128, Regex, Timestamp, doc, spec::BinarySubtype};

    fn walk(document: Document) -> Vec<(String, u64, MetricKind)> {
        let mut out = Vec::new();
        extract_metric_data_from_doc("", document, &mut out);
        out.into_iter()
            .map(|metric| (metric.name, metric.initial, metric.kind))
            .collect()
    }

    fn decimal(text: &str) -> Decimal128 {
        text.parse().unwrap_or_else(|_| panic!("{text} parses"))
    }

    #[test]
    fn kind_names_are_stable() {
        let names: Vec<&str> = [
            MetricKind::Double,
            MetricKind::Int,
            MetricKind::Decimal,
            MetricKind::Number,
            MetricKind::Bool,
            MetricKind::Date,
            MetricKind::TimestampSeconds,
            MetricKind::TimestampIncrement,
        ]
        .into_iter()
        .map(MetricKind::as_str)
        .collect();
        assert_eq!(
            names,
            [
                "double",
                "int",
                "decimal",
                "number",
                "bool",
                "date",
                "timestampSeconds",
                "timestampIncrement"
            ]
        );
    }

    #[test]
    fn metric_path_joins_with_a_dot_only_below_the_root() {
        assert_eq!(metric_path("", "a"), "a");
        assert_eq!(metric_path("a", "b"), "a.b");
        assert_eq!(metric_path("a.b", "0"), "a.b.0");
        // A root name starting with a dot keeps it.
        assert_eq!(metric_path("", ".x"), ".x");
    }

    #[test]
    fn non_numeric_types_are_skipped() {
        let document = doc! {
            "string": "s",
            "oid": bson::oid::ObjectId::from_bytes([1; 12]),
            "null": bson::Bson::Null,
            "binary": Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2] },
            "regex": Regex { pattern: "a".try_into().unwrap(), options: "i".try_into().unwrap() },
            "js": bson::Bson::JavaScriptCode("x".into()),
            "symbol": bson::Bson::Symbol("y".into()),
            "undefined": bson::Bson::Undefined,
            "min": bson::Bson::MinKey,
            "max": bson::Bson::MaxKey,
            "empty_doc": {},
            "empty_array": [],
            "kept": 1i32,
        };
        assert_eq!(walk(document), [("kept".to_string(), 1, MetricKind::Int)]);
    }

    #[test]
    fn integers_keep_their_int64_bit_pattern() {
        let got = walk(doc! {
            "neg32": -1i32,
            "min32": i32::MIN,
            "neg64": -2i64,
            "max64": i64::MAX,
            "f": false,
            "t": true,
            "before_epoch": bson::DateTime::from_millis(-5),
        });
        assert_eq!(
            got,
            [
                ("neg32".to_string(), u64::MAX, MetricKind::Int),
                (
                    "min32".to_string(),
                    i64::from(i32::MIN) as u64,
                    MetricKind::Int
                ),
                ("neg64".to_string(), (-2i64) as u64, MetricKind::Int),
                ("max64".to_string(), i64::MAX as u64, MetricKind::Int),
                ("f".to_string(), 0, MetricKind::Bool),
                ("t".to_string(), 1, MetricKind::Bool),
                ("before_epoch".to_string(), (-5i64) as u64, MetricKind::Date),
            ]
        );
    }

    #[test]
    fn nested_arrays_and_documents_build_dotted_paths() {
        let got: Vec<String> = walk(doc! {
            "m": [[1i32, 2i32], [3i32]],
            "outer": { "inner": { "leaf": 1i32 }, "list": [{ "x": 1i32 }, "skip", 2i32] },
            "ts": [Timestamp { time: 1, increment: 2 }],
        })
        .into_iter()
        .map(|(name, _, _)| name)
        .collect();
        assert_eq!(
            got,
            [
                "m.0.0",
                "m.0.1",
                "m.1.0",
                "outer.inner.leaf",
                "outer.list.0.x",
                "outer.list.2",
                "ts.0_time",
                "ts.0_increment",
            ]
        );
    }

    #[test]
    fn timestamp_extremes_are_unsigned() {
        let got = walk(doc! { "ts": Timestamp { time: u32::MAX, increment: u32::MAX } });
        assert_eq!(got[0].1, u32::MAX as u64);
        assert_eq!(got[1].1, u32::MAX as u64);
    }

    #[test]
    fn decimal_bit_walk_matches_the_text_rule() {
        for text in [
            "0",
            "-0",
            "1",
            "-1",
            "9.99",
            "-9.99",
            "0.0001",
            "123456789.987654321",
            "1E+18",
            "9.223372036854775807E+18",
            "9223372036854775807",
            "9223372036854775808",
            "-9223372036854775808",
            "-9223372036854775809",
            "1E+6111",
            "-1E+6111",
            "1E-6176",
            "9999999999999999999999999999999999",
            "-9999999999999999999999999999999999E-20",
            "NaN",
            "Infinity",
            "-Infinity",
        ] {
            assert_eq!(
                decimal128_to_metric(&decimal(text)) as i64,
                decimal_text_to_i64(text),
                "{text}"
            );
        }
    }

    #[test]
    fn decimal_saturates_and_truncates_toward_zero() {
        let metric = |text: &str| decimal128_to_metric(&decimal(text)) as i64;
        assert_eq!(metric("9.99"), 9);
        assert_eq!(metric("-9.99"), -9);
        assert_eq!(metric("-0.5"), 0);
        assert_eq!(metric("9223372036854775807"), i64::MAX);
        assert_eq!(metric("9223372036854775808"), i64::MAX);
        assert_eq!(metric("-9223372036854775808"), i64::MIN);
        assert_eq!(metric("-9223372036854775809"), i64::MIN);
        assert_eq!(metric("1E+6111"), i64::MAX);
        assert_eq!(metric("-1E+6111"), i64::MIN);
    }

    #[test]
    fn decimal_specials_from_raw_bits() {
        let from_high_byte = |high: u8| {
            let mut bytes = [0u8; 16];
            bytes[15] = high;
            decimal128_to_metric(&Decimal128::from_bytes(bytes)) as i64
        };
        assert_eq!(from_high_byte(0x7c), 0, "NaN");
        assert_eq!(from_high_byte(0xfc), 0, "negative NaN");
        assert_eq!(from_high_byte(0x7e), 0, "signalling NaN");
        assert_eq!(from_high_byte(0x78), i64::MAX, "+Infinity");
        assert_eq!(from_high_byte(0xf8), i64::MIN, "-Infinity");
    }

    #[test]
    fn non_canonical_coefficients_are_zero() {
        // Combination field `11`: the coefficient is at least 2^113,
        // which is past 10^34 - 1. The format says that is zero.
        let mut bytes = [0u8; 16];
        bytes[15] = 0x60;
        bytes[0] = 1;
        assert_eq!(decimal128_to_metric(&Decimal128::from_bytes(bytes)), 0);

        // Combination field `0x`, exponent 0, every coefficient bit set.
        let base = u128::from_le_bytes(decimal("0").bytes());
        let wide = base | ((1u128 << 113) - 1);
        assert_eq!(
            decimal128_to_metric(&Decimal128::from_bytes(wide.to_le_bytes())),
            0
        );
    }

    #[test]
    fn decimal_walk_uses_the_decimal_kind() {
        let got = walk(doc! { "d": decimal("-3.7") });
        assert_eq!(
            got,
            [("d".to_string(), (-3i64) as u64, MetricKind::Decimal)]
        );
    }

    #[test]
    fn text_helper_rejects_malformed_strings() {
        for text in ["", "abc", "1.2.3", "1E", "1Ex", ".5"] {
            assert_eq!(decimal_text_to_i64(text), 0, "{text}");
        }
    }

    #[test]
    fn meta_data_reads_only_the_reference_document() {
        let mut buffer = Vec::new();
        doc! { "a": 1i32, "b": 2i64 }
            .to_writer(&mut buffer)
            .unwrap();
        buffer.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef, 0, 0, 0, 0]);
        let metrics = extract_metric_meta_data(&buffer).unwrap();
        let names: Vec<&str> = metrics.iter().map(|metric| metric.name.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
        assert!(metrics.iter().all(|metric| metric.data.is_none()));
    }

    #[test]
    fn meta_data_of_garbage_is_a_format_error() {
        assert!(matches!(
            extract_metric_meta_data(&[1, 2, 3]),
            Err(FileDecoderError::Format(_))
        ));
        assert!(matches!(
            extract_metric_meta_data(&[]),
            Err(FileDecoderError::Format(_))
        ));
    }
}
