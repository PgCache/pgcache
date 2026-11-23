//! Text-format parameter decoding (Bind format=0). Wire bytes are valid
//! UTF-8 by protocol guarantee; the OID picks the typed `LiteralValue`. A
//! type the binary decoder renders with a cast is rendered with the same
//! cast here, around the client's text: the declared type is part of the
//! query (PGC-660).

use postgres_types::{Kind, Type as PgType};
use rootcause::Report;

use super::binary::{cast_literal, float4_literal, float8_literal};
use super::text_array::text_array_to_literal;
use crate::oid::TypeOid;
use crate::query::ast::LiteralValue;
use crate::query::cast::bool_literal_parse;
use crate::query::transform::{AstTransformError, AstTransformResult};

/// How the text of a declared scalar type becomes a literal.
#[derive(Debug, Clone, Copy)]
pub(super) enum TextForm {
    Bool,
    Integer,
    Float4,
    Float8,
    /// The client's text under a cast to the type.
    Cast,
    /// An untyped string, as from the binary decoder: it takes its type from
    /// what it meets.
    Untyped,
}

impl TextForm {
    /// `None` for a type neither decoder has a form for.
    pub(super) fn of_type(ty: &PgType) -> Option<Self> {
        Some(match *ty {
            PgType::BOOL => Self::Bool,
            PgType::INT2 | PgType::INT4 | PgType::INT8 => Self::Integer,
            PgType::FLOAT4 => Self::Float4,
            PgType::FLOAT8 => Self::Float8,
            PgType::NUMERIC
            | PgType::DATE
            | PgType::TIME
            | PgType::TIMETZ
            | PgType::TIMESTAMP
            | PgType::TIMESTAMPTZ
            | PgType::INTERVAL
            | PgType::BYTEA
            | PgType::JSON
            | PgType::JSONB
            | PgType::INET
            | PgType::CIDR
            | PgType::MACADDR
            | PgType::MACADDR8 => Self::Cast,
            PgType::TEXT
            | PgType::VARCHAR
            | PgType::BPCHAR
            | PgType::NAME
            | PgType::CHAR
            | PgType::UNKNOWN
            | PgType::UUID => Self::Untyped,
            _ => return None,
        })
    }

    pub(super) fn literal(self, s: &str, ty: &PgType) -> AstTransformResult<LiteralValue> {
        match self {
            Self::Bool => bool_literal_parse(s)
                .map(LiteralValue::Boolean)
                .ok_or_else(|| {
                    Report::from(AstTransformError::InvalidParameterValue {
                        message: format!("invalid boolean '{s}'"),
                    })
                }),
            Self::Integer => {
                let value = s.parse::<i64>().map_err(|e| {
                    Report::from(AstTransformError::InvalidParameterValue {
                        message: format!("invalid integer '{s}': {e}"),
                    })
                })?;
                Ok(LiteralValue::Integer(value))
            }
            Self::Float4 => {
                let value = s.parse::<f32>().map_err(|e| float_invalid(s, e))?;
                float_range_check(s, f64::from(value))?;
                Ok(float4_literal(value))
            }
            Self::Float8 => {
                let value = s.parse::<f64>().map_err(|e| float_invalid(s, e))?;
                float_range_check(s, value)?;
                Ok(float8_literal(value))
            }
            Self::Cast => Ok(cast_literal(s, ty)),
            Self::Untyped => Ok(LiteralValue::String(s.into())),
        }
    }
}

pub(super) fn text_parameter_to_literal(
    bytes: &[u8],
    oid: TypeOid,
) -> AstTransformResult<LiteralValue> {
    let s = std::str::from_utf8(bytes).map_err(|_| Report::from(AstTransformError::InvalidUtf8))?;

    // Anything undeclared, or of a type with no form, is an untyped string.
    let untyped = || Ok(LiteralValue::String(s.into()));
    let Some(ty) = oid.pg_type() else {
        return untyped();
    };
    if let Kind::Array(element) = ty.kind() {
        return text_array_to_literal(s, element);
    }
    TextForm::of_type(&ty).map_or_else(untyped, |form| form.literal(s, &ty))
}

fn float_invalid(text: &str, error: impl std::fmt::Display) -> Report<AstTransformError> {
    Report::from(AstTransformError::InvalidParameterValue {
        message: format!("invalid float '{text}': {error}"),
    })
}

/// Origin rejects float text its type cannot hold, where the parse here
/// rounds to an infinity the text does not name or to zero from nonzero
/// digits.
fn float_range_check(text: &str, value: f64) -> AstTransformResult<()> {
    let unsigned = text.trim_start_matches(['+', '-']);
    let named_infinity =
        unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity");
    let mantissa = unsigned.split(['e', 'E']).next().unwrap_or(unsigned);
    let nonzero_digits = mantissa.bytes().any(|b| matches!(b, b'1'..=b'9'));
    if (value.is_infinite() && !named_infinity) || (value == 0.0 && nonzero_digits) {
        return Err(float_invalid(text, "out of range for the type"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::wildcard_enum_match_arm)]

    use bytes::Bytes;
    use postgres_types::Type as PgType;

    use crate::cache::{QueryParameter, QueryParameters};
    use crate::oid::TypeOid;
    use crate::query::ast::rope::QueryTree;
    use crate::query::ast::{LiteralValue, query_tree_parse};
    use crate::query::transform::parameters::parameter_to_literal;
    use crate::query::transform::query_tree_parameters_replace;
    use crate::query::transform::{AstTransformError, AstTransformResult};

    fn parse_select_node(sql: &str) -> QueryTree {
        query_tree_parse(sql).expect("parse")
    }

    /// Bind `params` into `query` in place.
    fn query_parameters_replace_in_place(
        query: &mut QueryTree,
        params: &QueryParameters,
    ) -> AstTransformResult<()> {
        *query = query_tree_parameters_replace(query, params)?;
        Ok(())
    }

    fn typed_text_params(values: Vec<(Option<&[u8]>, PgType)>) -> QueryParameters {
        let len = values.len();
        let (values, oids): (Vec<_>, Vec<_>) = values
            .into_iter()
            .map(|(v, t)| (v.map(Bytes::copy_from_slice), TypeOid::from_type(&t)))
            .unzip();
        QueryParameters {
            values,
            formats: vec![0; len],
            oids,
        }
    }

    #[test]
    fn test_text_parameter_integer() {
        let mut node = parse_select_node("SELECT id FROM users WHERE id = $1");
        let params = typed_text_params(vec![(Some(b"42"), PgType::INT4)]);
        query_parameters_replace_in_place(&mut node, &params).expect("to replace parameters");

        let buf = node.sql();
        assert_eq!(buf, "SELECT id FROM users WHERE id = 42");
    }

    #[test]
    fn test_text_parameter_boolean() {
        let mut node = parse_select_node("SELECT id FROM users WHERE active = $1");
        let params = typed_text_params(vec![(Some(b"t"), PgType::BOOL)]);
        query_parameters_replace_in_place(&mut node, &params).expect("to replace parameters");

        let buf = node.sql();
        assert_eq!(buf, "SELECT id FROM users WHERE active = true");
    }

    #[test]
    fn test_text_parameter_float() {
        let mut node = parse_select_node("SELECT id FROM users WHERE score > $1");
        let params = typed_text_params(vec![(Some(b"3.14"), PgType::FLOAT8)]);
        query_parameters_replace_in_place(&mut node, &params).expect("to replace parameters");

        let buf = node.sql();
        assert_eq!(buf, "SELECT id FROM users WHERE score > '3.14'::float8");
    }

    /// A text float parameter is read at its declared width and spelled
    /// canonically; one its type cannot hold is invalid, as at origin.
    #[test]
    fn test_text_parameter_float_keeps_its_type() {
        let literal = |text: &'static [u8], ty: PgType| {
            parameter_to_literal(&QueryParameter {
                value: Some(Bytes::from_static(text)),
                format: 0,
                oid: TypeOid::from_type(&ty),
            })
            .map_err(|e| e.into_current_context())
        };
        let cast = |text: &str, ty: &str| LiteralValue::StringWithCast(text.into(), ty.into());
        #[rustfmt::skip]
        let cases = [
            (&b"0.10"[..],     PgType::FLOAT4, cast("0.1", "float4")),
            (&b"2.0"[..],      PgType::FLOAT8, cast("2", "float8")),
            (&b"1e3"[..],      PgType::FLOAT8, cast("1000", "float8")),
            (&b"NaN"[..],      PgType::FLOAT8, cast("NaN", "float8")),
            (&b"-infinity"[..], PgType::FLOAT4, cast("-Infinity", "float4")),
        ];
        for (text, ty, expected) in cases {
            assert_eq!(
                literal(text, ty).ok(),
                Some(expected),
                "{:?}",
                std::str::from_utf8(text)
            );
        }
        for (text, ty) in [
            (&b"1e39"[..], PgType::FLOAT4),
            (&b"1e400"[..], PgType::FLOAT8),
            (&b"1e-400"[..], PgType::FLOAT8),
            (&b"abc"[..], PgType::FLOAT8),
        ] {
            assert!(
                matches!(
                    literal(text, ty),
                    Err(AstTransformError::InvalidParameterValue { .. })
                ),
                "{:?}",
                std::str::from_utf8(text)
            );
        }
    }

    fn text_literal(text: &'static [u8], ty: &PgType) -> AstTransformResult<LiteralValue> {
        parameter_to_literal(&QueryParameter {
            value: Some(Bytes::from_static(text)),
            format: 0,
            oid: TypeOid::from_type(ty),
        })
    }

    /// A `bool` is read as the boolean input reads it; text it rejects is
    /// invalid, never `false` (PGC-660).
    #[test]
    fn test_text_parameter_boolean_follows_boolean_input() {
        for (text, expected) in [
            (&b"t"[..], true),
            (&b"yes"[..], true),
            (&b"True"[..], true),
            (&b"on"[..], true),
            (&b"f"[..], false),
            (&b"No"[..], false),
            (&b"0"[..], false),
        ] {
            assert_eq!(
                text_literal(text, &PgType::BOOL).ok(),
                Some(LiteralValue::Boolean(expected)),
                "{:?}",
                std::str::from_utf8(text)
            );
        }
        assert!(matches!(
            text_literal(b"maybe", &PgType::BOOL).map_err(|e| e.into_current_context()),
            Err(AstTransformError::InvalidParameterValue { .. })
        ));
    }

    /// A type the binary decoder renders with a cast carries the same cast
    /// in text format, around the client's own text; the text family and
    /// `uuid` stay untyped in both (PGC-660).
    #[test]
    fn test_text_parameter_keeps_declared_type() {
        let cast = |text: &str, ty: &str| LiteralValue::StringWithCast(text.into(), ty.into());
        #[rustfmt::skip]
        let cases = [
            (&b"2.50"[..],                PgType::NUMERIC,     cast("2.50", "numeric")),
            (&b"2024-01-15"[..],          PgType::DATE,        cast("2024-01-15", "date")),
            (&b"2024-01-15 10:00:00"[..], PgType::TIMESTAMP,   cast("2024-01-15 10:00:00", "timestamp")),
            (&b"2024-01-15 10:00+02"[..], PgType::TIMESTAMPTZ, cast("2024-01-15 10:00+02", "timestamptz")),
            (&b"1 day"[..],               PgType::INTERVAL,    cast("1 day", "interval")),
            (&b"{\"a\":1}"[..],           PgType::JSONB,       cast("{\"a\":1}", "jsonb")),
            (&b"10.0.0.1"[..],            PgType::INET,        cast("10.0.0.1", "inet")),
            (&b"abc"[..],                 PgType::TEXT,        LiteralValue::String("abc".into())),
            (&b"abc"[..],                 PgType::VARCHAR,     LiteralValue::String("abc".into())),
        ];
        for (text, ty, expected) in cases {
            assert_eq!(text_literal(text, &ty).ok(), Some(expected), "{ty:?}");
        }

        // The two formats agree on the type for the same value.
        let binary = |bytes: &[u8], ty: &PgType| {
            parameter_to_literal(&QueryParameter {
                value: Some(Bytes::copy_from_slice(bytes)),
                format: 1,
                oid: TypeOid::from_type(ty),
            })
            .ok()
        };
        assert_eq!(
            binary(&0_i32.to_be_bytes(), &PgType::DATE),
            text_literal(b"2000-01-01", &PgType::DATE).ok()
        );
        assert_eq!(
            binary(b"{}", &PgType::JSON),
            text_literal(b"{}", &PgType::JSON).ok()
        );

        let mut node = parse_select_node("SELECT id FROM users WHERE id / $1 > 0");
        let params = typed_text_params(vec![(Some(b"2"), PgType::NUMERIC)]);
        query_parameters_replace_in_place(&mut node, &params).expect("to replace parameters");
        assert_eq!(
            node.sql(),
            "SELECT id FROM users WHERE (id / '2'::numeric) > 0"
        );
    }

    #[test]
    fn test_text_parameter_invalid_integer() {
        let param = QueryParameter {
            value: Some(Bytes::from_static(b"not_a_number")),
            format: 0,
            oid: TypeOid::from_type(&PgType::INT4),
        };

        let result = parameter_to_literal(&param).map_err(|e| e.into_current_context());
        assert!(matches!(
            result,
            Err(AstTransformError::InvalidParameterValue { .. })
        ));
    }

    #[test]
    fn test_text_parameter_uuid() {
        let mut node = parse_select_node("SELECT id FROM users WHERE uuid = $1");
        let params = typed_text_params(vec![(
            Some(b"550e8400-e29b-41d4-a716-446655440000"),
            PgType::UUID,
        )]);
        query_parameters_replace_in_place(&mut node, &params).expect("to replace parameters");

        let buf = node.sql();
        assert_eq!(
            buf,
            "SELECT id FROM users WHERE uuid = '550e8400-e29b-41d4-a716-446655440000'"
        );
    }
}
