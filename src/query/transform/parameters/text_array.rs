//! Text-format array parameters (Bind format=0 under a declared array type).
//! A plain one-dimensional array becomes the `LiteralValue::Array` the binary
//! decoder builds, so both formats give one cached query. Any other text
//! stays the client's, under the declared type (PGC-665).

use ecow::EcoString;
use postgres_types::{Kind, Type as PgType};

use super::binary::array_cast;
use super::text::TextForm;
use crate::query::ast::LiteralValue;
use crate::query::transform::AstTransformResult;

pub(super) fn text_array_to_literal(
    text: &str,
    element: &PgType,
) -> AstTransformResult<LiteralValue> {
    if *element.kind() == Kind::Pseudo {
        return Ok(LiteralValue::String(text.into()));
    }
    let cast = array_cast(element);
    let read = TextForm::of_type(element).and_then(|form| Some((form, array_elements_read(text)?)));
    let Some((form, elements)) = read else {
        return Ok(LiteralValue::StringWithCast(text.into(), cast));
    };
    let elements = elements
        .into_iter()
        .map(|value| match value {
            Some(value) => form.literal(&value, element),
            None => Ok(LiteralValue::Null),
        })
        .collect::<AstTransformResult<Vec<_>>>()?;
    Ok(LiteralValue::Array(elements, cast))
}

/// The elements of a plain one-dimensional array text, `None` for a NULL
/// one. No answer for text left to the server's reader: a dimension prefix,
/// nested braces, or a bare element with an escape, a quote or no characters.
fn array_elements_read(text: &str) -> Option<Vec<Option<EcoString>>> {
    let inner = text
        .trim_matches(array_space)
        .strip_prefix('{')?
        .strip_suffix('}')?;
    let mut rest = inner.trim_start_matches(array_space);
    let mut elements = Vec::new();
    if rest.is_empty() {
        return Some(elements);
    }
    loop {
        let (element, after) = match rest.strip_prefix('"') {
            Some(quoted) => {
                let (value, after) = quoted_element_read(quoted)?;
                (Some(value), after.trim_start_matches(array_space))
            }
            None => {
                let (bare, after) = rest.split_at(rest.find(',').unwrap_or(rest.len()));
                (bare_element_read(bare)?, after)
            }
        };
        elements.push(element);
        match after.strip_prefix(',') {
            Some(next) => rest = next.trim_start_matches(array_space),
            None if after.is_empty() => return Some(elements),
            None => return None,
        }
    }
}

/// A quoted element, its escapes removed, and the text after its closing
/// quote.
fn quoted_element_read(text: &str) -> Option<(EcoString, &str)> {
    let mut value = EcoString::new();
    let mut chars = text.char_indices();
    while let Some((at, c)) = chars.next() {
        match c {
            '"' => return Some((value, text.get(at + 1..)?)),
            '\\' => value.push(chars.next()?.1),
            _ => value.push(c),
        }
    }
    None
}

/// An unquoted element: `Some(None)` for `NULL` in any case.
fn bare_element_read(bare: &str) -> Option<Option<EcoString>> {
    let bare = bare.trim_end_matches(array_space);
    if bare.is_empty() || bare.contains(['{', '}', '"', '\\']) {
        return None;
    }
    Some((!bare.eq_ignore_ascii_case("null")).then(|| bare.into()))
}

/// Whitespace as the server's array reader skips it.
fn array_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0B' | '\x0C')
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use postgres_types::Type as PgType;

    use crate::cache::{QueryParameter, QueryParameters};
    use crate::oid::TypeOid;
    use crate::query::ast::{LiteralValue, query_tree_parse};
    use crate::query::transform::parameters::parameter_to_literal;
    use crate::query::transform::{AstTransformError, query_tree_parameters_replace};

    fn text_literal(text: &str, ty: &PgType) -> Result<LiteralValue, AstTransformError> {
        parameter_to_literal(&QueryParameter {
            value: Some(Bytes::copy_from_slice(text.as_bytes())),
            format: 0,
            oid: TypeOid::from_type(ty),
        })
        .map_err(|e| e.into_current_context())
    }

    fn string(text: &str) -> LiteralValue {
        LiteralValue::String(text.into())
    }

    fn cast(text: &str, ty: &str) -> LiteralValue {
        LiteralValue::StringWithCast(text.into(), ty.into())
    }

    fn array(elements: Vec<LiteralValue>, ty: &str) -> LiteralValue {
        LiteralValue::Array(elements, ty.into())
    }

    /// A one-dimensional binary array of `element` holding `values`.
    fn binary_array(element: &PgType, values: &[&[u8]]) -> Vec<u8> {
        let count = i32::try_from(values.len()).expect("element count fits");
        let mut bytes = Vec::new();
        for field in [1, 0, element.oid().cast_signed(), count, 1] {
            bytes.extend_from_slice(&field.to_be_bytes());
        }
        for value in values {
            let len = i32::try_from(value.len()).expect("element length fits");
            bytes.extend_from_slice(&len.to_be_bytes());
            bytes.extend_from_slice(value);
        }
        bytes
    }

    /// A plain array is read into its elements, each as its scalar type's
    /// text is: spacing and quoting are the client's, the literal is not.
    #[test]
    fn test_text_array_is_read_into_its_elements() {
        use LiteralValue::{Boolean, Integer, Null};
        #[rustfmt::skip]
        let cases = [
            ("{42,100}",        PgType::INT4_ARRAY,    array(vec![Integer(42), Integer(100)], "int4[]")),
            (" { 1 , NULL,3 } ", PgType::INT8_ARRAY,   array(vec![Integer(1), Null, Integer(3)], "int8[]")),
            ("{}",              PgType::INT4_ARRAY,    array(vec![], "int4[]")),
            ("{ }",             PgType::INT4_ARRAY,    array(vec![], "int4[]")),
            ("{0.10,5e-1}",     PgType::FLOAT8_ARRAY,  array(vec![cast("0.1", "float8"), cast("0.5", "float8")], "float8[]")),
            ("{1.50,\"2\"}",    PgType::NUMERIC_ARRAY, array(vec![cast("1.50", "numeric"), cast("2", "numeric")], "numeric[]")),
            ("{t,off}",         PgType::BOOL_ARRAY,    array(vec![Boolean(true), Boolean(false)], "bool[]")),
            ("{2024-01-15}",    PgType::DATE_ARRAY,    array(vec![cast("2024-01-15", "date")], "date[]")),
            ("{r,v}",           PgType::CHAR_ARRAY,    array(vec![string("r"), string("v")], "\"char\"[]")),
            (
                r#"{a b, "c,d" ,"NULL",null,"q\"\\x",""}"#,
                PgType::TEXT_ARRAY,
                array(
                    vec![string("a b"), string("c,d"), string("NULL"), Null, string(r#"q"\x"#), string("")],
                    "text[]",
                ),
            ),
        ];
        for (text, ty, expected) in cases {
            assert_eq!(text_literal(text, &ty).ok(), Some(expected), "{text:?}");
        }
    }

    /// The two formats give one literal for one array.
    #[test]
    fn test_text_array_matches_the_binary_array() {
        let binary = |ty: &PgType, element: &PgType, values: &[&[u8]]| {
            parameter_to_literal(&QueryParameter {
                value: Some(Bytes::from(binary_array(element, values))),
                format: 1,
                oid: TypeOid::from_type(ty),
            })
            .ok()
        };
        assert_eq!(
            text_literal("{42, 100}", &PgType::INT4_ARRAY).ok(),
            binary(
                &PgType::INT4_ARRAY,
                &PgType::INT4,
                &[&42_i32.to_be_bytes(), &100_i32.to_be_bytes()]
            )
        );
        assert_eq!(
            text_literal("{0.10,0.5}", &PgType::FLOAT8_ARRAY).ok(),
            binary(
                &PgType::FLOAT8_ARRAY,
                &PgType::FLOAT8,
                &[&0.1_f64.to_be_bytes(), &0.5_f64.to_be_bytes()]
            )
        );
        assert_eq!(
            text_literal(r#"{a,"b c"}"#, &PgType::TEXT_ARRAY).ok(),
            binary(&PgType::TEXT_ARRAY, &PgType::TEXT, &[b"a", b"b c"])
        );
    }

    /// Text the reader does not take apart stays the client's, under the
    /// declared type, for the server to read as origin does.
    #[test]
    fn test_text_array_left_as_written_keeps_its_type() {
        #[rustfmt::skip]
        let cases = [
            ("[0:1]={1,3}",     PgType::INT4_ARRAY, "int4[]"),
            ("{{1,2},{3,4}}",   PgType::INT4_ARRAY, "int4[]"),
            (r"{a\,b}",         PgType::TEXT_ARRAY, "text[]"),
            (r#"{"a"b}"#,       PgType::TEXT_ARRAY, "text[]"),
            ("{1,}",            PgType::INT4_ARRAY, "int4[]"),
            ("{1",              PgType::INT4_ARRAY, "int4[]"),
            ("{(1,1),(0,0)}",   PgType::BOX_ARRAY,  "box[]"),
            ("{\"[1,5)\"}",     PgType::INT4_RANGE_ARRAY, "int4range[]"),
            ("{101,11}",        PgType::BIT_ARRAY,  "\"bit\"[]"),
        ];
        for (text, ty, expected) in cases {
            assert_eq!(
                text_literal(text, &ty).ok(),
                Some(cast(text, expected)),
                "{text:?}"
            );
        }
    }

    /// An element its type rejects is invalid, as the scalar is.
    #[test]
    fn test_text_array_invalid_element() {
        for (text, ty) in [
            ("{1,abc}", PgType::INT4_ARRAY),
            ("{1e400}", PgType::FLOAT8_ARRAY),
            ("{maybe}", PgType::BOOL_ARRAY),
        ] {
            assert!(
                matches!(
                    text_literal(text, &ty),
                    Err(AstTransformError::InvalidParameterValue { .. })
                ),
                "{text:?}"
            );
        }
    }

    #[test]
    fn test_text_array_renders_under_its_declared_type() {
        let rendered = |sql: &str, text: &'static [u8], ty: PgType| {
            let parameters = QueryParameters {
                values: vec![Some(Bytes::from_static(text))],
                formats: vec![0],
                oids: vec![TypeOid::from_type(&ty)],
            };
            let tree = query_tree_parse(sql).expect("parse");
            query_tree_parameters_replace(&tree, &parameters)
                .expect("replace parameters")
                .sql()
        };
        assert_eq!(
            rendered(
                "SELECT id FROM items WHERE ratio = ANY($1)",
                b"{0.10, 0.5}",
                PgType::FLOAT8_ARRAY
            ),
            "SELECT id FROM items WHERE ratio = ANY ('{0.1,0.5}'::float8[])"
        );
        assert_eq!(
            rendered(
                "SELECT id FROM items WHERE id = ANY($1)",
                b"[0:1]={1,3}",
                PgType::INT4_ARRAY
            ),
            "SELECT id FROM items WHERE id = ANY ('[0:1]={1,3}'::int4[])"
        );
    }
}
