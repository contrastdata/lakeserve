use std::sync::Arc;

use arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, GenericStringArray, GenericStringBuilder,
    OffsetSizeTrait, StringViewBuilder,
};
use arrow::buffer::Buffer;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, exec_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use icu_casemap::CaseMapper;
use icu_casemap::options::{LeadingAdjustment, TitlecaseOptions};
use icu_locale_core::LanguageIdentifier;

use crate::functions_utils::make_scalar_function;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkInitcap(Signature);

impl Default for SparkInitcap {
    fn default() -> Self {
        Self(Signature::string(1, Volatility::Immutable))
    }
}

impl ScalarUDFImpl for SparkInitcap {
    fn name(&self) -> &str {
        "spark_initcap"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = &args.arg_fields[0];
        Ok(Arc::new(Field::new(
            self.name(),
            field.data_type().clone(),
            field.is_nullable(),
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(
            |arrays| {
                let input = &arrays[0];
                Ok(match input.data_type() {
                    DataType::Utf8 => map_strings(input.as_string::<i32>()),
                    DataType::LargeUtf8 => map_strings(input.as_string::<i64>()),
                    DataType::Utf8View => map_words(
                        input.as_string_view().iter(),
                        StringViewBuilder::with_capacity(input.len()),
                    ),
                    other => return exec_err!("unsupported initcap input {other}"),
                })
            },
            vec![],
        )(&args.args)
    }
}

fn map_strings<O: OffsetSizeTrait>(input: &GenericStringArray<O>) -> ArrayRef {
    let offsets = input.offsets();
    let len = offsets[input.len()].as_usize() - offsets[0].as_usize();
    if input.is_ascii() {
        let mut values = Vec::with_capacity(len);
        for window in offsets.windows(2) {
            let bytes = &input.value_data()[window[0].as_usize()..window[1].as_usize()];
            values.extend(ascii_titlecase(bytes));
        }
        // SAFETY: ASCII case changes preserve UTF-8 and every string's byte length.
        return Arc::new(unsafe {
            GenericStringArray::<O>::new_unchecked(
                offsets.clone().subtract(offsets[0]),
                Buffer::from_vec(values),
                input.nulls().cloned(),
            )
        });
    }
    map_words(
        input.iter(),
        GenericStringBuilder::<O>::with_capacity(input.len(), len),
    )
}

fn ascii_titlecase(input: &[u8]) -> impl Iterator<Item = u8> {
    let mut first = true;
    input.iter().map(move |&c| {
        let result = if first {
            c.to_ascii_uppercase()
        } else {
            c.to_ascii_lowercase()
        };
        first = c == b' ';
        result
    })
}

fn map_words<'a, B>(words: impl Iterator<Item = Option<&'a str>>, mut builder: B) -> ArrayRef
where
    B: ArrayBuilder + for<'s> Extend<Option<&'s str>>,
{
    let mut out = String::new();
    for word in words {
        builder.extend(std::iter::once(word.map(|s| {
            out.clear();
            initcap(s, &mut out);
            out.as_str()
        })));
    }
    builder.finish()
}

fn initcap(input: &str, out: &mut String) {
    out.reserve(input.len());
    if input.is_ascii() {
        // SAFETY: the iterator only produces ASCII bytes.
        unsafe { out.as_mut_vec() }.extend(ascii_titlecase(input.as_bytes()));
    } else {
        let mut options = TitlecaseOptions::default();
        options.leading_adjustment = Some(LeadingAdjustment::None);
        let cm = CaseMapper::new();
        for (i, word) in input.split(' ').enumerate() {
            if i != 0 {
                out.push(' ');
            }
            out.push_str(&cm.titlecase_segment_with_only_case_data_to_string(
                word,
                &LanguageIdentifier::UNKNOWN,
                options,
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::StringArray;

    use super::*;

    #[test]
    fn ascii_slice_rebases_offsets_and_preserves_nulls() {
        let input = StringArray::from(vec![
            Some("unused"),
            Some(""),
            None,
            Some("  IT'S OK"),
            Some("unused"),
        ]);
        let slice = input.slice(1, 3);
        let output = map_strings(&slice);
        assert_eq!(
            output.as_string::<i32>(),
            &StringArray::from(vec![Some(""), None, Some("  It's Ok")])
        );
        assert_eq!(output.as_string::<i32>().value_data(), b"  It's Ok");
    }
}
