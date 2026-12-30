use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanBuilder, PrimitiveBuilder, StringArray,
    StringBuilder,
};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{DataFusionError, Result, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::functions_utils::{StrMemo, make_scalar_function};
use crate::scalar::xml::xpath::evaluate;

pub fn xpath_typed_name_to_kind(name: &str) -> Result<XpathTypedKind> {
    match name {
        "xpath_boolean" => Ok(XpathTypedKind::Boolean),
        "xpath_double" => Ok(XpathTypedKind::Double),
        "xpath_float" => Ok(XpathTypedKind::Float),
        "xpath_int" => Ok(XpathTypedKind::Int),
        "xpath_long" => Ok(XpathTypedKind::Long),
        "xpath_number" => Ok(XpathTypedKind::Number),
        "xpath_short" => Ok(XpathTypedKind::Short),
        "xpath_string" => Ok(XpathTypedKind::String),
        _ => plan_err!("Invalid xpath typed function name: {name}"),
    }
}

/// The kind of typed XPath function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum XpathTypedKind {
    Boolean,
    Double,
    Float,
    Int,
    Long,
    Number,
    Short,
    String,
}

impl XpathTypedKind {
    fn name(self) -> &'static str {
        match self {
            Self::Boolean => "xpath_boolean",
            Self::Double => "xpath_double",
            Self::Float => "xpath_float",
            Self::Int => "xpath_int",
            Self::Long => "xpath_long",
            Self::Number => "xpath_number",
            Self::Short => "xpath_short",
            Self::String => "xpath_string",
        }
    }
    fn return_type(self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Double | Self::Number => DataType::Float64,
            Self::Float => DataType::Float32,
            Self::Int => DataType::Int32,
            Self::Long => DataType::Int64,
            Self::Short => DataType::Int16,
            Self::String => DataType::Utf8,
        }
    }
}

/// A scalar UDF that evaluates a typed XPath expression against an XML document.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct XpathTyped {
    kind: XpathTypedKind,
    signature: Signature,
}

impl XpathTyped {
    pub fn new(kind: XpathTypedKind) -> Self {
        Self {
            kind,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for XpathTyped {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `XPathExtract.nullable = true`, unconditional; every typed variant inherits it
    /// and declares no `nullable` of its own.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/xml/xpath.scala#L40>
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            self.kind.return_type(),
            true,
        )))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let name = self.kind.name();
        if arg_types.len() != 2 {
            return plan_err!(
                "`{name}` function requires 2 arguments, got {}",
                arg_types.len()
            );
        }
        arg_types
            .iter()
            .map(|data_type| match data_type {
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null => {
                    Ok(DataType::Utf8)
                }
                other => {
                    plan_err!("The `{name}` function can only accept strings, but got {other:?}.")
                }
            })
            .collect()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        let kind = self.kind;
        make_scalar_function(move |a| xpath_typed_inner(kind, a), vec![])(&args)
    }
}

pub(super) fn xpath_typed_inner(kind: XpathTypedKind, args: &[ArrayRef]) -> Result<ArrayRef> {
    let name = kind.name();
    let [xmls, paths] = take_function_args(name, args)?;
    let xmls = xmls.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
        DataFusionError::Internal(format!("{name} expected a string array for xml"))
    })?;
    let paths = paths
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("{name} expected a string array for path"))
        })?;
    Ok(match kind {
        XpathTypedKind::Boolean => {
            let mut queries = StrMemo::new();
            let mut values = BooleanBuilder::with_capacity(xmls.len());
            for (xml, path) in xmls.iter().zip(paths) {
                let value = evaluate(&mut queries, xml, path, |value, _| Ok(value.into_boolean()));
                values.append_option(value?);
            }
            Arc::new(values.finish())
        }
        XpathTypedKind::Double | XpathTypedKind::Number => {
            numbers::<Float64Type>(xmls, paths, |value| value)?
        }
        XpathTypedKind::Float => numbers::<Float32Type>(xmls, paths, |value| value as f32)?,
        XpathTypedKind::Int => numbers::<Int32Type>(xmls, paths, |value| value as i32)?,
        XpathTypedKind::Long => numbers::<Int64Type>(xmls, paths, |value| value as i64)?,
        // Java converts a double to a short through an int.
        XpathTypedKind::Short => numbers::<Int16Type>(xmls, paths, |value| value as i32 as i16)?,
        XpathTypedKind::String => {
            let mut queries = StrMemo::new();
            let mut values = StringBuilder::with_capacity(xmls.len(), 0);
            for (xml, path) in xmls.iter().zip(paths) {
                let found = evaluate(&mut queries, xml, path, |value, document| {
                    values.append_value(value.into_string(document));
                    Ok(())
                })?;
                if found.is_none() {
                    values.append_null();
                }
            }
            Arc::new(values.finish())
        }
    })
}

fn numbers<T: ArrowPrimitiveType>(
    xmls: &StringArray,
    paths: &StringArray,
    convert: impl Fn(f64) -> T::Native,
) -> Result<ArrayRef> {
    let mut queries = StrMemo::new();
    let mut values = PrimitiveBuilder::<T>::with_capacity(xmls.len());
    for (xml, path) in xmls.iter().zip(paths) {
        values.append_option(evaluate(&mut queries, xml, path, |value, document| {
            Ok(convert(value.into_number(document)))
        })?);
    }
    Ok(Arc::new(values.finish()))
}
