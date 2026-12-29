use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, ArrowPrimitiveType, BooleanArray, PrimitiveArray, StringArray,
};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use xee_xpath::{Atomic, Queries, Query};

use crate::functions_utils::{StrMemo, make_scalar_function};
use crate::scalar::xml::xpath::{non_empty, parse};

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

fn xpath_typed_inner(kind: XpathTypedKind, args: &[ArrayRef]) -> Result<ArrayRef> {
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
            Arc::new(evaluate::<bool>(xmls, paths, "boolean").collect::<Result<BooleanArray>>()?)
        }
        XpathTypedKind::Double | XpathTypedKind::Number => {
            numbers::<Float64Type>(xmls, paths, |value| value)?
        }
        XpathTypedKind::Float => numbers::<Float32Type>(xmls, paths, |value| value as f32)?,
        XpathTypedKind::Int => numbers::<Int32Type>(xmls, paths, |value| value as i32)?,
        XpathTypedKind::Long => numbers::<Int64Type>(xmls, paths, |value| value as i64)?,
        XpathTypedKind::Short => numbers::<Int16Type>(xmls, paths, |value| value as i16)?,
        XpathTypedKind::String => {
            Arc::new(evaluate::<String>(xmls, paths, "string").collect::<Result<StringArray>>()?)
        }
    })
}

fn numbers<T: ArrowPrimitiveType>(
    xmls: &StringArray,
    paths: &StringArray,
    convert: impl Fn(f64) -> T::Native,
) -> Result<ArrayRef> {
    let values = evaluate::<f64>(xmls, paths, "number")
        .map(|value| Ok(value?.map(&convert)))
        .collect::<Result<PrimitiveArray<T>>>()?;
    Ok(Arc::new(values))
}

/// The value that `function` of XPath returns for the nodes at the path of each row.
fn evaluate<'a, T>(
    xmls: &'a StringArray,
    paths: &'a StringArray,
    function: &'static str,
) -> impl Iterator<Item = Result<Option<T>>> + 'a
where
    T: TryFrom<Atomic, Error = xee_xpath::error::ErrorValue> + 'a,
{
    let mut queries = StrMemo::new();
    xmls.iter().zip(paths).map(move |(xml, path)| {
        let (Some(xml), Some(path)) = (non_empty(xml), non_empty(path)) else {
            return Ok(None);
        };
        // Compiling a path takes far longer than evaluating it.
        let query = queries.get_or_try_insert_ref(path, |path| {
            Queries::default()
                .one(&format!("{function}({path})"), |_, item| {
                    Ok(item.try_into_value::<T>()?)
                })
                .map_err(|e| exec_datafusion_err!("Invalid XPath '{path}': {e}"))
        })?;
        let (mut documents, document) = parse(xml)?;
        query
            .execute(&mut documents, document)
            .map(Some)
            .map_err(|e| exec_datafusion_err!("Error evaluating XPath '{path}': {e}"))
    })
}
