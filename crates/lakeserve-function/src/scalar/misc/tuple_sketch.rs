//! Spark's tuple sketch functions (Spark 4.2): the estimate, theta and summary of a sketch, and the
//! union, intersection and difference of two sketches, or of a tuple sketch and a theta sketch.
//! The planner passes every argument, `lgNomEntries` and `mode` as constants. A NULL sketch makes
//! the result NULL.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/tupleUnion.scala>

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, Float64Builder};
use arrow::datatypes::DataType;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::theta_sketch::theta_parts;
use crate::tuple_sketch::{Intersection, Mode, SummaryKind, TupleSketch, Union, Value, difference};

/// What a tuple sketch function computes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TupleOperation {
    /// `tuple_sketch_estimate_*(sketch)`
    Estimate,
    /// `tuple_sketch_theta_*(sketch)`
    Theta,
    /// `tuple_sketch_summary_*(sketch, mode)`
    Summary,
    /// `tuple_union_*(sketch, sketch, lgNomEntries, mode)`
    Union,
    /// `tuple_union_theta_*(sketch, theta sketch, lgNomEntries, mode)`
    UnionTheta,
    /// `tuple_intersection_*(sketch, sketch, mode)`
    Intersection,
    /// `tuple_intersection_theta_*(sketch, theta sketch, mode)`
    IntersectionTheta,
    /// `tuple_difference_*(sketch, sketch)`
    Difference,
    /// `tuple_difference_theta_*(sketch, theta sketch)`
    DifferenceTheta,
}

impl TupleOperation {
    const ALL: [Self; 9] = [
        Self::Estimate,
        Self::Theta,
        Self::Summary,
        Self::Union,
        Self::UnionTheta,
        Self::Intersection,
        Self::IntersectionTheta,
        Self::Difference,
        Self::DifferenceTheta,
    ];

    fn prefix(self) -> &'static str {
        match self {
            Self::Estimate => "tuple_sketch_estimate",
            Self::Theta => "tuple_sketch_theta",
            Self::Summary => "tuple_sketch_summary",
            Self::Union => "tuple_union",
            Self::UnionTheta => "tuple_union_theta",
            Self::Intersection => "tuple_intersection",
            Self::IntersectionTheta => "tuple_intersection_theta",
            Self::Difference => "tuple_difference",
            Self::DifferenceTheta => "tuple_difference_theta",
        }
    }

    /// The number of sketch arguments.
    fn sketches(self) -> usize {
        match self {
            Self::Estimate | Self::Theta | Self::Summary => 1,
            _ => 2,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TupleSketchFunction {
    signature: Signature,
    operation: TupleOperation,
    kind: SummaryKind,
    name: String,
}

impl TupleSketchFunction {
    pub fn new(operation: TupleOperation, kind: SummaryKind) -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            operation,
            kind,
            name: format!("{}_{}", operation.prefix(), kind.name()),
        }
    }

    /// The function named `name`.
    pub fn try_from_name(name: &str) -> Option<Self> {
        TupleOperation::ALL
            .into_iter()
            .flat_map(|o| [SummaryKind::Double, SummaryKind::Integer].map(|k| Self::new(o, k)))
            .find(|f| f.name == name)
    }

    fn invoke<V: Value>(&self, args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue> {
        let name = self.name.as_str();
        let sketches = self.operation.sketches();
        let constant = |i: usize| match args.get(i) {
            Some(ColumnarValue::Scalar(value)) => Ok(value.clone()),
            _ => exec_err!("{name} expects a constant argument {i}"),
        };
        use TupleOperation as O;
        // The mode and `lgNomEntries` of the operations that take them.
        let mode = match self.operation {
            O::Summary | O::Union | O::UnionTheta | O::Intersection | O::IntersectionTheta => {
                match constant(args.len() - 1)? {
                    ScalarValue::Utf8(Some(v)) => match Mode::try_from_name(&v) {
                        Some(mode) => mode,
                        None => return exec_err!("{name}: invalid mode {v}"),
                    },
                    other => return exec_err!("{name}: invalid mode {other}"),
                }
            }
            _ => Mode::Sum,
        };
        let lg_nom_entries = match self.operation {
            O::Union | O::UnionTheta => match constant(2)? {
                ScalarValue::Int32(Some(v)) if (4..=26).contains(&v) => v as u8,
                other => return exec_err!("{name}: invalid lgNomEntries {other}"),
            },
            _ => 0,
        };
        let all_scalar = args[..sketches]
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalar { 1 } else { rows };
        let inputs = args[..sketches]
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let inputs = inputs
            .iter()
            .map(|a| match a.data_type() {
                DataType::Binary => Ok(Some(a.as_binary::<i32>())),
                DataType::Null => Ok(None),
                other => exec_err!("{name} requires binary sketches, got {other}"),
            })
            .collect::<Result<Vec<_>>>()?;
        let sketch = |i: usize, row: usize| -> Option<&[u8]> {
            inputs[i].filter(|a| a.is_valid(row)).map(|a| a.value(row))
        };
        let read = |bytes: &[u8]| TupleSketch::<V>::deserialize(bytes, name);

        let out: ArrayRef = match self.operation {
            TupleOperation::Estimate | TupleOperation::Theta => {
                let mut out = Float64Builder::with_capacity(rows);
                for row in 0..rows {
                    match sketch(0, row) {
                        Some(bytes) => {
                            let sketch = read(bytes)?;
                            out.append_value(if self.operation == TupleOperation::Estimate {
                                sketch.estimate()
                            } else {
                                sketch.theta_fraction()
                            });
                        }
                        None => out.append_null(),
                    }
                }
                Arc::new(out.finish())
            }
            TupleOperation::Summary => {
                let totals = (0..rows)
                    .map(|row| sketch(0, row).map(|b| Ok(read(b)?.total(mode))).transpose())
                    .collect::<Result<Vec<_>>>()?;
                V::totals(totals)
            }
            operation => {
                let mut out = BinaryBuilder::with_capacity(rows, 0);
                for row in 0..rows {
                    let (Some(first), Some(second)) = (sketch(0, row), sketch(1, row)) else {
                        out.append_null();
                        continue;
                    };
                    let first = read(first)?;
                    let result = match operation {
                        TupleOperation::Union => {
                            let mut union = Union::new(lg_nom_entries, mode);
                            union.union(&first);
                            union.union(&read(second)?);
                            union.result()
                        }
                        TupleOperation::UnionTheta => {
                            let mut union = Union::new(lg_nom_entries, mode);
                            union.union(&first);
                            union.union_theta(&theta_parts(second, name)?, V::initial(mode));
                            union.result()
                        }
                        TupleOperation::Intersection => {
                            let mut intersection = Intersection::new(mode);
                            intersection.intersect(&first);
                            intersection.intersect(&read(second)?);
                            intersection.result()
                        }
                        TupleOperation::IntersectionTheta => {
                            let mut intersection = Intersection::new(mode);
                            intersection.intersect(&first);
                            intersection
                                .intersect_theta(&theta_parts(second, name)?, V::initial(mode));
                            intersection.result()
                        }
                        TupleOperation::Difference => {
                            let second = read(second)?;
                            let hashes: Vec<u64> = second.entries.iter().map(|e| e.hash).collect();
                            difference(&first, &hashes, second.theta, second.empty, name)?
                        }
                        TupleOperation::DifferenceTheta => {
                            let second = theta_parts(second, name)?;
                            difference(&first, &second.hashes, second.theta, second.empty, name)?
                        }
                        _ => return exec_err!("{name}: unexpected operation"),
                    };
                    out.append_value(result.serialize());
                }
                Arc::new(out.finish())
            }
        };
        if all_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

impl ScalarUDFImpl for TupleSketchFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match (self.operation, self.kind) {
            (TupleOperation::Estimate | TupleOperation::Theta, _) => DataType::Float64,
            (TupleOperation::Summary, SummaryKind::Double) => DataType::Float64,
            (TupleOperation::Summary, SummaryKind::Integer) => DataType::Int64,
            _ => DataType::Binary,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match self.kind {
            SummaryKind::Double => self.invoke::<f64>(&args.args, args.number_rows),
            SummaryKind::Integer => self.invoke::<i32>(&args.args, args.number_rows),
        }
    }
}
