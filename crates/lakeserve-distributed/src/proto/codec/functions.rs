//! Encoding and decoding of scalar, aggregate and window functions.

use super::*;

/// The built-in functions of a default DataFusion session, by name, which a function encoded
/// with an empty definition is decoded as.
static DEFAULT_FUNCTIONS: LazyLock<HashMap<String, Arc<ScalarUDF>>> = LazyLock::new(|| {
    let mut functions = HashMap::new();
    for udf in SessionStateDefaults::default_scalar_functions() {
        for name in std::iter::once(udf.name()).chain(udf.aliases().iter().map(String::as_str)) {
            functions.insert(name.to_string(), Arc::clone(&udf));
        }
    }
    functions
});

impl RemoteExecutionCodec {
    pub(super) fn decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        // Coordinator-local tasks do not have the worker's default function registry.
        // Empty definitions use the same built-ins as a default DataFusion session.
        if buf.is_empty()
            && let Some(udf) = DEFAULT_FUNCTIONS.get(name)
        {
            return Ok(Arc::clone(udf));
        }
        let udf = ExtendedScalarUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udf: {e}"))?;
        let ExtendedScalarUdf { udf_kind } = udf;
        let udf_kind = match udf_kind {
            Some(x) => x,
            None => return plan_err!("ExtendedScalarUdf: no UDF found for {name}"),
        };
        match udf_kind {
            UdfKind::Standard(r#gen::StandardUdf {}) => {}
            UdfKind::DropStructField(r#gen::DropStructFieldUdf { field_names }) => {
                let udf = DropStructField::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::Explode(r#gen::ExplodeUdf { name }) => {
                let kind = explode_name_to_kind(&name)?;
                let udf = Explode::new(kind);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::XpathTyped(r#gen::XpathTypedUdf { name }) => {
                let kind = xpath_typed_name_to_kind(&name)?;
                let udf = XpathTyped::new(kind);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToXml(r#gen::SparkToXmlUdf { session_timezone }) => {
                let udf = SparkToXml::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkFromXml(r#gen::SparkFromXmlUdf { session_timezone }) => {
                let udf = SparkFromXml::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkUnixTimestamp(r#gen::SparkUnixTimestampUdf {
                session_timezone,
                ansi_mode,
            }) => {
                let udf = SparkUnixTimestamp::new(Arc::from(session_timezone), ansi_mode);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkSequence(r#gen::SparkSequenceUdf {
                session_timezone,
                ansi_mode,
            }) => {
                let udf = SparkSequence::new(Arc::from(session_timezone), ansi_mode);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToString(r#gen::SparkToStringUdf { timezone }) => {
                let timezone = timezone.map(Arc::from);
                let udf = match name {
                    "spark_to_utf8" => SparkToUtf8::udf(timezone),
                    "spark_to_large_utf8" => SparkToLargeUtf8::udf(timezone),
                    "spark_to_utf8_view" => SparkToUtf8View::udf(timezone),
                    _ => return plan_err!("unknown string conversion function: {name}"),
                };
                return Ok(Arc::new(udf));
            }
            UdfKind::SparkDateFormat(r#gen::SparkDateFormatUdf { session_timezone }) => {
                let udf = SparkDateFormat::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkMapFromArrays(r#gen::SparkMapFromArraysUdf { last_value_wins }) => {
                let udf = SparkMapFromArrays::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkMapFromEntries(r#gen::SparkMapFromEntriesUdf { last_value_wins }) => {
                let udf = SparkMapFromEntries::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::StrToMap(r#gen::StrToMapUdf { last_value_wins }) => {
                let udf = StrToMap::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::StructFunction(r#gen::StructFunctionUdf { field_names }) => {
                let udf = StructFunction::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::ArraysZip(r#gen::ArraysZipUdf { field_names }) => {
                let udf = ArraysZip::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::UpdateStructField(r#gen::UpdateStructFieldUdf { field_names }) => {
                let udf = UpdateStructField::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::TimestampNow(r#gen::TimestampNowUdf {
                session_timezone,
                time_unit,
            }) => {
                let time_unit = gen_datafusion_common::TimeUnit::from_str_name(time_unit.as_str())
                    .ok_or_else(|| plan_datafusion_err!("invalid time unit: {time_unit}"))?;
                let time_unit: TimeUnit = time_unit.into();
                let udf = TimestampNow::new(Arc::from(session_timezone), time_unit);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkTimestamp(r#gen::SparkTimestampUdf {
                timezone,
                is_try,
                ansi_mode,
            }) => {
                let udf = SparkTimestamp::try_new(timezone.map(Arc::from), ansi_mode, is_try)?;
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkDate(r#gen::SparkDateUdf { is_try }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkDate::new(is_try))));
            }
            UdfKind::SparkDecimalDivide(r#gen::SparkDecimalDivideUdf {
                left_precision,
                left_scale,
                right_precision,
                right_scale,
                fail_on_overflow,
            }) => {
                let decimal = |precision: u32, scale: i32| -> Result<(u8, i8)> {
                    match (u8::try_from(precision), i8::try_from(scale)) {
                        (Ok(p), Ok(s)) => Ok((p, s)),
                        _ => plan_err!("invalid decimal operand ({precision}, {scale})"),
                    }
                };
                let udf = SparkDecimalDivide::new(
                    decimal(left_precision, left_scale)?,
                    decimal(right_precision, right_scale)?,
                    fail_on_overflow,
                );
                return Ok(Arc::new(udf.into_udf()));
            }
            UdfKind::SparkDecimalArithmetic(r#gen::SparkDecimalArithmeticUdf {
                operation,
                left_precision,
                left_scale,
                right_precision,
                right_scale,
                fail_on_overflow,
            }) => {
                let decimal = |precision: u32, scale: i32| -> Result<(u8, i8)> {
                    match (u8::try_from(precision), i8::try_from(scale)) {
                        (Ok(p), Ok(s)) => Ok((p, s)),
                        _ => plan_err!("invalid decimal operand ({precision}, {scale})"),
                    }
                };
                use r#gen::spark_decimal_arithmetic_udf::Operation;
                let operation = match Operation::try_from(operation) {
                    Ok(Operation::Add) => DecimalOperation::Add,
                    Ok(Operation::Subtract) => DecimalOperation::Subtract,
                    Ok(Operation::Multiply) => DecimalOperation::Multiply,
                    Err(_) => return plan_err!("invalid decimal operation {operation}"),
                };
                let udf = SparkDecimalArithmetic::new(
                    operation,
                    decimal(left_precision, left_scale)?,
                    decimal(right_precision, right_scale)?,
                    fail_on_overflow,
                );
                return Ok(Arc::new(udf.into_udf()));
            }
            UdfKind::SparkTime(r#gen::SparkTimeUdf { is_try }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkTime::new(is_try))));
            }
            UdfKind::SparkCeil(r#gen::SparkCeilUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkCeil::new(ansi_mode))));
            }
            UdfKind::SparkFloor(r#gen::SparkFloorUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkFloor::new(ansi_mode))));
            }
            UdfKind::SparkFromCsv(r#gen::SparkFromCsvUdf { session_timezone }) => {
                let udf = SparkFromCSV::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToCsv(r#gen::SparkToCsvUdf { session_timezone }) => {
                let udf = SparkToCsv::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToJson(r#gen::SparkToJsonUdf { session_timezone }) => {
                let udf = SparkToJson::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkFromJson(r#gen::SparkFromJsonUdf { session_timezone }) => {
                let udf = SparkFromJson::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkVariantGet(r#gen::SparkVariantGetUdf { safe }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkVariantGet::new(safe))));
            }
            UdfKind::SparkNextDay(r#gen::SparkNextDayUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkNextDay::new(ansi_mode))));
            }
            UdfKind::SparkWindowBuckets(r#gen::SparkWindowBucketsUdf {
                window_duration,
                slide_duration,
                start_time,
            }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkWindowBuckets::new(
                    window_duration,
                    slide_duration,
                    start_time,
                ))));
            }
            UdfKind::SparkToNumber(r#gen::SparkToNumberUdf { safe }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkToNumber::new(safe))));
            }
            UdfKind::SparkToChar(r#gen::SparkToCharUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkToChar::new(ansi_mode))));
            }
            UdfKind::SparkAbs(r#gen::SparkAbsUdf {
                ansi_mode,
                exact_spark_compatibility,
            }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkAbs::new(
                    ansi_mode,
                    exact_spark_compatibility,
                ))));
            }
            UdfKind::SparkBin(r#gen::SparkBinUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkBin::new(ansi_mode))));
            }
            UdfKind::SparkPmod(r#gen::SparkPmodUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkPmod::new(ansi_mode))));
            }
            UdfKind::SparkNegative(r#gen::SparkNegativeUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkNegative::new(ansi_mode))));
            }
            UdfKind::SparkMakeTimestampNtz(r#gen::SparkMakeTimestampNtzUdf { is_try }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkMakeTimestampNtz::new(
                    is_try,
                ))));
            }
            UdfKind::ConvertTz(r#gen::ConvertTzUdf {
                classic,
                null_short_circuit,
                mode,
                output_timezone,
            }) => {
                let func = match r#gen::ConvertTzMode::try_from(mode)
                    .map_err(|_| plan_datafusion_err!("invalid convert_tz mode: {mode}"))?
                {
                    r#gen::ConvertTzMode::Function => ConvertTz::new(classic),
                    r#gen::ConvertTzMode::Cast => ConvertTz::cast(false),
                    r#gen::ConvertTzMode::TryCast => ConvertTz::cast(true),
                }
                .with_output_timezone(output_timezone.map(Arc::from));
                let func = if null_short_circuit {
                    func.with_null_short_circuit()
                } else {
                    func
                };
                return Ok(Arc::new(ScalarUDF::from(func)));
            }
            UdfKind::SparkParseJson(r#gen::SparkParseJsonUdf { safe }) => {
                return Ok(Arc::new(ScalarUDF::from(SparkParseJson::new(safe))));
            }
            UdfKind::SparkStructRename(r#gen::SparkStructRenameUdf { target_type }) => {
                let target_type = self.try_decode_data_type(&target_type)?;
                return Ok(Arc::new(ScalarUDF::from(SparkStructRename::new(
                    target_type,
                ))));
            }
        };
        match name {
            "array_element" => Ok(Arc::new(ScalarUDF::from(ArrayElement::new()))),
            "map_extract" => Ok(Arc::new(ScalarUDF::from(MapExtract::new()))),
            "array_item_with_position" => {
                Ok(Arc::new(ScalarUDF::from(ArrayItemWithPosition::new())))
            }
            "array_struct_field" => Ok(Arc::new(ScalarUDF::from(ArrayStructField::new()))),
            "array_min" => Ok(Arc::new(ScalarUDF::from(ArrayMin::new()))),
            "array_max" => Ok(Arc::new(ScalarUDF::from(ArrayMax::new()))),
            "array_intersect" | "list_intersect" => {
                Ok(Arc::new(ScalarUDF::from(ArrayIntersect::new())))
            }
            ArrayBinarySearch::NAME => Ok(Arc::new(ScalarUDF::from(ArrayBinarySearch::new()))),
            "spark_array_contains" => Ok(Arc::new(SparkArrayPosition::contains())),
            "spark_array_position" | "array_position" => {
                Ok(Arc::new(ScalarUDF::from(SparkArrayPosition::new())))
            }
            "spark_slice" => Ok(Arc::new(ScalarUDF::from(SparkSlice::new()))),
            "spark_array_compact" => Ok(Arc::new(ScalarUDF::from(SparkArrayCompact::new()))),
            name if let Some(cast) = SparkCast::from_name(name) => Ok(Arc::new(cast.udf())),
            "vector_cosine_similarity" => {
                Ok(Arc::new(ScalarUDF::from(VectorCosineSimilarity::new())))
            }
            "vector_inner_product" => Ok(Arc::new(ScalarUDF::from(VectorInnerProduct::new()))),
            "vector_l2_distance" => Ok(Arc::new(ScalarUDF::from(VectorL2Distance::new()))),
            "vector_norm" => Ok(Arc::new(ScalarUDF::from(VectorNorm::new()))),
            "vector_normalize" => Ok(Arc::new(ScalarUDF::from(VectorNormalize::new()))),
            "bitmap_count" => Ok(Arc::new(ScalarUDF::from(BitmapCount::new()))),
            "coalesce" => Ok(Arc::new(ScalarUDF::from(CoalesceFunc::new()))),
            "format_string" => Ok(Arc::new(ScalarUDF::from(FormatStringFunc::new()))),
            "greatest" => Ok(Arc::new(ScalarUDF::from(GreatestFunc::new()))),
            "has_token" => Ok(Arc::new(ScalarUDF::from(HasToken::new()))),
            "has_token_prefix" => Ok(Arc::new(ScalarUDF::from(HasToken::prefix()))),
            "has_phrase" => Ok(Arc::new(ScalarUDF::from(HasToken::phrase()))),
            "least" => Ok(Arc::new(ScalarUDF::from(LeastFunc::new()))),
            "length" => Ok(Arc::new(ScalarUDF::from(SparkLengthFunc::new()))),
            "levenshtein" => Ok(Arc::new(ScalarUDF::from(Levenshtein::new()))),
            "spark_binary_to_string" => {
                Ok(Arc::new(ScalarUDF::from(MakeValidUtf8::for_binary_cast())))
            }
            "make_valid_utf8" => Ok(Arc::new(ScalarUDF::from(MakeValidUtf8::new()))),
            "spark_bit_length" => Ok(Arc::new(ScalarUDF::from(SparkBitLength::new()))),
            "spark_octet_length" => Ok(Arc::new(ScalarUDF::from(SparkOctetLength::new()))),
            "session_window" => Ok(Arc::new(ScalarUDF::from(SparkSessionWindow::new()))),
            "map_entries" => Ok(Arc::new(ScalarUDF::from(SparkMapEntries::new()))),
            "map_from_arrays" => Ok(Arc::new(ScalarUDF::from(MapFromArrays::new()))),
            "map_from_entries" => Ok(Arc::new(ScalarUDF::from(MapFromEntries::new()))),
            "multi_expr" => Ok(Arc::new(ScalarUDF::from(MultiExpr::new()))),
            "mixed_numeric_add" | "mixed_numeric_subtract" | "mixed_numeric_multiply" => {
                let function = MixedNumeric::from_name(name).ok_or_else(|| {
                    datafusion::common::internal_datafusion_err!(
                        "invalid mixed numeric function {name}"
                    )
                })?;
                Ok(Arc::new(ScalarUDF::from(function)))
            }
            "checked_add" | "checked_subtract" | "checked_multiply" => {
                let function = SparkCheckedArithmetic::from_name(name).ok_or_else(|| {
                    datafusion::common::internal_datafusion_err!(
                        "invalid checked arithmetic function {name}"
                    )
                })?;
                Ok(Arc::new(function.into_udf()))
            }
            "try_add" | "try_subtract" | "try_multiply" | "try_divide" | "try_mod"
            | "interval_add" | "interval_subtract" | "interval_multiply" | "interval_divide"
            | "interval_mod" => {
                let function = SparkTryArithmetic::from_name(name).ok_or_else(|| {
                    datafusion::common::internal_datafusion_err!(
                        "invalid try arithmetic function {name}"
                    )
                })?;
                Ok(Arc::new(ScalarUDF::from(function)))
            }
            "correlation_cast" => Ok(Arc::new(ScalarUDF::from(CorrelationCast::new()))),
            "normalize_float_keys" => Ok(Arc::new(ScalarUDF::from(NormalizeFloatKeys::new()))),
            "raise_error" => Ok(Arc::new(RaiseError::udf())),
            "scalar_subquery_result" => Ok(Arc::new(ScalarUDF::from(ScalarSubqueryResult::new()))),
            "random_poisson" => Ok(Arc::new(ScalarUDF::from(RandPoisson::new()))),
            "randn" => Ok(Arc::new(ScalarUDF::from(Randn::new()))),
            "spark_cast_to_variant" => Ok(Arc::new(ScalarUDF::from(SparkCastToVariant::new()))),
            "is_valid_variant" => Ok(Arc::new(ScalarUDF::from(SparkIsValidVariant::new()))),
            "is_variant_null" => Ok(Arc::new(ScalarUDF::from(SparkIsVariantNullUdf::new()))),
            "spark_variant_explode" => Ok(Arc::new(ScalarUDF::from(SparkVariantExplodeUdf::new()))),
            "to_variant_object" => Ok(Arc::new(ScalarUDF::from(SparkToVariantObjectUdf::new()))),
            "schema_of_variant" => Ok(Arc::new(ScalarUDF::from(SparkSchemaOfVariantUdf::new()))),
            "random" | "rand" => Ok(Arc::new(ScalarUDF::from(Random::new()))),
            "randstr" => Ok(Arc::new(ScalarUDF::from(Randstr::new()))),
            "format_number" => Ok(Arc::new(ScalarUDF::from(FormatNumber::new()))),
            "soundex" => Ok(Arc::new(ScalarUDF::from(Soundex::new()))),
            "spark_initcap" => Ok(Arc::new(ScalarUDF::from(SparkInitcap::default()))),
            "spark_trunc" => Ok(Arc::new(ScalarUDF::from(SparkTrunc::default()))),
            "quote" => Ok(Arc::new(ScalarUDF::from(SparkQuote::new()))),
            "spark_chr" => Ok(Arc::new(ScalarUDF::from(SparkChr::new()))),
            "spark_regexp_replace" => Ok(Arc::new(ScalarUDF::from(SparkRegex::new(
                SparkRegexKind::Replace,
            )))),
            "spark_regexp_count" => Ok(Arc::new(ScalarUDF::from(SparkRegex::new(
                SparkRegexKind::Count,
            )))),
            "spark_regexp_substr" => Ok(Arc::new(ScalarUDF::from(SparkRegex::new(
                SparkRegexKind::Substr,
            )))),
            "spark_rlike" => Ok(Arc::new(ScalarUDF::from(SparkRegex::new(
                SparkRegexKind::Like,
            )))),
            "spark_regexp_search_position" => Ok(Arc::new(ScalarUDF::from(SparkRegex::new(
                SparkRegexKind::Instr,
            )))),
            "st_asbinary" => Ok(Arc::new(ScalarUDF::from(StAsBinary::new()))),
            "st_geomfromwkb" => Ok(Arc::new(ScalarUDF::from(StFromWkb::new(
                SpatialKind::Geometry,
            )))),
            "st_geogfromwkb" => Ok(Arc::new(ScalarUDF::from(StFromWkb::new(
                SpatialKind::Geography,
            )))),
            "st_setsrid" => Ok(Arc::new(ScalarUDF::from(StSetSrid::new()))),
            "st_srid" => Ok(Arc::new(ScalarUDF::from(StSrid::new()))),
            "spark_array" | "spark_make_array" | "array" => {
                Ok(Arc::new(ScalarUDF::from(SparkArray::new())))
            }
            "spark_concat" | "concat" | "array_concat" => {
                Ok(Arc::new(ScalarUDF::from(SparkConcat::new())))
            }
            "spark_split" | "split" => Ok(Arc::new(ScalarUDF::from(SparkSplit::new()))),
            "regexp_extract" => Ok(Arc::new(ScalarUDF::from(SparkRegexpExtract::new()))),
            "regexp_extract_all" => Ok(Arc::new(ScalarUDF::from(SparkRegexpExtractAll::new()))),
            "sentences" => Ok(Arc::new(ScalarUDF::from(SparkSentences::new()))),
            "spark_hex" | "hex" => Ok(Arc::new(ScalarUDF::from(SparkHex::new()))),
            "spark_unhex" | "unhex" => Ok(Arc::new(ScalarUDF::from(SparkUnHex::new()))),
            "spark_murmur3_hash" | "hash" => Ok(Arc::new(ScalarUDF::from(SparkMurmur3Hash::new()))),
            "spark_reverse" | "reverse" => Ok(Arc::new(ScalarUDF::from(SparkReverse::new()))),
            "spark_xxhash64" | "xxhash64" => Ok(Arc::new(ScalarUDF::from(SparkXxhash64::new()))),
            lakeserve_execution::row_fetch::FileKey::NAME => Ok(Arc::new(ScalarUDF::from(
                lakeserve_execution::row_fetch::FileKey::new(),
            ))),
            "hll_sketch_estimate" => {
                Ok(Arc::new(ScalarUDF::from(HllSketchEstimateFunction::new())))
            }
            "hll_union" => Ok(Arc::new(ScalarUDF::from(HllUnionFunction::new()))),
            "input_file_block_length" => {
                Ok(Arc::new(ScalarUDF::from(InputFileBlockLengthFunc::new())))
            }
            "input_file_block_start" => {
                Ok(Arc::new(ScalarUDF::from(InputFileBlockStartFunc::new())))
            }
            "input_file_name" => Ok(Arc::new(ScalarUDF::from(InputFileNameFunc::new()))),
            "theta_difference" => Ok(Arc::new(ScalarUDF::from(ThetaDifferenceFunction::new()))),
            "theta_intersection" => Ok(Arc::new(ScalarUDF::from(ThetaIntersectionFunction::new()))),
            "range_partition_id" => Ok(Arc::new(ScalarUDF::from(RangePartitionId::new()))),
            "theta_sketch_estimate" => Ok(Arc::new(ScalarUDF::from(
                ThetaSketchEstimateFunction::new(),
            ))),
            "theta_union" => Ok(Arc::new(ScalarUDF::from(ThetaUnionFunction::new()))),
            "spark_sha1" | "sha" | "sha1" => Ok(Arc::new(ScalarUDF::from(SparkSha1::new()))),
            "crc32" => Ok(Arc::new(ScalarUDF::from(SparkCrc32::new()))),
            "overlay" => Ok(Arc::new(ScalarUDF::from(SparkOverlay::new()))),
            "repeat" => Ok(Arc::new(ScalarUDF::from(RepeatFunc::new()))),
            "rewrite_like_pattern" => Ok(Arc::new(ScalarUDF::from(RewriteLikePatternFunc::new()))),
            "json_tuple" => Ok(Arc::new(ScalarUDF::from(JsonTuple::new()))),
            "json_length" | "json_len" => Ok(lakeserve_function::scalar::json::json_length_udf()),
            "json_as_text" => Ok(lakeserve_function::scalar::json::json_as_text_udf()),
            "spark_get_json_object" => Ok(Arc::new(ScalarUDF::from(
                lakeserve_function::scalar::json::SparkGetJsonObject::new(),
            ))),
            "json_object_keys" | "json_keys" => {
                Ok(lakeserve_function::scalar::json::json_object_keys_udf())
            }
            "schema_of_xml" => Ok(Arc::new(ScalarUDF::from(SchemaOfXml::new()))),
            "spark_schema_of_json" | "schema_of_json" => {
                Ok(Arc::new(ScalarUDF::from(SparkSchemaOfJson::new())))
            }
            "schema_of_csv" => Ok(Arc::new(ScalarUDF::from(SparkSchemaOfCsv::new()))),
            "xpath" => Ok(Arc::new(ScalarUDF::from(Xpath::new()))),
            "spark_base64" | "base64" => Ok(Arc::new(ScalarUDF::from(SparkBase64::new()))),
            "spark_binary_substring" => Ok(Arc::new(ScalarUDF::from(SparkBinarySubstring::new()))),
            "spark_binary_lpad" => Ok(Arc::new(ScalarUDF::from(SparkBinaryPad::left()))),
            "spark_time_bucket" => Ok(Arc::new(ScalarUDF::from(SparkTimeBucket::new()))),
            "approx_top_k_estimate" => {
                Ok(Arc::new(ScalarUDF::from(SparkApproxTopKEstimate::new())))
            }
            "kll_sketch_get_n_bigint" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Bigint,
                KllOperation::N,
            )))),
            "kll_sketch_get_n_double" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Double,
                KllOperation::N,
            )))),
            "kll_sketch_get_n_float" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Float,
                KllOperation::N,
            )))),
            "kll_sketch_get_quantile_bigint" => Ok(Arc::new(ScalarUDF::from(
                SparkKllFunction::new(KllType::Bigint, KllOperation::Quantile),
            ))),
            "kll_sketch_get_quantile_double" => Ok(Arc::new(ScalarUDF::from(
                SparkKllFunction::new(KllType::Double, KllOperation::Quantile),
            ))),
            "kll_sketch_get_quantile_float" => Ok(Arc::new(ScalarUDF::from(
                SparkKllFunction::new(KllType::Float, KllOperation::Quantile),
            ))),
            "kll_sketch_get_rank_bigint" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Bigint,
                KllOperation::Rank,
            )))),
            "kll_sketch_get_rank_double" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Double,
                KllOperation::Rank,
            )))),
            "kll_sketch_get_rank_float" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Float,
                KllOperation::Rank,
            )))),
            "kll_sketch_merge_bigint" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Bigint,
                KllOperation::Merge,
            )))),
            "kll_sketch_merge_double" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Double,
                KllOperation::Merge,
            )))),
            "kll_sketch_merge_float" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Float,
                KllOperation::Merge,
            )))),
            "kll_sketch_to_string_bigint" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Bigint,
                KllOperation::ToString,
            )))),
            "kll_sketch_to_string_double" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Double,
                KllOperation::ToString,
            )))),
            "kll_sketch_to_string_float" => Ok(Arc::new(ScalarUDF::from(SparkKllFunction::new(
                KllType::Float,
                KllOperation::ToString,
            )))),
            "spark_binary_rpad" => Ok(Arc::new(ScalarUDF::from(SparkBinaryPad::right()))),
            "spark_bround" | "bround" => Ok(Arc::new(ScalarUDF::from(SparkRound::half_even()))),
            "spark_rint" => Ok(Arc::new(ScalarUDF::from(SparkRint::new()))),
            "spark_round" => Ok(Arc::new(ScalarUDF::from(SparkRound::half_up()))),
            "spark_div" => Ok(Arc::new(SparkDiv::udf())),
            "spark_unbase64" | "unbase64" => Ok(Arc::new(ScalarUDF::from(SparkUnbase64::new()))),
            "spark_aes_encrypt" | "aes_encrypt" => {
                Ok(Arc::new(ScalarUDF::from(SparkAESEncrypt::new())))
            }
            "spark_try_aes_encrypt" | "try_aes_encrypt" => {
                Ok(Arc::new(ScalarUDF::from(SparkTryAESEncrypt::new())))
            }
            "spark_aes_decrypt" | "aes_decrypt" => {
                Ok(Arc::new(ScalarUDF::from(SparkAESDecrypt::new())))
            }
            "spark_try_aes_decrypt" | "try_aes_decrypt" => {
                Ok(Arc::new(ScalarUDF::from(SparkTryAESDecrypt::new())))
            }
            "spark_to_binary" | "to_binary" => Ok(Arc::new(ScalarUDF::from(SparkToBinary::new()))),
            "spark_try_to_binary" | "try_to_binary" => {
                Ok(Arc::new(ScalarUDF::from(SparkTryToBinary::new())))
            }
            "spark_bit_count" | "bit_count" => Ok(Arc::new(ScalarUDF::from(SparkBitCount::new()))),
            "spark_bit_get" | "bit_get" | "getbit" => {
                Ok(Arc::new(ScalarUDF::from(SparkBitGet::new())))
            }
            "spark_bitwise_not" | "bitwise_not" => {
                Ok(Arc::new(ScalarUDF::from(SparkBitwiseNot::new())))
            }
            "spark_conv" | "conv" => Ok(Arc::new(ScalarUDF::from(SparkConv::new()))),
            "spark_signum" | "signum" => Ok(Arc::new(ScalarUDF::from(SparkSignum::new()))),
            "spark_last_day" | "last_day" => Ok(Arc::new(ScalarUDF::from(SparkLastDay::new()))),
            "spark_date_part" | "date_part" | "datepart" | "extract" => {
                Ok(Arc::new(ScalarUDF::from(SparkDatePart::new())))
            }
            "spark_year" | "year" => Ok(Arc::new(ScalarUDF::from(SparkYear::new()))),
            "spark_luhn_check" | "luhn_check" => {
                Ok(Arc::new(ScalarUDF::from(SparkLuhnCheck::new())))
            }
            "negate_duration" => Ok(Arc::new(ScalarUDF::from(NegateDuration::new()))),
            "spark_timestamp_add_interval" => Ok(Arc::new(ScalarUDF::from(
                SparkTimestampAddInterval::new(false),
            ))),
            "spark_try_timestamp_add_interval" => Ok(Arc::new(ScalarUDF::from(
                SparkTimestampAddInterval::new(true),
            ))),
            "spark_make_dt_interval" | "make_dt_interval" => {
                Ok(Arc::new(ScalarUDF::from(SparkMakeDtInterval::new())))
            }
            "spark_make_interval" | "make_interval" | "try_make_interval" => {
                Ok(Arc::new(ScalarUDF::from(SparkMakeInterval::new())))
            }
            "spark_make_ym_interval" | "make_ym_interval" => {
                Ok(Arc::new(ScalarUDF::from(SparkMakeYmInterval::new())))
            }
            "spark_make_time" | "make_time" => Ok(Arc::new(ScalarUDF::from(SparkMakeTime::new()))),
            "date_trunc" => Ok(Arc::new(ScalarUDF::from(SparkDateTrunc::new()))),
            "spark_time_diff" | "time_diff" => Ok(Arc::new(ScalarUDF::from(SparkTimeDiff::new()))),
            "spark_time_trunc" | "time_trunc" => {
                Ok(Arc::new(ScalarUDF::from(SparkTimeTrunc::new())))
            }
            "spark_mask" | "mask" => Ok(Arc::new(ScalarUDF::from(SparkMask::new()))),
            "spark_concat_ws" | "concat_ws" => Ok(Arc::new(ScalarUDF::from(SparkConcatWs::new()))),
            "spark_shuffle" | "shuffle" => Ok(Arc::new(ScalarUDF::from(SparkShuffle::new()))),
            "spark_encode" | "encode" => Ok(Arc::new(ScalarUDF::from(SparkEncode::new()))),
            "spark_elt" | "elt" => Ok(Arc::new(ScalarUDF::from(SparkElt::new()))),
            "spark_decode" | "decode" => Ok(Arc::new(ScalarUDF::from(SparkDecode::new()))),
            "spark_date_format" | "date_format" => {
                // Use UTC as default timezone when creating from name only
                Ok(Arc::new(ScalarUDF::from(SparkDateFormat::new(Arc::from(
                    "UTC",
                )))))
            }
            "spark_expm1" | "expm1" => Ok(Arc::new(ScalarUDF::from(SparkExpm1::new()))),
            "factorial" => Ok(Arc::new(ScalarUDF::from(SparkFactorial::new()))),
            "spark_isnan" => Ok(Arc::new(ScalarUDF::from(SparkIsNan::default()))),
            "spark_sqrt" | "sqrt" => Ok(Arc::new(ScalarUDF::from(SparkSqrt::new()))),
            "with_metadata" => Ok(Arc::new(ScalarUDF::from(WithMetadataFunc::new()))),
            "spark_to_utf8" => Ok(Arc::new(SparkToUtf8::udf(None))),
            "spark_to_large_utf8" => Ok(Arc::new(SparkToLargeUtf8::udf(None))),
            "spark_to_utf8_view" => Ok(Arc::new(SparkToUtf8View::udf(None))),
            "spark_version" | "version" => Ok(Arc::new(ScalarUDF::from(SparkVersion::new()))),
            "spark_uniform" | "uniform" => Ok(Arc::new(ScalarUDF::from(SparkUniform::new()))),
            "spark_width_bucket" | "width_bucket" => {
                Ok(Arc::new(ScalarUDF::from(SparkWidthBucket::new())))
            }
            "parse_url" => Ok(Arc::new(ScalarUDF::from(ParseUrl::new()))),
            "try_parse_url" | "spark_try_parse_url" => {
                Ok(Arc::new(ScalarUDF::from(SparkTryParseUrl::new())))
            }
            "try_url_decode" => Ok(Arc::new(ScalarUDF::from(TryUrlDecode::new()))),
            "url_decode" => Ok(Arc::new(ScalarUDF::from(UrlDecode::new()))),
            "url_encode" => Ok(Arc::new(ScalarUDF::from(UrlEncode::new()))),
            _ => {
                if let Some(function) = TupleSketchFunction::try_from_name(name) {
                    Ok(Arc::new(ScalarUDF::from(function)))
                } else if let Some(function) = ArrayItem::try_from_name(name) {
                    Ok(Arc::new(ScalarUDF::from(function)))
                } else {
                    plan_err!("could not find scalar function: {name}")
                }
            }
        }
    }

    pub(super) fn encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        // TODO: Implement custom registry to avoid codec for built-in functions
        let node_inner = node.inner();
        let udf_kind: UdfKind = if node_inner.is::<ArrayElement>()
            || node_inner.is::<MapExtract>()
            || node_inner.is::<ArrayItemWithPosition>()
            || node_inner.is::<ArrayStructField>()
            || node_inner.is::<ArrayMax>()
            || node_inner.is::<ArrayMin>()
            || node_inner.is::<ArrayIntersect>()
            || node_inner.is::<ArrayBinarySearch>()
            || node_inner.is::<SparkArrayPosition>()
            || node_inner.is::<SparkSlice>()
            || node_inner.is::<SparkArrayCompact>()
            || node_inner.is::<SparkCast>()
            || node_inner.is::<TupleSketchFunction>()
            || node_inner.is::<ArrayItem>()
            || node_inner.is::<VectorCosineSimilarity>()
            || node_inner.is::<VectorInnerProduct>()
            || node_inner.is::<VectorL2Distance>()
            || node_inner.is::<VectorNorm>()
            || node_inner.is::<VectorNormalize>()
            || node_inner.is::<BitmapCount>()
            || node_inner.is::<CoalesceFunc>()
            || node_inner.is::<NormalizeFloatKeys>()
            || node_inner.is::<MixedNumeric>()
            || node_inner.is::<SparkCheckedArithmetic>()
            || node_inner.is::<CorrelationCast>()
            || node_inner.is::<FormatStringFunc>()
            || node_inner.is::<GreatestFunc>()
            || node_inner.is::<LeastFunc>()
            || node_inner.is::<JsonObjectKeys>()
            || node_inner.is::<JsonTuple>()
            || node_inner.is::<FormatNumber>()
            || node_inner.is::<HasToken>()
            || node_inner.is::<Levenshtein>()
            || node_inner.is::<Randstr>()
            || node_inner.is::<Soundex>()
            || node_inner.is::<SparkInitcap>()
            || node_inner.is::<SparkTrunc>()
            || node_inner.is::<SparkQuote>()
            || node_inner.is::<SparkChr>()
            || node_inner.is::<SparkRegex>()
            || node_inner.is::<StAsBinary>()
            || node_inner.is::<StFromWkb>()
            || node_inner.is::<StSetSrid>()
            || node_inner.is::<StSrid>()
            || node_inner.is::<MakeValidUtf8>()
            || node_inner.is::<SparkLengthFunc>()
            || node_inner.is::<SparkBitLength>()
            || node_inner.is::<SparkOctetLength>()
            || node_inner.is::<SparkMapEntries>()
            || node_inner.is::<SparkSessionWindow>()
            || node_inner.is::<MapFromArrays>()
            || node_inner.is::<MapFromEntries>()
            || node_inner.is::<MultiExpr>()
            || node_inner.is::<NegateDuration>()
            || node_inner.is::<SparkTimestampAddInterval>()
            || node_inner.is::<SparkOverlay>()
            || node_inner.is::<RepeatFunc>()
            || node_inner.is::<ParseUrl>()
            || node_inner.is::<RaiseError>()
            || node_inner.is::<ScalarSubqueryResult>()
            || node_inner.is::<Randn>()
            || node_inner.is::<Random>()
            || node_inner.is::<RandPoisson>()
            || node_inner.is::<RewriteLikePatternFunc>()
            || node_inner.is::<SparkAESDecrypt>()
            || node_inner.is::<SparkAESEncrypt>()
            || node_inner.is::<SparkArray>()
            || node_inner.is::<SparkBase64>()
            || node_inner.is::<SparkBinaryPad>()
            || node_inner.is::<SparkTimeBucket>()
            || node_inner.is::<SparkApproxTopKEstimate>()
            || node_inner.is::<SparkKllFunction>()
            || node_inner.is::<SparkBinarySubstring>()
            || node_inner.is::<SparkBitCount>()
            || node_inner.is::<SparkBitGet>()
            || node_inner.is::<SparkBitwiseNot>()
            || node_inner.is::<SparkRint>()
            || node_inner.is::<SparkRound>()
            || node_inner.is::<SparkConcat>()
            || node_inner.is::<SparkConv>()
            || node_inner.is::<SparkCrc32>()
            || node_inner.is::<SparkDatePart>()
            || node_inner.is::<SparkDateTrunc>()
            || node_inner.is::<SparkDecode>()
            || node_inner.is::<SparkElt>()
            || node_inner.is::<SparkEncode>()
            || node_inner.is::<SparkExpm1>()
            || node_inner.is::<SparkFactorial>()
            || node_inner.is::<SparkHex>()
            || node_inner.is::<SparkDiv>()
            || node_inner.is::<SparkCastToVariant>()
            || node_inner.is::<SparkIsValidVariant>()
            || node_inner.is::<SparkIsVariantNullUdf>()
            || node_inner.is::<SparkVariantExplodeUdf>()
            || node_inner.is::<SparkToVariantObjectUdf>()
            || node_inner.is::<SparkSchemaOfVariantUdf>()
            || node_inner.is::<SparkLastDay>()
            || node_inner.is::<SparkYear>()
            || node_inner.is::<SparkLuhnCheck>()
            || node_inner.is::<SparkMakeDtInterval>()
            || node_inner.is::<SparkMakeInterval>()
            || node_inner.is::<SparkMakeTime>()
            || node_inner.is::<SparkTimeDiff>()
            || node_inner.is::<SparkTimeTrunc>()
            || node_inner.is::<SparkMakeYmInterval>()
            || node_inner.is::<SparkMask>()
            || node_inner.is::<SparkConcatWs>()
            || node_inner.is::<SparkMurmur3Hash>()
            || node_inner.is::<SparkRegexpExtract>()
            || node_inner.is::<SparkRegexpExtractAll>()
            || node_inner.is::<SparkReverse>()
            || node_inner.is::<SparkSchemaOfCsv>()
            || node_inner.is::<SchemaOfXml>()
            || node_inner.is::<SparkSchemaOfJson>()
            || node_inner.is::<SparkShuffle>()
            || node_inner.is::<SparkSha1>()
            || node_inner.is::<SparkSignum>()
            || node_inner.is::<SparkIsNan>()
            || node_inner.is::<SparkSqrt>()
            || node_inner.is::<SparkSentences>()
            || node_inner.is::<SparkSplit>()
            || node_inner.is::<SparkToBinary>()
            || node_inner.is::<WithMetadataFunc>()
            || node_inner.is::<SparkTryArithmetic>()
            || node_inner.is::<SparkTryAESDecrypt>()
            || node_inner.is::<SparkTryAESEncrypt>()
            || node_inner.is::<SparkTryParseUrl>()
            || node_inner.is::<SparkTryToBinary>()
            || node_inner.is::<HllSketchEstimateFunction>()
            || node_inner.is::<HllUnionFunction>()
            || node_inner.is::<InputFileBlockLengthFunc>()
            || node_inner.is::<InputFileBlockStartFunc>()
            || node_inner.is::<InputFileNameFunc>()
            || node_inner.is::<ThetaDifferenceFunction>()
            || node_inner.is::<ThetaIntersectionFunction>()
            || node_inner.is::<RangePartitionId>()
            || node_inner.is::<ThetaSketchEstimateFunction>()
            || node_inner.is::<ThetaUnionFunction>()
            || node_inner.is::<SparkUnbase64>()
            || node_inner.is::<SparkUniform>()
            || node_inner.is::<SparkUnHex>()
            || node_inner.is::<SparkVersion>()
            || node_inner.is::<SparkWidthBucket>()
            || node_inner.is::<SparkXxhash64>()
            || node_inner.is::<lakeserve_execution::row_fetch::FileKey>()
            || node_inner.is::<TryUrlDecode>()
            || node_inner.is::<UrlDecode>()
            || node_inner.is::<UrlEncode>()
            || node_inner.is::<Xpath>()
            || node_inner.is::<lakeserve_function::scalar::json::SparkGetJsonObject>()
            || matches!(node.name(), "date_part" | "datepart" | "extract")
            || node.name() == "json_as_text"
            || node.name() == "json_len"
            || node.name() == "json_length"
        {
            UdfKind::Standard(r#gen::StandardUdf {})
        } else if let Some(func) = node_inner.downcast_ref::<SparkMapFromArrays>() {
            UdfKind::SparkMapFromArrays(r#gen::SparkMapFromArraysUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<SparkMapFromEntries>() {
            UdfKind::SparkMapFromEntries(r#gen::SparkMapFromEntriesUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<StrToMap>() {
            UdfKind::StrToMap(r#gen::StrToMapUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<DropStructField>() {
            let field_names = func.field_names().to_vec();
            UdfKind::DropStructField(r#gen::DropStructFieldUdf { field_names })
        } else if let Some(_func) = node.inner().downcast_ref::<Explode>() {
            let name = node.name().to_string();
            UdfKind::Explode(r#gen::ExplodeUdf { name })
        } else if let Some(_func) = node.inner().downcast_ref::<XpathTyped>() {
            let name = node.name().to_string();
            UdfKind::XpathTyped(r#gen::XpathTypedUdf { name })
        } else if let Some(func) = node.inner().downcast_ref::<SparkToXml>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToXml(r#gen::SparkToXmlUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<SparkFromXml>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromXml(r#gen::SparkFromXmlUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<SparkUnixTimestamp>() {
            let session_timezone = func.session_timezone().to_string();
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkUnixTimestamp(r#gen::SparkUnixTimestampUdf {
                session_timezone,
                ansi_mode,
            })
        } else if let Some(timezone) = node_inner
            .downcast_ref::<SparkToUtf8>()
            .map(SparkToUtf8::timezone)
            .or_else(|| {
                node_inner
                    .downcast_ref::<SparkToLargeUtf8>()
                    .map(SparkToLargeUtf8::timezone)
            })
            .or_else(|| {
                node_inner
                    .downcast_ref::<SparkToUtf8View>()
                    .map(SparkToUtf8View::timezone)
            })
        {
            UdfKind::SparkToString(r#gen::SparkToStringUdf {
                timezone: timezone.map(|x| x.to_string()),
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkSequence>() {
            let session_timezone = func.session_timezone().to_string();
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkSequence(r#gen::SparkSequenceUdf {
                session_timezone,
                ansi_mode,
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkDateFormat>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkDateFormat(r#gen::SparkDateFormatUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<StructFunction>() {
            let field_names = func.field_names().to_vec();
            UdfKind::StructFunction(r#gen::StructFunctionUdf { field_names })
        } else if let Some(func) = node.inner().downcast_ref::<ArraysZip>() {
            let field_names = func.field_names().to_vec();
            UdfKind::ArraysZip(r#gen::ArraysZipUdf { field_names })
        } else if let Some(func) = node.inner().downcast_ref::<UpdateStructField>() {
            let field_names = func.field_names().to_vec();
            UdfKind::UpdateStructField(r#gen::UpdateStructFieldUdf { field_names })
        } else if let Some(func) = node.inner().downcast_ref::<TimestampNow>() {
            let session_timezone = func.session_timezone().to_string();
            let time_unit: gen_datafusion_common::TimeUnit = func.time_unit().into();
            let time_unit = time_unit.as_str_name().to_string();
            UdfKind::TimestampNow(r#gen::TimestampNowUdf {
                session_timezone,
                time_unit,
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkTimestamp>() {
            let timezone = func.timezone().map(|x| x.to_string());
            let is_try = func.is_try();
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkTimestamp(r#gen::SparkTimestampUdf {
                timezone,
                is_try,
                ansi_mode,
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkDate>() {
            let is_try = func.is_try();
            UdfKind::SparkDate(r#gen::SparkDateUdf { is_try })
        } else if let Some(func) = node.inner().downcast_ref::<SparkDecimalDivide>() {
            let ((left_precision, left_scale), (right_precision, right_scale)) = func.operands();
            UdfKind::SparkDecimalDivide(r#gen::SparkDecimalDivideUdf {
                left_precision: left_precision.into(),
                left_scale: left_scale.into(),
                right_precision: right_precision.into(),
                right_scale: right_scale.into(),
                fail_on_overflow: func.fail_on_overflow(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkDecimalArithmetic>() {
            use r#gen::spark_decimal_arithmetic_udf::Operation;
            let ((left_precision, left_scale), (right_precision, right_scale)) = func.operands();
            let operation = match func.operation() {
                DecimalOperation::Add => Operation::Add,
                DecimalOperation::Subtract => Operation::Subtract,
                DecimalOperation::Multiply => Operation::Multiply,
            };
            UdfKind::SparkDecimalArithmetic(r#gen::SparkDecimalArithmeticUdf {
                operation: operation.into(),
                left_precision: left_precision.into(),
                left_scale: left_scale.into(),
                right_precision: right_precision.into(),
                right_scale: right_scale.into(),
                fail_on_overflow: func.fail_on_overflow(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkTime>() {
            let is_try = func.is_try();
            UdfKind::SparkTime(r#gen::SparkTimeUdf { is_try })
        } else if let Some(func) = node.inner().downcast_ref::<SparkVariantGet>() {
            let safe = func.safe();
            UdfKind::SparkVariantGet(r#gen::SparkVariantGetUdf { safe })
        } else if let Some(func) = node.inner().downcast_ref::<SparkParseJson>() {
            let safe = func.safe();
            UdfKind::SparkParseJson(r#gen::SparkParseJsonUdf { safe })
        } else if let Some(func) = node.inner().downcast_ref::<SparkFromCSV>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromCsv(r#gen::SparkFromCsvUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<SparkToCsv>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToCsv(r#gen::SparkToCsvUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<SparkToJson>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToJson(r#gen::SparkToJsonUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<SparkFromJson>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromJson(r#gen::SparkFromJsonUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<SparkNextDay>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkNextDay(r#gen::SparkNextDayUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<SparkWindowBuckets>() {
            UdfKind::SparkWindowBuckets(r#gen::SparkWindowBucketsUdf {
                window_duration: func.window_duration(),
                slide_duration: func.slide_duration(),
                start_time: func.start_time(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkToNumber>() {
            let safe = func.safe();
            UdfKind::SparkToNumber(r#gen::SparkToNumberUdf { safe })
        } else if let Some(func) = node.inner().downcast_ref::<SparkToChar>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkToChar(r#gen::SparkToCharUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<SparkAbs>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkAbs(r#gen::SparkAbsUdf {
                ansi_mode,
                exact_spark_compatibility: func.exact_spark_compatibility,
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkBin>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkBin(r#gen::SparkBinUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<SparkPmod>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkPmod(r#gen::SparkPmodUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<SparkNegative>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkNegative(r#gen::SparkNegativeUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<SparkCeil>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkCeil(r#gen::SparkCeilUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<SparkFloor>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkFloor(r#gen::SparkFloorUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<SparkMakeTimestampNtz>() {
            let is_try = func.is_try();
            UdfKind::SparkMakeTimestampNtz(r#gen::SparkMakeTimestampNtzUdf { is_try })
        } else if let Some(func) = node.inner().downcast_ref::<ConvertTz>() {
            let classic = func.classic();
            let null_short_circuit = func.null_short_circuit();
            let mode = match func.mode() {
                ConvertTzMode::Function => r#gen::ConvertTzMode::Function,
                ConvertTzMode::Cast => r#gen::ConvertTzMode::Cast,
                ConvertTzMode::TryCast => r#gen::ConvertTzMode::TryCast,
            } as i32;
            UdfKind::ConvertTz(r#gen::ConvertTzUdf {
                classic,
                null_short_circuit,
                mode,
                output_timezone: func.output_timezone().map(|timezone| timezone.to_string()),
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkStructRename>() {
            let target_type = self.try_encode_data_type(func.target_type())?;
            UdfKind::SparkStructRename(r#gen::SparkStructRenameUdf { target_type })
        } else if DEFAULT_FUNCTIONS.contains_key(node.name()) {
            return Ok(());
        } else {
            // A function of the session alone, which no worker could decode: what calls it
            // stays on the coordinator.
            return plan_err!("the function {} is not known to workers", node.name());
        };
        let node = ExtendedScalarUdf {
            udf_kind: Some(udf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udf: {e}"))
    }

    pub(super) fn decode_udaf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
        // Coordinator-local tasks do not register default aggregate functions.
        if buf.is_empty() {
            static DEFAULT_FUNCTIONS: LazyLock<HashMap<String, Arc<AggregateUDF>>> =
                LazyLock::new(|| {
                    let mut functions = HashMap::new();
                    for udaf in SessionStateDefaults::default_aggregate_functions() {
                        for name in std::iter::once(udaf.name())
                            .chain(udaf.aliases().iter().map(String::as_str))
                        {
                            functions.insert(name.to_string(), Arc::clone(&udaf));
                        }
                    }
                    functions
                });
            if let Some(udaf) = DEFAULT_FUNCTIONS.get(name) {
                return Ok(Arc::clone(udaf));
            }
        }
        let udaf = ExtendedAggregateUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udaf: {e}"))?;
        let ExtendedAggregateUdf { udaf_kind } = udaf;
        match udaf_kind {
            Some(UdafKind::Standard(r#gen::StandardUdaf {})) => match name {
                "avg" => Ok(spark_avg_udaf()),
                "kll_sketch_agg_bigint" => Ok(Arc::new(AggregateUDF::from(
                    SparkKllAggregate::sketch(KllType::Bigint),
                ))),
                "kll_sketch_agg_double" => Ok(Arc::new(AggregateUDF::from(
                    SparkKllAggregate::sketch(KllType::Double),
                ))),
                "kll_sketch_agg_float" => Ok(Arc::new(AggregateUDF::from(
                    SparkKllAggregate::sketch(KllType::Float),
                ))),
                "kll_merge_agg_bigint" => Ok(Arc::new(AggregateUDF::from(
                    SparkKllAggregate::merge(KllType::Bigint),
                ))),
                "kll_merge_agg_double" => Ok(Arc::new(AggregateUDF::from(
                    SparkKllAggregate::merge(KllType::Double),
                ))),
                "kll_merge_agg_float" => Ok(Arc::new(AggregateUDF::from(
                    SparkKllAggregate::merge(KllType::Float),
                ))),
                "approx_top_k" => Ok(Arc::new(AggregateUDF::from(SparkApproxTopK::new()))),
                "approx_top_k_accumulate" => Ok(Arc::new(AggregateUDF::from(
                    SparkApproxTopKAccumulate::new(),
                ))),
                "approx_top_k_combine" => {
                    Ok(Arc::new(AggregateUDF::from(SparkApproxTopKCombine::new())))
                }
                "bitmap_and_agg" => Ok(Arc::new(AggregateUDF::from(BitmapAndAggFunction::new()))),
                "bitmap_construct_agg" => Ok(Arc::new(AggregateUDF::from(
                    BitmapConstructAggFunction::new(),
                ))),
                "bitmap_or_agg" => Ok(Arc::new(AggregateUDF::from(BitmapOrAggFunction::new()))),
                "spark_collect_set" => Ok(Arc::new(AggregateUDF::from(SparkCollectSet::new()))),
                "count_min_sketch" => {
                    Ok(Arc::new(AggregateUDF::from(CountMinSketchFunction::new())))
                }
                "grouping_id" => Ok(Arc::new(AggregateUDF::from(GroupingIdFunction::new()))),
                "histogram_numeric" => Ok(Arc::new(AggregateUDF::from(
                    HistogramNumericFunction::new(),
                ))),
                "hll_sketch_agg" => Ok(Arc::new(AggregateUDF::from(HllSketchAggFunction::new()))),
                "hll_union_agg" => Ok(Arc::new(AggregateUDF::from(HllUnionAggFunction::new()))),
                "kurtosis" => Ok(Arc::new(AggregateUDF::from(KurtosisFunction::new()))),
                "max" => Ok(datafusion::functions_aggregate::min_max::max_udaf()),
                "range_bounds" => Ok(Arc::new(AggregateUDF::from(RangeBounds::new()))),
                "max_by" => Ok(Arc::new(AggregateUDF::from(MaxByFunction::new()))),
                "min_by" => Ok(Arc::new(AggregateUDF::from(MinByFunction::new()))),
                "mode" => Ok(Arc::new(AggregateUDF::from(ModeFunction::new()))),
                MostFrequentValues::NAME => {
                    Ok(Arc::new(AggregateUDF::from(MostFrequentValues::new())))
                }
                "percentile" => Ok(Arc::new(AggregateUDF::from(PercentileFunction::new()))),
                "product" => Ok(Arc::new(AggregateUDF::from(ProductFunction::new()))),
                "regr_avgx" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::AvgX,
                    "regr_avgx",
                )))),
                "regr_avgy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::AvgY,
                    "regr_avgy",
                )))),
                "regr_count" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Count,
                    "regr_count",
                )))),
                "regr_intercept" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Intercept,
                    "regr_intercept",
                )))),
                "regr_r2" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::R2,
                    "regr_r2",
                )))),
                "regr_slope" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Slope,
                    "regr_slope",
                )))),
                "regr_sxx" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Sxx,
                    "regr_sxx",
                )))),
                "regr_sxy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Sxy,
                    "regr_sxy",
                )))),
                "regr_syy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Syy,
                    "regr_syy",
                )))),
                "schema_of_variant_agg" => Ok(Arc::new(AggregateUDF::from(
                    SchemaOfVariantAggFunction::new(),
                ))),
                "skewness" => Ok(Arc::new(AggregateUDF::from(SkewnessFunc::new()))),
                "theta_intersection_agg" => Ok(Arc::new(AggregateUDF::from(
                    ThetaIntersectionAggFunction::new(),
                ))),
                "iceberg_theta_sketch" => Ok(Arc::new(AggregateUDF::from(
                    lakeserve_function::aggregate::iceberg_theta_sketch::IcebergThetaSketchFunction::new(
                    ),
                ))),
                "iceberg_frequent_items" => Ok(Arc::new(AggregateUDF::from(
                    lakeserve_function::aggregate::iceberg_frequent_items::IcebergFrequentItemsFunction::new(),
                ))),
                "theta_sketch_agg" => {
                    Ok(Arc::new(AggregateUDF::from(ThetaSketchAggFunction::new())))
                }
                "theta_union_agg" => Ok(Arc::new(AggregateUDF::from(ThetaUnionAggFunction::new()))),
                "try_avg" => Ok(Arc::new(AggregateUDF::from(TryAvgFunction::new()))),
                "spark_checked_sum" => Ok(CheckedSum::udaf()),
                "sum_subtotals" => Ok(SumSubtotals::udaf()),
                "try_sum" => Ok(Arc::new(AggregateUDF::from(SparkTrySum::new()))),
                "vector_avg" => Ok(Arc::new(AggregateUDF::from(VectorAvg::new()))),
                "vector_sum" => Ok(Arc::new(AggregateUDF::from(VectorSum::new()))),
                _ => match TupleSketchAggregate::try_from_name(name) {
                    Some(f) => Ok(Arc::new(AggregateUDF::from(f))),
                    None => plan_err!("Could not find Aggregate Function: {name}"),
                },
            },
            Some(UdafKind::PercentileDisc(r#gen::PercentileDiscUdaf { ansi_mode })) => {
                Ok(Arc::new(AggregateUDF::from(PercentileDisc::new(ansi_mode))))
            }
            Some(UdafKind::ApproxPercentile(r#gen::ApproxPercentileUdaf {
                spark,
                percentages,
                is_array,
                accuracy,
            })) => {
                let algorithm = if spark {
                    PercentileAlgorithm::Spark
                } else {
                    PercentileAlgorithm::TDigest
                };
                let spec = PercentileSpec::new(percentages, is_array, accuracy);
                Ok(Arc::new(AggregateUDF::from(SparkApproxPercentile::new(
                    algorithm, spec,
                ))))
            }
            Some(UdafKind::State(r#gen::StateUdaf { name, function })) => {
                let function = self.try_decode_udaf(&name, &function)?;
                Ok(Arc::new(AggregateUDF::from(AggregateState::new(function))))
            }
            Some(UdafKind::Merge(r#gen::MergeUdaf {
                name,
                function,
                arg_schema,
            })) => {
                let function = self.try_decode_udaf(&name, &function)?;
                let arg_fields = try_decode_schema(&arg_schema)?.fields().to_vec();
                Ok(Arc::new(AggregateUDF::from(AggregateMerge::new(
                    function, arg_fields,
                ))))
            }
            None => plan_err!("ExtendedAggregateUdf: no UDF found for {name}"),
        }
    }

    pub(super) fn encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> Result<()> {
        let udaf_kind = if node
            .inner()
            .is::<datafusion::functions_aggregate::min_max::Max>()
            || node.inner().is::<SparkAvg>()
            || node.inner().is::<SparkKllAggregate>()
            || node.inner().is::<SparkApproxTopK>()
            || node.inner().is::<SparkApproxTopKAccumulate>()
            || node.inner().is::<SparkApproxTopKCombine>()
            || node.inner().is::<BitmapAndAggFunction>()
            || node.inner().is::<BitmapConstructAggFunction>()
            || node.inner().is::<BitmapOrAggFunction>()
            || node.inner().is::<CountMinSketchFunction>()
            || node.inner().is::<SparkCollectSet>()
            || node.inner().is::<GroupingIdFunction>()
            || node.inner().is::<HistogramNumericFunction>()
            || node.inner().is::<HllSketchAggFunction>()
            || node.inner().is::<HllUnionAggFunction>()
            || node.inner().is::<KurtosisFunction>()
            || node.inner().is::<MaxByFunction>()
            || node.inner().is::<MinByFunction>()
            || node.inner().is::<ModeFunction>()
            || node.inner().is::<MostFrequentValues>()
            || node.inner().is::<PercentileFunction>()
            || node.inner().is::<ProductFunction>()
            || node.inner().is::<Regr>()
            || node.inner().is::<SchemaOfVariantAggFunction>()
            || node.inner().is::<SkewnessFunc>()
            || node.inner().is::<RangeBounds>()
            || node.inner().is::<ThetaIntersectionAggFunction>()
            || node.inner().is::<ThetaSketchAggFunction>()
            || node
                .inner()
                .is::<lakeserve_function::aggregate::iceberg_theta_sketch::IcebergThetaSketchFunction>()
            || node
                .inner()
                .is::<lakeserve_function::aggregate::iceberg_frequent_items::IcebergFrequentItemsFunction>()
            || node.inner().is::<ThetaUnionAggFunction>()
            || node.inner().is::<TupleSketchAggregate>()
            || node.inner().is::<TryAvgFunction>()
            || node.inner().is::<CheckedSum>()
            || node.inner().is::<SumSubtotals>()
            || node.inner().is::<SparkTrySum>()
            || node.inner().is::<VectorAvg>()
            || node.inner().is::<VectorSum>()
        {
            UdafKind::Standard(r#gen::StandardUdaf {})
        } else if let Some(func) = node.inner().downcast_ref::<SparkApproxPercentile>() {
            let spec = func.spec();
            UdafKind::ApproxPercentile(r#gen::ApproxPercentileUdaf {
                spark: func.algorithm() == PercentileAlgorithm::Spark,
                percentages: spec.percentages(),
                is_array: spec.is_array(),
                accuracy: spec.accuracy(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PercentileDisc>() {
            UdafKind::PercentileDisc(r#gen::PercentileDiscUdaf {
                ansi_mode: func.ansi_mode(),
            })
        } else if let Some(state) = node.inner().downcast_ref::<AggregateState>() {
            let mut function = vec![];
            self.try_encode_udaf(state.function(), &mut function)?;
            UdafKind::State(r#gen::StateUdaf {
                name: state.function().name().to_string(),
                function,
            })
        } else if let Some(merge) = node.inner().downcast_ref::<AggregateMerge>() {
            let mut function = vec![];
            self.try_encode_udaf(merge.function(), &mut function)?;
            let arg_schema = Schema::new(merge.arg_fields().to_vec());
            UdafKind::Merge(r#gen::MergeUdaf {
                name: merge.function().name().to_string(),
                function,
                arg_schema: try_encode_schema(&arg_schema)?,
            })
        } else {
            return Ok(());
        };
        let node = ExtendedAggregateUdf {
            udaf_kind: Some(udaf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udaf: {e}"))
    }

    pub(super) fn decode_udwf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
        let udwf = ExtendedWindowUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udwf: {e}"))?;
        let ExtendedWindowUdf { udwf_kind } = udwf;
        match udwf_kind {
            Some(UdwfKind::Standard(r#gen::StandardUdwf {})) => match name {
                "cume_dist" => Ok(cume_dist_udwf()),
                "dense_rank" => Ok(dense_rank_udwf()),
                "first" | "first_value" => Ok(first_value_udwf()),
                "lag" => Ok(lag_udwf()),
                "last" | "last_value" => Ok(last_value_udwf()),
                "lead" => Ok(lead_udwf()),
                "nth_value" => Ok(nth_value_udwf()),
                "merge_sessions" => Ok(Arc::new(WindowUDF::from(SparkMergeSessions::new()))),
                "ntile" => Ok(Arc::new(WindowUDF::from(SparkNtile::new()))),
                ExponentialMean::NAME => Ok(Arc::new(WindowUDF::from(ExponentialMean::new()))),
                NullsInARow::NAME => Ok(Arc::new(WindowUDF::from(NullsInARow::new()))),
                "rank" => Ok(rank_udwf()),
                "row_number" => Ok(row_number_udwf()),
                "percent_rank" => Ok(percent_rank_udwf()),
                _ => plan_err!("Could not find Window Function: {name}"),
            },
            Some(UdwfKind::SparkFirstLastValue(r#gen::SparkFirstLastValueUdwf {
                first,
                ignore_nulls,
            })) => {
                let fun = if first {
                    SparkFirstLastValue::first(ignore_nulls)
                } else {
                    SparkFirstLastValue::last(ignore_nulls)
                };
                Ok(Arc::new(WindowUDF::from(fun)))
            }
            None => plan_err!("ExtendedWindowUdf: no UDWF found for {name}"),
        }
    }

    pub(super) fn encode_udwf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
        let udwf_kind = if node.inner().is::<SparkNtile>()
            || node.inner().is::<SparkMergeSessions>()
            || node.inner().is::<ExponentialMean>()
            || node.inner().is::<NullsInARow>()
        {
            UdwfKind::Standard(r#gen::StandardUdwf {})
        } else if let Some(func) = node.inner().downcast_ref::<SparkFirstLastValue>() {
            UdwfKind::SparkFirstLastValue(r#gen::SparkFirstLastValueUdwf {
                first: matches!(func.kind(), SparkFirstLastValueKind::First),
                ignore_nulls: func.ignore_nulls(),
            })
        } else if matches!(
            node.name(),
            "cume_dist"
                | "dense_rank"
                | "first"
                | "first_value"
                | "lag"
                | "last"
                | "last_value"
                | "lead"
                | "nth_value"
                | "rank"
                | "row_number"
                | "percent_rank"
        ) {
            UdwfKind::Standard(r#gen::StandardUdwf {})
        } else {
            return Ok(());
        };
        let node = ExtendedWindowUdf {
            udwf_kind: Some(udwf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udwf: {e}"))
    }
}
