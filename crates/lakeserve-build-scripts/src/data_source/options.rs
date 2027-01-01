use std::path::PathBuf;

use lazy_static::lazy_static;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use regex::Regex;
use serde::Deserialize;

lazy_static! {
    static ref KEY_PATTERN: Regex = {
        #[expect(clippy::unwrap_used)]
        Regex::new(r"^[a-z][a-z0-9_]*$").unwrap()
    };
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DefaultValue {
    value: String,
    parser: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionEntry {
    /// The key for the option.
    key: String,
    /// The option description in Markdown format.
    #[expect(unused)]
    description: String,
    /// The default value for the option, or [`None`] if the option does not have a default value.
    default: Option<DefaultValue>,
    /// Whether the generated options struct carries the option.
    supported: bool,
    /// For an unsupported option, the cause of the error returned when a read or write sets it
    /// with one of its `option` keys, or [`None`] if setting it is ignored. Table properties
    /// stay free-form: a `table_property` key is never rejected.
    #[serde(default)]
    reject: Option<String>,
    /// The Rust type for the option.
    rust_type: String,
    /// The scopes in which the option is applicable.
    /// Each scope corresponds to a data source operation (e.g. read or write).
    scopes: Vec<OptionScope>,
    /// The origins from which the option can be set.
    origins: Vec<OptionOrigin>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum OptionScope {
    Read,
    Write,
}

impl OptionEntry {
    /// Whether the option is a map of all keys with a prefix.
    fn is_prefix(&self) -> bool {
        self.origins
            .iter()
            .any(|origin| matches!(origin, OptionOrigin::Option { prefix: true, .. }))
    }
}

impl OptionScope {
    fn name(&self) -> &'static str {
        match self {
            OptionScope::Read => "Read",
            OptionScope::Write => "Write",
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum OptionOrigin {
    Option {
        keys: Vec<String>,
        #[serde(default)]
        case_sensitive: bool,
        /// Whether each key matches every option key that starts with it. The field is then a map
        /// of the rest of those keys, in lower case unless `case_sensitive`, to their values,
        /// and is empty by default.
        #[serde(default)]
        prefix: bool,
        parser: String,
    },
    TableProperty {
        keys: Vec<String>,
        #[serde(default)]
        case_sensitive: bool,
        parser: String,
    },
    TableLocation,
    AsOfTimestamp,
    AsOfIntegerVersion,
    AsOfStringVersion,
}

#[derive(Clone, Copy)]
#[expect(clippy::enum_variant_names)]
enum TemporalClauseKind {
    AsOfTimestamp,
    AsOfIntegerVersion,
    AsOfStringVersion,
}

#[derive(Clone, Copy)]
enum OptionKeyKind {
    Option,
    TableProperty,
}

/// Generates structs and trait implementations for data source options.
pub fn build_data_source_options(name: &str, kind: &str) -> Result<(), Box<dyn std::error::Error>> {
    let path = format!("data/options/{kind}.yaml");
    println!("cargo:rerun-if-changed={path}");

    let content = std::fs::read_to_string(path)?;
    let entries: Vec<OptionEntry> = serde_yaml::from_str(&content)?;

    for entry in &entries {
        if !KEY_PATTERN.is_match(&entry.key) {
            return Err(format!("invalid key: {}", entry.key).into());
        }
        validate_rejection(entry)?;
    }

    let read_tokens = generate_data_source_options(name, OptionScope::Read, &entries)?;
    let write_tokens = generate_data_source_options(name, OptionScope::Write, &entries)?;
    let tokens = quote! {
        #read_tokens
        #write_tokens
    };

    let out_dir = PathBuf::from(std::env::var("OUT_DIR")?).join("options");
    match std::fs::create_dir_all(&out_dir) {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(Box::new(e)),
    };
    std::fs::write(
        out_dir.join(format!("{kind}.rs")),
        prettyplease::unparse(&syn::parse2(tokens)?),
    )?;
    Ok(())
}

/// Checks that an entry with `reject` is unsupported and has an `option` origin to reject.
fn validate_rejection(entry: &OptionEntry) -> Result<(), Box<dyn std::error::Error>> {
    if entry.reject.is_none() {
        return Ok(());
    }
    if entry.supported {
        return Err(format!("supported option cannot be rejected: {}", entry.key).into());
    }
    if !entry
        .origins
        .iter()
        .any(|origin| matches!(origin, OptionOrigin::Option { .. }))
    {
        return Err(format!("rejected option has no option keys: {}", entry.key).into());
    }
    Ok(())
}

fn generate_data_source_options(
    name: &str,
    scope: OptionScope,
    entries: &[OptionEntry],
) -> Result<TokenStream, Box<dyn std::error::Error>> {
    let scope_entries: Vec<&OptionEntry> = entries
        .iter()
        .filter(|e| e.scopes.contains(&scope) && e.supported)
        .collect();
    let rejected_entries: Vec<&OptionEntry> = entries
        .iter()
        .filter(|e| e.scopes.contains(&scope) && !e.supported && e.reject.is_some())
        .collect();
    let scope_name = scope.name();

    let options = generate_options_struct(name, scope_name, &scope_entries)?;
    let partial_options = generate_partial_options_struct(name, scope_name, &scope_entries)?;
    let partial_impl = generate_partial_options_impl(name, scope_name, &scope_entries)?;
    let build_impl =
        generate_build_partial_options_impl(name, scope_name, &scope_entries, &rejected_entries)?;

    Ok(quote! {
        #options
        #partial_options
        #partial_impl
        #build_impl
    })
}

/// Generates the final (non-optional) options struct.
fn generate_options_struct(
    name: &str,
    scope: &str,
    entries: &[&OptionEntry],
) -> Result<TokenStream, Box<dyn std::error::Error>> {
    let struct_name = format_ident!("{name}{scope}Options");
    let fields = entries
        .iter()
        .map(|entry| -> Result<TokenStream, syn::Error> {
            let field = format_ident!("{}", entry.key);
            let rust_type: syn::Type = syn::parse_str(&entry.rust_type)?;
            Ok(quote! { pub #field: #rust_type, })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(quote! {
        #[derive(Debug, Clone, PartialEq)]
        pub struct #struct_name {
            #(#fields)*
        }
    })
}

/// Generates the partial (all-optional) options struct.
fn generate_partial_options_struct(
    name: &str,
    scope: &str,
    entries: &[&OptionEntry],
) -> Result<TokenStream, Box<dyn std::error::Error>> {
    let struct_name = format_ident!("{name}{scope}PartialOptions");
    let fields = entries
        .iter()
        .map(|entry| -> Result<TokenStream, syn::Error> {
            let field = format_ident!("{}", entry.key);
            let rust_type: syn::Type = syn::parse_str(&entry.rust_type)?;
            Ok(quote! { pub #field: Option<#rust_type>, })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(quote! {
        #[derive(Debug, Clone, Default)]
        pub struct #struct_name {
            #(#fields)*
        }
    })
}

/// Generates `impl PartialOptions for {Name}{Scope}PartialOptions`.
fn generate_partial_options_impl(
    name: &str,
    scope: &str,
    entries: &[&OptionEntry],
) -> Result<TokenStream, Box<dyn std::error::Error>> {
    let partial_options_name = format_ident!("{name}{scope}PartialOptions");
    let options_name = format_ident!("{name}{scope}Options");

    let has_defaults = entries.iter().any(|e| e.default.is_some());

    let initialize_fields = entries
        .iter()
        .map(|entry| -> Result<TokenStream, syn::Error> {
            let field = format_ident!("{}", entry.key);
            if let Some(default) = &entry.default {
                let parser: syn::Path = syn::parse_str(&default.parser)?;
                let key = &entry.key;
                let value = &default.value;
                Ok(quote! {
                    #field: Some(#parser(#key, #value).expect("valid default value")),
                })
            } else {
                Ok(quote! { #field: None, })
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    let merge_fields = entries.iter().map(|entry| {
        let field = format_ident!("{}", entry.key);
        if entry.is_prefix() {
            return quote! {
                if let Some(v) = other.#field {
                    self.#field.get_or_insert_with(Default::default).extend(v);
                }
            };
        }
        quote! {
            if let Some(v) = other.#field { self.#field = Some(v); }
        }
    });

    let other_param = if entries.is_empty() {
        quote! { _other: Self }
    } else {
        quote! { other: Self }
    };

    let finalize_fields = entries.iter().map(|entry| {
        let field = format_ident!("{}", entry.key);
        let key = &entry.key;
        if entry.is_prefix() {
            return quote! { #field: self.#field.unwrap_or_default(), };
        }
        quote! {
            #field: self.#field.ok_or(crate::error::DataSourceError::MissingOption { key: #key })?,
        }
    });

    let initialize_lint = if has_defaults {
        quote! {
            #[expect(clippy::expect_used)]
        }
    } else {
        quote! {}
    };

    Ok(quote! {
        impl crate::options::PartialOptions for #partial_options_name {
            type Options = #options_name;

            #initialize_lint
            fn initialize() -> Self {
                Self {
                    #(#initialize_fields)*
                }
            }

            fn merge(&mut self, #other_param) {
                #(#merge_fields)*
            }

            fn finalize(self) -> crate::error::DataSourceResult<#options_name> {
                Ok(#options_name {
                    #(#finalize_fields)*
                })
            }
        }
    })
}

/// Generates `impl BuildPartialOptions<{Name}{Scope}PartialOptions> for OptionLayer`.
///
/// `rejected` are the unsupported entries whose `option` keys make the layer an error.
fn generate_build_partial_options_impl(
    name: &str,
    scope: &str,
    entries: &[&OptionEntry],
    rejected: &[&OptionEntry],
) -> Result<TokenStream, Box<dyn std::error::Error>> {
    let partial_options_name = format_ident!("{name}{scope}PartialOptions");

    let option_assignments = build_key_statements(entries, OptionKeyKind::Option)?;
    let table_property_assignments = build_key_statements(entries, OptionKeyKind::TableProperty)?;
    // Rejections come first, so that a rejected key fails as unsupported before any parser
    // sees its value.
    let mut option_statements = build_rejection_statements(rejected)?;
    option_statements.extend(option_assignments.iter().cloned());
    let option_list_arm = build_key_match_arm(option_statements, OptionKeyKind::Option);
    let table_property_list_arm = build_key_match_arm(
        table_property_assignments.clone(),
        OptionKeyKind::TableProperty,
    );
    let table_location_arm = build_table_location_match_arm(entries)?;
    let timestamp_arm =
        build_temporal_clause_match_arm(entries, TemporalClauseKind::AsOfTimestamp)?;
    let integer_version_arm =
        build_temporal_clause_match_arm(entries, TemporalClauseKind::AsOfIntegerVersion)?;
    let string_version_arm =
        build_temporal_clause_match_arm(entries, TemporalClauseKind::AsOfStringVersion)?;

    let arms = [
        &option_list_arm,
        &table_property_list_arm,
        &table_location_arm,
        &timestamp_arm,
        &integer_version_arm,
        &string_version_arm,
    ];
    let has_any_arm = arms.iter().any(|arm| !arm.is_empty());
    let all_arms_present = arms.iter().all(|arm| !arm.is_empty());
    // An option list arm that only rejects keys leaves `result` as it is.
    let assigns_result = !option_assignments.is_empty()
        || !table_property_assignments.is_empty()
        || !table_location_arm.is_empty()
        || !timestamp_arm.is_empty()
        || !integer_version_arm.is_empty()
        || !string_version_arm.is_empty();

    let result_binding = if assigns_result {
        quote! { let mut result = #partial_options_name::default(); }
    } else {
        quote! { let result = #partial_options_name::default(); }
    };

    // When not all arms are present, build an explicit fallback arm with the unhandled variants
    // rather than using `_ => {}`. This avoids `clippy::single_match` (which fires for
    // `match { Pat => body, _ => {} }` and suggests using `if let` instead).
    let fallback_arm = if has_any_arm && !all_arms_present {
        let mut fallback_patterns: Vec<TokenStream> = Vec::new();
        if option_list_arm.is_empty() {
            fallback_patterns
                .push(quote! { lakeserve_source::datasource::OptionLayer::OptionList { .. } });
        }
        if table_property_list_arm.is_empty() {
            fallback_patterns.push(
                quote! { lakeserve_source::datasource::OptionLayer::TablePropertyList { .. } },
            );
        }
        if table_location_arm.is_empty() {
            fallback_patterns
                .push(quote! { lakeserve_source::datasource::OptionLayer::TableLocation { .. } });
        }
        if timestamp_arm.is_empty() {
            fallback_patterns
                .push(quote! { lakeserve_source::datasource::OptionLayer::AsOfTimestamp { .. } });
        }
        if integer_version_arm.is_empty() {
            fallback_patterns.push(
                quote! { lakeserve_source::datasource::OptionLayer::AsOfIntegerVersion { .. } },
            );
        }
        if string_version_arm.is_empty() {
            fallback_patterns.push(
                quote! { lakeserve_source::datasource::OptionLayer::AsOfStringVersion { .. } },
            );
        }
        quote! { #(#fallback_patterns)|* => {} }
    } else {
        quote! {}
    };

    let matching = if has_any_arm {
        quote! {
            match self {
                #option_list_arm
                #table_property_list_arm
                #table_location_arm
                #timestamp_arm
                #integer_version_arm
                #string_version_arm
                #fallback_arm
            }
        }
    } else {
        quote! {}
    };

    Ok(quote! {
        impl crate::options::BuildPartialOptions<#partial_options_name>
            for lakeserve_source::datasource::OptionLayer
        {
            fn build_partial_options(
                self,
            ) -> crate::error::DataSourceResult<#partial_options_name> {
                #result_binding
                #matching
                Ok(result)
            }
        }
    })
}

/// Returns the statements that set the fields of `entries` from the keys of an
/// `OptionLayer::OptionList` or `OptionLayer::TablePropertyList`.
fn build_key_statements(
    entries: &[&OptionEntry],
    kind: OptionKeyKind,
) -> Result<Vec<TokenStream>, Box<dyn std::error::Error>> {
    let mut statements = Vec::new();
    for entry in entries {
        for origin in &entry.origins {
            let (keys, case_sensitive, prefix, parser) = match (origin, kind) {
                (
                    OptionOrigin::Option {
                        keys,
                        case_sensitive,
                        prefix,
                        parser,
                    },
                    OptionKeyKind::Option,
                ) => (keys, *case_sensitive, *prefix, parser),
                (
                    OptionOrigin::TableProperty {
                        keys,
                        case_sensitive,
                        parser,
                    },
                    OptionKeyKind::TableProperty,
                ) => (keys, *case_sensitive, false, parser),
                _ => continue,
            };
            let field = format_ident!("{}", entry.key);
            let parser_path: syn::Path = syn::parse_str(parser)?;
            if prefix {
                statements.extend(build_prefix_statements(
                    &field,
                    keys,
                    case_sensitive,
                    &parser_path,
                ));
                continue;
            }
            let condition = build_key_condition(keys, case_sensitive, prefix);
            statements.push(quote! {
                if #condition {
                    result.#field = Some(#parser_path(&key, &value)?);
                }
            });
        }
    }
    Ok(statements)
}

/// Returns the statements that add the keys that start with one of `prefixes` to the map `field`.
fn build_prefix_statements(
    field: &proc_macro2::Ident,
    prefixes: &[String],
    case_sensitive: bool,
    parser: &syn::Path,
) -> Vec<TokenStream> {
    prefixes
        .iter()
        .map(|prefix| {
            let condition = build_key_condition(std::slice::from_ref(prefix), case_sensitive, true);
            let len = proc_macro2::Literal::usize_unsuffixed(prefix.len());
            let rest = if case_sensitive {
                quote! { key[#len..].to_string() }
            } else {
                quote! { key[#len..].to_ascii_lowercase() }
            };
            quote! {
                if #condition {
                    result
                        .#field
                        .get_or_insert_with(Default::default)
                        .insert(#rest, #parser(&key, &value)?);
                }
            }
        })
        .collect()
}

/// Returns the statements that fail an `OptionLayer::OptionList` setting one of the `option`
/// keys of the `rejected` entries.
fn build_rejection_statements(
    rejected: &[&OptionEntry],
) -> Result<Vec<TokenStream>, Box<dyn std::error::Error>> {
    let mut statements = Vec::new();
    for entry in rejected {
        let cause = entry
            .reject
            .as_deref()
            .ok_or_else(|| format!("option is not rejected: {}", entry.key))?;
        for origin in &entry.origins {
            if let OptionOrigin::Option {
                keys,
                case_sensitive,
                prefix,
                parser: _,
            } = origin
            {
                let condition = build_key_condition(keys, *case_sensitive, *prefix);
                statements.push(quote! {
                    if #condition {
                        return Err(crate::error::DataSourceError::InvalidOption {
                            key,
                            value,
                            cause: Some(#cause.to_string()),
                        });
                    }
                });
            }
        }
    }
    Ok(statements)
}

/// Returns a match arm for `OptionLayer::OptionList` or `OptionLayer::TablePropertyList`
/// running `statements` for each key, or an empty token stream if there are none.
fn build_key_match_arm(statements: Vec<TokenStream>, kind: OptionKeyKind) -> TokenStream {
    if statements.is_empty() {
        return quote! {};
    }
    let variant = match kind {
        OptionKeyKind::Option => {
            quote! { lakeserve_source::datasource::OptionLayer::OptionList { items } }
        }
        OptionKeyKind::TableProperty => {
            quote! { lakeserve_source::datasource::OptionLayer::TablePropertyList { items } }
        }
    };
    quote! {
        #variant => {
            for (key, value) in items {
                #(#statements)*
            }
        }
    }
}

/// Builds a key comparison condition for use in generated `if` statements. With `prefix`, a
/// key matches every option key that starts with it.
fn build_key_condition(keys: &[String], case_sensitive: bool, prefix: bool) -> TokenStream {
    if prefix {
        let conditions: Vec<_> = keys
            .iter()
            .map(|k| {
                if case_sensitive {
                    quote! { key.starts_with(#k) }
                } else {
                    let len = proc_macro2::Literal::usize_unsuffixed(k.len());
                    quote! { key.get(..#len).is_some_and(|head| head.eq_ignore_ascii_case(#k)) }
                }
            })
            .collect();
        quote! { #(#conditions)||* }
    } else if case_sensitive {
        let conditions: Vec<_> = keys.iter().map(|k| quote! { key == #k }).collect();
        quote! { #(#conditions)||* }
    } else {
        let conditions: Vec<_> = keys
            .iter()
            .map(|k| quote! { key.eq_ignore_ascii_case(#k) })
            .collect();
        quote! { #(#conditions)||* }
    }
}

/// Returns the match arm for `OptionLayer::TableLocation`, or an empty token stream
/// if there are no relevant entries.
fn build_table_location_match_arm(
    entries: &[&OptionEntry],
) -> Result<TokenStream, Box<dyn std::error::Error>> {
    let mut statements = Vec::new();
    for entry in entries {
        for origin in &entry.origins {
            if let OptionOrigin::TableLocation = origin {
                let field = format_ident!("{}", entry.key);
                statements.push(quote! {
                    result.#field = Some(value);
                });
            }
        }
    }
    if statements.is_empty() {
        return Ok(quote! {});
    }
    Ok(quote! {
        lakeserve_source::datasource::OptionLayer::TableLocation { value } => {
            #(#statements)*
        }
    })
}

/// Returns the match arm for the given [`TemporalClauseKind`], or an empty token stream
/// if there are no relevant entries.
fn build_temporal_clause_match_arm(
    entries: &[&OptionEntry],
    kind: TemporalClauseKind,
) -> Result<TokenStream, Box<dyn std::error::Error>> {
    let mut statements = Vec::new();
    for entry in entries {
        for origin in &entry.origins {
            if !matches!(
                (origin, kind),
                (
                    OptionOrigin::AsOfTimestamp,
                    TemporalClauseKind::AsOfTimestamp
                ) | (
                    OptionOrigin::AsOfIntegerVersion,
                    TemporalClauseKind::AsOfIntegerVersion
                ) | (
                    OptionOrigin::AsOfStringVersion,
                    TemporalClauseKind::AsOfStringVersion
                )
            ) {
                continue;
            }
            let field = format_ident!("{}", entry.key);
            statements.push(quote! {
                result.#field = Some(value);
            });
        }
    }
    if statements.is_empty() {
        return Ok(quote! {});
    }
    let variant = match kind {
        TemporalClauseKind::AsOfTimestamp => {
            quote! { lakeserve_source::datasource::OptionLayer::AsOfTimestamp { value } }
        }
        TemporalClauseKind::AsOfIntegerVersion => {
            quote! {
                lakeserve_source::datasource::OptionLayer::AsOfIntegerVersion { value }
            }
        }
        TemporalClauseKind::AsOfStringVersion => {
            quote! {
                lakeserve_source::datasource::OptionLayer::AsOfStringVersion { value }
            }
        }
    };
    Ok(quote! {
        #variant => {
            #(#statements)*
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENTRIES: &str = r#"
- key: snapshot_id
  description: Snapshot to read.
  default:
    value: ""
    parser: crate::options::parsers::parse_optional_i64
  supported: true
  rust_type: "Option<i64>"
  scopes: [read]
  origins:
    - type: option
      keys: [snapshot-id]
      parser: crate::options::parsers::parse_optional_i64
- key: start_snapshot_id
  description: Incremental scans.
  supported: false
  reject: incremental scans are not supported
  rust_type: "Option<i64>"
  scopes: [read]
  origins:
    - type: option
      keys: [start-snapshot-id]
      parser: crate::options::parsers::parse_optional_i64
- key: snapshot_property
  description: Snapshot summary properties.
  supported: false
  reject: snapshot properties are not supported
  rust_type: String
  scopes: [write]
  origins:
    - type: option
      keys: [snapshot-property.]
      prefix: true
      parser: crate::options::parsers::parse_string
- key: split_size
  description: Split size.
  supported: false
  rust_type: "Option<u64>"
  scopes: [read]
  origins:
    - type: option
      keys: [split-size]
      parser: crate::options::parsers::parse_optional_u64
"#;

    fn generate(
        entries: &[OptionEntry],
        scope: OptionScope,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let tokens = generate_data_source_options("Test", scope, entries)?;
        Ok(prettyplease::unparse(&syn::parse2(tokens)?))
    }

    #[test]
    fn rejected_option_keys_return_an_error() -> Result<(), Box<dyn std::error::Error>> {
        let entries: Vec<OptionEntry> = serde_yaml::from_str(ENTRIES)?;
        let read = generate(&entries, OptionScope::Read)?;
        assert!(read.contains(r#"key.eq_ignore_ascii_case("start-snapshot-id")"#));
        // The formatter may break the expression that holds the cause over lines.
        assert!(read.contains(r#""incremental scans are not supported""#));
        assert!(read.contains("return Err(crate::error::DataSourceError::InvalidOption"));
        // An unsupported entry without `reject` is ignored, and so is any unknown key.
        assert!(!read.contains("split-size"));
        // A rejection belongs to the scopes of its entry.
        assert!(!read.contains("snapshot-property."));
        let write = generate(&entries, OptionScope::Write)?;
        assert!(write.contains(".get(..18)"));
        assert!(write.contains(r#"eq_ignore_ascii_case("snapshot-property.")"#));
        assert!(!write.contains("start-snapshot-id"));
        Ok(())
    }

    #[test]
    fn a_prefix_collects_its_keys() -> Result<(), Box<dyn std::error::Error>> {
        let entries = ENTRIES.replace(
            "  supported: false\n  reject: snapshot properties are not supported\n",
            "  supported: true\n",
        );
        let entries: Vec<OptionEntry> = serde_yaml::from_str(&entries)?;
        let write = generate(&entries, OptionScope::Write)?;
        assert!(write.contains("key[18..].to_ascii_lowercase()"), "{write}");
        assert!(write.contains(".extend(v)"), "{write}");
        assert!(
            write.contains("snapshot_property: self.snapshot_property.unwrap_or_default()"),
            "{write}"
        );
        Ok(())
    }

    #[test]
    fn ignored_entries_generate_nothing() -> Result<(), Box<dyn std::error::Error>> {
        let entries: Vec<OptionEntry> = serde_yaml::from_str(ENTRIES)?;
        let without_ignored: Vec<OptionEntry> = serde_yaml::from_str(ENTRIES)?;
        let without_ignored: Vec<OptionEntry> = without_ignored
            .into_iter()
            .filter(|entry| entry.supported || entry.reject.is_some())
            .collect();
        assert_eq!(
            generate(&entries, OptionScope::Read)?,
            generate(&without_ignored, OptionScope::Read)?
        );
        Ok(())
    }

    #[test]
    fn rejections_alone_leave_the_result_unchanged() -> Result<(), Box<dyn std::error::Error>> {
        let entries: Vec<OptionEntry> = serde_yaml::from_str(ENTRIES)?;
        let rejected: Vec<OptionEntry> = entries
            .into_iter()
            .filter(|entry| entry.reject.is_some())
            .collect();
        let write = generate(&rejected, OptionScope::Write)?;
        assert!(write.contains("let result = "));
        assert!(!write.contains("let mut result"));
        assert!(write.contains("return Err(crate::error::DataSourceError::InvalidOption"));
        Ok(())
    }

    #[test]
    fn rejection_requires_an_unsupported_option_key() -> Result<(), Box<dyn std::error::Error>> {
        let supported: Vec<OptionEntry> = serde_yaml::from_str(
            r#"
- key: snapshot_id
  description: Snapshot to read.
  supported: true
  reject: not supported
  rust_type: "Option<i64>"
  scopes: [read]
  origins:
    - type: option
      keys: [snapshot-id]
      parser: crate::options::parsers::parse_optional_i64
"#,
        )?;
        assert!(
            supported
                .iter()
                .any(|entry| validate_rejection(entry).is_err())
        );
        let property: Vec<OptionEntry> = serde_yaml::from_str(
            r#"
- key: gc_enabled
  description: Garbage collection.
  supported: false
  reject: not supported
  rust_type: bool
  scopes: [write]
  origins:
    - type: table_property
      keys: [gc.enabled]
      parser: crate::options::parsers::parse_bool
"#,
        )?;
        assert!(
            property
                .iter()
                .any(|entry| validate_rejection(entry).is_err())
        );
        Ok(())
    }
}
