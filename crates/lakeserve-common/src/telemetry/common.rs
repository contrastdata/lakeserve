use std::borrow::Cow;

use fastrace::Span;
use fastrace::collector::SpanContext;

/// Continue the active trace, or start a standalone trace when the caller supplied none.
pub fn span_with_parent_or_root(name: &'static str) -> Span {
    let span = Span::enter_with_local_parent(name);
    if SpanContext::from_span(&span).is_some() {
        span
    } else {
        Span::root(name, SpanContext::random())
    }
}

/// W3C Trace Context header names used for context propagation
/// among services.
pub struct ContextPropagationHeader;

impl ContextPropagationHeader {
    pub const TRACEPARENT: &'static str = "traceparent";
}

/// Common span attribute names.
/// Each name either follows the OpenTelemetry semantic conventions
/// or is specific to Lakeserve.
pub struct SpanAttribute;

impl SpanAttribute {
    pub const SPAN_KIND: &'static str = "span.kind";
    pub const OBJECT_STORE_INSTANCE: &'static str = "object_store.instance";
    pub const OBJECT_STORE_LOCATION: &'static str = "object_store.location";
    pub const OBJECT_STORE_FROM: &'static str = "object_store.from";
    pub const OBJECT_STORE_TO: &'static str = "object_store.to";
    pub const OBJECT_STORE_PREFIX: &'static str = "object_store.prefix";
    pub const OBJECT_STORE_OFFSET: &'static str = "object_store.offset";
    pub const OBJECT_STORE_OPTIONS: &'static str = "object_store.options";
    pub const OBJECT_STORE_RANGE: &'static str = "object_store.range";
    pub const OBJECT_STORE_RANGES: &'static str = "object_store.ranges";
    pub const OBJECT_STORE_SIZE: &'static str = "object_store.size";
    pub const OBJECT_STORE_SIZES: &'static str = "object_store.sizes";
    pub const EXCEPTION_MESSAGE: &'static str = "exception.message";
    pub const EXECUTION_PARTITION: &'static str = "execution.partition";
    pub const SESSION_ID: &'static str = "session.id";
}

/// The OpenTelemetry span kinds.
pub struct SpanKind;

impl SpanKind {
    pub const SERVER: &'static str = "server";
    pub const PRODUCER: &'static str = "producer";
    pub const CONSUMER: &'static str = "consumer";
}

/// A trait for associating an object with a span.
/// The extracted information from the associated object
/// can be used for span names and properties.
pub trait SpanAssociation {
    /// The name of the object associated with the span.
    fn name(&self) -> Cow<'static, str>;

    /// The properties of the object associated with the span.
    fn properties(&self) -> impl IntoIterator<Item = (Cow<'static, str>, Cow<'static, str>)>;
}

/// A key-value pair for metric attributes.
/// This is a restriction over [`opentelemetry::KeyValue`] to only allow
/// static string keys and clone-on-write string values.
pub type KeyValue = (&'static str, Cow<'static, str>);
