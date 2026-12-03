mod processor;
mod reporter;

pub const SYSTEM_EVENT_NAME: &str = "lakeserve.system";

pub use processor::SystemEventLogProcessor;
pub use reporter::SystemEventReporter;
