/// What a cast does with a value that does not convert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SparkCastMode {
    /// ANSI mode: fail.
    Fail,
    /// `try_cast`: NULL.
    Null,
    /// Without ANSI mode: NULL for a string, and Java's cast for a number.
    Legacy,
}

impl SparkCastMode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::Null => "null",
            Self::Legacy => "legacy",
        }
    }

    pub(crate) fn try_from_name(name: &str) -> Option<Self> {
        match name {
            "fail" => Some(Self::Fail),
            "null" => Some(Self::Null),
            "legacy" => Some(Self::Legacy),
            _ => None,
        }
    }
}
