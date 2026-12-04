use datafusion::common::{ResolvedTableReference, Result, exec_err};
use sqlparser::ast::ObjectType;

pub(crate) fn table_location<'a>(
    format: Option<&str>,
    paimon_location: Option<&'a str>,
    sd_location: Option<&'a str>,
) -> Option<&'a str> {
    if format.is_some_and(|s| s.eq_ignore_ascii_case("PAIMON")) {
        paimon_location.or(sd_location)
    } else {
        sd_location
    }
}

pub(crate) fn check_drop_type(
    name: &ResolvedTableReference,
    expected: ObjectType,
    table_type: Option<&str>,
) -> Result<()> {
    match (expected, table_type) {
        (ObjectType::Table, Some("MANAGED_TABLE" | "EXTERNAL_TABLE"))
        | (ObjectType::View, Some("VIRTUAL_VIEW")) => Ok(()),
        (expected, actual) => exec_err!(
            "Cannot DROP {expected} {name}: metastore type is {}",
            actual.unwrap_or("unknown")
        ),
    }
}
