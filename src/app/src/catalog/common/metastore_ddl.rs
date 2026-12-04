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
