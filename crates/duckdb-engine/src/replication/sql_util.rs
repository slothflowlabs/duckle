//! Shared SQL literal escaping helpers for replication modules.

/// Quote a string as a standard single-quoted SQL literal, doubling embedded `'`.
pub(crate) fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use super::lit;

    #[test]
    fn escapes_single_quotes() {
        assert_eq!(lit("plain"), "'plain'");
        assert_eq!(lit("o'hare"), "'o''hare'");
        assert_eq!(lit(""), "''");
    }
}
