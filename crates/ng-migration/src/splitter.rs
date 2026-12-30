use crate::{Dialect, MigrationError};

fn has_sql_content(statement: &str) -> bool {
    let bytes = statement.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index].is_ascii_whitespace() {
            index += 1;
            continue;
        }
        if bytes[index] == b'-' && bytes.get(index + 1).copied() == Some(b'-') {
            while index < bytes.len() && bytes[index] != b'\n' {
                index += 1;
            }
            continue;
        }
        if bytes[index] == b'#' {
            while index < bytes.len() && bytes[index] != b'\n' {
                index += 1;
            }
            continue;
        }
        if bytes[index] == b'/' && bytes.get(index + 1).copied() == Some(b'*') {
            index += 2;
            while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/') {
                index += 1;
            }
            if index + 1 < bytes.len() {
                index += 2;
            } else {
                break;
            }
            continue;
        }
        return true;
    }
    false
}

fn find_mysql_delimiter(buffer: &str, delimiter: &str) -> Option<usize> {
    let bytes = buffer.as_bytes();
    let delim = delimiter.as_bytes();
    let mut index = 0;
    let mut quote: Option<u8> = None;
    let mut line_comment = false;
    let mut block_comment = false;
    while index < bytes.len() {
        if line_comment {
            if bytes[index] == b'\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            if bytes[index] == b'*' && bytes.get(index + 1).copied() == Some(b'/') {
                block_comment = false;
                index += 2;
            } else {
                index += 1;
            }
            continue;
        }
        if let Some(active_quote) = quote {
            if bytes[index] == b'\\' && active_quote != b'`' {
                index += 2;
                continue;
            }
            if bytes[index] == active_quote {
                if active_quote != b'`' && bytes.get(index + 1).copied() == Some(active_quote) {
                    index += 2;
                    continue;
                }
                quote = None;
            }
            index += 1;
            continue;
        }
        if !delim.is_empty() && buffer[index..].starts_with(delimiter) {
            return Some(index);
        }
        match bytes[index] {
            b'\'' | b'"' | b'`' => {
                quote = Some(bytes[index]);
                index += 1;
            }
            b'-' if bytes.get(index + 1).copied() == Some(b'-') => {
                line_comment = true;
                index += 2;
            }
            b'#' => {
                line_comment = true;
                index += 1;
            }
            b'/' if bytes.get(index + 1).copied() == Some(b'*') => {
                block_comment = true;
                index += 2;
            }
            _ => index += 1,
        }
    }
    None
}

fn split_mysql(sql: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut delimiter = ";".to_string();
    let mut buffer = String::new();
    for line in sql.lines() {
        let trimmed = line.trim();
        if trimmed.len() > "delimiter ".len()
            && trimmed[.."delimiter ".len()].eq_ignore_ascii_case("delimiter ")
            && buffer.trim().is_empty()
        {
            let next = trimmed["delimiter ".len()..].trim();
            if !next.is_empty() {
                delimiter = next.to_string();
            }
            buffer.clear();
            continue;
        }
        buffer.push_str(line);
        buffer.push('\n');
        loop {
            let Some(position) = find_mysql_delimiter(&buffer, &delimiter) else {
                break;
            };
            let statement = buffer[..position].trim().to_string();
            if has_sql_content(&statement) {
                statements.push(statement);
            }
            let rest = buffer[position + delimiter.len()..].to_string();
            buffer = rest;
        }
    }
    let remaining = buffer.trim().to_string();
    if has_sql_content(&remaining) {
        statements.push(remaining);
    }
    statements
}

fn split_mssql(sql: &str) -> Vec<String> {
    let mut batches = Vec::new();
    let mut current = String::new();
    for line in sql.lines() {
        if line.trim().eq_ignore_ascii_case("GO") {
            let batch = current.trim().to_string();
            if has_sql_content(&batch) {
                batches.push(batch);
            }
            current.clear();
            continue;
        }
        current.push_str(line);
        current.push('\n');
    }
    let batch = current.trim().to_string();
    if has_sql_content(&batch) {
        batches.push(batch);
    }
    batches
}

/// Splits a migration script into dialect-appropriate execution batches.
pub fn split_script(dialect: Dialect, sql: &str) -> Result<Vec<String>, MigrationError> {
    if !has_sql_content(sql) {
        return Ok(Vec::new());
    }
    Ok(match dialect {
        Dialect::PostgreSql => vec![sql.trim().to_string()],
        Dialect::MySql => split_mysql(sql),
        Dialect::MsSql => split_mssql(sql),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_keeps_multiple_statements_in_one_batch() {
        let batches = split_script(
            Dialect::PostgreSql,
            "CREATE TABLE a (id int);\nINSERT INTO a VALUES (1);\n",
        )
        .unwrap();
        assert_eq!(batches.len(), 1);
        assert!(batches[0].contains("CREATE TABLE a"));
        assert!(batches[0].contains("INSERT INTO a"));
        assert!(
            split_script(Dialect::PostgreSql, "  -- only comment\n")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn mysql_handles_delimiter_blocks_and_comments() {
        let sql = r#"-- header comment
DROP FUNCTION IF EXISTS F;
DELIMITER |
CREATE FUNCTION F(x INT)
RETURNS INT
BEGIN
    DECLARE y INT DEFAULT 1;
    RETURN x + y;
END;
|
DELIMITER ;
INSERT INTO t VALUES ('a;b', "c|d");
"#;
        let statements = split_script(Dialect::MySql, sql).unwrap();
        assert_eq!(statements.len(), 3);
        assert!(statements[0].contains("DROP FUNCTION IF EXISTS F"));
        assert!(statements[1].contains("CREATE FUNCTION F"));
        assert!(statements[1].contains("RETURN x + y;"));
        assert!(statements[2].contains("INSERT INTO t VALUES ('a;b', \"c|d\")"));
    }

    #[test]
    fn mysql_handles_escaped_quotes_and_blocks() {
        let sql = "SELECT 'it\\'s; ok'; /* ; */ SELECT 2; # comment ;\nSELECT 3;";
        let statements = split_script(Dialect::MySql, sql).unwrap();
        assert_eq!(statements.len(), 3);
        assert!(statements[0].contains("SELECT 'it\\'s; ok'"));
        assert!(statements[1].contains("SELECT 2"));
        assert!(statements[2].contains("SELECT 3"));
        let empty = split_script(Dialect::MySql, "/* only comment */\n# x\n-- y\n").unwrap();
        assert!(empty.is_empty());
        let unterminated = split_script(Dialect::MySql, "SELECT 'abc").unwrap();
        assert_eq!(unterminated.len(), 1);
        let block_unterminated = split_script(Dialect::MySql, "/* abc").unwrap();
        assert!(block_unterminated.is_empty());
    }

    #[test]
    fn mssql_splits_on_go_lines() {
        let sql = "SELECT 1\nGO\n\nCREATE FUNCTION F() RETURNS INT AS BEGIN RETURN 1 END\nGO\n-- trailing comment\n";
        let batches = split_script(Dialect::MsSql, sql).unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0], "SELECT 1");
        assert!(batches[1].starts_with("CREATE FUNCTION F"));
        assert!(split_script(Dialect::MsSql, "GO\ngo\n").unwrap().is_empty());
    }
}
