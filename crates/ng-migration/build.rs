use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

struct Entry {
    dialect: String,
    phase: String,
    version: String,
    filename: String,
    script_id: String,
    path: String,
    checksum: String,
}

fn version_key(name: &str) -> (Vec<u64>, String) {
    let numbers = name
        .split(['.', '-'])
        .map(|part| part.parse::<u64>().unwrap_or(u64::MAX))
        .collect();
    (numbers, name.to_string())
}

fn collect_phase(
    base: &Path,
    dialect: &str,
    phase: &str,
    entries: &mut Vec<Entry>,
) -> Result<(), String> {
    if !base.is_dir() {
        return Ok(());
    }
    let mut version_dirs: Vec<PathBuf> = fs::read_dir(base)
        .map_err(|error| error.to_string())?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.is_dir())
        .collect();
    version_dirs.sort_by_key(|path| {
        version_key(
            path.file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default(),
        )
    });
    for version_dir in version_dirs {
        let version = version_dir
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_string();
        let mut files: Vec<PathBuf> = fs::read_dir(&version_dir)
            .map_err(|error| error.to_string())?
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.is_file())
            .collect();
        files.sort_by_key(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default()
                .to_string()
        });
        for file in files {
            let filename = file
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default()
                .to_string();
            let content = fs::read(&file).map_err(|error| error.to_string())?;
            let mut hasher = Sha256::new();
            hasher.update(&content);
            let checksum = hasher
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let absolute = fs::canonicalize(&file)
                .map_err(|error| error.to_string())?
                .to_string_lossy()
                .replace('\\', "/");
            entries.push(Entry {
                dialect: dialect.to_string(),
                phase: phase.to_string(),
                version: version.clone(),
                filename: filename.clone(),
                script_id: format!("{phase}/{version}/{filename}"),
                path: absolute,
                checksum,
            });
        }
    }
    Ok(())
}


fn strip_comments(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    let mut quote: Option<u8> = None;
    while index < bytes.len() {
        if let Some(active) = quote {
            let byte = bytes[index];
            output.push(byte as char);
            if byte == b'\\' && active != b'`' && index + 1 < bytes.len() {
                index += 1;
                output.push(bytes[index] as char);
            } else if byte == active {
                quote = None;
            }
            index += 1;
            continue;
        }
        if bytes[index] == b'\'' || bytes[index] == b'"' || bytes[index] == b'`' {
            quote = Some(bytes[index]);
            output.push(bytes[index] as char);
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
            while index + 1 < bytes.len()
                && !(bytes[index] == b'*' && bytes[index + 1] == b'/')
            {
                index += 1;
            }
            index = (index + 2).min(bytes.len());
            output.push(' ');
            continue;
        }
        let ch = bytes[index] as char;
        output.push(ch);
        index += 1;
    }
    output
}

fn extract_names(sql: &str) -> (Vec<String>, Vec<String>, Vec<String>) {
    let lower = sql.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut creates = Vec::new();
    let mut drops = Vec::new();
    let mut renames = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        if lower[index..].starts_with("create table") {
            let mut cursor = index + "create table".len();
            cursor = skip_ws(bytes, cursor);
            if lower[cursor..].starts_with("if not exists") {
                cursor += "if not exists".len();
                cursor = skip_ws(bytes, cursor);
            }
            if let Some(name) = read_identifier(bytes, cursor) {
                creates.push(name);
            }
        } else if lower[index..].starts_with("drop table") {
            let mut cursor = index + "drop table".len();
            cursor = skip_ws(bytes, cursor);
            if lower[cursor..].starts_with("if exists") {
                cursor += "if exists".len();
                cursor = skip_ws(bytes, cursor);
            }
            if let Some(name) = read_identifier(bytes, cursor) {
                drops.push(name);
            }
        } else if lower[index..].starts_with("alter table") {
            let mut cursor = index + "alter table".len();
            cursor = skip_ws(bytes, cursor);
            if lower[cursor..].starts_with("if exists") {
                cursor += "if exists".len();
                cursor = skip_ws(bytes, cursor);
            }
            if lower[cursor..].starts_with("only") {
                cursor += "only".len();
                cursor = skip_ws(bytes, cursor);
            }
            if let Some(old) = read_identifier(bytes, cursor) {
                let mut after = cursor + identifier_len(bytes, cursor);
                after = skip_ws(bytes, after);
                if lower[after..].starts_with("rename to") {
                    after += "rename to".len();
                    after = skip_ws(bytes, after);
                    if let Some(new) = read_identifier(bytes, after) {
                        renames.push(format!("{old}->{new}"));
                    }
                }
            }
        } else if lower[index..].starts_with("rename table") {
            let mut cursor = index + "rename table".len();
            cursor = skip_ws(bytes, cursor);
            if let Some(old) = read_identifier(bytes, cursor) {
                let mut after = cursor + identifier_len(bytes, cursor);
                after = skip_ws(bytes, after);
                if lower[after..].starts_with("to") {
                    after += "to".len();
                    after = skip_ws(bytes, after);
                    if let Some(new) = read_identifier(bytes, after) {
                        renames.push(format!("{old}->{new}"));
                    }
                }
            }
        }
        index += 1;
    }
    (creates, drops, renames)
}

fn extract_functions(sql: &str) -> Vec<String> {
    let lower = sql.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut names = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        let mut matched = false;
        for prefix in ["create or replace function", "create or alter function", "create function", "create or replace procedure", "create or alter procedure", "create procedure"] {
            if lower[index..].starts_with(prefix) {
                let mut cursor = index + prefix.len();
                cursor = skip_ws(bytes, cursor);
                if lower[cursor..].starts_with("if not exists") {
                    cursor += "if not exists".len();
                    cursor = skip_ws(bytes, cursor);
                }
                if let Some(name) = read_identifier(bytes, cursor) {
                    names.push(name);
                }
                matched = true;
            }
        }
        if matched {
            index += 1;
            continue;
        }
        index += 1;
    }
    names
}

fn skip_ws(bytes: &[u8], mut cursor: usize) -> usize {
    while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
        cursor += 1;
    }
    cursor
}

fn identifier_len(bytes: &[u8], start: usize) -> usize {
    let open = match bytes.get(start).copied() {
        Some(b'`') => Some(b'`'),
        Some(b'"') => Some(b'"'),
        Some(b'[') => Some(b']'),
        _ => None,
    };
    if let Some(close) = open {
        let mut cursor = start + 1;
        while cursor < bytes.len() && bytes[cursor] != close {
            cursor += 1;
        }
        return (cursor + 1).min(bytes.len()) - start;
    }
    let mut cursor = start;
    while cursor < bytes.len()
        && (bytes[cursor].is_ascii_alphanumeric() || matches!(bytes[cursor], b'_' | b'.' | b'$'))
    {
        cursor += 1;
    }
    cursor - start
}

fn read_identifier(bytes: &[u8], start: usize) -> Option<String> {
    let len = identifier_len(bytes, start);
    if len == 0 {
        return None;
    }
    let text = std::str::from_utf8(&bytes[start..start + len]).ok()?;
    let trimmed = text.trim_matches(|ch| matches!(ch, '`' | '"' | '[' | ']'));
    let name = trimmed.rsplit('.').next().unwrap_or(trimmed).to_ascii_lowercase();
    if name.is_empty() || !name.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
        return None;
    }
    Some(name)
}

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let resources = manifest_dir.join("resources");
    let mut entries = Vec::new();
    for dialect in ["postgresql", "mysql", "mssql"] {
        for phase in ["meta", "data"] {
            collect_phase(&resources.join(dialect).join(phase), dialect, phase, &mut entries)
                .unwrap_or_else(|error| panic!("failed to scan migration resources: {error}"));
        }
    }
    println!("cargo:rerun-if-changed=resources");
    let mut generated = String::new();
    generated.push_str("#[derive(Clone, Copy, Debug)]\npub struct EmbeddedScript {\n");
    generated.push_str("    pub dialect: &'static str,\n    pub phase: &'static str,\n    pub version: &'static str,\n    pub filename: &'static str,\n    pub script_id: &'static str,\n    pub checksum: &'static str,\n    pub content: &'static str,\n}\n\n");
    generated.push_str("pub const SCRIPTS: &[EmbeddedScript] = &[\n");
    for entry in &entries {
        generated.push_str("    EmbeddedScript {\n");
        generated.push_str(&format!("        dialect: {:?},\n", entry.dialect));
        generated.push_str(&format!("        phase: {:?},\n", entry.phase));
        generated.push_str(&format!("        version: {:?},\n", entry.version));
        generated.push_str(&format!("        filename: {:?},\n", entry.filename));
        generated.push_str(&format!("        script_id: {:?},\n", entry.script_id));
        generated.push_str(&format!("        checksum: {:?},\n", entry.checksum));
        generated.push_str(&format!("        content: include_str!({:?}),\n", entry.path));
        generated.push_str("    },\n");
    }
    generated.push_str("];\n\n");
    let mut expected_tables: Vec<(String, String)> = Vec::new();
    let mut expected_functions: Vec<(String, String)> = Vec::new();
    for dialect in ["postgresql", "mysql", "mssql"] {
        let mut tables = std::collections::BTreeSet::new();
        let mut functions = std::collections::BTreeSet::new();
        for entry in entries.iter().filter(|entry| entry.dialect == dialect) {
            if entry.phase == "meta" {
                let content = fs::read_to_string(&entry.path)
                    .unwrap_or_else(|error| panic!("failed to read {}: {error}", entry.path));
                let content = strip_comments(&content);
                let (creates, drops, renames) = extract_names(&content);
                for name in creates {
                    tables.insert(name);
                }
                for name in drops {
                    tables.remove(&name);
                }
                for rename in renames {
                    if let Some((old, new)) = rename.split_once("->")
                        && tables.remove(old)
                    {
                        tables.insert(new.to_string());
                    }
                }
            } else {
                let content = fs::read_to_string(&entry.path)
                    .unwrap_or_else(|error| panic!("failed to read {}: {error}", entry.path));
                let content = strip_comments(&content);
                for name in extract_functions(&content) {
                    functions.insert(name);
                }
            }
        }
        for table in tables {
            expected_tables.push((dialect.to_string(), table));
        }
        for function in functions {
            expected_functions.push((dialect.to_string(), function));
        }
    }
    generated.push_str("pub const EXPECTED_TABLES: &[(&str, &str)] = &[\n");
    for (dialect, table) in expected_tables {
        generated.push_str(&format!("    ({dialect:?}, {table:?}),\n"));
    }
    generated.push_str("];\n\npub const EXPECTED_FUNCTIONS: &[(&str, &str)] = &[\n");
    for (dialect, function) in expected_functions {
        generated.push_str(&format!("    ({dialect:?}, {function:?}),\n"));
    }
    generated.push_str("];\n");
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    fs::write(out_dir.join("manifest.rs"), generated).unwrap();
}
