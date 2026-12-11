use std::collections::{BTreeMap, HashMap, HashSet};
use tree_sitter::{Language, Node, Parser};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SourceLang {
    Rust,
    Go,
    TypeScript,
    Tsx,
    Python,
}

impl SourceLang {
    fn from_path(path: &str) -> Option<Self> {
        let lower = path.to_ascii_lowercase();
        if lower.ends_with(".rs") {
            Some(Self::Rust)
        } else if lower.ends_with(".go") {
            Some(Self::Go)
        } else if lower.ends_with(".tsx") {
            Some(Self::Tsx)
        } else if lower.ends_with(".ts") || lower.ends_with(".mts") || lower.ends_with(".cts") {
            Some(Self::TypeScript)
        } else if lower.ends_with(".py") {
            Some(Self::Python)
        } else {
            None
        }
    }

    fn ts_language(self) -> Language {
        match self {
            Self::Rust => tree_sitter_rust::LANGUAGE.into(),
            Self::Go => tree_sitter_go::LANGUAGE.into(),
            Self::TypeScript => tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
            Self::Tsx => tree_sitter_typescript::LANGUAGE_TSX.into(),
            Self::Python => tree_sitter_python::LANGUAGE.into(),
        }
    }
}

pub fn is_supported_source_path(path: &str) -> bool {
    SourceLang::from_path(path).is_some()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolDef {
    pub file_path: String,
    pub name: String,
    pub line_number: usize,
    pub signature: String,
    pub is_exported: bool,
}

struct ParsedFile {
    definitions: Vec<SymbolDef>,
    identifiers_referenced: HashSet<String>,
}

/// Builds a deterministic, cross-file-reference-ranked structural repository map capped at
/// `repomap_token_budget` (~4 characters per token), sorted strictly by `(file_path, line_number)`
/// after top-K budget selection so prompt prefixes never jitter across turns (`SPEC.md` 5.4).
pub fn build_repomap(files: &[(String, String)], repomap_token_budget: usize) -> String {
    let char_budget = repomap_token_budget.saturating_mul(4);
    if char_budget == 0 || files.is_empty() {
        return String::new();
    }

    // Deduplicate & sort input files deterministically by path before parsing
    let mut ordered_inputs: BTreeMap<&str, &str> = BTreeMap::new();
    for (path, content) in files {
        if SourceLang::from_path(path).is_some() {
            ordered_inputs.insert(path.as_str(), content.as_str());
        }
    }

    let mut parsed_files: Vec<ParsedFile> = Vec::with_capacity(ordered_inputs.len());
    for (path, source) in ordered_inputs {
        if let Some(lang) = SourceLang::from_path(path)
            && let Some(pf) = parse_single_file(path, source, lang)
        {
            parsed_files.push(pf);
        }
    }

    if parsed_files.is_empty() {
        return String::new();
    }

    // Collect every defined symbol name so we only tally identifier occurrences that match definitions
    let mut known_symbol_names: HashSet<&str> = HashSet::new();
    for pf in &parsed_files {
        for def in &pf.definitions {
            if def.name.len() >= 2 {
                known_symbol_names.insert(def.name.as_str());
            }
        }
    }

    // Map symbol_name -> list of file indices that reference it
    let mut ref_files_by_symbol: HashMap<&str, Vec<usize>> = HashMap::new();
    for (file_idx, pf) in parsed_files.iter().enumerate() {
        for ident in &pf.identifiers_referenced {
            if let Some(&canonical_name) = known_symbol_names.get(ident.as_str()) {
                ref_files_by_symbol
                    .entry(canonical_name)
                    .or_default()
                    .push(file_idx);
            }
        }
    }

    // Score each symbol by incoming cross-file reference count (`other_file_idx != file_idx`)
    let mut file_total_incoming = vec![0_usize; parsed_files.len()];
    let mut scored_symbols: Vec<(usize, usize, SymbolDef)> = Vec::new();

    for (file_idx, pf) in parsed_files.iter().enumerate() {
        for def in &pf.definitions {
            let incoming = ref_files_by_symbol
                .get(def.name.as_str())
                .map(|indices| indices.iter().filter(|&&idx| idx != file_idx).count())
                .unwrap_or(0);
            file_total_incoming[file_idx] += incoming;
            scored_symbols.push((file_idx, incoming, def.clone()));
        }
    }

    // Rank highest-value symbols first with a 100% deterministic tie-breaker
    scored_symbols.sort_by(|(f_a, inc_a, sym_a), (f_b, inc_b, sym_b)| {
        inc_b
            .cmp(inc_a)
            .then_with(|| sym_b.is_exported.cmp(&sym_a.is_exported))
            .then_with(|| file_total_incoming[*f_b].cmp(&file_total_incoming[*f_a]))
            .then_with(|| sym_a.file_path.cmp(&sym_b.file_path))
            .then_with(|| sym_a.line_number.cmp(&sym_b.line_number))
            .then_with(|| sym_a.signature.cmp(&sym_b.signature))
    });

    // Greedily select top symbols until `char_budget` is reached
    let mut selected_by_file: BTreeMap<String, Vec<(usize, String)>> = BTreeMap::new();
    let mut used_chars: usize = 0;

    for (_file_idx, _incoming, sym) in scored_symbols {
        let entry_line = format!("  {}: {}\n", sym.line_number, sym.signature);
        let is_new_file = !selected_by_file.contains_key(&sym.file_path);
        let separator_cost = if is_new_file && !selected_by_file.is_empty() {
            1 // blank `\n` between file blocks
        } else {
            0
        };
        let header_cost = if is_new_file {
            sym.file_path.len() + 2 // "{file_path}:\n"
        } else {
            0
        };
        let added_cost = separator_cost + header_cost + entry_line.len();

        if used_chars + added_cost > char_budget {
            // Continue scanning in case a shorter high-ranked signature still fits cleanly,
            // unless almost completely out of budget.
            if used_chars + 16 >= char_budget {
                break;
            }
            continue;
        }

        used_chars += added_cost;
        selected_by_file
            .entry(sym.file_path)
            .or_default()
            .push((sym.line_number, sym.signature));
    }

    // Render deterministically ordered by `(file_path ASC, line_number ASC, signature ASC)`
    let mut out = String::with_capacity(used_chars);
    for (idx, (file_path, mut items)) in selected_by_file.into_iter().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        items.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        items.dedup();

        out.push_str(&file_path);
        out.push_str(":\n");
        for (line_no, sig) in items {
            out.push_str(&format!("  {line_no}: {sig}\n"));
        }
    }

    out.trim_end().to_string()
}

fn parse_single_file(file_path: &str, source: &str, lang: SourceLang) -> Option<ParsedFile> {
    let mut parser = Parser::new();
    parser.set_language(&lang.ts_language()).ok()?;
    let tree = parser.parse(source, None)?;

    let mut definitions = Vec::new();
    let mut identifiers_referenced = HashSet::new();
    let bytes = source.as_bytes();

    collect_ast(
        tree.root_node(),
        bytes,
        file_path,
        lang,
        false,
        &mut definitions,
        &mut identifiers_referenced,
    );

    Some(ParsedFile {
        definitions,
        identifiers_referenced,
    })
}

fn collect_ast(
    node: Node<'_>,
    source: &[u8],
    file_path: &str,
    lang: SourceLang,
    parent_exported: bool,
    definitions: &mut Vec<SymbolDef>,
    identifiers: &mut HashSet<String>,
) {
    let kind = node.kind();

    if matches!(
        kind,
        "identifier" | "type_identifier" | "field_identifier" | "property_identifier"
    ) && let Ok(tok) = node.utf8_text(source)
    {
        let trimmed = tok.trim();
        if trimmed.len() >= 2 {
            identifiers.insert(trimmed.to_string());
        }
    }

    match lang {
        SourceLang::Rust => {
            match kind {
                "struct_item"
                | "enum_item"
                | "trait_item"
                | "function_item"
                | "function_signature_item"
                | "type_item"
                | "const_item"
                | "static_item"
                | "mod_item" => {
                    if let Some(name_node) = node.child_by_field_name("name")
                        && let Ok(name) = name_node.utf8_text(source)
                    {
                        let sig = extract_signature_header(node, source);
                        let is_exported = sig.starts_with("pub ") || sig.starts_with("pub(");
                        definitions.push(SymbolDef {
                            file_path: file_path.to_string(),
                            name: name.trim().to_string(),
                            line_number: node.start_position().row + 1,
                            signature: sig,
                            is_exported,
                        });
                    }
                    // For trait_item, recurse into body declaration_list to capture trait methods;
                    // for function_item, only recurse for identifier collection, not nested local fns.
                    if kind == "function_item" {
                        collect_identifiers_only(node, source, identifiers);
                        return;
                    }
                }
                "impl_item" => {
                    let sig = extract_signature_header(node, source);
                    if let Some(type_node) = node.child_by_field_name("type")
                        && let Ok(name) = type_node.utf8_text(source)
                    {
                        let base_name = name
                            .split('<')
                            .next()
                            .unwrap_or(name)
                            .trim()
                            .to_string();
                        if !base_name.is_empty() {
                            definitions.push(SymbolDef {
                                file_path: file_path.to_string(),
                                name: base_name,
                                line_number: node.start_position().row + 1,
                                signature: sig,
                                is_exported: true,
                            });
                        }
                    }
                }
                _ => {}
            }
        }
        SourceLang::Go => match kind {
            "function_declaration" | "method_declaration" => {
                if let Some(name_node) = node.child_by_field_name("name")
                    && let Ok(name) = name_node.utf8_text(source)
                {
                    let clean_name = name.trim();
                    let is_exported = clean_name
                        .chars()
                        .next()
                        .is_some_and(|c| c.is_ascii_uppercase());
                    definitions.push(SymbolDef {
                        file_path: file_path.to_string(),
                        name: clean_name.to_string(),
                        line_number: node.start_position().row + 1,
                        signature: extract_signature_header(node, source),
                        is_exported,
                    });
                }
                collect_identifiers_only(node, source, identifiers);
                return;
            }
            "type_spec" => {
                if let Some(name_node) = node.child_by_field_name("name")
                    && let Ok(name) = name_node.utf8_text(source)
                {
                    let clean_name = name.trim();
                    let is_exported = clean_name
                        .chars()
                        .next()
                        .is_some_and(|c| c.is_ascii_uppercase());
                    let header = extract_signature_header(node, source);
                    definitions.push(SymbolDef {
                        file_path: file_path.to_string(),
                        name: clean_name.to_string(),
                        line_number: node.start_position().row + 1,
                        signature: format!("type {header}"),
                        is_exported,
                    });
                }
            }
            _ => {}
        },
        SourceLang::TypeScript | SourceLang::Tsx => match kind {
            "export_statement" => {
                let mut cursor = node.walk();
                for child in node.children(&mut cursor) {
                    collect_ast(
                        child,
                        source,
                        file_path,
                        lang,
                        true,
                        definitions,
                        identifiers,
                    );
                }
                return;
            }
            "function_declaration"
            | "class_declaration"
            | "interface_declaration"
            | "type_alias_declaration"
            | "enum_declaration"
            | "method_definition"
            | "abstract_method_signature" => {
                if let Some(name_node) = node.child_by_field_name("name")
                    && let Ok(name) = name_node.utf8_text(source)
                {
                    let sig = extract_signature_header(node, source);
                    let prefix = if parent_exported && !sig.starts_with("export ") {
                        format!("export {sig}")
                    } else {
                        sig
                    };
                    definitions.push(SymbolDef {
                        file_path: file_path.to_string(),
                        name: name.trim().to_string(),
                        line_number: node.start_position().row + 1,
                        signature: prefix,
                        is_exported: parent_exported || kind == "method_definition",
                    });
                }
                if matches!(kind, "function_declaration" | "method_definition") {
                    collect_identifiers_only(node, source, identifiers);
                    return;
                }
            }
            _ => {}
        },
        SourceLang::Python => match kind {
            "function_definition" | "class_definition" => {
                if let Some(name_node) = node.child_by_field_name("name")
                    && let Ok(name) = name_node.utf8_text(source)
                {
                    let clean_name = name.trim();
                    let is_exported = !clean_name.starts_with('_');
                    definitions.push(SymbolDef {
                        file_path: file_path.to_string(),
                        name: clean_name.to_string(),
                        line_number: node.start_position().row + 1,
                        signature: extract_python_header(node, source),
                        is_exported,
                    });
                }
                if kind == "function_definition" {
                    collect_identifiers_only(node, source, identifiers);
                    return;
                }
            }
            _ => {}
        },
    }

    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect_ast(
            child,
            source,
            file_path,
            lang,
            false,
            definitions,
            identifiers,
        );
    }
}

fn collect_identifiers_only(node: Node<'_>, source: &[u8], identifiers: &mut HashSet<String>) {
    let kind = node.kind();
    if matches!(
        kind,
        "identifier" | "type_identifier" | "field_identifier" | "property_identifier"
    ) && let Ok(tok) = node.utf8_text(source)
    {
        let trimmed = tok.trim();
        if trimmed.len() >= 2 {
            identifiers.insert(trimmed.to_string());
        }
    }
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect_identifiers_only(child, source, identifiers);
    }
}

fn extract_signature_header(node: Node<'_>, source: &[u8]) -> String {
    let start = node.start_byte();
    let mut end = node.end_byte();

    if let Some(body) = node.child_by_field_name("body") {
        end = end.min(body.start_byte());
    }

    let raw = std::str::from_utf8(&source[start..end]).unwrap_or("");
    let before_brace = raw.split('{').next().unwrap_or(raw);
    normalize_signature_line(before_brace)
}

fn extract_python_header(node: Node<'_>, source: &[u8]) -> String {
    let start = node.start_byte();
    let end = node
        .child_by_field_name("body")
        .map(|b| b.start_byte())
        .unwrap_or_else(|| node.end_byte());
    let raw = std::str::from_utf8(&source[start..end]).unwrap_or("");
    let cleaned = normalize_signature_line(raw);
    cleaned.trim_end_matches(':').trim().to_string()
}

fn normalize_signature_line(raw: &str) -> String {
    let filtered_lines: Vec<&str> = raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("//") && !l.starts_with('#'))
        .collect();
    let collapsed = filtered_lines
        .join(" ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let trimmed = collapsed.trim_end_matches(';').trim();
    if trimmed.chars().count() > 160 {
        let truncated: String = trimmed.chars().take(157).collect();
        format!("{truncated}...")
    } else {
        trimmed.to_string()
    }
}
