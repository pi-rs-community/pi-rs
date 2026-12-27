//! Paint-only syntax highlighting for fenced code blocks.
//!
//! A single-pass lexer over one line at a time, with a small carry for
//! constructs that span lines (block comments, multi-line strings). It emits
//! only non-plain spans; gaps are the default foreground.
//!
//! The results become `TextRun` *colors* on the same monospace font, so a line
//! measures identically whether or not it has been highlighted — "highlight is
//! pure paint". That is what lets the renderer skip or defer highlighting on a
//! streaming block without ever reflowing it, and it is why a lexer beats a
//! grammar here: streamed code is syntactically incomplete for most of its
//! life, and a lexer degrades into "the tail is plain" instead of re-anchoring
//! an error-recovering parse and flickering colors across the whole block.
//!
//! This module is pure and synchronous; callers cache per line.

use std::ops::Range;

/// Paint class for a token. `Plain` is implicit — unmatched spans keep the
/// block's foreground color.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TokenClass {
    Keyword,
    /// Language-level constant: `true`, `nil`, `None`, numbers' cousins.
    Literal,
    String,
    Comment,
    Number,
    /// A type-shaped identifier (leading uppercase) or a declared type name.
    Type,
    /// An identifier immediately followed by `(`.
    Function,
    /// `@decorator`, `#[attribute]`, preprocessor lines, `$variable`.
    Meta,
    /// Diff insertions and deletions.
    Added,
    Removed,
}

/// One highlighted span, as byte offsets **within its line**.
#[derive(Clone, Debug, PartialEq)]
pub struct Token {
    pub range: Range<usize>,
    pub class: TokenClass,
}

/// Lexer state carried across a line boundary.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Carry {
    #[default]
    None,
    /// Inside a block comment.
    BlockComment,
    /// Inside a multi-line string; the payload indexes the language's strings.
    String(u8),
}

/// Languages with a dedicated spec. Anything else renders unhighlighted.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Lang {
    Rust,
    /// JavaScript, TypeScript, JSX/TSX — one spec, superset keywords.
    Script,
    Python,
    Go,
    C,
    Java,
    Ruby,
    Swift,
    Json,
    Yaml,
    Toml,
    Shell,
    Css,
    Html,
    Sql,
    Diff,
    Markdown,
    Latex,
}

/// Resolve a fenced-code info string to a language spec.
pub fn lang_for_tag(tag: &str) -> Option<Lang> {
    let tag = tag.trim().to_ascii_lowercase();
    Some(match tag.as_str() {
        "rust" | "rs" => Lang::Rust,
        "js" | "jsx" | "mjs" | "cjs" | "javascript" | "node" | "ts" | "tsx" | "mts" | "cts"
        | "typescript" => Lang::Script,
        "py" | "python" | "python3" => Lang::Python,
        "go" | "golang" => Lang::Go,
        "c" | "h" | "cc" | "cpp" | "c++" | "cxx" | "hpp" | "objc" | "m" => Lang::C,
        "java" | "kt" | "kotlin" | "scala" | "cs" | "csharp" | "c#" => Lang::Java,
        "rb" | "ruby" | "gemfile" | "rake" => Lang::Ruby,
        "swift" => Lang::Swift,
        "json" | "jsonc" | "json5" => Lang::Json,
        "yaml" | "yml" => Lang::Yaml,
        "toml" | "ini" | "cfg" => Lang::Toml,
        "sh" | "bash" | "zsh" | "shell" | "shellscript" | "console" | "fish" | "dockerfile"
        | "docker" | "makefile" | "make" | "env" | "dotenv" => Lang::Shell,
        "css" | "scss" | "sass" | "less" => Lang::Css,
        "html" | "htm" | "xml" | "svg" | "vue" | "svelte" => Lang::Html,
        "sql" | "postgres" | "postgresql" | "mysql" | "sqlite" => Lang::Sql,
        "diff" | "patch" => Lang::Diff,
        "md" | "markdown" | "mdx" | "rmd" => Lang::Markdown,
        "tex" | "latex" | "ltx" | "sty" | "cls" | "bib" => Lang::Latex,
        _ => return None,
    })
}

// ── Language specs ─────────────────────────────────────────────────────────

struct StringSpec {
    delimiter: &'static str,
    multiline: bool,
    escapes: bool,
}

const SINGLE: StringSpec = StringSpec {
    delimiter: "'",
    multiline: false,
    escapes: true,
};
const DOUBLE: StringSpec = StringSpec {
    delimiter: "\"",
    multiline: false,
    escapes: true,
};
const BACKTICK: StringSpec = StringSpec {
    delimiter: "`",
    multiline: true,
    escapes: true,
};
const TRIPLE_DOUBLE: StringSpec = StringSpec {
    delimiter: "\"\"\"",
    multiline: true,
    escapes: true,
};
const TRIPLE_SINGLE: StringSpec = StringSpec {
    delimiter: "'''",
    multiline: true,
    escapes: true,
};

struct LangSpec {
    line_comments: &'static [&'static str],
    block_comment: Option<(&'static str, &'static str)>,
    /// Ordered: longer delimiters must precede their prefixes.
    strings: &'static [StringSpec],
    keywords: &'static [&'static str],
    literals: &'static [&'static str],
    /// Lowercase primitive type names, which `capitalized_types` cannot catch.
    types: &'static [&'static str],
    /// Characters that may appear inside an identifier beyond alphanumerics.
    extra_identifier: &'static [char],
    /// `@name` / `$name` sigils that mark a whole token as meta.
    meta_sigils: &'static [char],
    /// Highlight `Capitalized` identifiers as types.
    capitalized_types: bool,
    /// Highlight `name(` as a function.
    call_functions: bool,
}

const DEFAULT_SPEC: LangSpec = LangSpec {
    line_comments: &["//"],
    block_comment: Some(("/*", "*/")),
    strings: &[DOUBLE, SINGLE],
    keywords: &[],
    literals: &["true", "false", "null"],
    types: &[],
    extra_identifier: &['_'],
    meta_sigils: &[],
    capitalized_types: true,
    call_functions: true,
};

const RUST_SPEC: LangSpec = LangSpec {
    keywords: &[
        "Self",
        "as",
        "async",
        "await",
        "break",
        "const",
        "continue",
        "crate",
        "dyn",
        "else",
        "enum",
        "extern",
        "fn",
        "for",
        "if",
        "impl",
        "in",
        "let",
        "loop",
        "macro_rules",
        "match",
        "mod",
        "move",
        "mut",
        "pub",
        "ref",
        "return",
        "self",
        "static",
        "struct",
        "super",
        "trait",
        "type",
        "unsafe",
        "use",
        "where",
        "while",
        "yield",
    ],
    literals: &["Err", "None", "Ok", "Some", "false", "true"],
    types: &[
        "bool", "char", "f32", "f64", "i128", "i16", "i32", "i64", "i8", "isize", "str", "u128",
        "u16", "u32", "u64", "u8", "usize",
    ],
    meta_sigils: &['\''],
    ..DEFAULT_SPEC
};

const SCRIPT_SPEC: LangSpec = LangSpec {
    strings: &[DOUBLE, SINGLE, BACKTICK],
    keywords: &[
        "as",
        "async",
        "await",
        "break",
        "case",
        "catch",
        "class",
        "const",
        "continue",
        "debugger",
        "declare",
        "default",
        "delete",
        "do",
        "else",
        "enum",
        "export",
        "extends",
        "finally",
        "for",
        "from",
        "function",
        "get",
        "if",
        "implements",
        "import",
        "in",
        "infer",
        "instanceof",
        "interface",
        "keyof",
        "let",
        "namespace",
        "new",
        "of",
        "private",
        "protected",
        "public",
        "readonly",
        "return",
        "satisfies",
        "set",
        "static",
        "super",
        "switch",
        "this",
        "throw",
        "try",
        "type",
        "typeof",
        "var",
        "void",
        "while",
        "yield",
    ],
    literals: &["Infinity", "NaN", "false", "null", "true", "undefined"],
    extra_identifier: &['_', '$'],
    ..DEFAULT_SPEC
};

const PYTHON_SPEC: LangSpec = LangSpec {
    line_comments: &["#"],
    block_comment: None,
    strings: &[TRIPLE_DOUBLE, TRIPLE_SINGLE, DOUBLE, SINGLE],
    keywords: &[
        "and", "as", "assert", "async", "await", "break", "class", "continue", "def", "del",
        "elif", "else", "except", "finally", "for", "from", "global", "if", "import", "in", "is",
        "lambda", "match", "nonlocal", "not", "or", "pass", "raise", "return", "try", "while",
        "with", "yield",
    ],
    literals: &["False", "None", "True", "cls", "self"],
    meta_sigils: &['@'],
    ..DEFAULT_SPEC
};

const GO_SPEC: LangSpec = LangSpec {
    strings: &[DOUBLE, BACKTICK, SINGLE],
    keywords: &[
        "break",
        "case",
        "chan",
        "const",
        "continue",
        "default",
        "defer",
        "else",
        "fallthrough",
        "for",
        "func",
        "go",
        "goto",
        "if",
        "import",
        "interface",
        "map",
        "package",
        "range",
        "return",
        "select",
        "struct",
        "switch",
        "type",
        "var",
    ],
    literals: &[
        "bool", "byte", "error", "false", "float32", "float64", "int", "int16", "int32", "int64",
        "int8", "iota", "nil", "rune", "string", "true", "uint", "uint16", "uint32", "uint64",
        "uint8",
    ],
    ..DEFAULT_SPEC
};

const C_SPEC: LangSpec = LangSpec {
    keywords: &[
        "auto",
        "break",
        "case",
        "class",
        "const",
        "constexpr",
        "continue",
        "default",
        "delete",
        "do",
        "else",
        "enum",
        "explicit",
        "extern",
        "for",
        "friend",
        "goto",
        "if",
        "inline",
        "namespace",
        "new",
        "operator",
        "override",
        "private",
        "protected",
        "public",
        "register",
        "return",
        "sizeof",
        "static",
        "struct",
        "switch",
        "template",
        "this",
        "throw",
        "try",
        "typedef",
        "typename",
        "union",
        "using",
        "virtual",
        "volatile",
        "while",
    ],
    literals: &[
        "NULL", "bool", "char", "double", "false", "float", "int", "long", "nullptr", "short",
        "signed", "size_t", "true", "uint32_t", "uint64_t", "uint8_t", "unsigned", "void",
    ],
    meta_sigils: &['#'],
    ..DEFAULT_SPEC
};

const JAVA_SPEC: LangSpec = LangSpec {
    keywords: &[
        "abstract",
        "as",
        "assert",
        "break",
        "case",
        "catch",
        "class",
        "companion",
        "const",
        "continue",
        "data",
        "def",
        "default",
        "do",
        "else",
        "enum",
        "extends",
        "final",
        "finally",
        "for",
        "fun",
        "if",
        "implements",
        "import",
        "instanceof",
        "interface",
        "internal",
        "is",
        "lateinit",
        "native",
        "new",
        "object",
        "open",
        "operator",
        "override",
        "package",
        "private",
        "protected",
        "public",
        "return",
        "sealed",
        "static",
        "super",
        "suspend",
        "switch",
        "synchronized",
        "this",
        "throw",
        "throws",
        "trait",
        "transient",
        "try",
        "val",
        "var",
        "volatile",
        "when",
        "while",
        "yield",
    ],
    literals: &[
        "String", "Unit", "boolean", "byte", "char", "double", "false", "float", "int", "long",
        "null", "short", "true", "void",
    ],
    meta_sigils: &['@'],
    ..DEFAULT_SPEC
};

const RUBY_SPEC: LangSpec = LangSpec {
    line_comments: &["#"],
    block_comment: None,
    keywords: &[
        "alias",
        "and",
        "attr_accessor",
        "attr_reader",
        "attr_writer",
        "begin",
        "break",
        "case",
        "class",
        "def",
        "defined?",
        "do",
        "else",
        "elsif",
        "end",
        "ensure",
        "for",
        "if",
        "in",
        "module",
        "next",
        "not",
        "or",
        "redo",
        "require",
        "require_relative",
        "rescue",
        "retry",
        "return",
        "then",
        "undef",
        "unless",
        "until",
        "when",
        "while",
        "yield",
    ],
    literals: &["__FILE__", "__dir__", "false", "nil", "self", "true"],
    extra_identifier: &['_', '?', '!'],
    meta_sigils: &['@', '$', ':'],
    ..DEFAULT_SPEC
};

const SWIFT_SPEC: LangSpec = LangSpec {
    strings: &[TRIPLE_DOUBLE, DOUBLE],
    keywords: &[
        "actor",
        "as",
        "associatedtype",
        "async",
        "await",
        "break",
        "case",
        "catch",
        "class",
        "continue",
        "default",
        "defer",
        "deinit",
        "do",
        "else",
        "enum",
        "extension",
        "fallthrough",
        "fileprivate",
        "final",
        "for",
        "func",
        "guard",
        "if",
        "import",
        "in",
        "indirect",
        "init",
        "inout",
        "internal",
        "is",
        "lazy",
        "let",
        "mutating",
        "nonisolated",
        "open",
        "operator",
        "private",
        "protocol",
        "public",
        "repeat",
        "rethrows",
        "return",
        "self",
        "static",
        "struct",
        "subscript",
        "super",
        "switch",
        "throw",
        "throws",
        "try",
        "typealias",
        "var",
        "where",
        "while",
    ],
    literals: &[
        "Any", "Bool", "Double", "Int", "String", "Void", "false", "nil", "some", "true",
    ],
    meta_sigils: &['@', '#'],
    ..DEFAULT_SPEC
};

const JSON_SPEC: LangSpec = LangSpec {
    line_comments: &["//"],
    strings: &[DOUBLE],
    keywords: &[],
    literals: &["false", "null", "true"],
    capitalized_types: false,
    call_functions: false,
    ..DEFAULT_SPEC
};

const YAML_SPEC: LangSpec = LangSpec {
    line_comments: &["#"],
    block_comment: None,
    strings: &[DOUBLE, SINGLE],
    keywords: &[],
    literals: &["false", "no", "null", "off", "on", "true", "yes", "~"],
    capitalized_types: false,
    call_functions: false,
    ..DEFAULT_SPEC
};

const TOML_SPEC: LangSpec = LangSpec {
    line_comments: &["#"],
    block_comment: None,
    strings: &[TRIPLE_DOUBLE, DOUBLE, SINGLE],
    keywords: &[],
    literals: &["false", "true"],
    capitalized_types: false,
    call_functions: false,
    ..DEFAULT_SPEC
};

const SHELL_SPEC: LangSpec = LangSpec {
    line_comments: &["#"],
    block_comment: None,
    strings: &[DOUBLE, SINGLE],
    keywords: &[
        "ARG",
        "CMD",
        "COPY",
        "ENTRYPOINT",
        "ENV",
        "EXPOSE",
        "FROM",
        "RUN",
        "WORKDIR",
        "case",
        "do",
        "done",
        "elif",
        "else",
        "esac",
        "export",
        "fi",
        "for",
        "function",
        "if",
        "in",
        "local",
        "return",
        "select",
        "then",
        "until",
        "while",
    ],
    literals: &["false", "true"],
    extra_identifier: &['_', '-'],
    meta_sigils: &['$'],
    capitalized_types: false,
    ..DEFAULT_SPEC
};

const CSS_SPEC: LangSpec = LangSpec {
    line_comments: &[],
    strings: &[DOUBLE, SINGLE],
    keywords: &[
        "and",
        "font-face",
        "from",
        "import",
        "important",
        "keyframes",
        "media",
        "not",
        "only",
        "supports",
        "to",
    ],
    literals: &["auto", "inherit", "initial", "none", "transparent", "unset"],
    extra_identifier: &['_', '-'],
    meta_sigils: &['@', '$', '#', '.', '&'],
    capitalized_types: false,
    ..DEFAULT_SPEC
};

const HTML_SPEC: LangSpec = LangSpec {
    line_comments: &[],
    block_comment: Some(("<!--", "-->")),
    strings: &[DOUBLE, SINGLE],
    keywords: &[],
    literals: &[],
    extra_identifier: &['_', '-', ':'],
    capitalized_types: false,
    call_functions: false,
    ..DEFAULT_SPEC
};

const SQL_SPEC: LangSpec = LangSpec {
    line_comments: &["--", "#"],
    strings: &[SINGLE, DOUBLE],
    keywords: &[
        "add",
        "all",
        "alter",
        "and",
        "as",
        "asc",
        "begin",
        "between",
        "by",
        "case",
        "cast",
        "column",
        "commit",
        "constraint",
        "create",
        "cross",
        "default",
        "delete",
        "desc",
        "distinct",
        "drop",
        "else",
        "end",
        "exists",
        "foreign",
        "from",
        "full",
        "group",
        "having",
        "if",
        "in",
        "index",
        "inner",
        "insert",
        "into",
        "is",
        "join",
        "key",
        "left",
        "like",
        "limit",
        "not",
        "offset",
        "on",
        "or",
        "order",
        "outer",
        "primary",
        "references",
        "returning",
        "right",
        "rollback",
        "select",
        "set",
        "table",
        "then",
        "transaction",
        "union",
        "unique",
        "update",
        "values",
        "view",
        "when",
        "where",
        "with",
    ],
    literals: &["false", "null", "true"],
    capitalized_types: false,
    ..DEFAULT_SPEC
};

const SPECIAL_SPEC: LangSpec = LangSpec {
    line_comments: &[],
    block_comment: None,
    strings: &[],
    keywords: &[],
    literals: &[],
    capitalized_types: false,
    call_functions: false,
    ..DEFAULT_SPEC
};

fn spec(lang: Lang) -> &'static LangSpec {
    match lang {
        Lang::Rust => &RUST_SPEC,
        Lang::Script => &SCRIPT_SPEC,
        Lang::Python => &PYTHON_SPEC,
        Lang::Go => &GO_SPEC,
        Lang::C => &C_SPEC,
        Lang::Java => &JAVA_SPEC,
        Lang::Ruby => &RUBY_SPEC,
        Lang::Swift => &SWIFT_SPEC,
        Lang::Json => &JSON_SPEC,
        Lang::Yaml => &YAML_SPEC,
        Lang::Toml => &TOML_SPEC,
        Lang::Shell => &SHELL_SPEC,
        Lang::Css => &CSS_SPEC,
        Lang::Html => &HTML_SPEC,
        Lang::Sql => &SQL_SPEC,
        Lang::Diff | Lang::Markdown | Lang::Latex => &SPECIAL_SPEC,
    }
}

// ── Lexer ──────────────────────────────────────────────────────────────────

fn latex_comment_start(line: &str) -> Option<usize> {
    let bytes = line.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if b != b'%' {
            continue;
        }
        let mut slashes = 0usize;
        let mut back = i;
        while back > 0 && bytes[back - 1] == b'\\' {
            slashes += 1;
            back -= 1;
        }
        if slashes.is_multiple_of(2) {
            return Some(i);
        }
    }
    None
}

fn latex_line(line: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let code_end = latex_comment_start(line).unwrap_or(line.len());
    let code = &line[..code_end];
    let bytes = code.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => {
                if i + 1 < bytes.len()
                    && (bytes[i + 1].is_ascii_alphabetic() || bytes[i + 1] == b'@')
                {
                    let mut end = i + 2;
                    while end < bytes.len()
                        && (bytes[end].is_ascii_alphabetic() || bytes[end] == b'@')
                    {
                        end += 1;
                    }
                    let cmd = &code[i..end];
                    push(&mut tokens, i..end, TokenClass::Keyword);
                    i = end;
                    if (cmd == "\\begin" || cmd == "\\end")
                        && i < bytes.len()
                        && bytes[i] == b'{'
                        && let Some(rel_close) = code[i + 1..].find('}')
                    {
                        let close = i + 1 + rel_close;
                        push(&mut tokens, i..i + 1, TokenClass::Meta);
                        push(&mut tokens, i + 1..close, TokenClass::Function);
                        push(&mut tokens, close..close + 1, TokenClass::Meta);
                        i = close + 1;
                    }
                    continue;
                }
                if i + 1 < bytes.len() {
                    let next_ch = code[i + 1..].chars().next().unwrap();
                    let end = i + 1 + next_ch.len_utf8();
                    push(&mut tokens, i..end, TokenClass::Keyword);
                    i = end;
                    continue;
                }
                i += 1;
            }
            b'$' => {
                let run = if i + 1 < bytes.len() && bytes[i + 1] == b'$' {
                    2
                } else {
                    1
                };
                let delim = if run == 2 { "$$" } else { "$" };
                if let Some(rel_close) = code[i + run..].find(delim) {
                    let end = i + run + rel_close + run;
                    push(&mut tokens, i..end, TokenClass::String);
                    i = end;
                    continue;
                }
                i += run;
            }
            b'{' | b'}' | b'[' | b']' => {
                push(&mut tokens, i..i + 1, TokenClass::Meta);
                i += 1;
            }
            _ => {
                let ch = code[i..].chars().next().unwrap();
                i += ch.len_utf8();
            }
        }
    }
    if code_end < line.len() {
        push(&mut tokens, code_end..line.len(), TokenClass::Comment);
    }
    tokens
}

fn markdown_inline_tokens(line: &str, base: usize, tokens: &mut Vec<Token>) {
    let bytes = line.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'`' => {
                let mut run = 1usize;
                while i + run < bytes.len() && bytes[i + run] == b'`' {
                    run += 1;
                }
                let delim = &line[i..i + run];
                if let Some(rel_close) = line[i + run..].find(delim) {
                    let end = i + run + rel_close + run;
                    push(tokens, base + i..base + end, TokenClass::String);
                    i = end;
                    continue;
                }
                i += run;
            }
            b'[' => {
                if let Some(rel_label) = line[i + 1..].find(']') {
                    let label_end = i + 1 + rel_label;
                    if label_end + 1 < bytes.len()
                        && bytes[label_end + 1] == b'('
                        && let Some(rel_url) = line[label_end + 2..].find(')')
                    {
                        let url_end = label_end + 2 + rel_url + 1;
                        push(tokens, base + i..base + label_end + 1, TokenClass::Function);
                        push(
                            tokens,
                            base + label_end + 1..base + url_end,
                            TokenClass::Comment,
                        );
                        i = url_end;
                        continue;
                    }
                }
                i += 1;
            }
            b'*' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                    if let Some(rel_close) = line[i + 2..].find("**")
                        && rel_close > 0
                    {
                        let end = i + 2 + rel_close + 2;
                        push(tokens, base + i..base + end, TokenClass::Keyword);
                        i = end;
                        continue;
                    }
                    i += 2;
                } else {
                    if let Some(rel_close) = line[i + 1..].find('*')
                        && rel_close > 0
                    {
                        let end = i + 1 + rel_close + 1;
                        push(tokens, base + i..base + end, TokenClass::String);
                        i = end;
                        continue;
                    }
                    i += 1;
                }
            }
            _ => {
                let ch = line[i..].chars().next().unwrap();
                i += ch.len_utf8();
            }
        }
    }
}

fn markdown_line(line: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let trimmed = line.trim_start();
    let lead = line.len() - trimmed.len();
    if lead <= 3 && trimmed.starts_with('#') {
        let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
        if (1..=6).contains(&hashes)
            && (hashes == trimmed.len() || trimmed.as_bytes()[hashes].is_ascii_whitespace())
        {
            push(&mut tokens, 0..line.len(), TokenClass::Keyword);
            return tokens;
        }
    }
    if lead <= 3 && trimmed.starts_with('>') {
        let marker_end = lead + 1 + usize::from(trimmed.as_bytes().get(1) == Some(&b' '));
        push(&mut tokens, 0..marker_end, TokenClass::Comment);
        markdown_inline_tokens(&line[marker_end..], marker_end, &mut tokens);
        return tokens;
    }
    if lead <= 3 {
        let bullet_len = if matches!(trimmed.as_bytes().first(), Some(b'-' | b'+' | b'*'))
            && trimmed
                .as_bytes()
                .get(1)
                .is_some_and(u8::is_ascii_whitespace)
        {
            Some(2)
        } else {
            let digits = trimmed.bytes().take_while(u8::is_ascii_digit).count();
            if (1..=9).contains(&digits)
                && matches!(trimmed.as_bytes().get(digits), Some(b'.' | b')'))
                && trimmed
                    .as_bytes()
                    .get(digits + 1)
                    .is_some_and(u8::is_ascii_whitespace)
            {
                Some(digits + 2)
            } else {
                None
            }
        };
        if let Some(blen) = bullet_len {
            let end = lead + blen;
            push(&mut tokens, 0..end, TokenClass::Meta);
            markdown_inline_tokens(&line[end..], end, &mut tokens);
            return tokens;
        }
    }
    markdown_inline_tokens(line, 0, &mut tokens);
    tokens
}

/// Tokenize one line. Returns its spans plus the carry for the next line.
pub fn tokenize_line(lang: Lang, line: &str, carry: Carry) -> (Vec<Token>, Carry) {
    let mut tokens = Vec::new();
    let next = tokenize_line_into(lang, spec(lang), line, carry, &mut tokens);
    (tokens, next)
}

fn tokenize_line_into(
    lang: Lang,
    spec: &LangSpec,
    line: &str,
    carry: Carry,
    tokens: &mut Vec<Token>,
) -> Carry {
    tokens.clear();
    if lang == Lang::Diff {
        *tokens = diff_line(line);
        return Carry::None;
    }
    if lang == Lang::Latex {
        *tokens = latex_line(line);
        return Carry::None;
    }
    if lang == Lang::Markdown {
        *tokens = markdown_line(line);
        return Carry::None;
    }

    let bytes = line.as_bytes();
    let mut index = 0usize;
    let mut carry = carry;

    // Resume a construct that opened on an earlier line.
    match carry {
        Carry::BlockComment => {
            let Some((_, close)) = spec.block_comment else {
                return Carry::None;
            };
            match line.find(close) {
                Some(end) => {
                    let end = end + close.len();
                    push(tokens, 0..end, TokenClass::Comment);
                    index = end;
                    carry = Carry::None;
                }
                None => {
                    push(tokens, 0..line.len(), TokenClass::Comment);
                    return Carry::BlockComment;
                }
            }
        }
        Carry::String(slot) => {
            let Some(string) = spec.strings.get(slot as usize) else {
                return Carry::None;
            };
            match find_close(line, 0, string) {
                Some(end) => {
                    push(tokens, 0..end, TokenClass::String);
                    index = end;
                    carry = Carry::None;
                }
                None => {
                    push(tokens, 0..line.len(), TokenClass::String);
                    return Carry::String(slot);
                }
            }
        }
        Carry::None => {}
    }

    // A `#`-prefixed line in C-family languages is a preprocessor directive,
    // and in shells the same character opens a comment — the spec decides.
    if index == 0
        && spec.meta_sigils.contains(&'#')
        && line.trim_start().starts_with('#')
        && !spec.line_comments.contains(&"#")
    {
        push(tokens, 0..line.len(), TokenClass::Meta);
        return Carry::None;
    }

    while index < bytes.len() {
        let rest = &line[index..];

        if spec
            .line_comments
            .iter()
            .any(|marker| rest.starts_with(*marker))
        {
            push(tokens, index..line.len(), TokenClass::Comment);
            break;
        }

        if let Some((open, close)) = spec.block_comment
            && rest.starts_with(open)
        {
            match line[index + open.len()..].find(close) {
                Some(offset) => {
                    let end = index + open.len() + offset + close.len();
                    push(tokens, index..end, TokenClass::Comment);
                    index = end;
                }
                None => {
                    push(tokens, index..line.len(), TokenClass::Comment);
                    return Carry::BlockComment;
                }
            }
            continue;
        }

        if let Some((slot, string)) = spec
            .strings
            .iter()
            .enumerate()
            .find(|(_, string)| rest.starts_with(string.delimiter))
        {
            let content_start = index + string.delimiter.len();
            match find_close(line, content_start, string) {
                Some(end) => {
                    push(tokens, index..end, TokenClass::String);
                    index = end;
                }
                None if string.multiline => {
                    push(tokens, index..line.len(), TokenClass::String);
                    return Carry::String(slot as u8);
                }
                None => {
                    // An unterminated single-line string still colors to the
                    // end of the line — the common case while streaming.
                    push(tokens, index..line.len(), TokenClass::String);
                    break;
                }
            }
            continue;
        }

        let ch = rest.chars().next().expect("rest is non-empty");

        if ch.is_ascii_digit() {
            let end = index + number_length(rest);
            push(tokens, index..end, TokenClass::Number);
            index = end;
            continue;
        }

        if spec.meta_sigils.contains(&ch) {
            let length = ch.len_utf8() + identifier_length(&rest[ch.len_utf8()..], spec);
            if length > ch.len_utf8() {
                push(tokens, index..index + length, TokenClass::Meta);
                index += length;
                continue;
            }
        }

        if is_identifier_start(ch, spec) {
            let length = identifier_length(rest, spec);
            let word = &rest[..length];
            let end = index + length;
            let class = if spec.keywords.binary_search(&word).is_ok() {
                Some(TokenClass::Keyword)
            } else if spec.literals.binary_search(&word).is_ok() {
                Some(TokenClass::Literal)
            } else if spec.types.binary_search(&word).is_ok() {
                Some(TokenClass::Type)
            } else if spec.call_functions && next_non_space(&rest[length..]) == Some('(') {
                Some(TokenClass::Function)
            } else if spec.capitalized_types && word.starts_with(char::is_uppercase) {
                Some(TokenClass::Type)
            } else {
                None
            };
            if let Some(class) = class {
                push(tokens, index..end, class);
            }
            index = end;
            continue;
        }

        index += ch.len_utf8();
    }

    carry
}

/// Tokenize a whole block, one entry per line, threading the carry.
pub fn tokenize(lang: Lang, code: &str) -> Vec<Vec<Token>> {
    let lang_spec = spec(lang);
    let mut carry = Carry::None;
    code.split('\n')
        .map(|line| {
            let mut tokens = Vec::new();
            carry = tokenize_line_into(lang, lang_spec, line, carry, &mut tokens);
            tokens
        })
        .collect()
}

fn push(tokens: &mut Vec<Token>, range: Range<usize>, class: TokenClass) {
    if range.start >= range.end {
        return;
    }
    // Merge with the previous span when it is adjacent and identical, so paint
    // sees the fewest possible runs.
    match tokens.last_mut() {
        Some(last) if last.class == class && last.range.end == range.start => {
            last.range.end = range.end;
        }
        _ => tokens.push(Token { range, class }),
    }
}

/// Byte offset just past a string's closing delimiter, searching from
/// `content_start`. `None` when the line ends first.
fn find_close(line: &str, content_start: usize, string: &StringSpec) -> Option<usize> {
    let bytes = line.as_bytes();
    let delimiter = string.delimiter.as_bytes();
    let mut index = content_start;
    while index < bytes.len() {
        if string.escapes && bytes[index] == b'\\' {
            index += 2;
            continue;
        }
        if bytes[index..].starts_with(delimiter) {
            return Some(index + delimiter.len());
        }
        index += 1;
    }
    None
}

/// Length of a numeric literal at the start of `rest`, covering hex/binary/
/// octal prefixes, digit separators, exponents, and type suffixes.
fn number_length(rest: &str) -> usize {
    let bytes = rest.as_bytes();
    let mut index = 1;
    if bytes.len() > 1
        && bytes[0] == b'0'
        && matches!(bytes[1], b'x' | b'X' | b'b' | b'B' | b'o' | b'O')
    {
        index = 2;
        while index < bytes.len() && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
        {
            index += 1;
        }
        return index;
    }
    let mut seen_dot = false;
    while index < bytes.len() {
        match bytes[index] {
            b'0'..=b'9' | b'_' => index += 1,
            b'.' if !seen_dot && bytes.get(index + 1).is_some_and(u8::is_ascii_digit) => {
                seen_dot = true;
                index += 1;
            }
            b'e' | b'E'
                if bytes
                    .get(index + 1)
                    .is_some_and(|next| next.is_ascii_digit() || matches!(next, b'+' | b'-')) =>
            {
                index += 2;
            }
            // Type suffixes: `1u32`, `2.0f64`, `3L`, `4n`.
            b'a'..=b'z' | b'A'..=b'Z' => index += 1,
            _ => break,
        }
    }
    index
}

fn is_identifier_start(ch: char, spec: &LangSpec) -> bool {
    ch.is_alphabetic() || spec.extra_identifier.contains(&ch)
}

fn identifier_length(rest: &str, spec: &LangSpec) -> usize {
    let mut length = 0;
    for (offset, ch) in rest.char_indices() {
        let continues = if offset == 0 {
            is_identifier_start(ch, spec)
        } else {
            ch.is_alphanumeric() || spec.extra_identifier.contains(&ch)
        };
        if !continues {
            break;
        }
        length = offset + ch.len_utf8();
    }
    length
}

fn next_non_space(rest: &str) -> Option<char> {
    rest.chars().find(|ch| !ch.is_whitespace())
}

/// Diff hunks are line-classified, not lexed.
fn diff_line(line: &str) -> Vec<Token> {
    let class = match line.as_bytes().first() {
        Some(b'+') if !line.starts_with("+++") => TokenClass::Added,
        Some(b'-') if !line.starts_with("---") => TokenClass::Removed,
        Some(b'@') => TokenClass::Meta,
        Some(b'+') | Some(b'-') | Some(b'd') | Some(b'i') => TokenClass::Comment,
        _ => return Vec::new(),
    };
    vec![Token {
        range: 0..line.len(),
        class,
    }]
}

const HIGHLIGHT_PREFIX_CACHE_CAP: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct HighlightStylePalette {
    highlighted_base: ratatui_core::style::Style,
    plain_base: ratatui_core::style::Style,
    token_styles: [ratatui_core::style::Style; 10],
}

impl HighlightStylePalette {
    fn from_fn(
        highlighted_base: ratatui_core::style::Style,
        plain_base: ratatui_core::style::Style,
        style_for: &impl Fn(TokenClass) -> ratatui_core::style::Style,
    ) -> Self {
        Self {
            highlighted_base,
            plain_base,
            token_styles: [
                style_for(TokenClass::Keyword),
                style_for(TokenClass::Literal),
                style_for(TokenClass::String),
                style_for(TokenClass::Comment),
                style_for(TokenClass::Number),
                style_for(TokenClass::Type),
                style_for(TokenClass::Function),
                style_for(TokenClass::Meta),
                style_for(TokenClass::Added),
                style_for(TokenClass::Removed),
            ],
        }
    }

    #[inline]
    fn style_for(&self, class: TokenClass) -> ratatui_core::style::Style {
        self.token_styles[class as usize]
    }
}

struct CachedHighlightedPrefix {
    lang: Option<Lang>,
    indent: String,
    styles: HighlightStylePalette,
    /// Exact settled prefix before the final `\n` (all lines `0..k-1`, without the trailing `\n`).
    settled_text: String,
    settled_lines: Vec<ratatui_core::text::Line<'static>>,
    ending_carry: Carry,
}

thread_local! {
    static HIGHLIGHT_PREFIX_CACHE: std::cell::RefCell<Vec<CachedHighlightedPrefix>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn render_single_line(
    parsed_lang: Option<Lang>,
    lang_spec: Option<&LangSpec>,
    text: &str,
    indent: &str,
    styles: &HighlightStylePalette,
    carry: Carry,
    tokens_buf: &mut Vec<Token>,
) -> (ratatui_core::text::Line<'static>, Carry) {
    use ratatui_core::text::{Line, Span};

    let mut spans = Vec::new();
    if !indent.is_empty() {
        spans.push(Span::raw(indent.to_string()));
    }
    let next_carry = if let (Some(resolved), Some(spec)) = (parsed_lang, lang_spec) {
        let next = tokenize_line_into(resolved, spec, text, carry, tokens_buf);
        let mut cursor = 0usize;
        for token in tokens_buf.iter() {
            if token.range.start > cursor && token.range.start <= text.len() {
                spans.push(Span::styled(
                    text[cursor..token.range.start].to_owned(),
                    styles.highlighted_base,
                ));
            }
            if token.range.end <= text.len() && token.range.start <= token.range.end {
                spans.push(Span::styled(
                    text[token.range.clone()].to_owned(),
                    styles.style_for(token.class),
                ));
                cursor = token.range.end;
            }
        }
        if cursor < text.len() || spans.len() <= usize::from(!indent.is_empty()) {
            spans.push(Span::styled(
                text[cursor..].to_owned(),
                styles.highlighted_base,
            ));
        }
        next
    } else {
        spans.push(Span::styled(text.to_owned(), styles.plain_base));
        Carry::None
    };
    (Line::from(spans), next_carry)
}

/// Highlights one single source line in `lang`, returning styled spans and next multi-line carry state.
pub fn highlight_line(
    lang: Lang,
    line: &str,
    carry: Carry,
    base: ratatui_core::style::Style,
    style_for: impl Fn(TokenClass) -> ratatui_core::style::Style,
) -> (Vec<ratatui_core::text::Span<'static>>, Carry) {
    let (tokens, next) = tokenize_line(lang, line, carry);
    if tokens.is_empty() {
        return (
            vec![ratatui_core::text::Span::styled(line.to_owned(), base)],
            next,
        );
    }
    let mut spans = Vec::with_capacity(tokens.len() * 2 + 1);
    let mut cursor = 0usize;
    for tok in tokens {
        if tok.range.start > cursor {
            spans.push(ratatui_core::text::Span::styled(
                line[cursor..tok.range.start].to_owned(),
                base,
            ));
        }
        spans.push(ratatui_core::text::Span::styled(
            line[tok.range.clone()].to_owned(),
            style_for(tok.class),
        ));
        cursor = tok.range.end;
    }
    if cursor < line.len() {
        spans.push(ratatui_core::text::Span::styled(
            line[cursor..].to_owned(),
            base,
        ));
    }
    (spans, next)
}

/// Renders syntax-highlighted Ratatui lines for `source` using `lang`, shared by both the
/// Markdown code-block renderer and `CliTuiHost::highlight_code`.
///
/// Maintains a small thread-local settled-line prefix cache keyed by `(lang, indent, styles)` so
/// streaming open code blocks highlight only newly completed lines plus the volatile tail (`O(1)`
/// lexing per delta instead of re-tokenizing every preceding line on every token).
pub fn render_highlighted_lines(
    lang: Option<&str>,
    source: &str,
    indent: &str,
    highlighted_base: ratatui_core::style::Style,
    plain_base: ratatui_core::style::Style,
    style_for: impl Fn(TokenClass) -> ratatui_core::style::Style,
) -> Vec<ratatui_core::text::Line<'static>> {
    let parsed_lang = lang.and_then(lang_for_tag);
    let lang_spec = parsed_lang.map(spec);
    let styles = HighlightStylePalette::from_fn(highlighted_base, plain_base, &style_for);
    let mut tokens_buf = Vec::new();

    let Some(last_nl) = source.rfind('\n') else {
        let (line, _) = render_single_line(
            parsed_lang,
            lang_spec,
            source,
            indent,
            &styles,
            Carry::None,
            &mut tokens_buf,
        );
        return vec![line];
    };

    let settled = &source[..last_nl];
    let volatile_tail = &source[last_nl + 1..];

    HIGHLIGHT_PREFIX_CACHE.with(|cell| {
        let mut cache = cell.borrow_mut();

        // 1. Exact settled-prefix hit (most streaming deltas append to the last line only).
        if let Some(pos) = cache.iter().position(|entry| {
            entry.lang == parsed_lang
                && entry.styles == styles
                && entry.indent == indent
                && entry.settled_text == settled
        }) {
            let last_idx = cache.len() - 1;
            if pos != last_idx {
                let entry = cache.remove(pos);
                cache.push(entry);
            }
            let entry = cache.last().expect("non-empty cache");
            let mut out = Vec::with_capacity(entry.settled_lines.len() + 1);
            out.extend(entry.settled_lines.iter().cloned());
            let (tail_line, _) = render_single_line(
                parsed_lang,
                lang_spec,
                volatile_tail,
                indent,
                &styles,
                entry.ending_carry,
                &mut tokens_buf,
            );
            out.push(tail_line);
            return out;
        }

        // 2. Append-only extension hit: reuse the longest matching settled prefix ending at `\n`.
        let best_prefix = cache
            .iter()
            .enumerate()
            .filter(|(_, entry)| {
                entry.lang == parsed_lang
                    && entry.styles == styles
                    && entry.indent == indent
                    && settled.len() > entry.settled_text.len()
                    && settled.as_bytes()[entry.settled_text.len()] == b'\n'
                    && settled.starts_with(&entry.settled_text)
            })
            .max_by_key(|(_, entry)| entry.settled_text.len())
            .map(|(idx, _)| idx);

        if let Some(pos) = best_prefix {
            let mut entry = cache.remove(pos);
            let new_part = &settled[entry.settled_text.len() + 1..];
            let mut carry = entry.ending_carry;
            for line_text in new_part.split('\n') {
                let (rendered, next_carry) = render_single_line(
                    parsed_lang,
                    lang_spec,
                    line_text,
                    indent,
                    &styles,
                    carry,
                    &mut tokens_buf,
                );
                entry.settled_lines.push(rendered);
                carry = next_carry;
            }
            entry.settled_text.push('\n');
            entry.settled_text.push_str(new_part);
            entry.ending_carry = carry;

            let mut out = Vec::with_capacity(entry.settled_lines.len() + 1);
            out.extend(entry.settled_lines.iter().cloned());
            let (tail_line, _) = render_single_line(
                parsed_lang,
                lang_spec,
                volatile_tail,
                indent,
                &styles,
                entry.ending_carry,
                &mut tokens_buf,
            );
            out.push(tail_line);
            cache.push(entry);
            return out;
        }

        // 3. Cold miss: highlight all settled lines once and store the prefix.
        let mut settled_lines = Vec::new();
        let mut carry = Carry::None;
        for line_text in settled.split('\n') {
            let (rendered, next_carry) = render_single_line(
                parsed_lang,
                lang_spec,
                line_text,
                indent,
                &styles,
                carry,
                &mut tokens_buf,
            );
            settled_lines.push(rendered);
            carry = next_carry;
        }
        let mut out = Vec::with_capacity(settled_lines.len() + 1);
        out.extend(settled_lines.iter().cloned());
        let (tail_line, _) = render_single_line(
            parsed_lang,
            lang_spec,
            volatile_tail,
            indent,
            &styles,
            carry,
            &mut tokens_buf,
        );
        out.push(tail_line);

        if cache.len() >= HIGHLIGHT_PREFIX_CACHE_CAP {
            cache.remove(0);
        }
        cache.push(CachedHighlightedPrefix {
            lang: parsed_lang,
            indent: indent.to_string(),
            styles,
            settled_text: settled.to_string(),
            settled_lines,
            ending_carry: carry,
        });
        out
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spans(lang: Lang, line: &str) -> Vec<(&str, TokenClass)> {
        tokenize_line(lang, line, Carry::None)
            .0
            .into_iter()
            .map(|token| (&line[token.range], token.class))
            .collect()
    }

    #[test]
    fn tags_resolve_to_specs() {
        assert_eq!(lang_for_tag("rs"), Some(Lang::Rust));
        assert_eq!(lang_for_tag("TypeScript"), Some(Lang::Script));
        assert_eq!(lang_for_tag(" tsx "), Some(Lang::Script));
        assert_eq!(lang_for_tag("brainfuck"), None);
    }

    #[test]
    fn rust_line_classifies_keywords_types_calls_and_numbers() {
        assert_eq!(
            spans(Lang::Rust, "let mut count = compute(42) as u32; // note"),
            vec![
                ("let", TokenClass::Keyword),
                ("mut", TokenClass::Keyword),
                ("compute", TokenClass::Function),
                ("42", TokenClass::Number),
                ("as", TokenClass::Keyword),
                ("u32", TokenClass::Type),
                ("// note", TokenClass::Comment),
            ]
        );
    }

    #[test]
    fn strings_consume_escapes_and_stop_at_the_closer() {
        assert_eq!(
            spans(Lang::Rust, r#"let s = "a \" b"; let t = 1;"#),
            vec![
                ("let", TokenClass::Keyword),
                (r#""a \" b""#, TokenClass::String),
                ("let", TokenClass::Keyword),
                ("1", TokenClass::Number),
            ]
        );
    }

    #[test]
    fn block_comments_carry_across_lines() {
        let (tokens, carry) = tokenize_line(Lang::Rust, "code /* open", Carry::None);
        assert_eq!(carry, Carry::BlockComment);
        assert_eq!(tokens.last().unwrap().class, TokenClass::Comment);

        let (tokens, carry) = tokenize_line(Lang::Rust, "still comment", carry);
        assert_eq!(carry, Carry::BlockComment);
        assert_eq!(tokens.len(), 1);

        let (tokens, carry) = tokenize_line(Lang::Rust, "done */ let x = 1;", carry);
        assert_eq!(carry, Carry::None);
        assert_eq!(tokens[0].class, TokenClass::Comment);
        assert_eq!(&"done */ let x = 1;"[tokens[0].range.clone()], "done */");
        assert!(
            tokens
                .iter()
                .any(|token| token.class == TokenClass::Keyword)
        );
    }

    #[test]
    fn python_triple_quoted_strings_carry_across_lines() {
        let lines = tokenize(Lang::Python, "x = \"\"\"one\ntwo\"\"\"\ny = 2");
        assert_eq!(lines[0].last().unwrap().class, TokenClass::String);
        assert_eq!(lines[1][0].class, TokenClass::String);
        assert!(lines[2].iter().any(|t| t.class == TokenClass::Number));
    }

    #[test]
    fn python_decorators_and_literals() {
        assert_eq!(
            spans(Lang::Python, "@cache"),
            vec![("@cache", TokenClass::Meta)]
        );
        assert_eq!(
            spans(Lang::Python, "def f(self): return None  # ok"),
            vec![
                ("def", TokenClass::Keyword),
                ("f", TokenClass::Function),
                ("self", TokenClass::Literal),
                ("return", TokenClass::Keyword),
                ("None", TokenClass::Literal),
                ("# ok", TokenClass::Comment),
            ]
        );
    }

    #[test]
    fn shell_treats_hash_as_a_comment_and_dollar_as_meta() {
        assert_eq!(
            spans(Lang::Shell, "echo $HOME # trailing"),
            vec![
                ("$HOME", TokenClass::Meta),
                ("# trailing", TokenClass::Comment),
            ]
        );
    }

    #[test]
    fn c_preprocessor_lines_are_meta_not_comments() {
        assert_eq!(
            spans(Lang::C, "#include <stdio.h>"),
            vec![("#include <stdio.h>", TokenClass::Meta)]
        );
    }

    #[test]
    fn json_highlights_keys_as_strings_and_literals() {
        assert_eq!(
            spans(Lang::Json, r#"{"on": true, "n": 1.5e3}"#),
            vec![
                (r#""on""#, TokenClass::String),
                ("true", TokenClass::Literal),
                (r#""n""#, TokenClass::String),
                ("1.5e3", TokenClass::Number),
            ]
        );
    }

    #[test]
    fn diff_lines_are_classified_whole() {
        assert_eq!(
            spans(Lang::Diff, "+added line"),
            vec![("+added line", TokenClass::Added)]
        );
        assert_eq!(
            spans(Lang::Diff, "-removed"),
            vec![("-removed", TokenClass::Removed)]
        );
        assert_eq!(
            spans(Lang::Diff, "@@ -1,2 +1,3 @@"),
            vec![("@@ -1,2 +1,3 @@", TokenClass::Meta)]
        );
        assert_eq!(spans(Lang::Diff, " context"), vec![]);
    }

    #[test]
    fn spans_are_ordered_disjoint_and_within_the_line() {
        let sources = [
            (Lang::Rust, "pub fn main() { let x: Vec<u8> = vec![1, 2]; }"),
            (Lang::Script, "const f = async (a) => `t ${a}` // x"),
            (Lang::Python, "class A:\n    '''doc'''\n    x = 0b1010"),
            (Lang::Go, "func main() { s := `raw` }"),
            (Lang::Sql, "SELECT * FROM t WHERE a = 'b' -- note"),
            (Lang::Css, "@media (min-width: 10px) { .a { color: red } }"),
            (Lang::Html, "<a href=\"x\">t</a><!-- c -->"),
            (Lang::Yaml, "key: value # c"),
            (Lang::Toml, "[table]\nkey = \"v\""),
            (Lang::Ruby, "def x?(a) @b = :sym end"),
            (Lang::Swift, "let x: Int = 1 // c"),
            (Lang::Java, "@Override public void f() {}"),
            (Lang::C, "int main(void) { return 0; }"),
        ];
        for (lang, source) in sources {
            for line in source.split('\n') {
                let (tokens, _) = tokenize_line(lang, line, Carry::None);
                let mut previous_end = 0;
                for token in &tokens {
                    assert!(
                        token.range.start >= previous_end,
                        "{lang:?} produced overlapping spans on {line:?}: {tokens:?}"
                    );
                    assert!(
                        token.range.end <= line.len(),
                        "{lang:?} ran past the line on {line:?}: {tokens:?}"
                    );
                    assert!(
                        line.is_char_boundary(token.range.start)
                            && line.is_char_boundary(token.range.end),
                        "{lang:?} split a character on {line:?}: {tokens:?}"
                    );
                    previous_end = token.range.end;
                }
            }
        }
    }

    /// Streaming feeds every prefix of a code block through the lexer, so no
    /// prefix may panic or produce an out-of-range span.
    #[test]
    fn every_prefix_of_a_code_block_tokenizes() {
        let code =
            "fn main() {\n    let s = \"héllo 🎉\";\n    /* note */\n    println!(\"{s}\");\n}";
        for end in 0..=code.len() {
            if !code.is_char_boundary(end) {
                continue;
            }
            let prefix = &code[..end];
            let lines = tokenize(Lang::Rust, prefix);
            for (line, tokens) in prefix.split('\n').zip(&lines) {
                for token in tokens {
                    assert!(token.range.end <= line.len());
                    assert!(line.is_char_boundary(token.range.start));
                    assert!(line.is_char_boundary(token.range.end));
                }
            }
        }
    }

    #[test]
    fn lang_specs_are_sorted_for_binary_search() {
        let all = [
            Lang::Rust,
            Lang::Script,
            Lang::Python,
            Lang::Go,
            Lang::C,
            Lang::Java,
            Lang::Ruby,
            Lang::Swift,
            Lang::Json,
            Lang::Yaml,
            Lang::Toml,
            Lang::Shell,
            Lang::Css,
            Lang::Html,
            Lang::Sql,
            Lang::Diff,
            Lang::Markdown,
            Lang::Latex,
        ];
        for lang in all {
            let s = spec(lang);
            assert!(
                s.keywords.is_sorted(),
                "{lang:?} keywords are not sorted: {:?}",
                s.keywords
            );
            assert!(
                s.literals.is_sorted(),
                "{lang:?} literals are not sorted: {:?}",
                s.literals
            );
            assert!(
                s.types.is_sorted(),
                "{lang:?} types are not sorted: {:?}",
                s.types
            );
        }
    }

    #[test]
    fn incremental_highlighted_lines_match_fresh_render_for_every_prefix() {
        use ratatui_core::style::{Color, Style};

        let samples = [
            (
                Some("rust"),
                "fn main() {\n    /* multi\n       line */\n    let s = \"héllo\";\n\n    println!(\"{s}\");\n}",
            ),
            (Some("python"), "\nx = \"\"\"one\ntwo\"\"\"\ny = 2\n"),
            (None, "plain line 1\n\nplain line 3\n"),
        ];
        let base = Style::default().fg(Color::White);
        let plain = Style::default().fg(Color::Gray);
        let style_for = |class: TokenClass| match class {
            TokenClass::Keyword => Style::default().fg(Color::Magenta),
            TokenClass::Literal => Style::default().fg(Color::Cyan),
            TokenClass::String => Style::default().fg(Color::Green),
            TokenClass::Comment => Style::default().fg(Color::DarkGray),
            TokenClass::Number => Style::default().fg(Color::Yellow),
            TokenClass::Type => Style::default().fg(Color::Blue),
            TokenClass::Function => Style::default().fg(Color::LightBlue),
            TokenClass::Meta => Style::default().fg(Color::LightRed),
            TokenClass::Added => Style::default().fg(Color::LightGreen),
            TokenClass::Removed => Style::default().fg(Color::Red),
        };
        for (lang, code) in samples {
            HIGHLIGHT_PREFIX_CACHE.with(|c| c.borrow_mut().clear());
            for end in 0..=code.len() {
                if !code.is_char_boundary(end) {
                    continue;
                }
                let prefix = &code[..end];
                let cached = render_highlighted_lines(lang, prefix, "  ", base, plain, style_for);
                let mut fresh_tokens = Vec::new();
                let parsed = lang.and_then(lang_for_tag);
                let lspec = parsed.map(spec);
                let palette = HighlightStylePalette::from_fn(base, plain, &style_for);
                let mut carry = Carry::None;
                let fresh: Vec<_> = prefix
                    .split('\n')
                    .map(|line| {
                        let (l, next) = render_single_line(
                            parsed,
                            lspec,
                            line,
                            "  ",
                            &palette,
                            carry,
                            &mut fresh_tokens,
                        );
                        carry = next;
                        l
                    })
                    .collect();
                assert_eq!(
                    cached, fresh,
                    "mismatch for lang={lang:?} prefix={prefix:?}"
                );
            }
        }
    }
}
