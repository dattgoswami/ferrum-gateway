//! Protected-path guard for MCP tool arguments.
//!
//! Walks the JSON arguments object of a `tools/call`, picks out
//! values stored under well-known path keys (`path`, `file`,
//! `file_path`, `cwd`, `workspace`, `directory`, `dir`, plus
//! array-valued `paths` / `files`), and matches them against the
//! configured glob patterns from `[mcp.policy].protected_paths`.
//!
//! ## Glob dialect
//!
//! Small, dependency-free matcher supporting:
//!
//! * `*`  — matches zero or more characters that are *not* `/`
//! * `**` — matches zero or more characters including `/`
//! * `?`  — matches exactly one non-`/` character
//! * literals are matched case-sensitively after normalization
//!
//! Compiled patterns are independent of OS path conventions: input
//! paths are normalized to forward slashes before matching.
//!
//! ## What this guard does NOT do
//!
//! * No symlink resolution (call sites would have to read the
//!   filesystem; we don't).
//! * No `..` traversal handling beyond literal-prefix matching.
//! * No checks against the upstream's actual workspace roots — that's
//!   the upstream MCP server's job.
//!
//! The guard is therefore a **policy hint**, not a substitute for
//! upstream-side path validation.

use std::collections::HashSet;

use serde_json::Value;

/// JSON keys whose string value is treated as a filesystem path.
/// Order does not matter; lookups are O(1) via a HashSet at compile
/// time. Add to this list with care — over-broad matches risk
/// blocking legitimate tools that happen to use a common key name.
pub const KNOWN_PATH_KEYS: &[&str] = &[
    "path",
    "file",
    "file_path",
    "filepath",
    "cwd",
    "workspace",
    "directory",
    "dir",
];

/// JSON keys whose value is expected to be an array of paths.
pub const KNOWN_PATH_ARRAY_KEYS: &[&str] = &["paths", "files"];

/// Compiled glob matcher.
#[derive(Debug, Clone)]
pub struct GlobPattern {
    /// Original pattern text — preserved for diagnostics + audit.
    pub raw: String,
    /// Tokenized representation used at match time.
    tokens: Vec<Token>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Literal(String),
    Question,
    Star,
    DoubleStar,
    /// `**/` — zero or more `/`-terminated path components. Crucially,
    /// `**/foo` also matches `foo` with no leading directories. This
    /// is the standard glob meaning of `**/`.
    DirStar,
}

impl GlobPattern {
    pub fn parse(pattern: &str) -> Self {
        let mut tokens = Vec::new();
        let mut chars = pattern.chars().peekable();
        let mut buf = String::new();
        while let Some(c) = chars.next() {
            match c {
                '*' => {
                    if !buf.is_empty() {
                        tokens.push(Token::Literal(std::mem::take(&mut buf)));
                    }
                    if matches!(chars.peek(), Some('*')) {
                        chars.next();
                        // `**/` collapses to a single DirStar token so
                        // "zero-or-more directories" semantics are
                        // available (including the no-dir case).
                        if matches!(chars.peek(), Some('/')) {
                            chars.next();
                            tokens.push(Token::DirStar);
                        } else {
                            tokens.push(Token::DoubleStar);
                        }
                    } else {
                        tokens.push(Token::Star);
                    }
                }
                '?' => {
                    if !buf.is_empty() {
                        tokens.push(Token::Literal(std::mem::take(&mut buf)));
                    }
                    tokens.push(Token::Question);
                }
                _ => buf.push(c),
            }
        }
        if !buf.is_empty() {
            tokens.push(Token::Literal(buf));
        }
        Self {
            raw: pattern.to_string(),
            tokens,
        }
    }

    pub fn matches(&self, input: &str) -> bool {
        match_tokens(&self.tokens, input)
    }
}

/// Recursive matcher. The pattern grammar is small enough that a
/// straight backtracker stays linear on realistic inputs (tens of
/// characters, a few wildcards). For pathological inputs the worst
/// case is exponential, which is acceptable for an in-process glob
/// matched against short tool arguments at request time.
fn match_tokens(tokens: &[Token], input: &str) -> bool {
    if tokens.is_empty() {
        return input.is_empty();
    }
    match &tokens[0] {
        Token::Literal(lit) => {
            if let Some(rest) = input.strip_prefix(lit.as_str()) {
                match_tokens(&tokens[1..], rest)
            } else {
                false
            }
        }
        Token::Question => {
            // Match exactly one non-`/` character.
            let mut chars = input.chars();
            match chars.next() {
                Some(c) if c != '/' => match_tokens(&tokens[1..], chars.as_str()),
                _ => false,
            }
        }
        Token::Star => {
            // Match zero or more non-`/` characters.
            for (idx, _) in input.char_indices() {
                if input[..idx].contains('/') {
                    break;
                }
                if match_tokens(&tokens[1..], &input[idx..]) {
                    return true;
                }
            }
            // Try consuming the entire remaining run-of-non-slash.
            let cap = input.find('/').unwrap_or(input.len());
            if match_tokens(&tokens[1..], &input[cap..]) {
                return true;
            }
            false
        }
        Token::DoubleStar => {
            // Match zero or more *of any* character.
            for (idx, _) in input.char_indices() {
                if match_tokens(&tokens[1..], &input[idx..]) {
                    return true;
                }
            }
            // Also try the empty tail.
            match_tokens(&tokens[1..], "")
        }
        Token::DirStar => {
            // Zero-dir case: nothing consumed.
            if match_tokens(&tokens[1..], input) {
                return true;
            }
            // Otherwise consume `<chars>/` for each `/` boundary in
            // the input and try matching the remainder.
            let mut search = 0usize;
            while let Some(pos) = input[search..].find('/') {
                let next = search + pos + 1;
                if match_tokens(&tokens[1..], &input[next..]) {
                    return true;
                }
                search = next;
            }
            false
        }
    }
}

/// Compiled list of protected globs. Keep one per gateway process.
#[derive(Debug, Clone)]
pub struct PathGuard {
    patterns: Vec<GlobPattern>,
    known_keys: HashSet<&'static str>,
    known_array_keys: HashSet<&'static str>,
}

impl Default for PathGuard {
    fn default() -> Self {
        Self::new(&[])
    }
}

impl PathGuard {
    pub fn new(patterns: &[String]) -> Self {
        Self {
            patterns: patterns.iter().map(|p| GlobPattern::parse(p)).collect(),
            known_keys: KNOWN_PATH_KEYS.iter().copied().collect(),
            known_array_keys: KNOWN_PATH_ARRAY_KEYS.iter().copied().collect(),
        }
    }

    /// Number of compiled patterns. Useful for "is the guard active"
    /// log lines.
    pub fn len(&self) -> usize {
        self.patterns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }

    /// Returns the first matching pattern's raw text, or `None`.
    pub fn violates(&self, path: &str) -> Option<&str> {
        let normalized = normalize_path(path);
        self.patterns
            .iter()
            .find(|p| p.matches(&normalized))
            .map(|p| p.raw.as_str())
    }

    /// Walk an arguments JSON value and return the first
    /// `(violating_path, matching_pattern)` pair found, or `None`.
    pub fn scan_arguments<'a>(&'a self, args: &'a Value) -> Option<(String, &'a str)> {
        scan(self, args)
    }
}

fn scan<'a>(guard: &'a PathGuard, value: &'a Value) -> Option<(String, &'a str)> {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                let lower_k = k.to_ascii_lowercase();
                if guard.known_keys.contains(lower_k.as_str()) {
                    if let Some(s) = v.as_str() {
                        if let Some(pat) = guard.violates(s) {
                            return Some((s.to_string(), pat));
                        }
                    }
                }
                if guard.known_array_keys.contains(lower_k.as_str()) {
                    if let Some(arr) = v.as_array() {
                        for item in arr {
                            if let Some(s) = item.as_str() {
                                if let Some(pat) = guard.violates(s) {
                                    return Some((s.to_string(), pat));
                                }
                            }
                        }
                    }
                }
                // Recurse to catch nested objects (e.g. `params.options.cwd`).
                if let Some(hit) = scan(guard, v) {
                    return Some(hit);
                }
            }
            None
        }
        Value::Array(arr) => {
            for item in arr {
                if let Some(hit) = scan(guard, item) {
                    return Some(hit);
                }
            }
            None
        }
        _ => None,
    }
}

/// Normalize a tool-supplied path before matching: backslashes to
/// forward slashes, strip a single leading `./` component, drop any
/// trailing slash. Does *not* resolve `..` or symlinks — that would
/// require touching the filesystem and is out of scope for the
/// gateway-side guard.
fn normalize_path(p: &str) -> String {
    let mut s = p.replace('\\', "/");
    if let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    if s.len() > 1 && s.ends_with('/') {
        s.pop();
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn guard(patterns: &[&str]) -> PathGuard {
        let owned: Vec<String> = patterns.iter().map(|s| s.to_string()).collect();
        PathGuard::new(&owned)
    }

    #[test]
    fn glob_literal_match() {
        let g = GlobPattern::parse(".env");
        assert!(g.matches(".env"));
        assert!(!g.matches(".envrc"));
    }

    #[test]
    fn glob_star_does_not_cross_slash() {
        let g = GlobPattern::parse(".env.*");
        assert!(g.matches(".env.local"));
        assert!(!g.matches(".env.local/foo"));
    }

    #[test]
    fn glob_double_star_crosses_slash() {
        let g = GlobPattern::parse(".git/**");
        assert!(g.matches(".git/HEAD"));
        assert!(g.matches(".git/hooks/pre-commit"));
        assert!(!g.matches(".github"));
    }

    #[test]
    fn glob_question_matches_one_char() {
        let g = GlobPattern::parse(".??");
        assert!(g.matches(".ab"));
        assert!(!g.matches(".abc"));
        assert!(!g.matches(".a"));
    }

    #[test]
    fn glob_double_star_anywhere() {
        // Standard glob semantics: `*` does not cross `/`. So
        // `**/*secret*` matches a *file/dir component* whose name
        // contains `secret`, optionally nested under any number of
        // directories. It does NOT match paths whose final component
        // has no `secret` substring.
        let g = GlobPattern::parse("**/*secret*");
        assert!(g.matches("config/secrets.toml"));
        assert!(g.matches("secret"));
        assert!(g.matches("a/b/c/secret_keys"));
        assert!(!g.matches("public/index.html"));
        assert!(!g.matches("api/secret/key"));
    }

    #[test]
    fn guard_violates_by_first_match() {
        let g = guard(&[".env", ".env.*"]);
        assert_eq!(g.violates(".env"), Some(".env"));
        assert_eq!(g.violates(".env.local"), Some(".env.*"));
        assert!(g.violates("README.md").is_none());
    }

    #[test]
    fn scan_finds_path_under_known_key() {
        let g = guard(&[".env"]);
        let args = json!({ "path": ".env" });
        let (hit, pat) = g.scan_arguments(&args).unwrap();
        assert_eq!(hit, ".env");
        assert_eq!(pat, ".env");
    }

    #[test]
    fn scan_descends_into_nested_objects() {
        let g = guard(&[".git/**"]);
        let args = json!({ "options": { "cwd": ".git/objects" } });
        let (hit, _) = g.scan_arguments(&args).unwrap();
        assert_eq!(hit, ".git/objects");
    }

    #[test]
    fn scan_handles_array_of_paths() {
        let g = guard(&[".ssh/**"]);
        let args = json!({ "paths": ["ok.txt", ".ssh/id_rsa"] });
        let (hit, _) = g.scan_arguments(&args).unwrap();
        assert_eq!(hit, ".ssh/id_rsa");
    }

    #[test]
    fn scan_ignores_non_path_keys() {
        let g = guard(&[".env"]);
        // `description` is not in KNOWN_PATH_KEYS, so the .env literal
        // here is treated as data, not a path.
        let args = json!({ "description": "Touch the .env file" });
        assert!(g.scan_arguments(&args).is_none());
    }

    #[test]
    fn scan_normalizes_windows_separators() {
        let g = guard(&[".git/**"]);
        let args = json!({ "path": ".git\\HEAD" });
        let (hit, _) = g.scan_arguments(&args).unwrap();
        // Returned hit echoes the *original* string (after normalization
        // for matching only). We surface the input the agent sent so
        // operators see what was actually requested.
        assert_eq!(hit, ".git\\HEAD");
    }

    #[test]
    fn scan_ignores_non_string_values_under_known_keys() {
        let g = guard(&[".env"]);
        let args = json!({ "path": null, "file": 42 });
        assert!(g.scan_arguments(&args).is_none());
    }

    #[test]
    fn empty_guard_never_violates() {
        let g = guard(&[]);
        assert!(g.scan_arguments(&json!({"path": ".env"})).is_none());
    }

    #[test]
    fn normalize_strips_leading_dot_slash() {
        assert_eq!(normalize_path("./src/lib.rs"), "src/lib.rs");
        assert_eq!(normalize_path("./.env"), ".env");
    }

    #[test]
    fn normalize_strips_trailing_slash() {
        assert_eq!(normalize_path("dir/"), "dir");
        // Single root slash is preserved.
        assert_eq!(normalize_path("/"), "/");
    }
}
