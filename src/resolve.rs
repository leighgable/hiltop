//! Datasource URI resolution: `Organization/User/Entity` → concrete files.
//!
//! Resolution is the *harness's* job, not the agent's: it is a lookup with a
//! deterministic right answer, a deterministic failure mode, and a security
//! dimension (the deployment declares where URIs may point, so a
//! prompt-injected agent can only ever touch vetted data). The agent keeps
//! the UUIDs for identity — they stay in its context and its output — but it
//! never wanders the filesystem or network hunting for data.
//!
//! The default [`FileSystemResolver`] implements the convention
//! `<HILTOP_DATA_ROOT>/<organization>/<user>/<entity>/` containing one or
//! more tabular files. Azure-backed impls (Blob Storage prefix, ADLS
//! gen2 path) plug into the same trait.

use std::fmt;
use std::path::PathBuf;

use async_trait::async_trait;

#[derive(Debug)]
pub struct ResolveError(pub String);

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "resolve error: {}", self.0)
    }
}

impl std::error::Error for ResolveError {}

/// One concrete data file the agent may inspect.
#[derive(Debug, Clone)]
pub struct ResolvedFile {
    pub path: PathBuf,
    pub size_bytes: u64,
}

/// The concrete datasource a URI resolved to.
#[derive(Debug, Clone)]
pub struct ResolvedSource {
    /// Directory (or prefix) the URI maps to.
    pub root: PathBuf,
    pub files: Vec<ResolvedFile>,
}

/// Maps a `Organization/User/Entity` triple to concrete datasource files.
#[async_trait]
pub trait DataSourceResolver: Send + Sync {
    async fn resolve(
        &self,
        organization: &str,
        user: &str,
        entity: &str,
    ) -> Result<ResolvedSource, ResolveError>;
}

/// Extensions considered tabular. Everything else in the resolved directory
/// is invisible to the agent.
const TABULAR_EXTENSIONS: [&str; 8] = [
    "csv", "tsv", "parquet", "json", "jsonl", "ndjson", "xls", "xlsx",
];

/// Upper bound on files handed to one agent request.
const MAX_FILES: usize = 64;

/// Convention-based resolver: `<root>/<organization>/<user>/<entity>/`.
#[derive(Clone)]
pub struct FileSystemResolver {
    root: PathBuf,
}

impl FileSystemResolver {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// UUIDs are hex-and-dash only, so they are safe path segments — but
    /// enforce it anyway rather than assume well-formed input.
    fn segment(uuid: &str, name: &str) -> Result<String, ResolveError> {
        if !uuid.is_empty()
            && uuid.len() <= 64
            && uuid
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            Ok(uuid.to_string())
        } else {
            Err(ResolveError(format!("invalid {name} segment: {uuid:?}")))
        }
    }
}

#[async_trait]
impl DataSourceResolver for FileSystemResolver {
    async fn resolve(
        &self,
        organization: &str,
        user: &str,
        entity: &str,
    ) -> Result<ResolvedSource, ResolveError> {
        let root = self
            .root
            .join(Self::segment(organization, "organization")?)
            .join(Self::segment(user, "user")?)
            .join(Self::segment(entity, "entity")?);

        let entries = std::fs::read_dir(&root).map_err(|e| {
            ResolveError(format!("datasource URI not found at {}: {e}", root.display()))
        })?;

        let mut files: Vec<ResolvedFile> = entries
            .filter_map(|entry| {
                let path = entry.ok()?.path();
                if !path.is_file() {
                    return None;
                }
                let ext = path.extension()?.to_str()?.to_ascii_lowercase();
                if !TABULAR_EXTENSIONS.contains(&ext.as_str()) {
                    return None;
                }
                let size_bytes = std::fs::metadata(&path).ok()?.len();
                Some(ResolvedFile { path, size_bytes })
            })
            .collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        files.truncate(MAX_FILES);

        if files.is_empty() {
            return Err(ResolveError(format!(
                "datasource URI resolved to {} but no tabular files were found",
                root.display()
            )));
        }

        Ok(ResolvedSource { root, files })
    }
}

/// Human-readable block injected into the agent's request message.
pub fn describe_source(source: &ResolvedSource) -> String {
    let mut text = format!(
        "The datasource URI resolves to {} file(s) under {}:",
        source.files.len(),
        source.root.display()
    );
    for file in &source.files {
        text.push_str(&format!(
            "\n- {} ({:.1} MB)",
            file.path.display(),
            file.size_bytes as f64 / 1_048_576.0
        ));
    }
    text.push_str("\nInspect these files with execute_python; do not look for data anywhere else.");
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> (PathBuf, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "hiltop-resolve-{name}-{}",
            std::process::id()
        ));
        let dir = root
            .join("org1")
            .join("user1")
            .join("entity1");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("orders.csv"), "id,amount\n1,10\n").unwrap();
        std::fs::write(dir.join("users.parquet"), "fake").unwrap();
        std::fs::write(dir.join("notes.txt"), "not tabular").unwrap();
        (root, dir)
    }

    #[tokio::test]
    async fn resolves_tabular_files_only() {
        let (root, _dir) = fixture("basic");
        let resolver = FileSystemResolver::new(&root);
        let source = resolver.resolve("org1", "user1", "entity1").await.unwrap();
        assert_eq!(source.files.len(), 2, "notes.txt is filtered out");
        assert!(source.files[0].path.ends_with("orders.csv"));
        assert!(describe_source(&source).contains("2 file(s)"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn rejects_bad_segments_and_missing_dirs() {
        let (root, _dir) = fixture("badseg");
        let resolver = FileSystemResolver::new(&root);
        assert!(resolver.resolve("../etc", "user1", "entity1").await.is_err());
        assert!(resolver.resolve("org1", "user1", "nope").await.is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn empty_directory_is_an_error() {
        let root = std::env::temp_dir().join(format!(
            "hiltop-resolve-empty-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("t")
        ));
        std::fs::create_dir_all(root.join("o").join("u").join("e")).unwrap();
        let resolver = FileSystemResolver::new(&root);
        assert!(resolver.resolve("o", "u", "e").await.is_err());
        let _ = std::fs::remove_dir_all(&root);
    }
}
