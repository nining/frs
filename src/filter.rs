use globset::{Glob, GlobSet, GlobSetBuilder};

use crate::error::{FrsError, Result};

#[derive(Debug)]
pub struct PathFilter {
    set: GlobSet,
}

impl PathFilter {
    pub fn new(patterns: &[String]) -> Result<Self> {
        let mut builder = GlobSetBuilder::new();

        for raw in patterns {
            let pattern = raw.trim();
            if pattern.is_empty() {
                continue;
            }

            for expanded in expand_pattern(pattern) {
                let glob = Glob::new(&expanded).map_err(|err| FrsError::InvalidExcludePattern {
                    pattern: raw.clone(),
                    message: err.to_string(),
                })?;
                builder.add(glob);
            }
        }

        let set = builder
            .build()
            .map_err(|err| FrsError::InvalidExcludePattern {
                pattern: patterns.join(","),
                message: err.to_string(),
            })?;

        Ok(Self { set })
    }

    pub fn is_excluded(&self, relative_path: &str) -> bool {
        !relative_path.is_empty() && self.set.is_match(relative_path)
    }
}

fn expand_pattern(pattern: &str) -> Vec<String> {
    let normalized = pattern.trim_start_matches("./").replace('\\', "/");
    let directory_pattern = normalized.ends_with('/');
    let base = normalized.trim_end_matches('/');

    if base.contains('/') {
        if directory_pattern {
            vec![format!("{base}/**")]
        } else {
            vec![base.to_string()]
        }
    } else if directory_pattern {
        vec![
            base.to_string(),
            format!("{base}/**"),
            format!("**/{base}"),
            format!("**/{base}/**"),
        ]
    } else {
        vec![base.to_string(), format!("**/{base}")]
    }
}

#[cfg(test)]
mod tests {
    use super::PathFilter;

    #[test]
    fn basename_patterns_match_nested_files() {
        let filter = PathFilter::new(&["*.log".to_string()]).unwrap();

        assert!(filter.is_excluded("app.log"));
        assert!(filter.is_excluded("nested/app.log"));
        assert!(!filter.is_excluded("nested/app.txt"));
    }

    #[test]
    fn directory_patterns_match_children() {
        let filter = PathFilter::new(&["target/".to_string()]).unwrap();

        assert!(filter.is_excluded("target/debug/app"));
        assert!(filter.is_excluded("crates/foo/target/debug/app"));
        assert!(!filter.is_excluded("target-file"));
    }
}
