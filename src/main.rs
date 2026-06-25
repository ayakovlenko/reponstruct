use indexmap::IndexMap;
use rayon::prelude::*;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Clone)]
struct LineIdentity {
    content: String,
    author_key: String, // "Name <email>"
}

struct AuthorInfo {
    name: String,
    email: String,
}

fn get_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(_) => return files,
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str == ".git" || name_str == "node_modules" {
            continue;
        }
        if path.is_dir() {
            files.extend(get_files(&path));
        } else {
            files.push(path);
        }
    }
    files
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("Usage: reconstruct <source-repo-path> [--threads N]");
        std::process::exit(1);
    }

    let num_threads = args
        .windows(2)
        .find(|w| w[0] == "--threads")
        .and_then(|w| w[1].parse::<usize>().ok())
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
        });

    let source_dir = PathBuf::from(&args[1])
        .canonicalize()
        .expect("Failed to resolve source directory");

    let repo_name = source_dir
        .file_name()
        .expect("Source path has no file name")
        .to_string_lossy();

    let target_dir = source_dir
        .parent()
        .expect("Source directory has no parent")
        .join(format!("{}-clean-repo", repo_name));

    println!("🕵️  Deep-scanning blame history (threads: {})...", num_threads);

    let all_files = get_files(&source_dir);

    let blame_pool = rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .build()
        .expect("Failed to build blame thread pool");

    // Phase 1: run all git blame calls in parallel inside the fixed pool
    let blame_results: Vec<(String, Vec<LineIdentity>, Vec<(String, AuthorInfo)>)> =
        blame_pool.install(|| {
            all_files
                .par_iter()
                .filter_map(|file| {
            let relative_path = file.strip_prefix(&source_dir).ok()?;
            let relative_str = relative_path.to_string_lossy().into_owned();

            let output = Command::new("git")
                .args(["blame", "--line-porcelain", &relative_str])
                .current_dir(&source_dir)
                .output()
                .ok()?;

            if output.stdout.is_empty() {
                return None;
            }

            let blame_output = String::from_utf8_lossy(&output.stdout).into_owned();
            let mut current_author_name = String::new();
            let mut current_author_email = String::new();
            let mut line_identities: Vec<LineIdentity> = Vec::new();
            let mut local_authors: Vec<(String, AuthorInfo)> = Vec::new();

            for line in blame_output.lines() {
                if let Some(rest) = line.strip_prefix("author ") {
                    current_author_name = rest.trim().to_string();
                } else if let Some(rest) = line.strip_prefix("author-mail ") {
                    current_author_email = rest.trim().replace(['<', '>'], "");
                } else if let Some(content) = line.strip_prefix('\t') {
                    let author_key =
                        format!("{} <{}>", current_author_name, current_author_email);
                    line_identities.push(LineIdentity {
                        content: content.to_string(),
                        author_key: author_key.clone(),
                    });
                    local_authors.push((
                        author_key,
                        AuthorInfo {
                            name: current_author_name.clone(),
                            email: current_author_email.clone(),
                        },
                    ));
                }
            }

            if line_identities.is_empty() {
                return None;
            }

            Some((relative_str, line_identities, local_authors))
            })
            .collect()
        });

    // Merge parallel results into repo_state and unique_authors (order-preserving)
    let mut repo_state: IndexMap<String, Vec<LineIdentity>> = IndexMap::new();
    let mut unique_authors: IndexMap<String, AuthorInfo> = IndexMap::new();

    for (relative_str, line_identities, local_authors) in blame_results {
        for (author_key, info) in local_authors {
            unique_authors.entry(author_key).or_insert(info);
        }
        repo_state.insert(relative_str, line_identities);
    }

    // Count lines per author across all files
    let mut line_counts: IndexMap<String, usize> = IndexMap::new();
    for line_identities in repo_state.values() {
        for identity in line_identities {
            *line_counts.entry(identity.author_key.clone()).or_insert(0) += 1;
        }
    }

    // Sort authors by line count descending (biggest contributors first)
    let mut sorted_authors: Vec<(&String, &AuthorInfo)> = unique_authors.iter().collect();
    sorted_authors.sort_by(|a, b| {
        let count_a = line_counts.get(a.0).copied().unwrap_or(0);
        let count_b = line_counts.get(b.0).copied().unwrap_or(0);
        count_b.cmp(&count_a)
    });

    // Reset target repo
    let _ = fs::remove_dir_all(&target_dir);
    fs::create_dir_all(&target_dir).expect("Failed to create clean-repo");
    Command::new("git")
        .arg("init")
        .current_dir(&target_dir)
        .output()
        .expect("Failed to init git repo");

    println!(
        "🏗️  Reconstructing with {} distinct authors...",
        unique_authors.len()
    );

    // Phase 2: commits are sequential, but file writes within each author are parallel
    for (author_key, info) in &sorted_authors {
        let line_count = line_counts.get(*author_key).copied().unwrap_or(0);
        println!("✨ Processing: {} ({} lines)", author_key, line_count);

        let repo_state_entries: Vec<(&String, &Vec<LineIdentity>)> = repo_state.iter().collect();
        repo_state_entries.par_iter().for_each(|(file_path, line_identities)| {
            let full_path = target_dir.join(file_path);
            fs::create_dir_all(full_path.parent().unwrap()).expect("Failed to create directories");

            let current_lines: Vec<String> = fs::read_to_string(&full_path)
                .map(|s| {
                    let mut v: Vec<String> = s.split('\n').map(str::to_string).collect();
                    if v.len() == 1 && v[0].is_empty() {
                        v = Vec::new();
                    }
                    v
                })
                .unwrap_or_else(|_| vec!["".to_string(); line_identities.len()]);

            let updated_lines: Vec<String> = line_identities
                .iter()
                .enumerate()
                .map(|(i, identity)| {
                    if identity.author_key == **author_key {
                        identity.content.clone()
                    } else {
                        current_lines.get(i).cloned().unwrap_or_default()
                    }
                })
                .collect();

            fs::write(&full_path, updated_lines.join("\n")).expect("Failed to write file");
        });

        Command::new("git")
            .args(["add", "."])
            .current_dir(&target_dir)
            .output()
            .expect("Failed to git add");

        Command::new("git")
            .args([
                "commit",
                "-m",
                &format!("Contribution from {} ({} lines)", info.name, line_count),
                "--author",
                author_key,
            ])
            .current_dir(&target_dir)
            .envs([
                ("GIT_AUTHOR_NAME", info.name.as_str()),
                ("GIT_AUTHOR_EMAIL", info.email.as_str()),
                ("GIT_COMMITTER_NAME", "Cleaner Bot"),
                ("GIT_COMMITTER_EMAIL", "bot@example.com"),
            ])
            .output()
            .expect("Failed to git commit");
    }

    println!("\n✅ Done! Check '{}' for the squashed history.", target_dir.display());
}
