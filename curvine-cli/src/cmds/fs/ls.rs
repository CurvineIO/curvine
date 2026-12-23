use clap::Subcommand;
use curvine_core_error::CommonResult;
use curvine_fs_api::glob::{is_glob_pattern, unescape_glob};
use curvine_fs_api::{CurvineURI, FileSystem};
use curvine_model::FileStatus;
use curvine_runtime::common::{ByteUnit, DurationUnit};
use curvine_unified_fs::UnifiedFileSystem;

/// Configuration for printing file entries
#[derive(Debug)]
struct PrintConfig {
    human_readable: bool,
    hide_non_printable: bool,
    atime: bool,
    long_format: bool,

    display_path: String,
}

#[derive(Subcommand, Debug)]
pub enum LsCommand {
    /// List files and directories
    Ls {
        #[clap(value_name = "path", default_value = "/")]
        path: String,

        #[clap(
            short = 'C',
            long,
            help = "Display the paths of files and directories only"
        )]
        path_only: bool,

        #[clap(short = 'd', long, help = "Directories are listed as plain files")]
        directory: bool,

        #[clap(
            short = 'H',
            long,
            help = "Formats the sizes of files in a human-readable fashion"
        )]
        human_readable: bool,

        #[clap(
            short = 'q',
            long,
            help = "Print ? instead of non-printable characters"
        )]
        hide_non_printable: bool,

        #[clap(
            short = 'R',
            long,
            help = "Recursively list the contents of directories"
        )]
        recursive: bool,

        #[clap(short = 'r', long, help = "Reverse the order of the sort")]
        reverse: bool,

        #[clap(
            short = 't',
            long,
            help = "Sort files by modification time (most recent first)"
        )]
        mtime: bool,

        #[clap(short = 'S', long, help = "Sort files by size")]
        size: bool,

        #[clap(
            short = 'u',
            long,
            help = "Use time of last access instead of modification for display and sorting"
        )]
        atime: bool,

        #[clap(short = 'l', long, help = "Use a long listing format")]
        long_format: bool,
    },
}

impl LsCommand {
    pub async fn execute(&self, client: UnifiedFileSystem) -> CommonResult<()> {
        match self {
            LsCommand::Ls {
                path,
                path_only,
                directory,
                human_readable,
                hide_non_printable,
                recursive,
                reverse,
                mtime,
                size,
                atime,
                long_format,
            } => {
                let (path, glob) = ls_target(path)?;

                // Choose the RPC on the client: old masters do not know the
                // glob code, and a literal path needs no glob expansion. A
                // pattern uses `glob_status`/`glob_entries`; a literal uses
                // `list_status`/`get_status` (both handle mounts).
                if *path_only {
                    if *recursive {
                        let roots = if glob {
                            client.glob_status(&path).await?
                        } else {
                            client.list_status(&path).await?
                        };
                        for status in roots {
                            println!("{}", status.path);
                            if status.is_dir {
                                let dir = CurvineURI::new(&status.path)?;
                                list_paths_recursive(&client, &dir).await?;
                            }
                        }
                    } else {
                        let entries = if glob {
                            client.glob_status(&path).await?
                        } else {
                            client.list_status(&path).await?
                        };
                        for file in entries {
                            println!("{}", file.path);
                        }
                    }
                    return Ok(());
                }

                // Handle directory-only mode (treat directories as files).
                // `glob_entries` returns the entries themselves for a literal
                // path as well as for a pattern, so `-d /dir` prints the
                // directory, not its children.
                if *directory {
                    let entries = if glob {
                        client.glob_entries(&path).await?
                    } else {
                        vec![client.get_status(&path).await?]
                    };
                    for status in entries {
                        let config = PrintConfig {
                            human_readable: *human_readable,
                            hide_non_printable: *hide_non_printable,
                            atime: *atime,
                            long_format: *long_format,
                            display_path: status.path.clone(),
                        };
                        print_file_entry(&status, &path, &client, &config).await?;
                    }
                    return Ok(());
                }

                // Regular listing
                let mut files = if *recursive {
                    let mut out = Vec::new();
                    let roots = if glob {
                        client.glob_status(&path).await?
                    } else {
                        client.list_status(&path).await?
                    };
                    for status in roots {
                        let dir = if status.is_dir {
                            Some(CurvineURI::new(&status.path)?)
                        } else {
                            None
                        };
                        // The starting level is part of a recursive listing;
                        // `list_files_recursive` only yields strict descendants.
                        out.push(status);
                        if let Some(dir) = dir {
                            out.extend(list_files_recursive(&client, &dir).await?);
                        }
                    }
                    out
                } else if glob {
                    client.glob_status(&path).await?
                } else {
                    client.list_status(&path).await?
                };

                if files.is_empty() {
                    return Ok(());
                }

                // Print header. The entries below go to stdout, so the summary must
                // not: a piped `ls` would otherwise see it as another entry.
                if !*recursive {
                    let _ = write_listing_summary(files.len(), &mut std::io::stderr());
                }

                // Calculate column widths for formatting
                calculate_column_widths(&files, &client).await?;

                // For recursive mode: use depth-first order by default, but apply additional sorting if specified
                if *recursive {
                    // Check if any sorting options are specified
                    let has_sorting_options = *mtime || *size || *reverse || *atime;

                    if has_sorting_options {
                        // Apply sorting on top of depth-first order
                        sort_files(&mut files, *mtime, *size, *reverse, *atime);
                    }
                    // If no sorting options, files are already in depth-first order from list_files_recursive

                    // Print files
                    for file in &files {
                        let config = PrintConfig {
                            human_readable: *human_readable,
                            hide_non_printable: *hide_non_printable,
                            atime: *atime,
                            long_format: *long_format,
                            display_path: file.path.clone(),
                        };
                        print_file_entry(file, &CurvineURI::new(&file.path)?, &client, &config)
                            .await?;
                    }
                } else {
                    // Sort files based on options for non-recursive mode
                    sort_files(&mut files, *mtime, *size, *reverse, *atime);

                    // Print files
                    for file in &files {
                        let config = PrintConfig {
                            human_readable: *human_readable,
                            hide_non_printable: *hide_non_printable,
                            atime: *atime,
                            long_format: *long_format,
                            display_path: file.path.clone(),
                        };
                        print_file_entry(file, &CurvineURI::new(&file.path)?, &client, &config)
                            .await?;
                    }
                }

                Ok(())
            }
        }
    }
}

// Recursively list all files and directories using depth-first search
async fn list_files_recursive(
    client: &UnifiedFileSystem,
    path: &CurvineURI,
) -> CommonResult<Vec<FileStatus>> {
    let mut all_files = Vec::new();

    // Use a stack to implement depth-first search
    // Each stack item contains (path, files_already_processed)
    let mut stack = vec![(path.clone(), false)];

    while let Some((current_path, files_processed)) = stack.pop() {
        if !files_processed {
            // First time visiting this path - get files and add them to result
            let files = client.list_status(&current_path).await?;

            // Sort files to ensure consistent order (directories first, then files)
            let mut sorted_files: Vec<_> = files.into_iter().collect();
            sorted_files.sort_by(|a, b| {
                // Directories first, then by name
                if a.is_dir != b.is_dir {
                    b.is_dir.cmp(&a.is_dir) // true (dir) comes before false (file)
                } else {
                    a.name.cmp(&b.name)
                }
            });

            // Add current directory's files to the result
            for file in &sorted_files {
                all_files.push(file.clone());
            }

            // Push this path back with files_processed = true
            stack.push((current_path, true));

            // Push subdirectories to the stack in reverse order for DFS
            for file in sorted_files.into_iter().rev() {
                if file.is_dir {
                    let child_path = CurvineURI::new(&file.path)?;
                    stack.push((child_path, false));
                }
            }
        }
        // If files_processed is true, we've already handled this path, so just continue
    }

    // Sort all files by path to ensure depth-first order
    all_files.sort_by(|a, b| a.path.cmp(&b.path));

    Ok(all_files)
}

/// Recursively list all paths only using depth-first search
async fn list_paths_recursive(client: &UnifiedFileSystem, path: &CurvineURI) -> CommonResult<()> {
    let mut to_process = vec![path.clone()];

    while let Some(current_path) = to_process.pop() {
        let files = client.list_status(&current_path).await?;

        // Sort files to ensure consistent order (directories first, then files)
        let mut sorted_files: Vec<_> = files.into_iter().collect();
        sorted_files.sort_by(|a, b| {
            // Directories first, then by name
            if a.is_dir != b.is_dir {
                b.is_dir.cmp(&a.is_dir) // true (dir) comes before false (file)
            } else {
                a.name.cmp(&b.name)
            }
        });

        // Process files in reverse order to maintain depth-first traversal
        for file in sorted_files.into_iter().rev() {
            println!("{}", file.path);

            if file.is_dir {
                let child_path = CurvineURI::new(&file.path)?;
                to_process.push(child_path);
            }
        }
    }

    Ok(())
}

/// Sort files based on the specified criteria
fn sort_files(files: &mut [FileStatus], mtime: bool, size: bool, reverse: bool, atime: bool) {
    files.sort_by(|a, b| {
        let cmp = if mtime {
            // Sort by modification time (most recent first)
            let a_time = if atime { a.atime } else { a.mtime };
            let b_time = if atime { b.atime } else { b.mtime };
            b_time.cmp(&a_time)
        } else if size {
            // Sort by size (largest first)
            b.len.cmp(&a.len)
        } else {
            // Sort by name
            a.name.cmp(&b.name)
        };

        if reverse {
            cmp.reverse()
        } else {
            cmp
        }
    });
}

/// Calculate column widths for formatting
async fn calculate_column_widths(
    _files: &[FileStatus],
    _client: &UnifiedFileSystem,
) -> CommonResult<()> {
    // For now, we'll use fixed widths since we don't have dynamic content
    // In a full implementation, you would calculate max widths for each column
    Ok(())
}

/// Print a single file entry in HDFS-like format
async fn print_file_entry(
    file: &FileStatus,
    _path: &CurvineURI,
    _client: &UnifiedFileSystem,
    config: &PrintConfig,
) -> CommonResult<()> {
    let file_type = if file.is_dir { "d" } else { "-" };
    let permissions = crate::cmds::fs::common::format_permission(file.mode);
    let replicas = if file.is_dir {
        "-"
    } else {
        &file.replicas.to_string()
    };
    let owner = if file.owner.is_empty() {
        "-"
    } else {
        file.owner.as_str()
    };
    let group = if file.group.is_empty() {
        "-"
    } else {
        file.group.as_str()
    };

    // Format file size
    let size = if file.is_dir {
        "-".to_string()
    } else if config.human_readable {
        crate::cmds::fs::common::format_size(file.len as u64)
    } else {
        file.len.to_string()
    };

    // Format time (use access time if requested, otherwise modification time)
    let timestamp = if config.atime { file.atime } else { file.mtime };
    let formatted_time =
        crate::cmds::fs::common::format_epoch_ms_local(timestamp, "%Y-%m-%d %H:%M");

    // Format filename (handle non-printable characters)
    let filename = if config.hide_non_printable {
        config
            .display_path
            .chars()
            .map(|c| {
                if c.is_ascii() && !c.is_ascii_control() {
                    c
                } else {
                    '?'
                }
            })
            .collect::<String>()
    } else {
        config.display_path.clone()
    };

    // Print in HDFS-like format
    if config.long_format {
        println!(
            "{}{} {} {} {} {:>12} {:>8} {:>8} {:<8} {} {}",
            file_type,
            permissions,
            replicas,
            owner,
            group,
            size,
            ByteUnit::byte_to_string(file.block_size as u64),
            DurationUnit::new(file.storage_policy.ttl_ms as u64),
            format!("{:?}", file.storage_policy.ttl_action),
            formatted_time,
            filename
        );
    } else {
        println!(
            "{}{} {} {} {} {:>12} {} {}",
            file_type, permissions, replicas, owner, group, size, formatted_time, filename
        );
    }

    Ok(())
}

/// Writes the informational summary line for a listing to `out`.
///
/// `execute` hands this `stderr`, keeping stdout a plain list of entries.
fn write_listing_summary(items: usize, out: &mut impl std::io::Write) -> std::io::Result<()> {
    writeln!(out, "Found {} items", items)
}

/// Resolves an `ls` argument: whether it is a pattern (sent to the glob
/// RPCs, which only newer masters serve) and the path to send. A pattern keeps
/// its escapes for the master's glob parser; a literal is sent to
/// `list_status`/`get_status` under its real name, so older masters keep
/// working and `run\[1\]` names the entry `run[1]`.
fn ls_target(raw: &str) -> CommonResult<(CurvineURI, bool)> {
    if is_glob_pattern(raw) {
        Ok((CurvineURI::new(raw)?, true))
    } else {
        Ok((CurvineURI::new(unescape_glob(raw))?, false))
    }
}

#[cfg(test)]
mod tests {
    use super::{ls_target, write_listing_summary};

    #[test]
    fn only_an_unescaped_pattern_takes_the_glob_rpc() {
        let (path, glob) = ls_target("/data/run[1]").unwrap();
        assert!(glob);
        assert_eq!(path.path(), "/data/run[1]");

        // An escaped metacharacter is a literal name: the old-master-safe
        // list_status/get_status path, asked for under its real spelling.
        let (path, glob) = ls_target("/data/run\\[1\\]").unwrap();
        assert!(!glob);
        assert_eq!(path.path(), "/data/run[1]");

        let (path, glob) = ls_target("/data/dir").unwrap();
        assert!(!glob);
        assert_eq!(path.path(), "/data/dir");

        // A backslash before an ordinary character is part of the name, not
        // an escape, so the literal lookup keeps it.
        let (path, glob) = ls_target("/data/win\\dir").unwrap();
        assert!(!glob);
        assert_eq!(path.path(), "/data/win\\dir");
    }

    #[test]
    fn summary_reports_the_number_of_listed_entries() {
        let mut written = Vec::new();
        write_listing_summary(3, &mut written).expect("write summary");
        assert_eq!(String::from_utf8(written).unwrap(), "Found 3 items\n");
    }
}
