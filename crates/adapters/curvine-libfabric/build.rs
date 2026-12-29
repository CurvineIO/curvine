fn main() {
    println!("cargo:rerun-if-changed=ffi/fi_shim.c");
    println!("cargo:rerun-if-changed=ffi/fi_shim.h");
    println!("cargo:rerun-if-env-changed=LIBFABRIC_DIR");
    #[cfg(feature = "libfabric")]
    build_libfabric();
}

#[cfg(feature = "libfabric")]
fn build_libfabric() {
    use std::path::PathBuf;

    let mut include_dirs: Vec<PathBuf> = Vec::new();
    let mut lib_dirs: Vec<PathBuf> = Vec::new();

    if let Ok(dir) = std::env::var("LIBFABRIC_DIR") {
        let root = PathBuf::from(dir);
        for rel in ["include", "", "include/rdma/.."] {
            let candidate = root.join(rel);
            if candidate.join("rdma/fabric.h").exists() {
                include_dirs.push(candidate);
                break;
            }
        }
        let lib_root = include_dirs
            .first()
            .and_then(|dir| dir.parent())
            .unwrap_or(&root);
        for rel in [
            "lib",
            "lib64",
            "lib/x86_64-linux-gnu",
            "lib/aarch64-linux-gnu",
        ] {
            for base in [&root, lib_root] {
                let candidate = base.join(rel);
                if candidate.exists() && !lib_dirs.contains(&candidate) {
                    lib_dirs.push(candidate);
                }
            }
        }
    }

    if include_dirs.is_empty() {
        if let Ok(lib) = pkg_config::probe_library("libfabric") {
            include_dirs.extend(lib.include_paths);
            lib_dirs.extend(lib.link_paths);
        }
    }

    if include_dirs.is_empty() {
        for rel in ["/usr/include", "/usr/local/include"] {
            let candidate = PathBuf::from(rel);
            if candidate.join("rdma/fabric.h").exists() {
                include_dirs.push(candidate);
            }
        }
    }
    if lib_dirs.is_empty() {
        for rel in [
            "/usr/local/lib",
            "/usr/local/lib64",
            "/usr/lib",
            "/usr/lib64",
        ] {
            let candidate = PathBuf::from(rel);
            if candidate.exists() {
                lib_dirs.push(candidate);
            }
        }
    }

    if include_dirs.is_empty() {
        panic!(
            "curvine-libfabric: libfabric headers not found; set LIBFABRIC_DIR \
             to a prefix containing include/rdma/fabric.h"
        );
    }

    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").unwrap();
    let mut cc = cc::Build::new();
    cc.file(format!("{manifest_dir}/ffi/fi_shim.c"));
    for include in &include_dirs {
        cc.include(include);
    }
    cc.warnings(true);
    cc.compile("curvine_fi_shim");

    for dir in &lib_dirs {
        println!("cargo:rustc-link-search=native={}", dir.display());
    }
    println!("cargo:rustc-link-lib=fabric");

    let rpath_dir = lib_dirs
        .iter()
        .find(|dir| dir.join("libfabric.so").exists() || dir.join("libfabric.so.1").exists())
        .or_else(|| lib_dirs.first());
    if let Some(dir) = rpath_dir {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{}", dir.display());
    }
}
