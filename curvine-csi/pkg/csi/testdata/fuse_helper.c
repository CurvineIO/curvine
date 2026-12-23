/*
 * Minimal libfuse3 directory-only filesystem used by the gated kernel
 * integration test. It mirrors the parts of the Curvine FUSE mount contract
 * the CSI node plugin exercises: mount root lookup, sub-path creation and
 * pinned directory handles.
 */
#define FUSE_USE_VERSION 31

#include <fuse3/fuse.h>

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#define HELPER_MAX_NODES 256
#define HELPER_MAX_PATH 1024

struct helper_node {
    char path[HELPER_MAX_PATH];
    ino_t ino;
    int used;
};

static struct helper_node helper_nodes[HELPER_MAX_NODES];
static size_t helper_node_count;
static ino_t helper_next_ino = 2;

static void helper_init_nodes(void) {
    memset(helper_nodes, 0, sizeof(helper_nodes));
    helper_node_count = 1;
    helper_nodes[0].used = 1;
    helper_nodes[0].ino = 1;
    snprintf(helper_nodes[0].path, sizeof(helper_nodes[0].path), "/");
}

static void helper_normalize(const char *path, char *out, size_t out_size) {
    if (path == NULL || path[0] == '\0') {
        snprintf(out, out_size, "/");
        return;
    }
    if (path[0] == '/') {
        snprintf(out, out_size, "%s", path);
    } else {
        snprintf(out, out_size, "/%s", path);
    }
    size_t len = strlen(out);
    while (len > 1 && out[len - 1] == '/') {
        out[--len] = '\0';
    }
}

static int helper_find(const char *raw_path) {
    char path[HELPER_MAX_PATH];
    helper_normalize(raw_path, path, sizeof(path));
    for (size_t i = 0; i < helper_node_count; i++) {
        if (helper_nodes[i].used && strcmp(helper_nodes[i].path, path) == 0) {
            return (int)i;
        }
    }
    return -1;
}

static void helper_fill_stat(struct stat *st, ino_t ino) {
    memset(st, 0, sizeof(*st));
    st->st_mode = S_IFDIR | 0755;
    st->st_nlink = 2;
    st->st_ino = ino;
    st->st_uid = getuid();
    st->st_gid = getgid();
    st->st_blksize = 4096;
    st->st_size = 4096;
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    st->st_atim = now;
    st->st_mtim = now;
    st->st_ctim = now;
}

static int helper_getattr(const char *path, struct stat *st, struct fuse_file_info *fi) {
    (void)fi;
    int idx = helper_find(path);
    if (idx < 0) {
        return -ENOENT;
    }
    helper_fill_stat(st, helper_nodes[idx].ino);
    return 0;
}

static int helper_mkdir(const char *raw_path, mode_t mode) {
    (void)mode;
    char path[HELPER_MAX_PATH];
    helper_normalize(raw_path, path, sizeof(path));
    if (strcmp(path, "/") == 0 || helper_find(path) >= 0) {
        return -EEXIST;
    }
    char parent[HELPER_MAX_PATH];
    snprintf(parent, sizeof(parent), "%s", path);
    char *slash = strrchr(parent, '/');
    if (slash == NULL) {
        return -ENOENT;
    }
    if (slash == parent) {
        parent[1] = '\0';
    } else {
        *slash = '\0';
    }
    if (helper_find(parent) < 0) {
        return -ENOENT;
    }
    if (helper_node_count >= HELPER_MAX_NODES) {
        return -ENOSPC;
    }
    struct helper_node *node = &helper_nodes[helper_node_count++];
    node->used = 1;
    node->ino = helper_next_ino++;
    snprintf(node->path, sizeof(node->path), "%s", path);
    return 0;
}

static int helper_rmdir(const char *raw_path) {
    char path[HELPER_MAX_PATH];
    helper_normalize(raw_path, path, sizeof(path));
    if (strcmp(path, "/") == 0) {
        return -EBUSY;
    }
    int idx = helper_find(path);
    if (idx < 0) {
        return -ENOENT;
    }
    size_t len = strlen(path);
    for (size_t i = 0; i < helper_node_count; i++) {
        if (!helper_nodes[i].used || i == (size_t)idx) {
            continue;
        }
        if (strncmp(helper_nodes[i].path, path, len) == 0 && helper_nodes[i].path[len] == '/') {
            return -ENOTEMPTY;
        }
    }
    helper_nodes[idx].used = 0;
    return 0;
}

static int helper_readdir(const char *raw_path, void *buf, fuse_fill_dir_t filler,
                          off_t offset, struct fuse_file_info *fi, enum fuse_readdir_flags flags) {
    (void)offset;
    (void)fi;
    (void)flags;
    int idx = helper_find(raw_path);
    if (idx < 0) {
        return -ENOENT;
    }
    char base[HELPER_MAX_PATH];
    snprintf(base, sizeof(base), "%s", helper_nodes[idx].path);
    size_t base_len = strlen(base);
    if (filler(buf, ".", NULL, 0, 0) != 0 || filler(buf, "..", NULL, 0, 0) != 0) {
        return 0;
    }
    for (size_t i = 0; i < helper_node_count; i++) {
        if (!helper_nodes[i].used || i == (size_t)idx) {
            continue;
        }
        const char *name = NULL;
        if (strcmp(base, "/") == 0) {
            if (helper_nodes[i].path[0] == '/' && helper_nodes[i].path[1] != '\0') {
                name = helper_nodes[i].path + 1;
            }
        } else if (strncmp(helper_nodes[i].path, base, base_len) == 0 && helper_nodes[i].path[base_len] == '/') {
            name = helper_nodes[i].path + base_len + 1;
        }
        if (name == NULL || strchr(name, '/') != NULL) {
            continue;
        }
        if (filler(buf, name, NULL, 0, 0) != 0) {
            break;
        }
    }
    return 0;
}

static int helper_access(const char *path, int mask) {
    (void)mask;
    return helper_find(path) >= 0 ? 0 : -ENOENT;
}

static int helper_opendir(const char *path, struct fuse_file_info *fi) {
    (void)fi;
    return helper_find(path) >= 0 ? 0 : -ENOENT;
}

static int helper_releasedir(const char *path, struct fuse_file_info *fi) {
    (void)path;
    (void)fi;
    return 0;
}

static int helper_statfs(const char *path, struct statvfs *st) {
    (void)path;
    memset(st, 0, sizeof(*st));
    st->f_bsize = 4096;
    st->f_frsize = 4096;
    st->f_blocks = 1024;
    st->f_bfree = 512;
    st->f_bavail = 512;
    st->f_namemax = 255;
    return 0;
}

static const struct fuse_operations helper_ops = {
    .getattr = helper_getattr,
    .mkdir = helper_mkdir,
    .rmdir = helper_rmdir,
    .readdir = helper_readdir,
    .access = helper_access,
    .opendir = helper_opendir,
    .releasedir = helper_releasedir,
    .statfs = helper_statfs,
};

static int helper_mkdir_p(const char *path) {
    char buf[HELPER_MAX_PATH];
    snprintf(buf, sizeof(buf), "%s", path);
    size_t len = strlen(buf);
    while (len > 1 && buf[len - 1] == '/') {
        buf[--len] = '\0';
    }
    for (char *p = buf + 1; *p != '\0'; p++) {
        if (*p != '/') {
            continue;
        }
        *p = '\0';
        if (mkdir(buf, 0750) != 0 && errno != EEXIST) {
            return -1;
        }
        *p = '/';
    }
    if (mkdir(buf, 0750) != 0 && errno != EEXIST) {
        return -1;
    }
    return 0;
}

int main(int argc, char **argv) {
    const char *mnt_path = NULL;
    for (int i = 1; i + 1 < argc; i++) {
        if (strcmp(argv[i], "--mnt-path") == 0) {
            mnt_path = argv[i + 1];
            break;
        }
    }
    if (mnt_path == NULL || mnt_path[0] == '\0') {
        fprintf(stderr, "fuse_helper: missing --mnt-path\n");
        return 2;
    }
    if (helper_mkdir_p(mnt_path) != 0) {
        fprintf(stderr, "fuse_helper: create mount point %s: %s\n", mnt_path, strerror(errno));
        return 2;
    }
    helper_init_nodes();

    char *fuse_argv[8];
    int n = 0;
    fuse_argv[n++] = argv[0];
    fuse_argv[n++] = "-f";
    fuse_argv[n++] = "-s";
    fuse_argv[n++] = "-o";
    fuse_argv[n++] = "fsname=curvinefs,subtype=curvinefs";
    fuse_argv[n++] = (char *)mnt_path;
    fuse_argv[n] = NULL;
    int rc = fuse_main(n, fuse_argv, &helper_ops, NULL);
    if (rc != 0) {
        fprintf(stderr, "fuse_helper: fuse_main failed: %d\n", rc);
        return 1;
    }
    return 0;
}
