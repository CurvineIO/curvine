# Scripts

Test-related scripts (build-server, regression, dailytest, Portal) have been moved to **curvine-tests/regression**. See [curvine-tests/README.md](../curvine-tests/README.md) for how to run the regression test server locally or via Docker.

This directory may still contain other non-test scripts (e.g. perf).

## Dependency boundaries

`check-deps.sh` reports or enforces dependency boundary checks for the issue
#1243 crate/module reorganization plan.

```bash
scripts/check-deps.sh --mode report
scripts/check-deps.sh --mode ci
scripts/check-deps.sh --mode final
```

`report` mode prints known violations as warnings. `ci` mode enforces client-side
gates: `curvine-client-core`, minimal `curvine-cli`, minimal Java/Python SDKs,
the SPDK/RDMA feature-isolation check, production reverse dependencies on
`curvine-tests`, and direct dependencies on `curvine-build-info` outside the
allowed boundary (`curvine-client`, `curvine-cli`, `curvine-server`). It also
keeps `curvine-build-info` out of shared client, server, metadata and storage
dependency trees so Git changes only invalidate application and SDK builds.
`final` mode additionally requires that the `orpc` and
`curvine-common` facade packages are gone from the workspace and that the
`curvine-fuse` default tree stays free of those facades and heavy UFS paths.

`check-minimal-artifact-deps.sh` inspects built client artifacts with `readelf`,
`llvm-readelf`, or `otool` and fails if minimal client artifacts dynamically
link RDMA/SPDK, Jindo/HDFS/JVM, or native storage libraries.

```bash
scripts/check-minimal-artifact-deps.sh
scripts/check-minimal-artifact-deps.sh --artifact curvine-cli=target/debug/curvine-cli
scripts/check-minimal-artifact-deps.sh --allow-rdma-spdk --artifact curvine-fuse-rdma=target/release/curvine-fuse
```

Use `--allow-rdma-spdk` only for explicitly RDMA/SPDK-enabled client or FUSE
artifacts. It requires explicit `--artifact` arguments; the implicit default
artifact set always stays strict. The default mode remains the guard for
minimal/non-RDMA client artifacts.
