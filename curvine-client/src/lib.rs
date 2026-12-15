// Also link the build identity for SDK consumers without a Curvine main().
pub use curvine_build_info::version;
pub use curvine_client_core::*;

#[cfg(feature = "bench")]
pub mod bench {
    pub use curvine_bench::*;
}

#[cfg(feature = "job-client")]
pub mod rpc {
    pub use curvine_transfer_client::TransferClient;
}

#[cfg(feature = "unified")]
pub mod unified {
    pub use curvine_unified_fs::*;
}

#[cfg(test)]
mod tests {
    #[test]
    fn library_clients_link_build_info_without_initialization() {
        assert_eq!(super::version::GIT_INFO.len(), 1);
        let client = super::version::component_version("client");
        assert_eq!(client.display_version(), super::version::full_version());
    }
}
