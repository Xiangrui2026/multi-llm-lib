# Releasing

1. Match the version in Cargo.toml and Cargo.lock. Push the change to main. Run **Publish to crates.io** manually on main for a dry run with no publishing credentials.
2. For the first release only, configure a short-lived crates.io token with the publish-new scope as the GitHub Actions secret `CARGO_REGISTRY_TOKEN`. Never place tokens in the repository or log output.
3. Push a tag named `v` followed by the exact package version. Only matching tags publish. Re-run a failed release on the same tag after correcting authorizations.
4. After the first publish, enable [Trusted Publishing](https://crates.io/docs/trusted-publishing) for `Xiangrui2026/multi-llm-lib`, workflow `publish.yml`, environment `crates-io`. Remove and revoke the bootstrap token. Further releases use short-lived OIDC credentials.
5. Check the published version and update application lockfiles independently. Never repoint a released tag.
