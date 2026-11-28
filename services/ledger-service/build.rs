// The Postgres integration tests in `tests/` use `#[sqlx::test]`, which needs
// a server at DATABASE_URL. Compile them only when it is set, so a plain
// `cargo test` on a machine without Postgres still passes.
fn main() {
    println!("cargo::rerun-if-env-changed=DATABASE_URL");
    println!("cargo::rustc-check-cfg=cfg(postgres_tests)");
    if std::env::var_os("DATABASE_URL").is_some_and(|v| !v.is_empty()) {
        println!("cargo::rustc-cfg=postgres_tests");
    }
}
