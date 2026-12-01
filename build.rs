//! Build script watching the package migrations directory for changes.

fn main() {
    println!("cargo::rerun-if-changed=database/migrations");
}
