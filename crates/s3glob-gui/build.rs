//! Puts the icon in the program for Windows. On the other systems the package
//! holds it.

#![expect(
    clippy::disallowed_macros,
    reason = "cargo reads what a build script prints"
)]

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=icon/s3glob.rc");
    println!("cargo::rerun-if-changed=icon/s3glob.ico");
    if std::env::var("CARGO_CFG_TARGET_OS")? == "windows" {
        embed_resource::compile(
            "icon/s3glob.rc",
            embed_resource::ParamsIncludeDirs(["icon"]),
        )
        .manifest_required()?;
    }
    Ok(())
}
