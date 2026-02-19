use gall::prelude::*;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct Secret {
    id: String,
    content: String,
}

fn main() -> Result<()> {
    // Build a tree with compression + encryption pipeline
    let tree = TreeBuilder::<Secret>::new("secrets")
        .in_memory()
        .legacy_defaults()
        .with_compression(GzipProvider::default_level())
        .with_encryption(AesGcmProvider::from_password(
            b"my-secret-passphrase",
            b"example-salt",
        )?)
        .sprout()?;

    // Show the pipeline
    let roots = tree.pipeline().list_roots();
    println!("Pipeline roots:");
    for (name, seq) in &roots {
        println!("  {name} (sequence={seq})");
    }

    // Stash an encrypted document
    let secret = Secret {
        id: "s1".into(),
        content: "Top secret information!".into(),
    };
    tree.stash(&secret)?;
    println!("\nStashed secret: {:?}", secret);

    // Crack it back — decryption + decompression happen transparently
    let retrieved = tree.crack("s1")?.expect("should exist");
    println!("Cracked secret: {:?}", retrieved);
    assert_eq!(retrieved.content, "Top secret information!");

    println!("\nEncryption + compression pipeline working correctly!");

    Ok(())
}
