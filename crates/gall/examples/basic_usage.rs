use gall::prelude::*;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct User {
    id: String,
    email: String,
}

fn main() -> Result<()> {
    // Build an in-memory tree
    let tree = TreeBuilder::<User>::new("users")
        .in_memory()
        .legacy_defaults()
        .sprout()?;

    // Stash a document
    let alice = User {
        id: "alice".into(),
        email: "alice@example.com".into(),
    };
    tree.stash(&alice)?;
    println!("Stashed: {:?}", alice);

    // Crack (retrieve) the document
    let retrieved = tree.crack("alice")?.expect("alice should exist");
    println!("Cracked: {:?}", retrieved);

    // List all IDs
    let ids = tree.list_ids()?;
    println!("IDs in tree: {:?}", ids);

    // Toss (delete) the document
    tree.toss("alice")?;
    println!("Tossed alice");

    // Verify deletion
    let gone = tree.crack("alice")?;
    assert!(gone.is_none());
    println!("Confirmed: alice is gone");

    // Check stats
    let stats = tree.stats();
    println!("Stats: {:?}", stats);

    Ok(())
}
