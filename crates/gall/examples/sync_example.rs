use gall::prelude::*;
use std::sync::Arc;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct Note {
    id: String,
    text: String,
}

fn main() -> Result<()> {
    // Create two trees that will sync
    let tree_a = Arc::new(
        TreeBuilder::<Note>::new("notes")
            .in_memory()
            .legacy_defaults()
            .tree_id("node-a")
            .sprout()?,
    );

    let tree_b = Arc::new(
        TreeBuilder::<Note>::new("notes")
            .in_memory()
            .legacy_defaults()
            .tree_id("node-b")
            .sprout()?,
    );

    // Add data to each tree
    tree_a.stash(&Note {
        id: "n1".into(),
        text: "From node A".into(),
    })?;
    tree_b.stash(&Note {
        id: "n2".into(),
        text: "From node B".into(),
    })?;

    println!("Tree A has: {:?}", tree_a.list_ids()?);
    println!("Tree B has: {:?}", tree_b.list_ids()?);

    // Create a branch from A to B and sync
    let branch_to_b = InProcessBranch::new(Arc::clone(&tree_b));
    let tangle = Tangle::new(branch_to_b)
        .with_mode(SyncMode::Bidirectional)
        .with_conflict_strategy(ConflictStrategy::PreferRemote);

    let result = tangle.sync(&tree_a)?;
    println!(
        "\nSync result: pulled={}, pushed={}, squabbles={}",
        result.pulled,
        result.pushed,
        result.squabbles.len()
    );

    // Tree A now has both notes (pulled from B)
    println!("\nTree A after sync: {:?}", tree_a.list_ids()?);
    assert!(tree_a.crack("n1")?.is_some());
    assert!(tree_a.crack("n2")?.is_some());

    // Tree B also has both notes (pushed from A)
    println!("Tree B after sync: {:?}", tree_b.list_ids()?);
    assert!(tree_b.crack("n1")?.is_some());
    assert!(tree_b.crack("n2")?.is_some());

    println!("\nBidirectional sync complete!");
    Ok(())
}
