use gall::prelude::*;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct Product {
    id: String,
    name: String,
    price: u32,
    category: String,
}

fn main() -> Result<()> {
    let tree = TreeBuilder::<Product>::new("products")
        .in_memory()
        .legacy_defaults()
        .sprout()?;

    // Add an index on price
    let price_idx = ScalarIndex::new("price", |p: &Product| p.price);
    tree.add_index(price_idx);

    // Stash some products
    let products = vec![
        Product {
            id: "p1".into(),
            name: "Widget".into(),
            price: 10,
            category: "tools".into(),
        },
        Product {
            id: "p2".into(),
            name: "Gadget".into(),
            price: 25,
            category: "electronics".into(),
        },
        Product {
            id: "p3".into(),
            name: "Sprocket".into(),
            price: 15,
            category: "tools".into(),
        },
        Product {
            id: "p4".into(),
            name: "Doohickey".into(),
            price: 50,
            category: "electronics".into(),
        },
        Product {
            id: "p5".into(),
            name: "Thingamajig".into(),
            price: 5,
            category: "misc".into(),
        },
    ];

    for p in &products {
        tree.stash(p)?;
    }
    println!("Stashed {} products", products.len());

    // Full scan with filter
    let cheap = tree
        .scan()?
        .filter(|p| p.price < 20)
        .order_by(|a, b| a.price.cmp(&b.price))
        .execute()?;
    println!("\nProducts under $20 (sorted by price):");
    for p in &cheap {
        println!("  {}: {} - ${}", p.id, p.name, p.price);
    }

    // Index-aware query
    let exact = tree.query().where_eq("price", 25u32).execute()?;
    println!("\nProducts with price=25:");
    for p in &exact {
        println!("  {}: {} - ${}", p.id, p.name, p.price);
    }

    // Explain query plan
    let plan = tree.query().where_eq("price", 25u32).explain()?;
    println!("\nQuery plan: {}", plan.explanation);

    // Aggregation
    let total: f64 = tree.scan()?.sum(|p| p.price as f64)?;
    println!("\nTotal price of all products: ${total}");

    let count = tree.scan()?.count()?;
    println!("Total product count: {count}");

    Ok(())
}
