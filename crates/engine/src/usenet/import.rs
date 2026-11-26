use serde_json::{Value, json};
use std::error::Error;
use usenet_engine::usenet::layout::Layout;
use usenet_engine::usenet::import::Discs;
use usenet_engine::usenet::nzb::Nzb;
use usenet_engine::{Engine, Options};

/// Imports an NZB and prints what it holds as JSON, with the time to the best playable
/// file, the articles fetched and the CPU used.
pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut path = None;
    let mut providers = Vec::new();
    let mut layouts = false;
    let mut password = None;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--provider" => {
                let priority = providers.len() as i32;
                providers.push(super::provider(value()?, priority)?);
            }
            "--layout" => layouts = true,
            "--password" => password = Some(value()?.clone()),
            other => path = Some(other.to_string()),
        }
    }
    let path = path.ok_or("which NZB?")?;
    if providers.is_empty() {
        return Err("no --provider".into());
    }
    let nzb = Nzb::parse(&std::fs::read(&path)?)?;
    let engine = Engine::start(providers, Options::default())?;
    let before = crate::usage::now();
    let imported = engine.import(nzb, password.as_deref(), Discs::default())?;
    let after = crate::usage::now();
    let listing = &imported.listing;
    let files: Vec<Value> = listing
        .files
        .iter()
        .map(|f| {
            let mut file = json!({
                "i": f.index,
                "name": f.name,
                "size": f.size,
                "exact": f.exact,
                "cat": format!("{:?}", f.kind.category).to_lowercase(),
                "fmt": f.kind.format,
                "err": f.error,
            });
            if !f.inner.is_empty() {
                file["inner"] = f
                    .inner
                    .iter()
                    .map(|i| {
                        let mut inner = json!({
                            "path": i.path,
                            "size": i.size,
                            "cat": format!("{:?}", i.kind.category).to_lowercase(),
                            "streamable": i.streamable(),
                            "reason": i.reason.map(|r| r.as_str()),
                        });
                        if let (true, Some(layout)) = (layouts, &i.layout) {
                            inner["layout"] = layout_json(layout);
                        }
                        inner
                    })
                    .collect();
            }
            file
        })
        .collect();
    let cpu = match (before, after) {
        (Some(b), Some(a)) => Some(a.cpu_ms() - b.cpu_ms()),
        _ => None,
    };
    let out = json!({
        "inspectMs": imported.took.as_millis() as u64,
        "targetMs": imported.target_at.map(|t| t.as_millis() as u64),
        "articles": imported.articles,
        "mb": (imported.bytes as f64 / 1e5).round() / 10.0,
        "cpuMs": cpu,
        "streamable": listing.streamable,
        "dead": listing.dead,
        "unavailable": listing.unavailable,
        "files": files,
    });
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

fn layout_json(layout: &Layout) -> Value {
    match layout {
        Layout::Pieces(pieces) => json!({
            "pieces": pieces.iter().map(|p| json!([p.file, p.offset, p.len, p.inferred])).collect::<Vec<_>>(),
        }),
        Layout::Decrypt(d) => json!({ "decrypt": layout_json(&d.cipher), "size": d.size }),
        Layout::Slice(parent, pieces) => json!({
            "slice": layout_json(parent),
            "pieces": pieces.iter().map(|p| json!([p.offset, p.len, p.inferred])).collect::<Vec<_>>(),
        }),
    }
}
