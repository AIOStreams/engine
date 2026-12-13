use crate::cli::{Args, operand};
use serde_json::{Value, json};
use std::error::Error;
use usenet_engine::usenet::layout::Layout;
use usenet_engine::usenet::import::Discs;
use usenet_engine::usenet::nzb::Nzb;

pub const HELP: &str = "Usage: aiostreams-engine usenet import <file.nzb> --provider NEWS... [options]

Imports an NZB and prints what the release holds as JSON: each posted file, what is
inside its archives and which files can be played, with the time to the best playable
file, the articles fetched and the CPU used.

Options:
  --provider NEWS   A provider, read from NEWS_ variables (below); repeatable, required
  --password P      Opens encrypted archives with this password
  --layout          Adds where each file's bytes are
";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut path = None;
    let mut providers = Vec::new();
    let mut layouts = false;
    let mut password = None;
    let mut args = Args::new(args);
    while let Some(arg) = args.next() {
        match arg {
            "--provider" => super::add_provider(&mut args, &mut providers)?,
            "--layout" => layouts = true,
            "--password" => password = Some(args.value(arg)?.to_string()),
            other => path = Some(operand(other)?),
        }
    }
    let path = super::nzb(path, &providers)?;
    let nzb = Nzb::parse(&std::fs::read(&path)?)?;
    let engine = super::start(providers)?;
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
        Layout::Join(parts) => json!({ "join": parts.iter().map(layout_json).collect::<Vec<_>>() }),
    }
}
