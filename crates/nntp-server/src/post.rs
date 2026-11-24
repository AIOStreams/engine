use crate::Args;
use crate::store::{Store, hex};
use crate::yenc::{self, Part};
use sha1::{Digest, Sha1};
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// Encodes each file into parts in the store and writes one NZB listing them all.
pub fn run(args: &Args) -> Result<(), String> {
    if args.files.is_empty() {
        return Err("post needs at least one file".into());
    }
    let store = Store::open(Path::new(args.required("store")?)).map_err(|e| e.to_string())?;
    let part_size = args.size("part")?.unwrap_or(768_000) as usize;
    let group = args.get("group").unwrap_or("alt.binaries.test");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    // Unique per run, so reposting the same file gives new message-ids.
    let run_id = &hex(&Sha1::digest(now.as_nanos().to_le_bytes()))[..12];

    let mut nzb = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<nzb xmlns=\"http://www.newzbin.com/DTD/2003/nzb\">\n",
    );
    for (index, path) in args.files.iter().enumerate() {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or(format!("{}: no usable file name", path.display()))?;
        let mut file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let size = file.metadata().map_err(|e| e.to_string())?.len();
        let total = size.div_ceil(part_size as u64).max(1) as usize;
        nzb.push_str(&format!(
            "  <file poster=\"nntp-server\" date=\"{}\" subject=\"{} yEnc (1/{total})\">\n    <groups><group>{}</group></groups>\n    <segments>\n",
            now.as_secs(),
            xml(&format!("\"{name}\"")),
            xml(group),
        ));
        let mut data = vec![0; part_size];
        for number in 1..=total {
            let begin = (number as u64 - 1) * part_size as u64;
            let len = (size - begin).min(part_size as u64) as usize;
            file.read_exact(&mut data[..len])
                .map_err(|e| format!("{}: {e}", path.display()))?;
            let body = yenc::encode(&Part {
                name,
                number,
                total,
                file_size: size,
                begin,
                data: &data[..len],
            });
            let id = format!("{run_id}.{index}.{number}@nntp-server");
            store.put(&id, &body).map_err(|e| e.to_string())?;
            nzb.push_str(&format!(
                "      <segment bytes=\"{}\" number=\"{number}\">{id}</segment>\n",
                body.len()
            ));
        }
        nzb.push_str("    </segments>\n  </file>\n");
        eprintln!("{name}: {total} parts");
    }
    nzb.push_str("</nzb>\n");
    let out = args.required("nzb")?;
    File::create(out)
        .and_then(|mut f| f.write_all(nzb.as_bytes()))
        .map_err(|e| format!("{out}: {e}"))
}

fn xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
