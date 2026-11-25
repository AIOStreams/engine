//! Which file the app's own streams serve when a release holds several and names none, as
//! they have no page to ask.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::message::FileChoice;

const TIMEOUT: Duration = Duration::from_secs(30);
const MAX_ANSWER: u64 = 64 << 10;

/// The selector `choose` answers with, else the largest file's.
pub(crate) fn pick(choose: Option<&str>, files: &[FileChoice]) -> Option<String> {
    let asked = choose.and_then(|url| match ask(url, files) {
        Ok(index) => index.and_then(|i| files.get(i)),
        Err(e) => {
            log::warn!("no file choice from the server: {e}");
            None
        }
    });
    asked
        .or_else(|| files.iter().max_by_key(|f| f.size))
        .map(|f| f.selector.clone())
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Named<'a> {
    name: &'a str,
    size: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Question<'a> {
    files: Vec<Named<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Answer {
    index: Option<usize>,
}

fn ask(url: &str, files: &[FileChoice]) -> Result<Option<usize>, String> {
    let question = Question {
        files: files.iter().map(|f| Named { name: &f.name, size: f.size }).collect(),
    };
    let body = serde_json::to_vec(&question).map_err(|e| e.to_string())?;
    let agent = net::Route::direct().http(format!("engine/{}", env!("CARGO_PKG_VERSION")), TIMEOUT);
    let answer = agent
        .post(url)
        .header("content-type", "application/json")
        .send(&body[..])
        .map_err(|e| e.to_string())?
        .body_mut()
        .with_config()
        .limit(MAX_ANSWER)
        .read_to_vec()
        .map_err(|e| e.to_string())?;
    let answer: Answer = serde_json::from_slice(&answer).map_err(|e| e.to_string())?;
    Ok(answer.index)
}
