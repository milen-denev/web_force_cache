use std::collections::VecDeque;
use std::io::Cursor;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use futures::stream::{FuturesUnordered, StreamExt};
use reqwest::Client;
use sitemap::reader::{SiteMapEntity, SiteMapReader};
use reqwest::header::HeaderMap;
use quick_xml::events::Event;
use quick_xml::Reader as XmlReader;
use quick_xml::escape::unescape;

#[derive(Parser, Debug, Clone)]
#[command(name = "web_cache", version, about = "Fetch sitemap and warm URLs with adaptive concurrency")]
struct Args {
    /// Base sitemap URL, e.g. https://example.com/
    #[arg(long = "url")]
    url: String,

    /// Initial concurrency (requests in flight)
    #[arg(long, default_value_t = 10)]
    start: usize,

    /// Minimum concurrency
    #[arg(long, default_value_t = 1)]
    min: usize,

    /// Maximum concurrency
    #[arg(long, default_value_t = 100)]
    max: usize,

    /// Concurrency adjustment step size
    #[arg(long, default_value_t = 2)]
    step: usize,

    /// Target max average latency in milliseconds
    #[arg(long = "max-latency-ms", default_value_t = 1500)]
    max_latency_ms: u64,

    /// Latency window size for moving average
    #[arg(long, default_value_t = 20)]
    window: usize,

    /// Per-request timeout in milliseconds
    #[arg(long = "timeout-ms", default_value_t = 10000)]
    timeout_ms: u64,

    /// User-Agent header to send
    #[arg(long = "user-agent", default_value = "oxyredox-forced-caching/0.1")]
    user_agent: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let client = Client::builder()
        .timeout(Duration::from_millis(args.timeout_ms))
        .user_agent(args.user_agent.clone())
        .redirect(reqwest::redirect::Policy::limited(10))
        .build()
        .context("building HTTP client")?;

    let start_sitemap = pick_sitemap_start(&client, &args.url).await.unwrap_or_else(|_| args.url.clone());
    println!("Fetching sitemap: {}", start_sitemap);
    let urls = fetch_all_urls_from_sitemap(&client, &start_sitemap, 0, 3).await?;
    if urls.is_empty() {
        println!("No URLs found in sitemap.");
        return Ok(());
    }
    println!("Discovered {} URLs. Starting warm-up...", urls.len());

    warm_urls_with_adaptive_concurrency(&client, urls, &args).await?;
    println!("Completed.");
    Ok(())
}

async fn pick_sitemap_start(client: &Client, input_url: &str) -> Result<String> {
    // If looks like a sitemap already, use it as-is
    if input_url.ends_with(".xml") || input_url.ends_with(".xml.gz") || input_url.contains("sitemap") {
        return Ok(input_url.to_string());
    }

    let base = reqwest::Url::parse(input_url)?;

    // 1) Try robots.txt discovery
    if let Some(found) = discover_from_robots(client, &base).await? {
        return Ok(found);
    }

    // 2) Try common locations
    let candidates = ["sitemap.xml", "sitemap_index.xml", "sitemap.xml.gz", "sitemap_index.xml.gz"];
    for cand in candidates {
        if let Ok(candidate_url) = base.join(cand) {
            if looks_like_sitemap(client, candidate_url.clone()).await? {
                return Ok(candidate_url.to_string());
            }
        }
    }

    // Fallback to input
    Ok(input_url.to_string())
}

async fn discover_from_robots(client: &Client, base: &reqwest::Url) -> Result<Option<String>> {
    let robots = base.join("robots.txt")?;
    let resp = client.get(robots.clone()).send().await;
    if let Ok(r) = resp {
        if r.status().is_success() {
            if let Ok(text) = r.text().await {
                for line in text.lines() {
                    let l = line.trim();
                    if l.to_ascii_lowercase().starts_with("sitemap:") {
                        let after = l.splitn(2, ':').nth(1).unwrap_or("").trim();
                        if after.starts_with("http://") || after.starts_with("https://") {
                            return Ok(Some(after.to_string()));
                        } else if let Ok(abs) = base.join(after) {
                            return Ok(Some(abs.to_string()));
                        }
                    }
                }
            }
        }
    }
    Ok(None)
}

async fn looks_like_sitemap(client: &Client, url: reqwest::Url) -> Result<bool> {
    let res = client.get(url.clone()).send().await;
    let Ok(r) = res else { return Ok(false) };
    if !r.status().is_success() { return Ok(false); }
    let bytes = r.bytes().await.unwrap_or_default();

    // Quick sniff: reject HTML
    let head = bytes.iter().copied().take(256).collect::<Vec<_>>();
    let head_str = String::from_utf8_lossy(&head).to_ascii_lowercase();
    if head_str.contains("<html") { return Ok(false); }

    // Try sitemap parser
    let cursor = Cursor::new(bytes.clone());
    for entity in SiteMapReader::new(cursor) {
        match entity {
            SiteMapEntity::Url(_) | SiteMapEntity::SiteMap(_) => return Ok(true),
            SiteMapEntity::Err(_) => {}
        }
    }

    // Try quick-xml fallback
    let (u, s) = parse_sitemap_quickxml(&bytes);
    Ok(!u.is_empty() || !s.is_empty())
}

async fn fetch_all_urls_from_sitemap(
    client: &Client,
    root_sitemap_url: &str,
    _depth: usize,
    max_depth: usize,
) -> Result<Vec<String>> {
    use std::collections::{HashSet, VecDeque};

    let mut queue: VecDeque<(String, usize)> = VecDeque::new();
    let mut visited_sitemaps: HashSet<String> = HashSet::new();
    let mut results: Vec<String> = Vec::new();

    queue.push_back((root_sitemap_url.to_string(), 0));

    while let Some((sitemap_url, depth)) = queue.pop_front() {
        if !visited_sitemaps.insert(sitemap_url.clone()) {
            continue;
        }
        let bytes = fetch_bytes(client, &sitemap_url).await.with_context(|| {
            format!("fetching sitemap {} at depth {}", sitemap_url, depth)
        })?;

        // Handle .gz sitemaps by decompressing explicitly
        let data: Vec<u8> = if sitemap_url.ends_with(".gz") {
            use flate2::read::GzDecoder;
            let mut decoder = GzDecoder::new(Cursor::new(bytes));
            let mut out = Vec::new();
            std::io::Read::read_to_end(&mut decoder, &mut out)
                .context("decompressing .gz sitemap")?;
            out
        } else {
            bytes.to_vec()
        };

        let cursor = Cursor::new(data.clone());
        let mut doc_urls: Vec<String> = Vec::new();
        let mut doc_sitemaps: Vec<String> = Vec::new();
        let mut saw_error = false;
        for entity in SiteMapReader::new(cursor) {
            match entity {
                SiteMapEntity::Url(url_entry) => {
                    if let Some(loc) = url_entry.loc.get_url() {
                        doc_urls.push(loc.to_string());
                    }
                }
                SiteMapEntity::SiteMap(sm_entry) => {
                    if let Some(loc) = sm_entry.loc.get_url() {
                        doc_sitemaps.push(loc.to_string());
                    }
                }
                SiteMapEntity::Err(e) => {
                    eprintln!(
                        "sitemap parse warning at {}: {}",
                        sitemap_url, e
                    );
                    saw_error = true;
                }
            }
        }

        if doc_urls.is_empty() && doc_sitemaps.is_empty() {
            // Fallback: parse via quick-xml to handle DOCTYPE/HTML quirks
            let (urls_found, sitemaps_found) = parse_sitemap_quickxml(&data);
            if !urls_found.is_empty() || !sitemaps_found.is_empty() {
                if saw_error {
                    eprintln!(
                        "sitemap fallback succeeded for {} ({} urls, {} sitemaps)",
                        sitemap_url,
                        urls_found.len(),
                        sitemaps_found.len()
                    );
                }
                doc_urls = urls_found;
                doc_sitemaps = sitemaps_found;
            } else if saw_error {
                eprintln!(
                    "sitemap fallback also failed for {} (no urls discovered)",
                    sitemap_url
                );
            }
        }

        // Merge results from this document
        if !doc_urls.is_empty() {
            results.extend(doc_urls);
        }
        if !doc_sitemaps.is_empty() && depth < max_depth {
            for sm in doc_sitemaps {
                queue.push_back((sm, depth + 1));
            }
        }
    }

    results.sort();
    results.dedup();
    Ok(results)
}

async fn fetch_bytes(client: &Client, url: &str) -> Result<bytes::Bytes> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("sending GET {}", url))?;
    let resp = resp
        .error_for_status()
        .with_context(|| format!("non-success status for {}", url))?;
    let body = resp.bytes().await.with_context(|| format!("reading body {}", url))?;
    Ok(body)
}

async fn warm_urls_with_adaptive_concurrency(client: &Client, urls: Vec<String>, args: &Args) -> Result<()> {
    let mut pending: VecDeque<String> = VecDeque::from(urls);
    let mut inflight: FuturesUnordered<_> = FuturesUnordered::new();

    let mut current = args.start.clamp(args.min, args.max);
    let mut latencies: VecDeque<Duration> = VecDeque::with_capacity(args.window);
    let max_lat = Duration::from_millis(args.max_latency_ms);

    let mut completed: usize = 0;
    let mut errors: usize = 0;
    let mut prev_avg: Option<Duration> = None;

    // Prime the pipeline
    while inflight.len() < current {
        if let Some(u) = pending.pop_front() {
            inflight.push(fetch_one(client.clone(), u));
        } else {
            break;
        }
    }

    while let Some((url, outcome)) = inflight.next().await {
        match outcome {
            FetchOutcome::Success(dur) => {
                push_latency(&mut latencies, dur, args.window);
            }
            FetchOutcome::RateLimited(wait_opt) => {
                // Throttle and requeue the URL
                let old = current;
                if current > args.min {
                    current = current.saturating_sub(args.step).max(args.min);
                }
                println!(
                    "429 Rate Limited: requeue={} concurrency {} -> {}{}",
                    url,
                    old,
                    current,
                    match wait_opt { Some(d) => format!(" wait~{}ms", d.as_millis()), None => String::new() }
                );
                pending.push_back(url);
                if let Some(wait) = wait_opt {
                    tokio::time::sleep(wait).await;
                } else {
                    // Gentle nudge even without Retry-After
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
            FetchOutcome::Error => {
                errors += 1;
                // Penalize with an artificial high latency sample
                push_latency(&mut latencies, max_lat + Duration::from_millis(500), args.window);
            }
        }
        completed += 1;

        // Adjust concurrency based on moving average
        let avg = avg_latency(&latencies);
        let old = current;
        let mut new_current = current;

        // Immediate throttle on any latency increase vs previous avg
        if let Some(pa) = prev_avg {
            if avg > pa {
                new_current = new_current.saturating_sub(1).max(args.min);
            }
        }

        // Enforce target latency: stronger throttle if beyond target
        if avg > max_lat {
            new_current = new_current.saturating_sub(args.step).max(args.min);
        } else if avg < max_lat.mul_f32(0.6) && prev_avg.map_or(true, |pa| avg < pa) {
            // Scale up more linearly: +1 when comfortably below target and trending down
            new_current = (new_current + 1).min(args.max);
        }

        if old != new_current {
            current = new_current;
        }
        prev_avg = Some(avg);

        if old != current {
            println!(
                "Progress: done={} err={} avg={:.0}ms -> concurrency {} -> {}",
                completed,
                errors,
                avg.as_millis(),
                old,
                current
            );
        } else if completed % 25 == 0 {
            println!(
                "Progress: done={} err={} inflight={} avg={:.0}ms target<={}ms",
                completed,
                errors,
                inflight.len(),
                avg.as_millis(),
                args.max_latency_ms
            );
        }

        // Top up the pipeline up to current concurrency
        while inflight.len() < current {
            if let Some(u) = pending.pop_front() {
                inflight.push(fetch_one(client.clone(), u));
            } else {
                break;
            }
        }
    }

    println!(
        "Finished: completed={} errors={} final_concurrency={}",
        completed, errors, current
    );
    Ok(())
}

fn push_latency(latencies: &mut VecDeque<Duration>, d: Duration, window: usize) {
    if latencies.len() == window {
        latencies.pop_front();
    }
    latencies.push_back(d);
}

fn avg_latency(latencies: &VecDeque<Duration>) -> Duration {
    if latencies.is_empty() {
        return Duration::from_millis(0);
    }
    let sum = latencies.iter().fold(Duration::from_millis(0), |acc, &d| acc + d);
    sum / (latencies.len() as u32)
}

async fn fetch_one(client: Client, url: String) -> (String, FetchOutcome) {
    let start = Instant::now();
    let result = match client.get(&url).send().await {
        Ok(resp) => {
            let status = resp.status();
            if status.as_u16() == 429 || status.as_u16() == 403 {
                // Treat 403 as too-many-requests per user requirement.
                let wait = parse_retry_after(resp.headers());
                FetchOutcome::RateLimited(wait)
            } else if status.is_success() {
                FetchOutcome::Success(start.elapsed())
            } else {
                FetchOutcome::Error
            }
        }
        Err(_) => FetchOutcome::Error,
    };
    (url, result)
}

#[derive(Debug, Clone)]
enum FetchOutcome {
    Success(Duration),
    RateLimited(Option<Duration>),
    Error,
}

fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    if let Some(val) = headers.get("retry-after") {
        if let Ok(s) = val.to_str() {
            if let Ok(secs) = s.trim().parse::<u64>() {
                return Some(Duration::from_secs(secs));
            }
            // Could be HTTP-date; ignore to keep it simple
        }
    }
    None
}

// Fallback parser using quick-xml for sitemaps that include DOCTYPE or
// otherwise confuse the sitemap crate. Extracts urls from urlset/url/loc and
// nested sitemaps from sitemapindex/sitemap/loc.
fn parse_sitemap_quickxml(data: &[u8]) -> (Vec<String>, Vec<String>) {
    let mut urls: Vec<String> = Vec::new();
    let mut sitemaps: Vec<String> = Vec::new();

    // Quick sanity check: if it looks like HTML, bail early
    let head = data.iter().copied().take(256).collect::<Vec<_>>();
    let head_str = String::from_utf8_lossy(&head).to_ascii_lowercase();
    if head_str.contains("<html") {
        return (urls, sitemaps);
    }

    let mut reader = XmlReader::from_reader(Cursor::new(data));

    let mut buf = Vec::new();
    let mut in_url = false;
    let mut in_sitemap = false;
    let mut in_loc = false;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = e.local_name().into_inner().to_vec();
                match name.as_slice() {
                    b"url" => in_url = true,
                    b"sitemap" => in_sitemap = true,
                    b"loc" => in_loc = true,
                    _ => {}
                }
            }
            Ok(Event::End(e)) => {
                let name = e.local_name().into_inner().to_vec();
                match name.as_slice() {
                    b"url" => in_url = false,
                    b"sitemap" => in_sitemap = false,
                    b"loc" => in_loc = false,
                    _ => {}
                }
            }
            Ok(Event::Text(t)) => {
                if in_loc {
                    let text = unescape(std::str::from_utf8(t.as_ref()).unwrap_or(""))
                        .unwrap_or_default()
                        .trim()
                        .to_string();
                    if in_url {
                        urls.push(text);
                    } else if in_sitemap {
                        sitemaps.push(text);
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => break,
            _ => {}
        }
        buf.clear();
    }

    // Dedup in place
    urls.sort();
    urls.dedup();
    sitemaps.sort();
    sitemaps.dedup();
    (urls, sitemaps)
}
