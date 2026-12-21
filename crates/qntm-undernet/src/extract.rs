//! HTML/site extraction for the Undernet scraper: title, description, readable text, headings,
//! tags, language, dates and scoped outlinks. Everything is bounded and treats input as hostile.

use std::sync::LazyLock;

use ego_tree::NodeRef;
use scraper::{ElementRef, Html, Node, Selector};
use url::Url;

use crate::catalog::canonical_url;

pub const MAX_PAGE_TEXT_CHARS: usize = 120_000;
const MAX_LINKS: usize = 500;
const MAX_HEADINGS: usize = 40;
const MAX_TAGS: usize = 20;

static SEL_TITLE: LazyLock<Selector> = LazyLock::new(|| Selector::parse("title").expect("selector"));
static SEL_H1: LazyLock<Selector> = LazyLock::new(|| Selector::parse("h1").expect("selector"));
static SEL_HEADINGS: LazyLock<Selector> = LazyLock::new(|| Selector::parse("h1, h2, h3").expect("selector"));
static SEL_META: LazyLock<Selector> = LazyLock::new(|| Selector::parse("meta").expect("selector"));
static SEL_HTML: LazyLock<Selector> = LazyLock::new(|| Selector::parse("html").expect("selector"));
static SEL_LINKS: LazyLock<Selector> = LazyLock::new(|| Selector::parse("a[href]").expect("selector"));
static SEL_CANONICAL: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("link[rel~=\"canonical\"]").expect("selector"));
static SEL_ARTICLE: LazyLock<Selector> = LazyLock::new(|| Selector::parse("article").expect("selector"));
static SEL_MAIN: LazyLock<Selector> = LazyLock::new(|| Selector::parse("main, [role=\"main\"]").expect("selector"));
static SEL_BODY: LazyLock<Selector> = LazyLock::new(|| Selector::parse("body").expect("selector"));

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedPage {
    pub title: String,
    pub description: Option<String>,
    pub text: String,
    pub headings: Vec<String>,
    pub links: Vec<String>,
    pub canonical_url: Option<String>,
    pub lang: Option<String>,
    pub published_at: Option<String>,
    pub tags: Vec<String>,
}

impl ParsedPage {
    pub fn word_count(&self) -> usize {
        self.text.split_whitespace().count()
    }
}

fn normalize_ws(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn truncate_chars(value: &str, max: usize) -> String {
    if value.chars().count() <= max {
        return value.to_string();
    }
    value.chars().take(max).collect()
}

fn meta_map(html: &Html) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for meta in html.select(&SEL_META).take(200) {
        let key = meta
            .attr("property")
            .or_else(|| meta.attr("name"))
            .or_else(|| meta.attr("itemprop"))
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let content = meta.attr("content").unwrap_or("").trim();
        if !key.is_empty() && !content.is_empty() {
            out.push((key, content.to_string()));
        }
    }
    out
}

fn meta_value<'a>(meta: &'a [(String, String)], keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|key| meta.iter().find(|(name, _)| name == key).map(|(_, value)| value.as_str()))
}

/// Skip non-content subtrees while walking the DOM for readable text.
fn is_skipped_tag(name: &str) -> bool {
    matches!(name, "script" | "style" | "noscript" | "template" | "svg" | "canvas" | "form" | "nav" | "footer")
}

fn collect_text(node: NodeRef<'_, Node>, out: &mut String, max_chars: usize, inside_content: bool) {
    // Bound by bytes first (<= 4 bytes/char) to avoid O(n^2) char counting on hostile pages;
    // the caller trims to `max_chars` characters afterwards.
    if out.len() >= max_chars.saturating_mul(4) {
        return;
    }
    match node.value() {
        Node::Text(text) => {
            if inside_content {
                let cleaned = normalize_ws(&text.text);
                if !cleaned.is_empty() {
                    if !out.is_empty() {
                        out.push(' ');
                    }
                    out.push_str(&cleaned);
                }
            }
        }
        Node::Element(element) => {
            let name = element.name();
            if is_skipped_tag(name) && inside_content {
                return;
            }
            // Headings and paragraphs get paragraph breaks.
            let block = matches!(name, "p" | "div" | "section" | "article" | "li" | "br" | "tr" | "h1" | "h2" | "h3");
            let mut child = node.first_child();
            while let Some(current) = child {
                collect_text(current, out, max_chars, inside_content);
                child = current.next_sibling();
            }
            if block && !out.ends_with(' ') {
                out.push(' ');
            }
        }
        _ => {
            let mut child = node.first_child();
            while let Some(current) = child {
                collect_text(current, out, max_chars, inside_content);
                child = current.next_sibling();
            }
        }
    }
}

fn text_of(element: ElementRef<'_>) -> String {
    let mut out = String::new();
    collect_text(*element, &mut out, MAX_PAGE_TEXT_CHARS, true);
    truncate_chars(out.trim(), MAX_PAGE_TEXT_CHARS)
}

pub fn extract_html(base_url: &str, html_text: &str) -> ParsedPage {
    let document = Html::parse_document(html_text);
    let meta = meta_map(&document);

    let title = meta_value(&meta, &["og:title", "twitter:title"])
        .map(normalize_ws)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            document.select(&SEL_TITLE).next().map(|node| normalize_ws(&node.text().collect::<Vec<_>>().join(" ")))
        })
        .filter(|value| !value.is_empty())
        .or_else(|| {
            document.select(&SEL_H1).next().map(|node| normalize_ws(&node.text().collect::<Vec<_>>().join(" ")))
        })
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            Url::parse(base_url)
                .ok()
                .and_then(|url| url.path_segments().and_then(|mut segments| segments.next_back()).map(str::to_string))
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| base_url.to_string())
        });
    let title = truncate_chars(&title, 240);

    let description = meta_value(&meta, &["og:description", "description", "twitter:description"])
        .map(|value| truncate_chars(&normalize_ws(value), 500));

    let html_lang = document.select(&SEL_HTML).next().and_then(|node| node.attr("lang")).map(normalize_ws);
    let lang =
        html_lang.or_else(|| meta_value(&meta, &["content-language", "og:locale"]).map(normalize_ws)).and_then(|raw| {
            let code = raw.split(['-', '_']).next().unwrap_or("").to_ascii_lowercase();
            (2..=3).contains(&code.len()).then_some(code)
        });

    let published_at = meta_value(
        &meta,
        &["article:published_time", "datepublished", "date", "dc.date", "dc.date.issued", "og:updated_time"],
    )
    .map(|value| truncate_chars(value, 40));

    let mut tags: Vec<String> = Vec::new();
    if let Some(keywords) = meta_value(&meta, &["keywords", "news_keywords"]) {
        for raw in keywords.split(',') {
            let tag = normalize_ws(raw).to_ascii_lowercase();
            if !tag.is_empty() && tag.len() <= 40 && !tags.contains(&tag) && tags.len() < MAX_TAGS {
                tags.push(tag);
            }
        }
    }
    for (key, value) in &meta {
        if key == "article:tag" {
            let tag = normalize_ws(value).to_ascii_lowercase();
            if !tag.is_empty() && tag.len() <= 40 && !tags.contains(&tag) && tags.len() < MAX_TAGS {
                tags.push(tag);
            }
        }
    }

    let mut headings: Vec<String> = Vec::new();
    for node in document.select(&SEL_HEADINGS) {
        let text = truncate_chars(&normalize_ws(&node.text().collect::<Vec<_>>().join(" ")), 180);
        if !text.is_empty() && !headings.contains(&text) && headings.len() < MAX_HEADINGS {
            headings.push(text);
        }
    }

    let canonical = document
        .select(&SEL_CANONICAL)
        .next()
        .and_then(|node| node.attr("href"))
        .and_then(|href| canonical_url(href, Some(base_url)).ok());

    let mut links = Vec::new();
    for anchor in document.select(&SEL_LINKS) {
        let Some(href) = anchor.attr("href") else { continue };
        let Ok(url) = canonical_url(href, Some(base_url)) else { continue };
        if !links.contains(&url) {
            links.push(url);
            if links.len() >= MAX_LINKS {
                break;
            }
        }
    }

    // Pick the main content container: article, then main/[role=main], then body.
    let selected = document
        .select(&SEL_ARTICLE)
        .find(|node| text_of(*node).split_whitespace().count() >= 20)
        .or_else(|| document.select(&SEL_MAIN).find(|node| text_of(*node).split_whitespace().count() >= 20))
        .or_else(|| document.select(&SEL_BODY).next())
        .or_else(|| document.root_element().select(&SEL_BODY).next());
    let text = selected.map(text_of).unwrap_or_default();

    ParsedPage { title, description, text, headings, links, canonical_url: canonical, lang, published_at, tags }
}

/// Extract article links from RSS 2.0 or Atom feeds (used for feed sources/seeds).
pub fn extract_feed_links(base_url: &str, xml: &str) -> Vec<String> {
    use quick_xml::Reader;
    use quick_xml::events::Event;

    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let mut out: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut in_link = false;
    let mut in_item = false;
    let mut depth = 0usize;
    loop {
        match reader.read_event() {
            Ok(Event::Start(element)) => {
                depth += 1;
                if depth > 64 {
                    break;
                }
                let name = element.local_name().as_ref().to_ascii_lowercase();
                if name == "item" || name == "entry" {
                    in_item = true;
                }
                if name == "link" && in_item {
                    if let Ok(Some(attr)) = element.try_get_attribute("href") {
                        let href = attr.value.as_ref();
                        if let Ok(url) = canonical_url(href, Some(base_url))
                            && !out.contains(&url)
                        {
                            out.push(url);
                        }
                    } else {
                        in_link = true;
                        current.clear();
                    }
                }
                if name == "enclosure"
                    && in_item
                    && let Ok(Some(attr)) = element.try_get_attribute("url")
                {
                    let href = attr.value.as_ref();
                    if let Ok(url) = canonical_url(href, Some(base_url))
                        && !out.contains(&url)
                    {
                        out.push(url);
                    }
                }
            }
            Ok(Event::Empty(element)) => {
                let name = element.local_name().as_ref().to_ascii_lowercase();
                if name == "link"
                    && in_item
                    && let Ok(Some(attr)) = element.try_get_attribute("href")
                {
                    let href = attr.value.as_ref();
                    if let Ok(url) = canonical_url(href, Some(base_url))
                        && !out.contains(&url)
                    {
                        out.push(url);
                    }
                }
            }
            Ok(Event::Text(text)) if in_link => {
                let decoded = text.xml_content(quick_xml::XmlVersion::Implicit1_0);
                current.push_str(decoded.as_ref());
            }
            Ok(Event::End(element)) => {
                let name = element.local_name().as_ref().to_ascii_lowercase();
                if name == "link" && in_link {
                    if let Ok(url) = canonical_url(current.trim(), Some(base_url))
                        && !out.contains(&url)
                    {
                        out.push(url);
                    }
                    in_link = false;
                    current.clear();
                }
                if name == "item" || name == "entry" {
                    in_item = false;
                }
                depth = depth.saturating_sub(1);
            }
            Ok(Event::Eof) => break,
            Err(_) => break,
            _ => {}
        }
        if out.len() >= MAX_LINKS {
            break;
        }
    }
    out
}

/// Extract plain text (e.g., mailing-list message or zine .txt) into a bounded page body.
pub fn plain_text_page(base_url: &str, body: &str) -> ParsedPage {
    let title = Url::parse(base_url)
        .ok()
        .and_then(|url| url.path_segments().and_then(|mut segments| segments.next_back()).map(str::to_string))
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| base_url.to_string());
    let text = truncate_chars(&normalize_ws(body), MAX_PAGE_TEXT_CHARS);
    ParsedPage { title: truncate_chars(&title, 240), text, ..ParsedPage::default() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_structured_html_and_ignores_scripts_and_offsite_links() {
        let html = r##"<!doctype html><html lang="en-GB"><head>
            <title>Fallback title</title>
            <meta property="og:title" content="A Fan Wiki Page">
            <meta name="description" content="A test page about zines.">
            <meta property="article:published_time" content="2026-05-01T10:00:00Z">
            <meta name="keywords" content="zines, archive, Zines">
            <link rel="canonical" href="/wiki/zines?utm_source=x">
        </head><body>
            <nav><a href="/login">Login</a></nav>
            <article><h1>A Fan Wiki Page</h1>
              <h2>History</h2>
              <p>Zines are small-circulation self-published works, often photocopied and traded at shows.</p>
              <p>This archive collects scans and indexes for readers. <a href="/wiki/archive#top">Archive</a></p>
              <script>alert('never index this')</script>
              <a href="https://other.example/out">external</a>
              <a href="mailto:x@example.org">mail</a>
            </article>
        </body></html>"##;
        let page = extract_html("https://wiki.example/wiki/zines", html);
        assert_eq!(page.title, "A Fan Wiki Page");
        assert_eq!(page.description.as_deref(), Some("A test page about zines."));
        assert_eq!(page.lang.as_deref(), Some("en"));
        assert_eq!(page.published_at.as_deref(), Some("2026-05-01T10:00:00Z"));
        assert!(page.text.contains("small-circulation self-published works"));
        assert!(!page.text.contains("never index this"));
        assert!(!page.text.contains("Login"));
        assert_eq!(page.headings, vec!["A Fan Wiki Page", "History"]);
        assert!(page.links.contains(&"https://wiki.example/wiki/archive".to_string()));
        assert!(page.links.contains(&"https://other.example/out".to_string()));
        assert!(!page.links.iter().any(|link| link.starts_with("mailto:")));
        assert_eq!(page.canonical_url.as_deref(), Some("https://wiki.example/wiki/zines"));
        assert_eq!(page.tags, vec!["zines", "archive"]);
        assert!(page.word_count() >= 10);
    }

    #[test]
    fn extracts_rss_and_atom_links() {
        let rss = r#"<rss><channel><item><title>Post</title><link>https://blog.example/posts/1</link></item><item><link>https://blog.example/posts/2</link></item></channel></rss>"#;
        assert_eq!(
            extract_feed_links("https://blog.example/feed", rss),
            vec!["https://blog.example/posts/1", "https://blog.example/posts/2"]
        );
        let atom = r#"<feed xmlns="http://www.w3.org/2005/Atom"><entry><link rel="alternate" href="/posts/3"/></entry></feed>"#;
        assert_eq!(extract_feed_links("https://blog.example/feed", atom), vec!["https://blog.example/posts/3"]);
    }
}
