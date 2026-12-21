//! Minimal RFC 9309-style robots.txt parser and matcher for the Undernet crawler.

use std::time::Duration;

use regex::Regex;
use url::Url;

const MAX_ROBOTS_BYTES: usize = 500_000;
pub const DEFAULT_AGENT: &str = "QuantumUndernet";

#[derive(Debug, Clone)]
pub struct RobotsRule {
    allow: bool,
    path: String,
    pattern: Regex,
}

#[derive(Debug, Clone, Default)]
pub struct RobotsPolicy {
    rules: Vec<RobotsRule>,
    pub crawl_delay: Option<Duration>,
    /// 5xx / network failure: conservative temporary disallow.
    pub unreachable: bool,
}

fn compile_pattern(path: &str) -> Regex {
    let anchored = path.ends_with('$');
    let body = if anchored { &path[..path.len() - 1] } else { path };
    let mut out = String::from("^");
    for (index, part) in body.split('*').enumerate() {
        if index > 0 {
            out.push_str(".*");
        }
        out.push_str(&regex::escape(part));
    }
    if anchored {
        out.push('$');
    }
    Regex::new(&out).unwrap_or_else(|_| Regex::new("^$").expect("static regex"))
}

fn parse_seconds(value: &str) -> Option<Duration> {
    let seconds = value.trim().parse::<f64>().ok()?;
    if !seconds.is_finite() || seconds < 0.0 {
        return None;
    }
    Some(Duration::from_secs_f64(seconds.min(3600.0)))
}

/// Parse robots.txt for one crawler product token. Groups matching the token win; otherwise
/// `*` groups apply. Longest matching path wins, Allow wins ties, empty Disallow allows all.
pub fn parse_robots(text: &str, user_agent: &str) -> RobotsPolicy {
    let token = user_agent.to_ascii_lowercase();
    let body = if text.len() > MAX_ROBOTS_BYTES {
        let mut end = MAX_ROBOTS_BYTES;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        &text[..end]
    } else {
        text
    };
    let mut groups: Vec<(Vec<String>, Vec<RobotsRule>, Option<Duration>)> = Vec::new();
    let mut current: Option<usize> = None;
    let mut last_was_agent = false;
    for raw in body.lines() {
        let line = raw.split('#').next().unwrap_or("").trim();
        let Some((key, value)) = line.split_once(':') else { continue };
        let key = key.trim().to_ascii_lowercase();
        let value = value.trim();
        if key == "user-agent" {
            if !last_was_agent || current.is_none() {
                groups.push((Vec::new(), Vec::new(), None));
                current = Some(groups.len() - 1);
            }
            if let Some(index) = current {
                groups[index].0.push(value.to_ascii_lowercase());
            }
            last_was_agent = true;
            continue;
        }
        last_was_agent = false;
        let Some(index) = current else { continue };
        match key.as_str() {
            "disallow" | "allow" if !value.is_empty() => {
                groups[index].1.push(RobotsRule {
                    allow: key == "allow",
                    path: value.to_string(),
                    pattern: compile_pattern(value),
                });
            }
            "crawl-delay" => {
                if let Some(delay) = parse_seconds(value) {
                    groups[index].2 = Some(delay);
                }
            }
            _ => {}
        }
    }
    let specific: Vec<_> = groups
        .iter()
        .filter(|(agents, _, _)| agents.iter().any(|agent| agent != "*" && token.contains(agent)))
        .collect();
    let selected: Vec<_> = if specific.is_empty() {
        groups.iter().filter(|(agents, _, _)| agents.iter().any(|agent| agent == "*")).collect()
    } else {
        specific
    };
    let mut policy = RobotsPolicy::default();
    for (_, rules, delay) in selected {
        policy.rules.extend(rules.iter().cloned());
        if let Some(delay) = delay {
            policy.crawl_delay = Some(match policy.crawl_delay {
                Some(existing) => existing.max(*delay),
                None => *delay,
            });
        }
    }
    policy
}

impl RobotsPolicy {
    pub fn allow_all() -> Self {
        Self::default()
    }

    pub fn disallow_all() -> Self {
        Self { unreachable: true, ..Self::default() }
    }

    pub fn is_allowed(&self, url: &Url) -> bool {
        if self.unreachable {
            return false;
        }
        let target = format!("{}{}", url.path(), url.query().map(|q| format!("?{q}")).unwrap_or_default());
        let mut best: Option<&RobotsRule> = None;
        for rule in &self.rules {
            if !rule.pattern.is_match(&target) {
                continue;
            }
            let better = match best {
                None => true,
                Some(current) => {
                    rule.path.len() > current.path.len()
                        || (rule.path.len() == current.path.len() && rule.allow && !current.allow)
                }
            };
            if better {
                best = Some(rule);
            }
        }
        best.is_none_or(|rule| rule.allow)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_specific_groups_longest_match_and_crawl_delay() {
        let text = "User-agent: *\nDisallow: /private\nAllow: /private/public\nCrawl-delay: 2\n\nUser-agent: QuantumUndernet\nDisallow: /forum/search\nAllow: /\n";
        let policy = parse_robots(text, DEFAULT_AGENT);
        assert_eq!(policy.crawl_delay, None, "specific group without delay wins over *");
        let url = |path: &str| Url::parse(&format!("https://example.org{path}")).unwrap();
        assert!(policy.is_allowed(&url("/forum/thread/1")));
        assert!(!policy.is_allowed(&url("/forum/search?q=x")));
        let wildcard =
            parse_robots("User-agent: *\nDisallow: /tmp/*\nAllow: /tmp/ok$\nCrawl-delay: 1.5\n", DEFAULT_AGENT);
        assert_eq!(wildcard.crawl_delay, Some(Duration::from_millis(1500)));
        assert!(!wildcard.is_allowed(&url("/tmp/file")));
        assert!(wildcard.is_allowed(&url("/tmp/ok")));
        assert!(!wildcard.is_allowed(&url("/tmp/ok/more")));
    }

    #[test]
    fn empty_disallow_allows_and_unreachable_disallows() {
        let open = parse_robots("User-agent: *\nDisallow:\n", DEFAULT_AGENT);
        let url = Url::parse("https://example.org/anything").unwrap();
        assert!(open.is_allowed(&url));
        assert!(!RobotsPolicy::disallow_all().is_allowed(&url));
    }
}
