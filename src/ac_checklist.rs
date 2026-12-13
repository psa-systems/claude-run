//! SPEC-3.3.30: the acceptance-criteria checklist a PR body carries when a
//! privacy block has `include_ac: true`. Pure text functions: read the issue's
//! criteria, read the agent's own checklist file, merge, and render.

/// File the agent writes in its workdir; the runner reads it at finalize.
pub const AC_CHECKLIST_FILE: &str = ".claude-run-checklist.md";

/// One checklist line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcItem {
    pub text: String,
    pub checked: bool,
}

/// A task-list line (`- [ ] text`, `* [x] text`) as `(checked, text)`.
fn task_line(line: &str) -> Option<(bool, &str)> {
    let rest = line.trim_start().strip_prefix(['-', '*'])?;
    let rest = rest.strip_prefix(' ')?.trim_start().strip_prefix('[')?;
    let mark = rest.get(..1)?;
    let text = rest[1..].strip_prefix(']')?.trim();
    let checked = match mark {
        " " => false,
        "x" | "X" => true,
        _ => return None,
    };
    (!text.is_empty()).then_some((checked, text))
}

/// Matching key for a criterion: case and whitespace insensitive.
fn norm(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// The task-list lines under the issue description's "Acceptance criteria"
/// heading, up to the next heading. `None` when the heading is absent.
pub fn parse_criteria(description: &str) -> Option<Vec<String>> {
    let mut found = false;
    let mut out = Vec::new();
    for line in description.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('#') {
            if found {
                break;
            }
            let title = trimmed.trim_start_matches('#').trim().trim_end_matches(':');
            found = title.eq_ignore_ascii_case("acceptance criteria");
            continue;
        }
        if found {
            if let Some((_, text)) = task_line(line) {
                out.push(text.to_string());
            }
        }
    }
    found.then_some(out)
}

/// The agent's checklist file. `Err` names why it holds no task-list line.
pub fn parse_agent_checklist(content: &str) -> Result<Vec<AcItem>, String> {
    let items: Vec<AcItem> = content
        .lines()
        .filter_map(task_line)
        .map(|(checked, text)| AcItem {
            text: text.to_string(),
            checked,
        })
        .collect();
    if items.is_empty() {
        return Err("the file has no `- [ ] text` or `- [x] text` line".to_string());
    }
    Ok(items)
}

/// Every issue criterion in issue order, checked as the agent reports it, then
/// each agent item that matches no criterion.
pub fn merge(criteria: &[String], agent: &[AcItem]) -> Vec<AcItem> {
    let mut out: Vec<AcItem> = criteria
        .iter()
        .map(|c| AcItem {
            text: c.clone(),
            checked: agent.iter().any(|a| a.checked && norm(&a.text) == norm(c)),
        })
        .collect();
    for a in agent {
        if !criteria.iter().any(|c| norm(c) == norm(&a.text))
            && !out.iter().any(|o| norm(&o.text) == norm(&a.text))
        {
            out.push(a.clone());
        }
    }
    out
}

/// The Markdown block the PR body carries, or `None` for an empty list.
pub fn render(items: &[AcItem]) -> Option<String> {
    if items.is_empty() {
        return None;
    }
    let mut out = String::from("## Acceptance criteria\n");
    for i in items {
        out.push_str(&format!(
            "\n- [{}] {}",
            if i.checked { "x" } else { " " },
            i.text
        ));
    }
    Some(out)
}

/// `body` with `block` as its acceptance-criteria section, above a trailing
/// reference block and trailer lines. A section already in `body` is replaced.
pub fn ensure_block(body: &str, block: &str) -> String {
    use crate::provider::cli::{bare_issue_ref, is_trailer_line};
    let mut lines: Vec<&str> = body.lines().collect();
    let heading = |l: &str| {
        let t = l.trim();
        t.starts_with('#')
            && t.trim_start_matches('#')
                .trim()
                .eq_ignore_ascii_case("acceptance criteria")
    };
    if let Some(start) = lines.iter().position(|l| heading(l)) {
        let mut end = start + 1;
        while end < lines.len() && (lines[end].trim().is_empty() || task_line(lines[end]).is_some())
        {
            end += 1;
        }
        // Keep a blank line where the section was, so what follows stays its own block.
        let gap: &[&str] = if end < lines.len() { &[""] } else { &[] };
        lines.splice(start..end, gap.iter().copied());
    }
    let trim_blanks = |lines: &mut Vec<&str>| {
        while matches!(lines.last(), Some(l) if l.trim().is_empty()) {
            lines.pop();
        }
    };
    trim_blanks(&mut lines);
    let mut trailers: Vec<&str> = Vec::new();
    while matches!(lines.last(), Some(l) if is_trailer_line(l.trim())) {
        trailers.push(lines.pop().unwrap_or_default());
        trim_blanks(&mut lines);
    }
    trailers.reverse();
    let ref_start = lines
        .iter()
        .rposition(|l| l.trim().is_empty())
        .map_or(0, |i| i + 1);
    let refs: Vec<&str> = lines[ref_start..].to_vec();
    if !refs.is_empty() && refs.iter().all(|l| bare_issue_ref(l.trim()).is_some()) {
        lines.truncate(ref_start);
        trim_blanks(&mut lines);
    } else {
        // Not a reference block: it stays part of the body.
        return finish(lines, block, &[], &trailers);
    }
    finish(lines, block, &refs, &trailers)
}

fn finish<'a>(
    mut lines: Vec<&'a str>,
    block: &'a str,
    refs: &[&'a str],
    trailers: &[&'a str],
) -> String {
    if !lines.is_empty() {
        lines.push("");
    }
    lines.push(block);
    for group in [refs, trailers] {
        if !group.is_empty() {
            lines.push("");
            lines.extend(group);
        }
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(text: &str, checked: bool) -> AcItem {
        AcItem {
            text: text.to_string(),
            checked,
        }
    }

    #[test]
    fn criteria_are_the_task_lines_under_the_heading_only() {
        let d = "## Goal\n\n- [ ] not this\n\n## Acceptance criteria\n\n- [ ] one\n- [x] two\nprose\n\n## Expected file set\n\n- [ ] not this either";
        assert_eq!(
            parse_criteria(d),
            Some(vec!["one".to_string(), "two".to_string()])
        );
    }

    #[test]
    fn a_description_without_the_heading_yields_none() {
        assert_eq!(parse_criteria("## Goal\n\n- [ ] one"), None);
    }

    #[test]
    fn an_agent_file_without_task_lines_is_an_error() {
        assert!(parse_agent_checklist("just prose\n").is_err());
        assert!(parse_agent_checklist("").is_err());
    }

    #[test]
    fn merge_keeps_issue_order_takes_checked_state_and_appends_extras() {
        let criteria = vec!["Alpha".to_string(), "Beta".to_string()];
        let agent = vec![
            item("extra work", true),
            item("beta", true),
            item("Alpha", false),
        ];
        assert_eq!(
            merge(&criteria, &agent),
            vec![
                item("Alpha", false),
                item("Beta", true),
                item("extra work", true)
            ]
        );
    }

    #[test]
    fn merge_with_no_agent_file_lists_the_criteria_unchecked() {
        let criteria = vec!["Alpha".to_string()];
        assert_eq!(merge(&criteria, &[]), vec![item("Alpha", false)]);
    }

    #[test]
    fn the_same_inputs_render_the_same_list_and_a_changed_criterion_follows_the_issue() {
        let agent = vec![item("a", true)];
        let before = render(&merge(&["a".to_string(), "b".to_string()], &agent));
        assert_eq!(
            before,
            render(&merge(&["a".to_string(), "b".to_string()], &agent))
        );
        let after = render(&merge(&["a".to_string(), "c".to_string()], &agent)).unwrap();
        assert!(
            after.contains("- [ ] c") && !after.contains("- [ ] b"),
            "{after}"
        );
    }

    #[test]
    fn an_empty_list_renders_nothing() {
        assert_eq!(render(&[]), None);
    }

    #[test]
    fn ensure_block_goes_above_the_key_block_and_trailers() {
        let block = "## Acceptance criteria\n\n- [x] one";
        let body = "## Summary\n\nDid it.\n\n#PROJ-1\n\nCo-Authored-By: A <a@example.com>";
        assert_eq!(
            ensure_block(body, block),
            "## Summary\n\nDid it.\n\n## Acceptance criteria\n\n- [x] one\n\n#PROJ-1\n\nCo-Authored-By: A <a@example.com>"
        );
    }

    #[test]
    fn ensure_block_appends_to_a_plain_body_and_replaces_an_older_section() {
        let block = "## Acceptance criteria\n\n- [x] one";
        assert_eq!(
            ensure_block("Did it.", block),
            "Did it.\n\n## Acceptance criteria\n\n- [x] one"
        );
        let once = ensure_block("Did it.", block);
        assert_eq!(ensure_block(&once, block), once);
        let old = "Did it.\n\n## Acceptance criteria\n\n- [ ] stale\n\n## Verification\n\nChecked.";
        let new = ensure_block(old, block);
        assert!(!new.contains("stale"), "{new}");
        assert!(new.contains("## Verification"), "{new}");
        assert_eq!(new.matches("## Acceptance criteria").count(), 1, "{new}");
    }
}
