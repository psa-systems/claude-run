//! SPEC-4.3.74 through SPEC-4.3.77: the one definition of the web UI's color tokens.
//!
//! Every palette and mode lives in [`PALETTES`]; [`css`] turns them into the
//! stylesheet every page includes, and the tests compute the contrast pairs
//! from the same table.

/// One palette variant: a value per named token, in [`TOKENS`] order.
#[derive(Debug, Clone, Copy)]
pub struct Variant {
    pub bg: &'static str,
    pub panel: &'static str,
    pub raised: &'static str,
    pub line: &'static str,
    pub fg: &'static str,
    pub dim: &'static str,
    pub accent: &'static str,
    pub ink: &'static str,
    pub ctrl: &'static str,
    pub focus: &'static str,
    pub ok: &'static str,
    pub warn: &'static str,
    pub bad: &'static str,
    pub info: &'static str,
}

impl Variant {
    fn tokens(&self) -> [(&'static str, &'static str); 14] {
        [
            ("bg", self.bg),
            ("panel", self.panel),
            ("raised", self.raised),
            ("line", self.line),
            ("fg", self.fg),
            ("dim", self.dim),
            ("accent", self.accent),
            ("ink", self.ink),
            ("ctrl", self.ctrl),
            ("focus", self.focus),
            ("ok", self.ok),
            ("warn", self.warn),
            ("bad", self.bad),
            ("info", self.info),
        ]
    }
}

/// A named palette with its light and dark variants.
#[derive(Debug, Clone, Copy)]
pub struct Palette {
    pub id: &'static str,
    pub name: &'static str,
    pub dark: Variant,
    pub light: Variant,
}

/// Status tints are this share of the status color over the panel color.
pub const TINT_PERCENT: u32 = 12;

/// SPEC-4.3.75: Clarence is first and is the default.
pub const DEFAULT_PALETTE: &str = "clarence";

#[allow(clippy::too_many_arguments)]
const fn v(
    bg: &'static str,
    panel: &'static str,
    raised: &'static str,
    line: &'static str,
    fg: &'static str,
    dim: &'static str,
    accent: &'static str,
    ink: &'static str,
    ctrl: &'static str,
    ok: &'static str,
    warn: &'static str,
    bad: &'static str,
    info: &'static str,
) -> Variant {
    Variant {
        bg,
        panel,
        raised,
        line,
        fg,
        dim,
        accent,
        ink,
        ctrl,
        focus: warn,
        ok,
        warn,
        bad,
        info,
    }
}

/// SPEC-4.3.75: the six palettes.
pub const PALETTES: [Palette; 6] = [
    Palette {
        id: "clarence",
        name: "Clarence",
        dark: v(
            "#0f1b1d", "#142427", "#1b2f33", "#27403f", "#e6efe9", "#a6bbb6", "#f2a541", "#1d1206",
            "#6f8a85", "#5fd3c0", "#f2c14e", "#ff8a7a", "#8fc7ff",
        ),
        light: v(
            "#edf2f0", "#ffffff", "#f5f8f7", "#d3dfdb", "#12201e", "#485c58", "#995700", "#ffffff",
            "#6f817d", "#0c6f63", "#8a5300", "#b3261e", "#1d5a99",
        ),
    },
    Palette {
        id: "graphite",
        name: "Graphite",
        dark: v(
            "#111317", "#171a20", "#1f232b", "#2b303a", "#e8eaee", "#a3aab7", "#8ab4ff", "#0b1424",
            "#6f7888", "#6fd49a", "#f0c45a", "#ff8e8e", "#8ab4ff",
        ),
        light: v(
            "#f2f3f6", "#ffffff", "#f8f9fb", "#dde1e8", "#14171c", "#535b68", "#2d5bd3", "#ffffff",
            "#747d8c", "#136b43", "#8a5300", "#b42318", "#2d5bd3",
        ),
    },
    Palette {
        id: "phosphor",
        name: "Phosphor",
        dark: v(
            "#0c110d", "#111813", "#172019", "#233026", "#d8efdc", "#9cb7a1", "#7ee787", "#07130a",
            "#66806b", "#56d4c4", "#e8c547", "#ff8b7b", "#8cc8ff",
        ),
        light: v(
            "#eef4ec", "#ffffff", "#f6faf4", "#d4e0d0", "#132015", "#4a5d4d", "#1d7330", "#ffffff",
            "#6d806f", "#0e6b60", "#7f5a00", "#b3261e", "#1d5a99",
        ),
    },
    Palette {
        id: "dusk",
        name: "Dusk",
        dark: v(
            "#16131e", "#1d1928", "#262132", "#332c44", "#ece6f5", "#b0a6c2", "#ff9e7a", "#2a0f06",
            "#7c718f", "#7fd6a8", "#f2c66d", "#ff8fa3", "#a9b8ff",
        ),
        light: v(
            "#f4f1f7", "#ffffff", "#faf8fc", "#e0d9e9", "#1c1625", "#5a5068", "#ad3a16", "#ffffff",
            "#7d7389", "#1b7343", "#8a5300", "#b0204a", "#4a4fc4",
        ),
    },
    Palette {
        id: "gruvbox",
        name: "Gruvbox",
        dark: v(
            "#1d2021", "#282828", "#32302f", "#3c3836", "#ebdbb2", "#bdae93", "#8ec07c", "#1d2021",
            "#928374", "#b8bb26", "#fabd2f", "#fb7f6f", "#8fbcab",
        ),
        light: v(
            "#f2e5bc", "#fbf1c7", "#ebdbb2", "#d5c4a1", "#282828", "#504945", "#076678", "#fbf1c7",
            "#7c6f64", "#5f5c0a", "#8a5200", "#9d0006", "#076678",
        ),
    },
    Palette {
        id: "hc",
        name: "High contrast",
        dark: v(
            "#000000", "#0b0b0b", "#1a1a1a", "#5a5a5a", "#ffffff", "#d0d0d0", "#7fdbca", "#000000",
            "#a0a0a0", "#c3e88d", "#ffcb6b", "#ff8f8f", "#89ddff",
        ),
        light: v(
            "#f0f0f0", "#ffffff", "#f5f5f5", "#595959", "#000000", "#303030", "#00507a", "#ffffff",
            "#595959", "#1b5e20", "#6b4500", "#a00000", "#00507a",
        ),
    },
];

/// True when `id` names one of [`PALETTES`].
pub fn known(id: &str) -> bool {
    PALETTES.iter().any(|p| p.id == id)
}

fn block(out: &mut String, selector: &str, var: &Variant) {
    out.push_str(selector);
    out.push('{');
    for (name, value) in var.tokens() {
        out.push_str(&format!("--{name}:{value};"));
    }
    out.push('}');
}

/// SPEC-4.3.74 and SPEC-4.3.76: the token stylesheet. Mode `system` follows
/// `prefers-color-scheme`; derived tokens mix the named ones, never a literal.
pub fn css() -> String {
    let mut out = String::new();
    for p in &PALETTES {
        let dark = format!(
            "html[data-palette=\"{0}\"][data-mode=\"dark\"],html[data-palette=\"{0}\"][data-mode=\"system\"]",
            p.id
        );
        block(&mut out, &dark, &p.dark);
        block(
            &mut out,
            &format!("html[data-palette=\"{}\"][data-mode=\"light\"]", p.id),
            &p.light,
        );
    }
    out.push_str("@media (prefers-color-scheme: light){");
    for p in &PALETTES {
        block(
            &mut out,
            &format!("html[data-palette=\"{}\"][data-mode=\"system\"]", p.id),
            &p.light,
        );
    }
    out.push('}');
    out.push_str(concat!(
        "html[data-mode=\"dark\"]{color-scheme:dark}",
        "html[data-mode=\"light\"]{color-scheme:light}",
        "html[data-mode=\"system\"]{color-scheme:light dark}",
        ":root{",
        "--okbg:color-mix(in srgb,var(--ok) 12%,var(--panel));",
        "--warnbg:color-mix(in srgb,var(--warn) 12%,var(--panel));",
        "--badbg:color-mix(in srgb,var(--bad) 12%,var(--panel));",
        "--infobg:color-mix(in srgb,var(--info) 12%,var(--panel));",
        "--scrim:color-mix(in srgb,var(--bg) 72%,transparent);",
        "--panel-2:var(--raised);--well:var(--bg);--border:var(--line);--fg-dim:var(--dim);",
        "--accent-ink:var(--ink);--accent-2:var(--accent);--pause:var(--info);",
        "--qr-bg:#fff;",
        "--mono:'IBM Plex Mono',ui-monospace,SFMono-Regular,Menlo,monospace;",
        "--sans:'IBM Plex Sans',system-ui,-apple-system,'Segoe UI',sans-serif}",
    ));
    out
}

/// WCAG 2.2 relative luminance of a `#rrggbb` color.
pub fn luminance(hex: &str) -> f64 {
    let h = hex.trim_start_matches('#');
    let ch = |i: usize| {
        let c = f64::from(u8::from_str_radix(&h[i..i + 2], 16).unwrap_or(0)) / 255.0;
        if c <= 0.03928 {
            c / 12.92
        } else {
            ((c + 0.055) / 1.055).powf(2.4)
        }
    };
    0.2126 * ch(0) + 0.7152 * ch(2) + 0.0722 * ch(4)
}

/// WCAG contrast ratio between two `#rrggbb` colors.
pub fn contrast(a: &str, b: &str) -> f64 {
    let (la, lb) = (luminance(a), luminance(b));
    (la.max(lb) + 0.05) / (la.min(lb) + 0.05)
}

/// `pct` percent of `a` over `b`, the sRGB mix CSS `color-mix` computes.
pub fn mix(a: &str, b: &str, pct: u32) -> String {
    let p = f64::from(pct) / 100.0;
    let (a, b) = (a.trim_start_matches('#'), b.trim_start_matches('#'));
    let mut out = String::from("#");
    for i in [0, 2, 4] {
        let x = f64::from(u8::from_str_radix(&a[i..i + 2], 16).unwrap_or(0));
        let y = f64::from(u8::from_str_radix(&b[i..i + 2], 16).unwrap_or(0));
        out.push_str(&format!("{:02x}", (x * p + y * (1.0 - p)).round() as u8));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SPEC-4.3.75: every text and status pair reaches 4.5:1 and every control
    /// border and focus pair 3:1, in all twelve variants.
    #[test]
    fn every_palette_variant_meets_wcag_aa_contrast() {
        let mut failures = Vec::new();
        for p in &PALETTES {
            for (mode, t) in [("dark", &p.dark), ("light", &p.light)] {
                let surfaces = [("bg", t.bg), ("panel", t.panel), ("raised", t.raised)];
                let mut pairs: Vec<(String, &str, String, f64)> = Vec::new();
                for (name, color) in [
                    ("fg", t.fg),
                    ("dim", t.dim),
                    ("accent", t.accent),
                    ("ok", t.ok),
                    ("warn", t.warn),
                    ("bad", t.bad),
                    ("info", t.info),
                ] {
                    for (sname, scolor) in surfaces {
                        pairs.push((format!("{name}/{sname}"), color, scolor.to_string(), 4.5));
                    }
                }
                for (name, color) in [
                    ("ok", t.ok),
                    ("warn", t.warn),
                    ("bad", t.bad),
                    ("info", t.info),
                ] {
                    let tint = mix(color, t.panel, TINT_PERCENT);
                    pairs.push((format!("{name}/{name}-tint"), color, tint, 4.5));
                }
                pairs.push(("ink/accent".into(), t.ink, t.accent.to_string(), 4.5));
                for (name, color) in [("ctrl", t.ctrl), ("focus", t.focus)] {
                    for (sname, scolor) in surfaces {
                        pairs.push((format!("{name}/{sname}"), color, scolor.to_string(), 3.0));
                    }
                }
                for (label, a, b, need) in pairs {
                    let r = contrast(a, &b);
                    if r < need {
                        failures.push(format!("{} {mode} {label} = {r:.2} < {need}", p.id));
                    }
                }
            }
        }
        assert!(
            failures.is_empty(),
            "contrast failures:\n{}",
            failures.join("\n")
        );
    }

    #[test]
    fn clarence_is_the_default_and_every_id_is_unique() {
        assert_eq!(PALETTES[0].id, DEFAULT_PALETTE);
        let mut ids: Vec<_> = PALETTES.iter().map(|p| p.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), PALETTES.len());
    }

    #[test]
    fn contrast_matches_known_values() {
        assert!((contrast("#000000", "#ffffff") - 21.0).abs() < 1e-9);
        assert!((contrast("#777777", "#777777") - 1.0).abs() < 1e-9);
        assert_eq!(mix("#ffffff", "#000000", 50), "#808080");
    }

    /// SPEC-4.3.76: the stylesheet covers every palette in every mode.
    #[test]
    fn css_covers_every_palette_and_mode() {
        let css = css();
        for p in &PALETTES {
            for mode in ["dark", "light", "system"] {
                assert!(css.contains(&format!(
                    "html[data-palette=\"{}\"][data-mode=\"{mode}\"]",
                    p.id
                )));
            }
        }
    }
}
