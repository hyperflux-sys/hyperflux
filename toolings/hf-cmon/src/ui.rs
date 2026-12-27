//! Draws the model. Nothing here changes it or talks to the daemon.

use std::time::Duration;

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Widget};

use crate::bar::{self, Cell};
use crate::model::{Core, Model, Switching, TREND, Vm};
use crate::theme::{Fill, Theme, letter};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Sort {
    #[default]
    Age,
    Cores,
    Grants,
    Name,
}

impl Sort {
    pub fn next(self) -> Self {
        match self {
            Self::Age => Self::Cores,
            Self::Cores => Self::Grants,
            Self::Grants => Self::Name,
            Self::Name => Self::Age,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Age => "age",
            Self::Cores => "cores used",
            Self::Grants => "grants",
            Self::Name => "name",
        }
    }
}

/// What the user chose to see.
pub struct View {
    pub interval: Duration,
    pub paused: bool,
    pub sort: Sort,
    pub selected: Option<u64>,
    pub help: bool,
    /// Why there is no new data, if there is none.
    pub problem: Option<String>,
}

impl View {
    /// The VMs in the order of the table.
    pub fn ordered<'a>(&self, model: &'a Model) -> Vec<(u64, &'a Vm)> {
        let mut vms: Vec<_> = model.vms.iter().map(|(&id, vm)| (id, vm)).collect();
        // The sorts are stable, so equal VMs stay in order of age.
        match self.sort {
            Sort::Age => {}
            Sort::Cores => vms.sort_by(|(_, a), (_, b)| b.cores.total_cmp(&a.cores)),
            Sort::Grants => vms.sort_by(|(_, a), (_, b)| b.grants_per_s.total_cmp(&a.grants_per_s)),
            Sort::Name => vms.sort_by(|(_, a), (_, b)| a.name.cmp(&b.name)),
        }
        vms
    }

    /// Select the VM `step` rows below the selected one.
    pub fn select(&mut self, model: &Model, step: isize) {
        let vms = self.ordered(model);
        let current = vms.iter().position(|&(id, _)| Some(id) == self.selected);
        let last = vms.len().saturating_sub(1);
        let next = match current {
            Some(current) => current.saturating_add_signed(step).min(last),
            None if step < 0 => last,
            None => 0,
        };
        self.selected = vms.get(next).map(|&(id, _)| id);
    }
}

/// From here on the cores and the VMs fit next to each other.
const WIDE: u16 = 132;
/// Lines of the switching panel: title, column names, two kinds.
const SWITCHING_LINES: u16 = 4;
/// Fewer lines than this do not make a readable history chart.
const MIN_HISTORY_LINES: u16 = 7;
const MAX_HISTORY_LINES: u16 = 20;

pub fn draw(area: Rect, buf: &mut Buffer, model: &Model, view: &View, theme: &Theme) {
    let painter = Painter { model, view, theme };
    let mut rest = area;
    painter.header(take_top(&mut rest, 1), buf);
    painter.total(take_top(&mut rest, 1), buf);
    painter.footer(take_bottom(&mut rest, 1), buf);
    if rest.height > SWITCHING_LINES + 6 {
        take_top(&mut rest, 1);
        painter.switching(take_bottom(&mut rest, SWITCHING_LINES), buf);
    }

    let wide = area.width >= WIDE;
    let cores_width = if wide {
        area.width * 11 / 20
    } else {
        area.width
    };
    let cores_lines = 1 + painter.preferred_core_rows(cores_width);
    let vms_lines = 2 + model.vms.len().max(1) as u16;
    let wanted = if wide {
        cores_lines.max(vms_lines)
    } else {
        cores_lines + vms_lines
    };
    let spare = rest.height.saturating_sub(wanted);
    if spare >= MIN_HISTORY_LINES {
        painter.history(take_bottom(&mut rest, spare.min(MAX_HISTORY_LINES)), buf);
    }
    if wide {
        let mut left = rest;
        left.width = cores_width;
        painter.cores(left, buf);
        rest.x += cores_width + 2;
        rest.width -= cores_width + 2;
    } else {
        // When space is short, neither part may push out the other.
        let vms_at_least = vms_lines.min(rest.height / 3);
        let lines = cores_lines.min(rest.height - vms_at_least);
        painter.cores(take_top(&mut rest, lines), buf);
        if rest.height > vms_lines {
            take_top(&mut rest, 1);
        }
    }
    painter.vms(rest, buf);
    if view.help {
        painter.help(area, buf);
    }
}

fn take_top(area: &mut Rect, lines: u16) -> Rect {
    let lines = lines.min(area.height);
    let top = Rect {
        height: lines,
        ..*area
    };
    area.y += lines;
    area.height -= lines;
    top
}

fn take_bottom(area: &mut Rect, lines: u16) -> Rect {
    let lines = lines.min(area.height);
    area.height -= lines;
    Rect {
        y: area.y + area.height,
        height: lines,
        ..*area
    }
}

struct Painter<'a> {
    model: &'a Model,
    view: &'a View,
    theme: &'a Theme,
}

/// How the cores are arranged.
struct Tiles {
    rows: usize,
    bar: usize,
}

/// Width of a tile apart from its bar: the core's number, two spaces around the
/// bar, the VM's letter and a gap to the next tile.
const TILE_EXTRA: usize = 3 + 1 + 1 + 1 + 2;

impl Tiles {
    fn with_bar(cores: usize, width: usize, bar: usize) -> Self {
        let columns = ((width + 2) / (bar + TILE_EXTRA)).max(1);
        let rows = cores.div_ceil(columns);
        Self { rows, bar }
    }

    /// The widest bars that fit, or `None` if even the narrowest do not.
    fn fit(cores: usize, width: usize, rows: usize) -> Option<Self> {
        (3..=24)
            .rev()
            .map(|bar| Self::with_bar(cores, width, bar))
            .find(|tiles| tiles.rows <= rows && tiles.bar + TILE_EXTRA <= width + 2)
    }
}

impl Painter<'_> {
    fn quiet(&self) -> Style {
        Style::new().fg(self.theme.quiet)
    }

    /// Print `text` in `area`'s first line, starting `x` columns in. Returns the
    /// column after it.
    fn put(&self, buf: &mut Buffer, area: Rect, x: u16, text: &str, style: Style) -> u16 {
        if area.height == 0 || x >= area.width {
            return x;
        }
        let room = usize::from(area.width - x);
        // Without this, the text would keep the colour of what it covers.
        let style = Style::new().fg(Color::Reset).patch(style);
        buf.set_stringn(area.x + x, area.y, text, room, style).0 - area.x
    }

    fn put_right(&self, buf: &mut Buffer, area: Rect, text: &str, style: Style) {
        let width = text.chars().count() as u16;
        self.put(buf, area, area.width.saturating_sub(width), text, style);
    }

    /// Draw a title with a line behind it, and return what is below.
    fn section(&self, buf: &mut Buffer, mut area: Rect, title: &str, note: &str) -> Rect {
        let line = take_top(&mut area, 1);
        self.put(
            buf,
            line,
            0,
            &"─".repeat(line.width.into()),
            Style::new().fg(self.theme.fill(Fill::Free)),
        );
        let bold = Style::new().add_modifier(Modifier::BOLD);
        let x = self.put(buf, line, 0, title, bold);
        let x = self.put(buf, line, x, " ", Style::new());
        if !note.is_empty() {
            self.put(buf, line, x, &format!("{note} "), self.quiet());
        }
        area
    }

    /// The colour of a VM. Selecting a VM takes the colour from the others.
    fn vm_fill(&self, slot: usize) -> Fill {
        let selected = self.view.selected.and_then(|id| self.model.vms.get(&id));
        match selected {
            Some(vm) if vm.slot != slot => Fill::OtherVm,
            _ => Fill::Vm(slot),
        }
    }

    fn fills<'b>(&'b self, parts: &'b [(usize, f64)]) -> impl Iterator<Item = (Fill, f64)> + 'b {
        parts.iter().map(|&(slot, size)| (self.vm_fill(slot), size))
    }

    fn cell(&self, buf: &mut Buffer, x: u16, y: u16, cell: Cell<Fill>, steps: [char; 7]) {
        let (first, second) = (self.theme.fill(cell.first), self.theme.fill(cell.second));
        let target = &mut buf[(x, y)];
        if cell.eighths >= 8 || cell.first == cell.second {
            // Free space is only a background, so that bars also show without colour.
            if cell.first == Fill::Free {
                target.set_char(' ').set_bg(first);
            } else {
                target.set_char('█').set_fg(first);
            }
        } else {
            let step = steps[usize::from(cell.eighths) - 1];
            target.set_char(step).set_fg(first).set_bg(second);
        }
    }

    /// A horizontal bar in `area`'s first line.
    fn bar(&self, buf: &mut Buffer, area: Rect, parts: &[(usize, f64)], total: f64) {
        if area.height == 0 {
            return;
        }
        let cells = bar::cells(self.fills(parts), total, Fill::Free, area.width.into());
        for (x, cell) in (area.x..).zip(cells) {
            self.cell(buf, x, area.y, cell, ['▏', '▎', '▍', '▌', '▋', '▊', '▉']);
        }
    }

    fn header(&self, area: Rect, buf: &mut Buffer) {
        let bold = Style::new().add_modifier(Modifier::BOLD);
        let alert = bold.fg(self.theme.alert);
        let (state, style) = if let Some(problem) = &self.view.problem {
            (format!("⚠ {problem}"), alert)
        } else if self.view.paused {
            ("⏸ paused".to_owned(), alert)
        } else {
            let interval = duration(self.view.interval.as_nanos() as u64);
            (format!("every {interval}"), self.quiet())
        };
        let x = self.put(buf, area, 0, "hf-cmon", bold) + 3;

        // The state matters most. The rest gets what space is left.
        let room = usize::from(area.width.saturating_sub(x)).saturating_sub(state.chars().count());
        let mut about = String::new();
        if let Some(stats) = self.model.stats() {
            let backend = match stats.backend.as_str() {
                "kflux" => "kFlux",
                "affinity" => "CPU affinity",
                other => other,
            };
            let (vms, cores) = (self.model.vms.len(), self.model.cores.len());
            for part in [
                format!("{vms} VMs on {cores} cores"),
                format!(" · moved by {backend}"),
                format!(
                    " · Fluxion on cores {} and {}",
                    stats.control_core, stats.dataplane_core
                ),
            ] {
                if about.chars().count() + part.chars().count() + 2 > room {
                    break;
                }
                about += &part;
            }
        }
        self.put(buf, area, x, &about, self.quiet());
        if room > 0 {
            self.put_right(buf, area, &state, style);
        } else {
            self.put(buf, area, x, &state, style);
        }
    }

    fn total(&self, area: Rect, buf: &mut Buffer) {
        let (used, cores) = (self.model.used(), self.model.cores.len());
        let percent = if cores > 0 {
            used / cores as f64 * 100.0
        } else {
            0.0
        };
        // A fixed width keeps the bar in place.
        let digits = cores.to_string().len() + 2;
        let label = format!("{used:digits$.1} of {cores} cores used  {percent:3.0}% ");
        let bold = Style::new().add_modifier(Modifier::BOLD);
        let x = self.put(buf, area, 0, &label, bold);
        let mut used: Vec<_> = self
            .model
            .vms
            .values()
            .map(|vm| (vm.slot, vm.cores))
            .collect();
        used.sort_unstable_by_key(|&(slot, _)| slot);
        let bar = Rect {
            x: area.x + x,
            width: area.width.saturating_sub(x),
            ..area
        };
        self.bar(buf, bar, &used, cores as f64);
    }

    fn preferred_core_rows(&self, width: u16) -> u16 {
        let cores = self.model.cores.len().max(1);
        Tiles::with_bar(cores, width.into(), 8).rows as u16
    }

    fn cores(&self, area: Rect, buf: &mut Buffer) {
        let area = self.section(buf, area, "Cores", "share of time per VM");
        let cores = &self.model.cores;
        match Tiles::fit(cores.len(), area.width.into(), area.height.into()) {
            Some(tiles) => {
                let width = (tiles.bar + TILE_EXTRA) as u16;
                for (index, core) in cores.iter().enumerate() {
                    // Down first, then right, as in htop.
                    let tile = Rect {
                        x: area.x + (index / tiles.rows) as u16 * width,
                        y: area.y + (index % tiles.rows) as u16,
                        width: width - 2,
                        height: 1,
                    };
                    self.core_tile(tile, buf, core);
                }
            }
            None => self.core_grid(area, buf),
        }
    }

    fn core_tile(&self, tile: Rect, buf: &mut Buffer, core: &Core) {
        self.put(buf, tile, 0, &format!("{:>3}", core.id), self.quiet());
        let bar = Rect {
            x: tile.x + 4,
            width: tile.width - 6,
            ..tile
        };
        self.bar(buf, bar, &core.shares, 1.0);
        if let Some(slot) = main_vm(core) {
            let text = letter(slot).to_string();
            self.put(buf, tile, tile.width - 1, &text, Style::new());
        }
    }

    /// One cell per core, for when tiles do not fit: the letter and colour of the
    /// VM that had it the longest.
    fn core_grid(&self, area: Rect, buf: &mut Buffer) {
        const LABEL: usize = 5;
        let width = usize::from(area.width).saturating_sub(LABEL);
        // Round numbers in the labels help to find a core.
        let columns = [128, 64, 32, 16, 8]
            .into_iter()
            .find(|&columns| columns <= width)
            .unwrap_or(1);
        let rows = self.model.cores.chunks(columns);
        let hidden = rows.len().saturating_sub(area.height.into());
        for (y, row) in (0..area.height).zip(rows) {
            let line = Rect {
                y: area.y + y,
                height: 1,
                ..area
            };
            self.put(buf, line, 0, &format!("{:>4}", row[0].id), self.quiet());
            for (x, core) in (LABEL as u16..).zip(row) {
                let (text, fill) = match main_vm(core) {
                    Some(slot) => (letter(slot), self.vm_fill(slot)),
                    None => (' ', Fill::Free),
                };
                let color = self.theme.fill(fill);
                let style = Style::new().fg(Color::Black).bg(color);
                self.put(buf, line, x, &text.to_string(), style);
            }
            if hidden > 0 && y + 1 == area.height {
                let text = format!(" {hidden} more rows");
                self.put_right(buf, line, &text, self.quiet());
            }
        }
    }

    fn vms(&self, area: Rect, buf: &mut Buffer) {
        let vms = self.view.ordered(self.model);
        let rows = usize::from(area.height.saturating_sub(2));
        let selected = vms
            .iter()
            .position(|&(id, _)| Some(id) == self.view.selected);
        let first = selected.map_or(0, |index| (index + 1).saturating_sub(rows));
        let mut note = format!("by {}", self.view.sort.label());
        if vms.len() > rows && rows > 0 {
            note += &format!(" · {}–{} of {}", first + 1, first + rows, vms.len());
        }
        let mut area = self.section(buf, area, "VMs", &note);
        let head = take_top(&mut area, 1);
        if vms.is_empty() {
            let text = "No VMs yet. Start one with 'hf-ctl run'.";
            self.put(buf, head, 0, text, self.quiet());
            return;
        }

        // Leave out what matters least when the table gets narrow.
        let width = usize::from(area.width);
        let show_trend = width >= 60 + TREND;
        let show_status = width >= 58;
        let fixed = 40 + if show_status { 10 } else { 0 } + if show_trend { TREND + 2 } else { 0 };
        let name_width = width.saturating_sub(fixed).clamp(8, 32);

        let mut text = format!("     {:<name_width$}  {:<5}", "name", "class");
        if show_status {
            text += &format!("  {:<8}", "status");
        }
        text += &format!("  {:>5}  {:>9}  {:>8}", "cores", "min–max", "grants/s");
        if show_trend {
            text += "  cores used";
        }
        self.put(buf, head, 0, &text, self.quiet());

        for (index, (_, vm)) in vms.iter().enumerate().skip(first).take(rows) {
            let line = take_top(&mut area, 1);
            let mut style = Style::new();
            if Some(index) == selected {
                style = style.add_modifier(Modifier::BOLD);
                self.put(buf, line, 0, "›", style);
            }
            let color = self.theme.fill(Fill::Vm(vm.slot));
            self.put(buf, line, 1, "█", Style::new().fg(color));
            self.put(buf, line, 3, &letter(vm.slot).to_string(), style);
            let class = if vm.latency_critical { "LC" } else { "BE" };
            let mut text = format!("{:<name_width$}  {class:<5}", shorten(&vm.name, name_width));
            if show_status {
                text += &format!("  {:<8}", status(&vm.status));
            }
            let limits = format!("{}–{}", vm.guaranteed_cores, vm.max_cores);
            text += &format!(
                "  {:>5.1}  {limits:>9}  {:>8}",
                vm.cores,
                count(vm.grants_per_s)
            );
            let x = self.put(buf, line, 5, &text, style);
            if show_trend {
                let trend: String = vm.trend.iter().map(|&cores| level(cores, vm)).collect();
                // Newer VMs have fewer samples. The latest one is on the right.
                let trend = format!("{trend:>TREND$}");
                self.put(buf, line, x + 2, &trend, Style::new().fg(color));
            }
        }
    }

    fn switching(&self, area: Rect, buf: &mut Buffer) {
        let mut area = self.section(buf, area, "Core switching", "last 10 s");
        let head = take_top(&mut area, 1);
        let columns = |cells: [String; 5]| -> String {
            cells.iter().map(|cell| format!("{cell:>10}")).collect()
        };
        let names = ["rate", "average", "p50", "p90", "p99"].map(str::to_owned);
        self.put(buf, head, 14, &columns(names), self.quiet());
        let grants = format!("all grants {}/s", count(self.model.grants_per_s()));
        if head.width >= 14 + 50 + 2 + grants.chars().count() as u16 {
            self.put_right(buf, head, &grants, Style::new());
        }
        for (name, switching) in [
            ("VM to VM", self.model.transfers()),
            ("free to VM", self.model.wakes()),
        ] {
            let line = take_top(&mut area, 1);
            self.put(buf, line, 0, name, Style::new());
            let cells = match switching {
                Some(Switching {
                    per_s,
                    avg_ns,
                    p50_ns,
                    p90_ns,
                    p99_ns,
                }) => {
                    let [avg, p50, p90, p99] = [avg_ns, p50_ns, p90_ns, p99_ns].map(duration);
                    [format!("{}/s", count(per_s)), avg, p50, p90, p99]
                }
                None => ["0/s", "–", "–", "–", "–"].map(str::to_owned),
            };
            self.put(buf, line, 14, &columns(cells), Style::new());
        }
    }

    fn history(&self, area: Rect, buf: &mut Buffer) {
        let mut area = self.section(buf, area, "History", "cores used per VM");
        let axis = take_bottom(&mut area, 1);
        const LABEL: u16 = 5;
        if area.height == 0 || area.width <= LABEL {
            return;
        }
        let cores = self.model.cores.len();
        self.put(buf, area, 0, &format!("{cores:>4}"), self.quiet());
        let bottom = Rect {
            y: area.y + area.height - 1,
            height: 1,
            ..area
        };
        self.put(buf, bottom, 0, &format!("{:>4}", 0), self.quiet());

        let columns = usize::from(area.width - LABEL);
        let history = &self.model.history;
        let shown = history.len().min(columns);
        let left = area.x + LABEL + (columns - shown) as u16;
        for (x, point) in (left..).zip(history.range(history.len() - shown..)) {
            let cells = bar::cells(
                self.fills(&point.used),
                cores as f64,
                Fill::Free,
                area.height.into(),
            );
            for (up, cell) in cells.into_iter().enumerate() {
                let y = bottom.y - up as u16;
                self.cell(buf, x, y, cell, ['▁', '▂', '▃', '▄', '▅', '▆', '▇']);
            }
        }
        self.put_right(buf, axis, "now", self.quiet());
        if let (Some(oldest), Some(newest)) = (
            history.get(history.len().wrapping_sub(shown)),
            history.back(),
        ) {
            let seconds = (newest.time_ns - oldest.time_ns) / 1_000_000_000;
            if seconds > 0 && shown > 12 {
                let x = left - area.x;
                self.put(buf, axis, x, &format!("{seconds} s ago"), self.quiet());
            }
        }
    }

    fn footer(&self, area: Rect, buf: &mut Buffer) {
        let keys = [
            ("q", "quit"),
            ("space", if self.view.paused { "resume" } else { "pause" }),
            ("↑↓", "select VM"),
            ("s", "sort"),
            ("+ -", "refresh rate"),
            ("?", "help"),
        ];
        let mut x = 0;
        for (key, action) in keys {
            let bold = Style::new().add_modifier(Modifier::BOLD);
            x = self.put(buf, area, x, key, bold);
            x = self.put(buf, area, x + 1, action, self.quiet()) + 3;
        }
    }

    fn help(&self, area: Rect, buf: &mut Buffer) {
        const KEYS: [(&str, &str); 7] = [
            ("q, Ctrl-C", "quit"),
            ("space", "pause and resume"),
            ("+ and -", "refresh more or less often"),
            ("↑ ↓ or k j", "select a VM; the others turn grey"),
            ("Esc", "select none"),
            ("s", "sort VMs by age, cores used, grants or name"),
            ("?", "show or hide this help"),
        ];
        const NOTES: [&str; 13] = [
            "Shares are measured, not sampled: Fluxion records every time a",
            "vCPU gets or leaves a core.",
            "",
            "class       LC is latency critical, BE is best effort",
            "min–max     guaranteed cores and vCPUs",
            "grants      how often a vCPU got a core",
            "VM to VM    from asking one VM for a core until Fluxion has given",
            "            it to another VM",
            "free to VM  from choosing a free core until Fluxion has given it",
            "            to a VM",
            "",
            "The first eight VMs have their own colours. Any others are grey;",
            "tell them apart by their letters.",
        ];
        let mut lines: Vec<Line> = KEYS
            .iter()
            .map(|(key, action)| {
                let key = format!("{key:<12}");
                Line::from(vec![Span::styled(key, Modifier::BOLD), Span::raw(*action)])
            })
            .collect();
        lines.push(Line::default());
        lines.extend(NOTES.map(Line::raw));
        let (width, height) = (
            70.min(area.width),
            (lines.len() as u16 + 2).min(area.height),
        );
        let popup = Rect {
            x: area.x + (area.width - width) / 2,
            y: area.y + (area.height - height) / 2,
            width,
            height,
        };
        Clear.render(popup, buf);
        let block = Block::bordered()
            .title(" hf-cmon ")
            .border_style(self.quiet());
        Paragraph::new(lines).block(block).render(popup, buf);
    }
}

/// The VM that had the core the longest.
fn main_vm(core: &Core) -> Option<usize> {
    let most = core.shares.iter().max_by(|(_, a), (_, b)| a.total_cmp(b));
    most.map(|&(slot, _)| slot)
}

fn status(status: &str) -> &str {
    match status {
        "boot_pending" => "booting",
        other => other,
    }
}

fn shorten(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_owned();
    }
    let start: String = text.chars().take(width.saturating_sub(1)).collect();
    start + "…"
}

fn level(cores: f64, vm: &Vm) -> char {
    const LEVELS: [char; 9] = [' ', '▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let share = cores / vm.max_cores.max(1) as f64;
    // Any use at all shows.
    LEVELS[((share * 8.0).ceil() as usize).min(8)]
}

/// A count with at most four significant characters and a unit.
fn count(value: f64) -> String {
    match value {
        v if v >= 999_500.0 => format!("{:.1}M", v / 1e6),
        v if v >= 9_999.5 => format!("{:.0}k", v / 1e3),
        v if v >= 999.5 => format!("{:.1}k", v / 1e3),
        v if v >= 9.95 || v == 0.0 => format!("{v:.0}"),
        v => format!("{v:.1}"),
    }
}

/// Three significant digits are more than a histogram bucket can promise.
fn duration(ns: u64) -> String {
    let (value, unit) = match ns {
        0..1_000 => return format!("{ns} ns"),
        1_000..1_000_000 => (ns as f64 / 1e3, "µs"),
        1_000_000..1_000_000_000 => (ns as f64 / 1e6, "ms"),
        _ => (ns as f64 / 1e9, "s"),
    };
    if value >= 99.95 || value.fract() == 0.0 {
        format!("{value:.0} {unit}")
    } else {
        format!("{value:.1} {unit}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::tests::{stats, vm};
    use crate::theme::Background;
    use hf_ctl::core_stats::LatencyStats;

    fn view() -> View {
        View {
            interval: Duration::from_millis(500),
            paused: false,
            sort: Sort::default(),
            selected: None,
            help: false,
            problem: None,
        }
    }

    /// `cores` cores and `vms` VMs that share them, after two samples.
    fn model(cores: usize, vms: u64) -> Model {
        let sample = |busy_ms: u64, grants: u64| {
            (0..vms)
                .map(|id| {
                    let mine = (2..2 + cores).filter(|core| core % vms as usize == id as usize);
                    vm(
                        id,
                        &mine
                            .map(|core| (core, busy_ms, grants, true))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let mut model = Model::default();
        model.update(stats(0, cores, sample(0, 0)));
        let mut second = stats(1000, cores, sample(500, 700));
        second.transfers = LatencyStats {
            count: 2,
            sum_ns: 90_000,
            buckets: vec![(41_983, 1), (50_175, 1)],
        };
        model.update(second);
        model
    }

    fn screen(width: u16, height: u16, model: &Model, view: &View) -> (Buffer, String) {
        let area = Rect::new(0, 0, width, height);
        let mut buf = Buffer::empty(area);
        let theme = Theme::new(Background::Dark, true);
        draw(area, &mut buf, model, view, &theme);
        let text = (0..height)
            .map(|y| {
                let line: String = (0..width).map(|x| buf[(x, y)].symbol()).collect();
                line.trim_end().to_owned() + "\n"
            })
            .collect();
        (buf, text)
    }

    #[test]
    fn shows_every_part_on_a_common_terminal() {
        let (_, text) = screen(100, 40, &model(8, 2), &view());
        for expected in [
            "2 VMs on 8 cores",
            "4.0 of 8 cores used   50%",
            "vm-0",
            "vm-1",
            "1–4",
            "VM to VM",
            "45 µs",
            "42.0 µs",
            "50.2 µs",
            "free to VM",
            "History",
            "quit",
        ] {
            assert!(text.contains(expected), "no {expected:?} in\n{text}");
        }
    }

    #[test]
    fn no_vms_use_zero_cores() {
        let (_, text) = screen(100, 40, &model(8, 0), &view());
        assert!(text.contains("\n0.0 of 8 cores used    0%"), "{text}");
    }

    #[test]
    fn a_core_shows_the_colour_of_its_vm() {
        let (buf, text) = screen(100, 40, &model(8, 2), &view());
        let y = text
            .lines()
            .position(|line| line.starts_with("  2 "))
            .expect("tile of core 2") as u16;
        let theme = Theme::new(Background::Dark, true);
        assert_eq!(buf[(4, y)].fg, theme.fill(Fill::Vm(0)));
    }

    #[test]
    fn selecting_a_vm_greys_the_others() {
        let model = model(8, 2);
        let mut view = view();
        view.select(&model, 1);
        view.select(&model, 1);
        assert_eq!(view.selected, Some(1));
        let theme = Theme::new(Background::Dark, true);
        let painter = Painter {
            model: &model,
            view: &view,
            theme: &theme,
        };
        assert_eq!(painter.vm_fill(0), Fill::OtherVm);
        assert_eq!(painter.vm_fill(1), Fill::Vm(1));
    }

    #[test]
    fn a_selected_vm_stays_in_view() {
        let model = model(8, 30);
        let mut view = view();
        view.select(&model, -1);
        let (_, text) = screen(100, 24, &model, &view);
        assert!(text.contains("vm-29"), "{text}");
        assert!(!text.contains("vm-3 "), "{text}");
    }

    #[test]
    fn any_size_and_any_load_can_be_drawn() {
        let mut view = view();
        for (cores, vms) in [(1, 1), (8, 3), (52, 6), (512, 60)] {
            let model = model(cores, vms);
            for width in [0, 1, 7, 20, 60, 80, 131, 132, 200, 400] {
                for height in [0, 1, 2, 3, 8, 12, 24, 50, 100] {
                    view.help = !view.help;
                    screen(width, height, &model, &view);
                }
            }
        }
        view.problem = Some("cannot connect".to_owned());
        let (_, text) = screen(40, 10, &Model::default(), &view);
        assert!(text.contains("cannot connect"), "{text}");
    }

    #[test]
    fn numbers_are_short() {
        assert_eq!(
            [0.0, 0.25, 12.3, 1_234.0, 45_678.0, 2_500_000.0].map(count),
            ["0", "0.2", "12", "1.2k", "46k", "2.5M"]
        );
        assert_eq!(
            [850, 42_100, 137_000, 500_000_000, 2_000_000_000].map(duration),
            ["850 ns", "42.1 µs", "137 µs", "500 ms", "2 s"]
        );
        assert_eq!(shorten("a-long-name", 6), "a-lon…");
    }
}
