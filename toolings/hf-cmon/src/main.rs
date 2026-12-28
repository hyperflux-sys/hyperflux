//! hf-cmon: a live view of how VMs share the cores that Fluxion manages.
//!
//! One thread waits for keys and, once per refresh, asks Fluxion for its running
//! totals over one open connection. It draws only when something has changed.

use std::io::{self, BufWriter, IsTerminal, Stdout, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Parser;
use hf_ctl::client::{Client, DEFAULT_SOCKET};
use hf_ctl::core_stats::CoreStats;
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::crossterm::terminal::{
    BeginSynchronizedUpdate, EndSynchronizedUpdate, EnterAlternateScreen, LeaveAlternateScreen,
    disable_raw_mode, enable_raw_mode,
};
use ratatui::crossterm::{cursor, execute, queue};

use model::Model;
use theme::{Background, Theme};
use ui::{Sort, View};

mod bar;
mod model;
mod placement;
mod theme;
mod ui;

#[derive(Parser)]
#[command(
    name = "hf-cmon",
    version,
    about = "Show live how VMs share the cores that Fluxion manages"
)]
struct Cli {
    /// Fluxion's control socket
    #[arg(long, default_value = DEFAULT_SOCKET)]
    socket: PathBuf,

    /// Time between updates, in milliseconds
    #[arg(long, default_value_t = 500, value_parser = clap::value_parser!(u64).range(50..=60_000))]
    interval: u64,

    /// The background of your terminal
    #[arg(long, value_enum, default_value_t = Background::Dark)]
    theme: Background,
}

/// How long a silent daemon may keep the keys from working.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(1);
/// The second sample comes early, so that the first rates do too.
const FIRST_INTERVAL: Duration = Duration::from_millis(100);
/// Refresh intervals that `+` and `-` step through.
const INTERVALS_MS: [u64; 8] = [50, 100, 200, 500, 1000, 2000, 5000, 10_000];

/// Gets answers from the daemon and reconnects when it has to.
struct Source {
    socket: PathBuf,
    client: Option<Client>,
}

impl Source {
    fn sample(&mut self) -> Result<CoreStats, String> {
        let client = match &mut self.client {
            Some(client) => client,
            none => none.insert(
                Client::connect(&self.socket, ANSWER_TIMEOUT).map_err(|error| error.to_string())?,
            ),
        };
        match client.request(&CoreStats::command()) {
            Ok(answer) => CoreStats::parse(&answer),
            Err(error) => {
                self.client = None;
                Err(error.to_string())
            }
        }
    }
}

type Screen = Terminal<CrosstermBackend<BufWriter<Stdout>>>;

fn open_screen() -> io::Result<Screen> {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        close_screen();
        default_hook(info);
    }));
    enable_raw_mode()?;
    execute!(io::stdout(), EnterAlternateScreen, cursor::Hide)?;
    // Large enough to send most updates to the terminal with one write.
    let writer = BufWriter::with_capacity(64 * 1024, io::stdout());
    Terminal::new(CrosstermBackend::new(writer))
}

/// Give the terminal back. There is nothing left to do if that fails.
fn close_screen() {
    let _ = execute!(io::stdout(), LeaveAlternateScreen, cursor::Show);
    let _ = disable_raw_mode();
}

struct App {
    source: Source,
    model: Model,
    view: View,
    theme: Theme,
}

/// What a key press leads to.
#[derive(Debug, PartialEq, Eq)]
enum Action {
    Nothing,
    Draw,
    Quit,
}

impl App {
    fn sample(&mut self) {
        match self.source.sample() {
            Ok(stats) => {
                self.model.update(stats);
                self.view.problem = None;
                let selected = self.view.selected;
                self.view.selected = selected.filter(|id| self.model.vms.contains_key(id));
            }
            Err(error) => {
                let lost = self.source.client.is_none();
                let problem = if lost {
                    "Fluxion does not answer"
                } else {
                    &error
                };
                self.view.problem = Some(format!("{problem}; trying again"));
            }
        }
    }

    fn draw(&self, screen: &mut Screen) -> io::Result<()> {
        // The terminal shows the whole update at once if it supports that.
        queue!(screen.backend_mut(), BeginSynchronizedUpdate)?;
        screen.draw(|frame| {
            let area = frame.area();
            ui::draw(
                area,
                frame.buffer_mut(),
                &self.model,
                &self.view,
                &self.theme,
            );
        })?;
        queue!(screen.backend_mut(), EndSynchronizedUpdate)?;
        Write::flush(screen.backend_mut())
    }

    fn on_key(&mut self, key: KeyEvent) -> Action {
        if key.kind == KeyEventKind::Release {
            return Action::Nothing;
        }
        let view = &mut self.view;
        match key.code {
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                return Action::Quit;
            }
            KeyCode::Char('q') => return Action::Quit,
            KeyCode::Char(' ') => view.paused = !view.paused,
            KeyCode::Char('+' | '=') => view.interval = step_interval(view.interval, false),
            KeyCode::Char('-') => view.interval = step_interval(view.interval, true),
            KeyCode::Char('s') => view.sort = view.sort.next(),
            KeyCode::Char('?' | 'h') => view.help = !view.help,
            KeyCode::Down | KeyCode::Char('j') => view.select(&self.model, 1),
            KeyCode::Up | KeyCode::Char('k') => view.select(&self.model, -1),
            KeyCode::Esc if view.help => view.help = false,
            KeyCode::Esc => view.selected = None,
            _ => return Action::Nothing,
        }
        Action::Draw
    }

    fn run(&mut self, screen: &mut Screen) -> io::Result<()> {
        let mut last_sample = Instant::now();
        let mut interval = FIRST_INTERVAL.min(self.view.interval);
        self.draw(screen)?;
        loop {
            // Handle everything that has already happened, then draw once.
            let mut draw = false;
            let mut wait = if self.view.paused {
                Duration::MAX
            } else {
                interval.saturating_sub(last_sample.elapsed())
            };
            while wait_for_event(wait)? {
                wait = Duration::ZERO;
                let action = match event::read()? {
                    Event::Key(key) => self.on_key(key),
                    Event::Resize(..) => Action::Draw,
                    _ => Action::Nothing,
                };
                match action {
                    Action::Quit => return Ok(()),
                    Action::Draw => draw = true,
                    Action::Nothing => {}
                }
            }
            if !self.view.paused && last_sample.elapsed() >= interval {
                last_sample = Instant::now();
                interval = self.view.interval;
                self.sample();
                draw = true;
            }
            interval = interval.min(self.view.interval);
            if draw {
                self.draw(screen)?;
            }
        }
    }
}

fn wait_for_event(wait: Duration) -> io::Result<bool> {
    if wait == Duration::MAX {
        // `poll` has no "forever", and `read` would do the waiting anyway.
        return Ok(true);
    }
    event::poll(wait)
}

fn step_interval(interval: Duration, longer: bool) -> Duration {
    let ms = interval.as_millis() as u64;
    let next = if longer {
        INTERVALS_MS.into_iter().find(|&step| step > ms)
    } else {
        INTERVALS_MS.into_iter().rev().find(|&step| step < ms)
    };
    Duration::from_millis(next.unwrap_or(ms))
}

fn has_true_color() -> bool {
    std::env::var("COLORTERM").is_ok_and(|value| value == "truecolor" || value == "24bit")
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if !io::stdout().is_terminal() {
        eprintln!(
            "Error: hf-cmon draws on a terminal, and its output is not one.\n\
             For scripts, 'hf-ctl --socket {} core-stats' prints the same numbers as JSON.",
            cli.socket.display()
        );
        return ExitCode::FAILURE;
    }
    let mut source = Source {
        socket: cli.socket,
        client: None,
    };
    // The first answer comes before the screen opens, so that a wrong socket or an
    // old daemon leaves an ordinary error message.
    let first = match source.sample() {
        Ok(stats) => stats,
        Err(error) => {
            eprintln!("Error: {error}");
            return ExitCode::FAILURE;
        }
    };
    placement::leave_vm_cores(&first);

    let mut app = App {
        source,
        model: Model::default(),
        view: View {
            interval: Duration::from_millis(cli.interval),
            paused: false,
            sort: Sort::default(),
            selected: None,
            help: false,
            problem: None,
        },
        theme: Theme::new(cli.theme, has_true_color()),
    };
    app.model.update(first);
    let result = open_screen().and_then(|mut screen| app.run(&mut screen));
    close_screen();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: cannot use the terminal: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_interval_steps_through_round_values() {
        let ms = Duration::from_millis;
        assert_eq!(step_interval(ms(500), true), ms(1000));
        assert_eq!(step_interval(ms(500), false), ms(200));
        assert_eq!(step_interval(ms(300), false), ms(200));
        assert_eq!(step_interval(ms(50), false), ms(50));
        assert_eq!(step_interval(ms(60_000), true), ms(60_000));
    }

    #[test]
    fn the_command_line_is_valid() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }
}
