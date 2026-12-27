//! Colours. The eight VM colours keep neighbours apart for colour-blind readers
//! too, in this order, which is why they are not generated.

use clap::ValueEnum;
use ratatui::style::Color;

use crate::model::COLORED_SLOTS;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Background {
    Dark,
    Light,
}

/// What a part of a bar stands for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fill {
    Vm(usize),
    /// A VM that the user did not select.
    OtherVm,
    Free,
}

pub struct Theme {
    vms: [Color; COLORED_SLOTS],
    /// VMs without a colour of their own.
    other: Color,
    free: Color,
    /// Titles, axes and other text that should stay in the background.
    pub quiet: Color,
    pub alert: Color,
}

impl Theme {
    pub fn new(background: Background, true_color: bool) -> Self {
        // Each colour comes with its stand-in among the 256 colours that nearly
        // every terminal has. The closest ones would make two VMs look the same.
        let color = |(rgb, indexed)| {
            if true_color {
                Color::from_u32(rgb)
            } else {
                Color::Indexed(indexed)
            }
        };
        match background {
            Background::Dark => Self {
                vms: [
                    (0x338ced, 33),
                    (0xe76624, 166),
                    (0x00a888, 36),
                    (0xd28e05, 136),
                    (0xe24d8b, 168),
                    (0x0aac23, 34),
                    (0x9887ef, 105),
                    (0xeb6263, 167),
                ]
                .map(color),
                other: color((0x898781, 245)),
                free: color((0x383835, 237)),
                quiet: color((0x898781, 245)),
                alert: color((0xfab219, 214)),
            },
            Background::Light => Self {
                vms: [
                    (0x257de0, 32),
                    (0xf47230, 202),
                    (0x00b894, 36),
                    (0xf2a600, 178),
                    (0xee7fac, 211),
                    (0x008a17, 28),
                    (0x6a4ce2, 62),
                    (0xec4647, 167),
                ]
                .map(color),
                other: color((0x898781, 245)),
                free: color((0xe1e0d9, 254)),
                quiet: color((0x6b6a64, 242)),
                alert: color((0xb85c00, 130)),
            },
        }
    }

    pub fn fill(&self, fill: Fill) -> Color {
        match fill {
            Fill::Vm(slot) => self.vms.get(slot).copied().unwrap_or(self.other),
            Fill::OtherVm => self.other,
            Fill::Free => self.free,
        }
    }
}

/// The letter that stands for a VM next to its colour.
pub fn letter(slot: usize) -> char {
    ('a'..='z').chain('A'..='Z').nth(slot).unwrap_or('*')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn letters_run_out_gracefully() {
        assert_eq!([letter(0), letter(26), letter(51)], ['a', 'A', 'Z']);
        assert_eq!([letter(52), letter(1000)], ['*', '*']);
    }
}
