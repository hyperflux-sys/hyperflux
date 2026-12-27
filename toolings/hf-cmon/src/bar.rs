//! Bars made of several parts, drawn in terminal cells with a resolution of 1/8.

/// One cell of a bar: `eighths` of it, 1 to 8, show `first` and the rest `second`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cell<T> {
    pub first: T,
    pub eighths: u8,
    pub second: T,
}

/// Lay out `parts` one after another over `cells` cells that stand for `total`.
/// What they leave free is `rest`. Equal neighbours count as one part.
///
/// A cell has two colours. If more than two parts meet in one, it shows the two
/// largest.
pub fn cells<T: Copy + PartialEq>(
    parts: impl IntoIterator<Item = (T, f64)>,
    total: f64,
    rest: T,
    cells: usize,
) -> Vec<Cell<T>> {
    let end = cells * 8;
    // The parts as ends in eighths. Rounding the sum, not each part, keeps the
    // bar's length right however many parts there are.
    let mut sum = 0.0;
    let mut ends: Vec<(T, usize)> = Vec::new();
    for (part, size) in parts {
        sum += size.max(0.0);
        let to = if total > 0.0 {
            ((sum / total * end as f64).round() as usize).min(end)
        } else {
            0
        };
        match ends.last_mut() {
            Some((last, last_end)) if *last == part => *last_end = to,
            _ => ends.push((part, to)),
        }
    }
    ends.push((rest, end));

    let mut current = 0;
    (0..cells)
        .map(|cell| {
            let (from, to) = (cell * 8, cell * 8 + 8);
            while ends[current].1 <= from {
                current += 1;
            }
            let mut pieces: Vec<(T, usize)> = Vec::with_capacity(2);
            let mut at = from;
            for &(part, part_end) in &ends[current..] {
                let piece = part_end.min(to).saturating_sub(at);
                if piece > 0 {
                    pieces.push((part, piece));
                    at += piece;
                }
                if at == to {
                    break;
                }
            }
            while pieces.len() > 2 {
                let smallest = (0..pieces.len()).min_by_key(|&i| pieces[i].1).unwrap_or(0);
                pieces.remove(smallest);
            }
            match pieces[..] {
                [(first, a), (second, b), ..] => Cell {
                    first,
                    eighths: ((a * 8 + (a + b) / 2) / (a + b)).clamp(1, 7) as u8,
                    second,
                },
                _ => Cell {
                    first: pieces[0].0,
                    eighths: 8,
                    second: rest,
                },
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(parts: &[(char, f64)], total: f64, n: usize) -> String {
        cells(parts.iter().copied(), total, '.', n)
            .iter()
            .map(|cell| match cell.eighths {
                8 => cell.first.to_string(),
                eighths => format!("[{}{eighths}{}]", cell.first, cell.second),
            })
            .collect()
    }

    #[test]
    fn parts_follow_each_other_and_the_rest_is_free() {
        assert_eq!(text(&[('a', 1.0), ('b', 2.0)], 4.0, 4), "abb.");
        assert_eq!(text(&[('a', 0.5)], 1.0, 1), "[a4.]");
        assert_eq!(text(&[('a', 1.5), ('b', 0.5)], 4.0, 4), "a[a4b]..");
    }

    #[test]
    fn a_crowded_cell_shows_its_two_largest_parts() {
        assert_eq!(
            text(&[('a', 0.5), ('b', 0.125), ('c', 0.375)], 1.0, 1),
            "[a5c]"
        );
    }

    #[test]
    fn odd_sizes_never_overflow() {
        assert_eq!(text(&[], 0.0, 2), "..");
        assert_eq!(text(&[('a', 9.0), ('b', 9.0)], 4.0, 2), "aa");
        assert_eq!(text(&[('a', -1.0), ('b', 4.0)], 4.0, 2), "bb");
        assert_eq!(text(&[('a', 0.001)], 4.0, 2), "..");
        // Many small parts add up to the right length.
        let many = [('a', 0.01); 100];
        assert_eq!(text(&many, 2.0, 2), "a.");
    }
}
