//! A falling confetti celebration, drawn over the whole screen.

use rand::RngExt;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Style};
use ratatui::widgets::{Paragraph, Widget};

/// A falling confetti celebration, drawn over the whole screen.
#[derive(Debug)]
pub(crate) struct Confetti {
    frame: u8,
    particles: Vec<(u16, u16, char)>,
}

impl Confetti {
    const DURATION: u8 = 60;
    const PARTICLES: usize = 128;

    /// Starts a new celebration.
    pub(crate) fn new() -> Self {
        let mut rng = rand::rng();
        let particles = (0..Self::PARTICLES)
            .map(|_| {
                let x = rng.random_range(0..=1000);
                let y = rng.random_range(0..=1000);
                let symbol = match rng.random_range(0..3) {
                    0 => '*',
                    1 => '+',
                    _ => '·',
                };
                (x, y, symbol)
            })
            .collect();
        Self {
            frame: 0,
            particles,
        }
    }

    /// Advances the animation; `true` while it is still visible.
    pub(crate) fn tick(&mut self) -> bool {
        let mut rng = rand::rng();
        for (x, _, _) in &mut self.particles {
            match rng.random_range(0..3) {
                0 => *x = x.saturating_sub(1),
                1 => *x = x.saturating_add(1).min(1000),
                _ => {}
            }
        }
        self.frame = self.frame.saturating_add(1);
        self.frame < Self::DURATION
    }
}

impl Widget for Confetti {
    fn render(self, area: Rect, buf: &mut Buffer) {
        (&self).render(area, buf)
    }
}

impl Widget for &Confetti {
    fn render(self, area: Rect, buf: &mut Buffer) {
        for (index, &(base_x, base_y, symbol)) in self.particles.iter().enumerate() {
            let x = u32::from(base_x).saturating_mul(u32::from(area.width.max(1))) / 1001;
            let upper_height = area.height.max(1).div_ceil(2);
            let y = (u32::from(base_y).saturating_mul(u32::from(upper_height)) / 1001)
                .saturating_add(u32::from(self.frame));
            if y >= u32::from(area.height) {
                continue;
            }
            let color = match index % 4 {
                0 => Color::Yellow,
                1 => Color::Green,
                2 => Color::Cyan,
                _ => Color::Magenta,
            };
            let particle_area = Rect::new(
                area.x.saturating_add(x as u16),
                area.y.saturating_add(y as u16),
                1,
                1,
            );
            Paragraph::new(symbol.to_string())
                .style(Style::default().fg(color))
                .render(particle_area, buf);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_confetti_advances_and_expires() {
        let mut confetti = Confetti::new();
        assert_eq!(confetti.frame, 0);
        assert!(confetti.tick());
        assert_eq!(confetti.frame, 1);

        for _ in 1..Confetti::DURATION {
            confetti.tick();
        }

        assert_eq!(confetti.frame, Confetti::DURATION);
        assert!(!confetti.tick());
    }
}
