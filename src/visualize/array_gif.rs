use super::{
    BACKGROUND, ColorLimits, INK, ImageView, NumericRange, array_plot, image_values,
    register_plot_font, save_plot_file, viridis,
};
use crate::plot_axes::PlotAxis;
use anyhow::{Context, Result, ensure};
use gif::{DisposalMethod, Encoder, Frame, Repeat};
use std::collections::HashMap;
use std::io::{BufWriter, Write};
use std::path::Path;

pub(crate) struct AnimationFrame<Read> {
    pub title: String,
    pub axes: [PlotAxis; 2],
    pub read: Read,
}

pub(crate) fn save_viridis_animation<Read: FnOnce() -> Result<Vec<f64>>>(
    path: &Path,
    fps: f64,
    view: ImageView,
    value_label: &str,
    limits: ColorLimits,
    frames: impl Iterator<Item = Result<AnimationFrame<Read>>> + Clone,
) -> Result<()> {
    ensure!(
        fps.is_finite() && fps > 0.0 && fps <= 100.0,
        "--fps must be greater than 0 and at most 100."
    );
    let frame_duration = 100.0 / fps;
    ensure!(
        frame_duration <= f64::from(u16::MAX),
        "--fps is too low for a GIF frame delay."
    );

    register_plot_font()?;
    let mut layout = array_plot::Layout::default();
    let (mut min, mut max) = (f64::INFINITY, f64::NEG_INFINITY);
    // Measure the labels and any automatic limits across the range before encoding.
    // Only one slice's values are in memory at any time.
    for frame in frames.clone() {
        let AnimationFrame { title, axes, read } = frame?;
        layout.include_labels(view, &title, &axes)?;
        if limits.min.is_none() || limits.max.is_none() {
            let data =
                read().with_context(|| format!("Failed to measure color limits for '{title}'"))?;
            if let Some(range) = NumericRange::from_values(image_values(&data, view)?) {
                min = min.min(range.min);
                max = max.max(range.max);
            }
        }
    }
    let scale = limits.scale([min, max].into_iter());
    layout.include_legend(value_label, scale)?;
    let (width, height) = layout.size(view)?;
    let width = u16::try_from(width).context("Plot is too wide for GIF export")?;
    let height = u16::try_from(height).context("Plot is too tall for GIF export")?;

    // A single palette keeps equal values the same color across frames.
    let palette = plot_palette();
    let mut indices: HashMap<[u8; 3], u8> = palette
        .iter()
        .copied()
        .enumerate()
        .map(|(index, color)| (color, index as u8))
        .collect();
    save_plot_file(path, |file| {
        let mut encoder =
            Encoder::new(BufWriter::new(file), width, height, palette.as_flattened())?;
        encoder.set_repeat(Repeat::Infinite)?;
        let mut timing_error = 0.0;
        for frame in frames {
            let AnimationFrame { title, axes, read } = frame?;
            let data = read().with_context(|| format!("Failed to read GIF frame '{title}'"))?;
            let (pixels, _) =
                array_plot::render_frame(&data, view, &title, &axes, value_label, scale, &layout)
                    .with_context(|| format!("Failed to render GIF frame '{title}'"))?;
            let pixels: Vec<u8> = pixels
                .as_chunks::<3>()
                .0
                .iter()
                .map(|&color| {
                    *indices
                        .entry(color)
                        .or_insert_with(|| closest_color(color, &palette))
                })
                .collect();
            let mut frame = Frame::from_indexed_pixels(width, height, pixels, None);
            // Carry rounding forward to keep the average rate close to the requested FPS.
            let delay = (frame_duration + timing_error).round();
            timing_error += frame_duration - delay;
            frame.delay = delay as u16;
            frame.dispose = DisposalMethod::Keep;
            encoder
                .write_frame(&frame)
                .with_context(|| format!("Failed to encode GIF frame '{title}'"))?;
        }
        encoder.into_inner()?.flush()?;
        Ok(())
    })
    .with_context(|| format!("Failed to export GIF to '{}'", path.display()))
}

fn plot_palette() -> Vec<[u8; 3]> {
    const VIRIDIS_COLORS: usize = 224;
    const TEXT_SHADES: u16 = 31;
    let background = [BACKGROUND.0, BACKGROUND.1, BACKGROUND.2];
    let ink = [INK.0, INK.1, INK.2];
    let shades = (0..TEXT_SHADES).map(|shade| {
        std::array::from_fn(|channel| {
            let bg = u16::from(background[channel]);
            let ink = u16::from(ink[channel]);
            let last = TEXT_SHADES - 1;
            ((bg * (last - shade) + ink * shade) / last) as u8
        })
    });
    (0..VIRIDIS_COLORS)
        .map(|index| viridis(index as f64 / (VIRIDIS_COLORS - 1) as f64))
        .chain(shades)
        .chain(std::iter::once([0; 3]))
        .collect()
}

fn closest_color(color: [u8; 3], palette: &[[u8; 3]]) -> u8 {
    palette
        .iter()
        .enumerate()
        .min_by_key(|(_, candidate)| {
            color
                .into_iter()
                .zip(candidate.iter().copied())
                .map(|(actual, entry)| (i32::from(actual) - i32::from(entry)).pow(2))
                .sum::<i32>()
        })
        .expect("plot palette is nonempty")
        .0 as u8
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn a_late_frame_error_preserves_the_existing_output() {
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("animation.gif");
        fs::write(&output, b"previous animation").unwrap();
        let view = ImageView {
            width: 1,
            height: 1,
            stride_x: 1,
            stride_y: 1,
        };
        let limits = ColorLimits::new(Some(0.0), Some(2.0)).unwrap();
        let frames = (0..2).map(|index| {
            Ok(AnimationFrame {
                title: format!("Example (time={index})"),
                axes: [PlotAxis::indices("x", 1), PlotAxis::indices("y", 1)],
                read: move || {
                    ensure!(index == 0, "slice data is unreadable");
                    Ok(vec![1.0])
                },
            })
        });

        let error =
            save_viridis_animation(&output, 5.0, view, "Value", limits, frames).unwrap_err();
        assert!(format!("{error:#}").contains("Failed to read GIF frame 'Example (time=1)'"));
        assert_eq!(fs::read(&output).unwrap(), b"previous animation");
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }
}
