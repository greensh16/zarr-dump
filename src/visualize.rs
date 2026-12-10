mod array_gif;
mod array_plot;

pub(crate) use array_gif::{AnimationFrame, save_viridis_animation};

use crate::plot_axes::PlotAxis;
use anyhow::{Context, Result, anyhow, bail};
use minifb::{Key, KeyRepeat, Window, WindowOptions};
use plotters::prelude::{BitMapBackend, ChartBuilder, Circle, Color, IntoDrawingArea, RGBColor};
use plotters::style::{FontStyle, IntoFont, register_font};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use tempfile::NamedTempFile;

const PLOT_FONT: &str = "Atkinson Hyperlegible";
const BACKGROUND: RGBColor = RGBColor(250, 252, 255);
const INK: RGBColor = RGBColor(30, 41, 59);

#[derive(Debug, Clone, Copy)]
pub struct ImageView {
    pub width: usize,
    pub height: usize,
    pub stride_y: usize,
    pub stride_x: usize,
}

#[derive(Debug, Clone)]
pub struct SliceDimension {
    pub name: String,
    /// Current index (inclusive)
    pub index: u64,
    /// Maximum index (inclusive)
    pub max: u64,
}

pub fn show_viridis_image(
    title: &str,
    data: &[f64],
    view: ImageView,
    limits: ColorLimits,
) -> Result<()> {
    let buffer = viridis_pixels(data, view, limits)?;
    show_image(title, &buffer, view.width, view.height)
}

pub(crate) fn save_viridis_image(
    path: &Path,
    data: &[f64],
    view: ImageView,
    title: &str,
    axes: &[PlotAxis; 2],
    value_label: &str,
    limits: ColorLimits,
) -> Result<()> {
    let (pixels, size) = array_plot::render(data, view, title, axes, value_label, limits)?;
    save_png(path, &pixels, size)
}

fn viridis_pixels(data: &[f64], view: ImageView, limits: ColorLimits) -> Result<Vec<u32>> {
    let size = view
        .width
        .checked_mul(view.height)
        .context("Image dimensions overflow")?;
    let mut buffer = vec![0; size];
    render_viridis_into_buffer(data, view, limits, &mut buffer)?;
    Ok(buffer)
}

fn show_image(title: &str, buffer: &[u32], width: usize, height: usize) -> Result<()> {
    let mut window = Window::new(title, width, height, WindowOptions::default())
        .context("Failed to create plot window")?;
    window.set_target_fps(60);
    while window.is_open() {
        if window.is_key_down(Key::Escape) || window.is_key_down(Key::Q) {
            break;
        }

        window
            .update_with_buffer(buffer, width, height)
            .context("Failed to update window buffer")?;
    }

    Ok(())
}

pub(crate) fn plot_scatter(
    title: &str,
    columns: [&str; 2],
    points: &[(f64, f64)],
    output: Option<&Path>,
) -> Result<()> {
    const SIZE: (u32, u32) = (1000, 650);
    let title = clean_plot_label(title);
    let x = clean_plot_label(columns[0]);
    let y = clean_plot_label(columns[1]);
    let bitmap = render_scatter(&title, [&x, &y], points, SIZE)?;
    match output {
        Some(path) => save_png(path, &bitmap, SIZE),
        None => {
            let (pixels, _) = bitmap.as_chunks::<3>();
            let pixels: Vec<_> = pixels.iter().map(|&[r, g, b]| rgb_u32(r, g, b)).collect();
            show_image(&title, &pixels, SIZE.0 as usize, SIZE.1 as usize)
        }
    }
}

fn clean_plot_label(label: &str) -> String {
    label
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

fn register_plot_font() -> Result<()> {
    register_font(
        PLOT_FONT,
        FontStyle::Normal,
        include_bytes!("assets/AtkinsonHyperlegible-Regular.ttf"),
    )
    .map_err(|_| anyhow!("Failed to load the plot label font"))
}

fn save_png(path: &Path, pixels: &[u8], size: (u32, u32)) -> Result<()> {
    save_plot_file(path, |file| {
        let mut encoder = png::Encoder::new(BufWriter::new(file), size.0, size.1);
        encoder.set_color(png::ColorType::Rgb);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder
            .write_header()
            .with_context(|| format!("Failed to write PNG header for '{}'", path.display()))?;
        {
            let mut stream = writer.stream_writer()?;
            stream
                .write_all(pixels)
                .with_context(|| format!("Failed to encode plot for '{}'", path.display()))?;
            stream.finish()?;
        }
        writer.finish()?;
        Ok(())
    })
}

fn save_plot_file(path: &Path, encode: impl FnOnce(&mut File) -> Result<()>) -> Result<()> {
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut temporary = NamedTempFile::new_in(directory)
        .with_context(|| format!("Failed to create plot output in '{}'", directory.display()))?;
    encode(temporary.as_file_mut())?;
    temporary
        .persist(path)
        .map_err(|err| err.error)
        .with_context(|| format!("Failed to save plot to '{}'", path.display()))?;
    println!("Saved plot to {}", path.display());
    Ok(())
}

fn render_scatter(
    title: &str,
    columns: [&str; 2],
    points: &[(f64, f64)],
    size: (u32, u32),
) -> Result<Vec<u8>> {
    register_plot_font()?;
    let x_axis = NumericRange::from_values(points.iter().map(|&(x, _)| x))
        .context("No finite x values to plot")?
        .padded();
    let y_axis = NumericRange::from_values(points.iter().map(|&(_, y)| y))
        .context("No finite y values to plot")?
        .padded();
    let accent = RGBColor(2, 105, 158);
    let mut rgb = vec![0; size.0 as usize * size.1 as usize * 3];

    {
        let root = BitMapBackend::with_buffer(&mut rgb, size).into_drawing_area();
        root.fill(&BACKGROUND)?;
        let mut chart = ChartBuilder::on(&root)
            .caption(title, (PLOT_FONT, 24).into_font().color(&INK))
            .margin(25)
            .x_label_area_size(54)
            .y_label_area_size(158)
            .build_cartesian_2d(0.0..1.0, 0.0..1.0)?;
        chart
            .configure_mesh()
            .x_desc(columns[0])
            .y_desc(columns[1])
            .x_labels(6)
            .y_labels(6)
            .x_label_formatter(&|position| x_axis.label(*position))
            .y_label_formatter(&|position| y_axis.label(*position))
            .label_style((PLOT_FONT, 15).into_font().color(&INK))
            .axis_desc_style((PLOT_FONT, 18).into_font().color(&INK))
            .axis_style(INK.mix(0.75))
            .bold_line_style(RGBColor(205, 219, 233))
            .light_line_style(RGBColor(232, 239, 246))
            .draw()?;
        chart.draw_series(points.iter().map(|&(x, y)| {
            Circle::new(
                (x_axis.position(x), y_axis.position(y)),
                3,
                accent.mix(0.8).filled(),
            )
        }))?;
        root.present()?;
    }

    Ok(rgb)
}

#[derive(Clone, Copy)]
struct NumericRange {
    min: f64,
    max: f64,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ColorLimits {
    min: Option<f64>,
    max: Option<f64>,
}

impl ColorLimits {
    pub(crate) fn new(min: Option<f64>, max: Option<f64>) -> Result<Self> {
        anyhow::ensure!(min.is_none_or(f64::is_finite), "--vmin must be finite.");
        anyhow::ensure!(max.is_none_or(f64::is_finite), "--vmax must be finite.");
        anyhow::ensure!(
            min.zip(max).is_none_or(|(min, max)| min < max),
            "--vmin must be less than --vmax."
        );
        Ok(Self { min, max })
    }

    fn scale(self, values: impl Iterator<Item = f64>) -> Option<ColorScale> {
        if let (Some(min), Some(max)) = (self.min, self.max) {
            return Some(ColorScale {
                range: NumericRange { min, max },
                constant_position: 0.0,
            });
        }

        let observed = NumericRange::from_values(values)?;
        let mut range = NumericRange {
            min: self.min.unwrap_or(observed.min),
            max: self.max.unwrap_or(observed.max),
        };
        // If every value is beyond the supplied limit, leave room on the
        // automatic side so the slice can still use the requested endpoint.
        if range.min >= range.max {
            if let Some(min) = self.min {
                range.max = NumericRange { min, max: min }.padded().max;
            } else if let Some(max) = self.max {
                range.min = NumericRange { min: max, max }.padded().min;
            }
        }
        Some(ColorScale {
            range,
            constant_position: if self.max.is_some() { 1.0 } else { 0.0 },
        })
    }
}

#[derive(Clone, Copy)]
struct ColorScale {
    range: NumericRange,
    constant_position: f64,
}

impl ColorScale {
    fn color(self, position: f64) -> [u8; 3] {
        if self.range.min == self.range.max {
            viridis(self.constant_position)
        } else {
            viridis(position)
        }
    }
}

impl NumericRange {
    fn from_values(values: impl Iterator<Item = f64>) -> Option<Self> {
        let (min, max) = values
            .filter(|v| v.is_finite())
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(min, max), value| {
                (min.min(value), max.max(value))
            });
        min.is_finite().then_some(Self { min, max })
    }

    fn padded(self) -> Self {
        let Self { min, max } = self;
        let margin = if min == max {
            if min == 0.0 {
                1.0
            } else {
                (min.abs() / 20.0).max(f64::from_bits(1))
            }
        } else {
            // Divide first to keep the padding finite even when the full span overflows.
            max / 20.0 - min / 20.0
        };
        Self {
            min: (min - margin).max(-f64::MAX),
            max: (max + margin).min(f64::MAX),
        }
    }

    fn position(&self, value: f64) -> f64 {
        if self.min == self.max {
            return 0.0;
        }
        let span = self.max - self.min;
        if span.is_finite() {
            (value - self.min) / span
        } else {
            (value / 2.0 - self.min / 2.0) / (self.max / 2.0 - self.min / 2.0)
        }
    }

    fn value_at(&self, position: f64) -> f64 {
        let span = self.max - self.min;
        if position == 0.0 {
            self.min
        } else if position == 1.0 {
            self.max
        } else if span.is_finite() {
            (self.min + position * span).clamp(self.min, self.max)
        } else {
            self.min * (1.0 - position) + self.max * position
        }
    }

    fn label(&self, position: f64) -> String {
        let value = self.value_at(position);
        if value == 0.0 {
            return "0".to_owned();
        }
        if self.min == self.max {
            return if (1e-3..1e6).contains(&value.abs()) {
                value.to_string()
            } else {
                format!("{value:e}")
            };
        }
        let step = (self.max - self.min) / 5.0;
        if (1e-3..1e6).contains(&value.abs()) && step >= 1e-10 {
            let digits = (-step.log10()).ceil().clamp(0.0, 10.0) as usize;
            format!("{value:.digits$}")
        } else {
            let digits = (value.abs().log10() - step.log10()).ceil().clamp(3.0, 16.0) as usize;
            format!("{value:.digits$e}")
        }
    }
}

pub fn show_viridis_image_with_navigation<F>(
    title_base: &str,
    mut data: Vec<f64>,
    view: ImageView,
    mut dims: Vec<SliceDimension>,
    limits: ColorLimits,
    mut fetch: F,
) -> Result<()>
where
    F: FnMut(&[SliceDimension]) -> Result<Vec<f64>>,
{
    if dims.is_empty() {
        return show_viridis_image(title_base, &data, view, limits);
    }

    let mut active_dim = 0usize;

    let mut window = Window::new(
        &format_title(title_base, &dims, active_dim),
        view.width,
        view.height,
        WindowOptions::default(),
    )
    .with_context(|| "Failed to create window (is an X server available, and is $DISPLAY set?)")?;
    window.set_target_fps(60);

    let mut buffer = vec![0u32; view.width * view.height];
    render_viridis_into_buffer(&data, view, limits, &mut buffer)?;

    while window.is_open() {
        if window.is_key_down(Key::Escape) || window.is_key_down(Key::Q) {
            break;
        }

        let shift = window.is_key_down(Key::LeftShift) || window.is_key_down(Key::RightShift);
        let small_step: u64 = if shift { 10 } else { 1 };
        let big_step: u64 = if shift { 100 } else { 10 };

        let mut changed = false;
        let mut title_changed = false;

        if window.is_key_pressed(Key::Tab, KeyRepeat::No) {
            active_dim = (active_dim + 1) % dims.len();
            title_changed = true;
        }

        if window.is_key_pressed(Key::Left, KeyRepeat::Yes)
            || window.is_key_pressed(Key::Down, KeyRepeat::Yes)
        {
            changed |= dec_index(&mut dims[active_dim], small_step);
        }
        if window.is_key_pressed(Key::Right, KeyRepeat::Yes)
            || window.is_key_pressed(Key::Up, KeyRepeat::Yes)
        {
            changed |= inc_index(&mut dims[active_dim], small_step);
        }

        if window.is_key_pressed(Key::PageDown, KeyRepeat::Yes) {
            changed |= dec_index(&mut dims[active_dim], big_step);
        }
        if window.is_key_pressed(Key::PageUp, KeyRepeat::Yes) {
            changed |= inc_index(&mut dims[active_dim], big_step);
        }

        if window.is_key_pressed(Key::Home, KeyRepeat::No) {
            changed |= set_index(&mut dims[active_dim], 0);
        }
        if window.is_key_pressed(Key::End, KeyRepeat::No) {
            let max = dims[active_dim].max;
            changed |= set_index(&mut dims[active_dim], max);
        }

        if changed {
            data = fetch(&dims)?;
            render_viridis_into_buffer(&data, view, limits, &mut buffer)?;
            title_changed = true;
        }

        if title_changed {
            window.set_title(&format_title(title_base, &dims, active_dim));
        }

        window
            .update_with_buffer(&buffer, view.width, view.height)
            .context("Failed to update window buffer")?;
    }

    Ok(())
}

fn inc_index(dim: &mut SliceDimension, step: u64) -> bool {
    let next = dim.index.saturating_add(step).min(dim.max);
    if next != dim.index {
        dim.index = next;
        true
    } else {
        false
    }
}

fn dec_index(dim: &mut SliceDimension, step: u64) -> bool {
    let next = dim.index.saturating_sub(step);
    if next != dim.index {
        dim.index = next;
        true
    } else {
        false
    }
}

fn set_index(dim: &mut SliceDimension, idx: u64) -> bool {
    let idx = idx.min(dim.max);
    if idx != dim.index {
        dim.index = idx;
        true
    } else {
        false
    }
}

fn format_title(title_base: &str, dims: &[SliceDimension], active_dim: usize) -> String {
    let indices = dims
        .iter()
        .map(|d| format!("{}={}", d.name, d.index))
        .collect::<Vec<_>>()
        .join(", ");

    let active = dims
        .get(active_dim)
        .map(|d| format!("active: {}", d.name))
        .unwrap_or_default();

    format!("{} [{}] ({})", title_base, indices, active)
}

fn image_values(data: &[f64], view: ImageView) -> Result<impl Iterator<Item = f64> + Clone + '_> {
    if view.width == 0 || view.height == 0 {
        bail!(
            "Cannot plot an empty image ({}x{}).",
            view.width,
            view.height
        );
    }

    let max_index = (view.height - 1)
        .checked_mul(view.stride_y)
        .and_then(|v| v.checked_add((view.width - 1).checked_mul(view.stride_x)?))
        .context("Internal error: overflow computing maximum data index")?;
    anyhow::ensure!(
        max_index < data.len(),
        "Internal error: data buffer is too small for requested view (need index {}, have length {}).",
        max_index,
        data.len()
    );

    Ok((0..view.height).flat_map(move |y| {
        (0..view.width).map(move |x| data[y * view.stride_y + x * view.stride_x])
    }))
}

fn render_viridis_into_buffer(
    data: &[f64],
    view: ImageView,
    limits: ColorLimits,
    buffer: &mut [u32],
) -> Result<()> {
    let values = image_values(data, view)?;
    anyhow::ensure!(
        view.width.checked_mul(view.height) == Some(buffer.len()),
        "Internal error: pixel buffer has wrong size ({}) for a {}x{} view.",
        buffer.len(),
        view.width,
        view.height
    );
    let scale = limits.scale(values.clone());
    for (pixel, value) in buffer.iter_mut().zip(values) {
        let [r, g, b] = array_color(value, scale);
        *pixel = rgb_u32(r, g, b);
    }
    Ok(())
}

fn array_color(value: f64, scale: Option<ColorScale>) -> [u8; 3] {
    match scale {
        Some(scale) if value.is_finite() => scale.color(scale.range.position(value)),
        _ => [0; 3],
    }
}

fn viridis(position: f64) -> [u8; 3] {
    let color = colorous::VIRIDIS.eval_continuous(position.clamp(0.0, 1.0));
    [color.r, color.g, color.b]
}

fn rgb_u32(r: u8, g: u8, b: u8) -> u32 {
    (u32::from(r) << 16) | (u32::from(g) << 8) | u32::from(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scatter_plot_renders_with_a_constant_axis_and_extreme_values() {
        let points = [(-f64::MAX, 2.0), (0.0, 2.0), (f64::MAX, 2.0)];
        let bitmap = render_scatter("Observations", ["x", "y"], &points, (460, 280)).unwrap();
        assert_eq!(bitmap.len(), 460 * 280 * 3);
        assert!(
            bitmap
                .as_chunks::<3>()
                .0
                .iter()
                .any(|&[red, _, blue]| red < 80 && blue > 130)
        );
    }

    #[test]
    fn test_render_an_all_missing_slice() {
        let view = ImageView {
            width: 2,
            height: 2,
            stride_y: 2,
            stride_x: 1,
        };
        let mut buffer = [0xFF_FF_FF; 4];
        let values = [f64::NAN, f64::INFINITY, f64::NAN, f64::NEG_INFINITY];
        render_viridis_into_buffer(&values, view, ColorLimits::default(), &mut buffer).unwrap();
        assert_eq!(buffer, [0; 4]);
    }

    #[test]
    fn viridis_normalizes_a_range_wider_than_f64_max() {
        let view = ImageView {
            width: 3,
            height: 1,
            stride_y: 3,
            stride_x: 1,
        };
        let pixels =
            viridis_pixels(&[-f64::MAX, 0.0, f64::MAX], view, ColorLimits::default()).unwrap();
        let expected = [0.0, 0.5, 1.0].map(|position| {
            let [r, g, b] = viridis(position);
            rgb_u32(r, g, b)
        });
        assert_eq!(pixels, expected);
    }

    #[test]
    fn one_sided_color_limits_use_the_slice_for_the_other_end() {
        let values = [-3.0, 2.0, 7.0];
        let scale = ColorLimits::new(Some(-1.0), None)
            .unwrap()
            .scale(values.into_iter())
            .unwrap();
        assert_eq!((scale.range.min, scale.range.max), (-1.0, 7.0));
        assert_eq!(array_color(-3.0, Some(scale)), viridis(0.0));

        let scale = ColorLimits::new(None, Some(5.0))
            .unwrap()
            .scale(values.into_iter())
            .unwrap();
        assert_eq!((scale.range.min, scale.range.max), (-3.0, 5.0));
        assert_eq!(array_color(7.0, Some(scale)), viridis(1.0));
    }

    #[test]
    fn one_sided_limits_clip_an_entire_slice_when_needed() {
        let values = [1.0, 2.0, 3.0];
        let low = ColorLimits::new(Some(4.0), None)
            .unwrap()
            .scale(values.into_iter());
        let high = ColorLimits::new(None, Some(0.0))
            .unwrap()
            .scale(values.into_iter());
        assert_eq!(array_color(2.0, low), viridis(0.0));
        assert_eq!(array_color(2.0, high), viridis(1.0));
    }

    #[test]
    fn test_inc_dec_set_index_clamps() {
        let mut d = SliceDimension {
            name: "time".to_string(),
            index: 0,
            max: 5,
        };

        assert!(inc_index(&mut d, 1));
        assert_eq!(d.index, 1);

        assert!(dec_index(&mut d, 10));
        assert_eq!(d.index, 0);

        assert!(set_index(&mut d, 999));
        assert_eq!(d.index, 5);

        // No-op changes return false
        assert!(!inc_index(&mut d, 1));
        assert!(!set_index(&mut d, 5));
    }

    #[test]
    fn test_format_title_includes_indices_and_active() {
        let dims = vec![
            SliceDimension {
                name: "time".to_string(),
                index: 0,
                max: 10,
            },
            SliceDimension {
                name: "level".to_string(),
                index: 2,
                max: 49,
            },
        ];

        let title = format_title("temp: lat,lon", &dims, 1);
        assert!(title.contains("temp: lat,lon"));
        assert!(title.contains("time=0"));
        assert!(title.contains("level=2"));
        assert!(title.contains("active: level"));
    }
}
