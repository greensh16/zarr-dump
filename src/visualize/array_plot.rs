use super::{
    BACKGROUND, ColorLimits, ColorScale, INK, ImageView, NumericRange, PLOT_FONT, array_color,
    clean_plot_label, image_values, register_plot_font,
};
use crate::plot_axes::PlotAxis;
use anyhow::{Context, Result, anyhow};
use plotters::prelude::{
    BitMapBackend, Color, IntoDrawingArea, PathElement, RGBColor, Rectangle, Text,
};
use plotters::style::text_anchor::{HPos, Pos, VPos};
use plotters::style::{FontTransform, IntoFont};

const LEFT: usize = 88;
const TOP: usize = 62;
const RIGHT: usize = 230;
const BOTTOM: usize = 72;
const BAR_WIDTH: usize = 20;
const BAR_GAP: usize = 36;

#[derive(Default)]
pub(super) struct Layout {
    zoom_x: usize,
    zoom_y: usize,
    left_margin: usize,
    legend_margin: usize,
    title_width: usize,
}

impl Layout {
    pub(super) fn include_labels(
        &mut self,
        view: ImageView,
        title: &str,
        [x_axis, y_axis]: &[PlotAxis; 2],
    ) -> Result<()> {
        // Enlarge small slices by whole cells so labels and ticks have room.
        let zoom_x = 420_usize
            .max(text_width(&x_axis.label, 17)? + 24)
            .div_ceil(view.width);
        let zoom_y = 300_usize
            .max(text_width(&y_axis.label, 17)? + 24)
            .div_ceil(view.height);
        self.zoom_x = self.zoom_x.max(zoom_x);
        self.zoom_y = self.zoom_y.max(zoom_y);
        self.title_width = self.title_width.max(text_width(title, 24)? + 24);

        let x_tick_widths: Vec<_> = x_axis
            .ticks
            .iter()
            .map(|(_, label)| text_width(label, 14))
            .collect::<Result<_>>()?;
        for (ticks, widths) in x_axis.ticks.windows(2).zip(x_tick_widths.windows(2)) {
            let cells_apart = ticks[1].0 - ticks[0].0;
            let spacing = (widths[0] + widths[1]).div_ceil(2) + 10;
            self.zoom_x = self.zoom_x.max(spacing.div_ceil(cells_apart));
        }
        self.left_margin = self
            .left_margin
            .max(LEFT)
            .max(x_tick_widths.first().copied().unwrap_or_default() / 2 + 12);
        self.legend_margin = self
            .legend_margin
            .max(x_tick_widths.last().copied().unwrap_or_default() / 2 + 12);
        for (_, label) in &y_axis.ticks {
            self.left_margin = self.left_margin.max(text_width(label, 14)? + 44);
        }
        Ok(())
    }

    pub(super) fn include_legend(
        &mut self,
        value_label: &str,
        scale: Option<ColorScale>,
    ) -> Result<()> {
        self.legend_margin = self
            .legend_margin
            .max(RIGHT)
            .max(BAR_GAP + text_width(value_label, 16)? + 16);
        for (_, label) in color_bar_ticks(scale.map(|scale| scale.range)) {
            self.legend_margin = self
                .legend_margin
                .max(BAR_GAP + BAR_WIDTH + text_width(&label, 14)? + 24);
        }
        Ok(())
    }

    pub(super) fn size(&self, view: ImageView) -> Result<(u32, u32)> {
        let width = view
            .width
            .checked_mul(self.zoom_x)
            .and_then(|panel| panel.checked_add(self.legend_margin))
            .map(|width| width.max(self.title_width))
            .and_then(|width| width.checked_add(self.left_margin))
            .context("Plot width overflows")?;
        let height = view
            .height
            .checked_mul(self.zoom_y)
            .and_then(|panel| panel.checked_add(TOP + BOTTOM))
            .context("Plot height overflows")?;
        let width = i32::try_from(width).context("Plot is too wide to render")?;
        let height = i32::try_from(height).context("Plot is too tall to render")?;
        Ok((width as u32, height as u32))
    }
}

fn text_width(label: &str, size: i32) -> Result<usize> {
    (PLOT_FONT, size)
        .into_font()
        .box_size(&clean_plot_label(label))
        .map(|(width, _)| width as usize)
        .map_err(|err| anyhow!("Failed to measure plot label: {err:?}"))
}

pub(super) fn render(
    data: &[f64],
    view: ImageView,
    title: &str,
    axes: &[PlotAxis; 2],
    value_label: &str,
    limits: ColorLimits,
) -> Result<(Vec<u8>, (u32, u32))> {
    let values = image_values(data, view)?;
    let scale = limits.scale(values);
    register_plot_font()?;
    let mut layout = Layout::default();
    layout.include_labels(view, title, axes)?;
    layout.include_legend(value_label, scale)?;
    render_frame(data, view, title, axes, value_label, scale, &layout)
}

pub(super) fn render_frame(
    data: &[f64],
    view: ImageView,
    title: &str,
    axes: &[PlotAxis; 2],
    value_label: &str,
    scale: Option<ColorScale>,
    layout: &Layout,
) -> Result<(Vec<u8>, (u32, u32))> {
    let _ = image_values(data, view)?;
    let title = clean_plot_label(title);
    let [x_axis, y_axis] = axes;
    let x_label = clean_plot_label(&x_axis.label);
    let y_label = clean_plot_label(&y_axis.label);
    let value_label = clean_plot_label(value_label);
    let ticks = color_bar_ticks(scale.map(|scale| scale.range));
    let size = layout.size(view)?;
    let (canvas_width, canvas_height) = (size.0 as usize, size.1 as usize);
    let Layout {
        zoom_x,
        zoom_y,
        left_margin,
        ..
    } = *layout;
    let panel_width = view.width * zoom_x;
    let panel_height = view.height * zoom_y;
    let length = canvas_width
        .checked_mul(canvas_height)
        .and_then(|pixels| pixels.checked_mul(3))
        .context("Plot buffer size overflows")?;
    let mut bitmap = Vec::new();
    bitmap
        .try_reserve_exact(length)
        .context("Failed to allocate the plot image")?;
    bitmap.resize(length, 0);
    for pixel in bitmap.as_chunks_mut::<3>().0 {
        *pixel = [BACKGROUND.0, BACKGROUND.1, BACKGROUND.2];
    }

    let bar_left = left_margin + panel_width + BAR_GAP;
    let mut has_missing = false;
    for (row, scanline) in bitmap
        .chunks_exact_mut(canvas_width * 3)
        .skip(TOP)
        .take(panel_height)
        .enumerate()
    {
        let scanline = scanline.as_chunks_mut::<3>().0;
        let source_row = row / zoom_y * view.stride_y;
        for (column, cell) in scanline[left_margin..left_margin + panel_width]
            .chunks_exact_mut(zoom_x)
            .enumerate()
        {
            let value = data[source_row + column * view.stride_x];
            has_missing |= !value.is_finite();
            cell.fill(array_color(value, scale));
        }

        let position = 1.0 - row as f64 / (panel_height - 1) as f64;
        let bar_color = scale.map_or([0; 3], |scale| scale.color(position));
        scanline[bar_left..bar_left + BAR_WIDTH].fill(bar_color);
    }

    {
        let root = BitMapBackend::with_buffer(&mut bitmap, size).into_drawing_area();
        let left = left_margin as i32;
        let top = TOP as i32;
        let right = (left_margin + panel_width) as i32;
        let bottom = (TOP + panel_height) as i32;
        let bar_left = bar_left as i32;
        let bar_right = bar_left + BAR_WIDTH as i32;
        let axis_ink = INK.mix(0.68);
        let text = |size, x, y| {
            (PLOT_FONT, size)
                .into_font()
                .color(&INK)
                .pos(Pos::new(x, y))
        };

        root.draw(&Text::new(
            title,
            (left, 25),
            text(24, HPos::Left, VPos::Center),
        ))?;
        root.draw(&Text::new(
            x_label,
            (left + (right - left) / 2, bottom + 49),
            text(17, HPos::Center, VPos::Center),
        ))?;
        root.draw(&Text::new(
            y_label,
            (22, top + (bottom - top) / 2),
            (PLOT_FONT, 17)
                .into_font()
                .transform(FontTransform::Rotate270)
                .color(&INK)
                .pos(Pos::new(HPos::Center, VPos::Center)),
        ))?;

        for (x, label) in &x_axis.ticks {
            let px = (left_margin + x * zoom_x + zoom_x / 2) as i32;
            root.draw(&PathElement::new(
                [(px, bottom), (px, bottom + 5)],
                axis_ink,
            ))?;
            root.draw(&Text::new(
                label.as_str(),
                (px, bottom + 11),
                text(14, HPos::Center, VPos::Top),
            ))?;
        }
        for (y, label) in &y_axis.ticks {
            let py = (TOP + y * zoom_y + zoom_y / 2) as i32;
            root.draw(&PathElement::new(
                [(left - 6, py), (left - 1, py)],
                axis_ink,
            ))?;
            root.draw(&Text::new(
                label.as_str(),
                (left - 11, py),
                text(14, HPos::Right, VPos::Center),
            ))?;
        }
        root.draw(&Rectangle::new(
            [(left - 1, top - 1), (right, bottom)],
            axis_ink.stroke_width(1),
        ))?;

        root.draw(&Text::new(
            value_label,
            (bar_left, top - 17),
            text(16, HPos::Left, VPos::Center),
        ))?;
        root.draw(&Rectangle::new(
            [(bar_left - 1, top - 1), (bar_right, bottom)],
            axis_ink.stroke_width(1),
        ))?;
        if scale.is_some() {
            for (position, label) in ticks {
                let py = top + ((1.0 - position) * (panel_height - 1) as f64).round() as i32;
                root.draw(&PathElement::new(
                    [(bar_right, py), (bar_right + 5, py)],
                    axis_ink,
                ))?;
                root.draw(&Text::new(
                    label,
                    (bar_right + 10, py),
                    text(14, HPos::Left, VPos::Center),
                ))?;
            }
            if has_missing {
                root.draw(&Rectangle::new(
                    [(bar_left, bottom + 23), (bar_left + 12, bottom + 35)],
                    RGBColor(0, 0, 0).filled(),
                ))?;
                root.draw(&Text::new(
                    "Missing",
                    (bar_left + 18, bottom + 29),
                    text(14, HPos::Left, VPos::Center),
                ))?;
            }
        } else {
            root.draw(&Text::new(
                "No finite values",
                (bar_right + 10, top + (bottom - top) / 2),
                text(14, HPos::Left, VPos::Center),
            ))?;
        }
        root.present()?;
    }
    Ok((bitmap, size))
}

fn color_bar_ticks(range: Option<NumericRange>) -> Vec<(f64, String)> {
    let Some(range) = range else {
        return Vec::new();
    };
    if range.min == range.max {
        return vec![(0.5, range.label(0.5))];
    }

    [0.0, 0.25, 0.5, 0.75, 1.0]
        .map(|position| {
            let value = range.value_at(position);
            let abs = value.abs();
            let step = range.max / 4.0 - range.min / 4.0;
            let label = if position == 0.0 || position == 1.0 || value == 0.0 {
                if value == 0.0 || (1e-3..1e6).contains(&abs) {
                    value.to_string()
                } else {
                    format!("{value:e}")
                }
            } else if (1e-3..1e6).contains(&abs) && step >= 1e-10 {
                let digits = 2 + (-step.log10()).ceil().clamp(0.0, 10.0) as usize;
                format!("{value:.digits$}")
                    .trim_end_matches('0')
                    .trim_end_matches('.')
                    .to_owned()
            } else {
                let digits = (abs.log10() - step.log10()).ceil().clamp(4.0, 16.0) as usize;
                format!("{value:.digits$e}")
            };
            (position, label)
        })
        .into()
}

#[cfg(test)]
mod tests {
    use super::super::viridis;
    use super::*;

    #[test]
    fn color_bar_labels_keep_fractional_ticks_and_exact_endpoints() {
        let ticks = color_bar_ticks(Some(NumericRange {
            min: 17.0,
            max: 22.0,
        }));
        assert_eq!(
            ticks
                .iter()
                .map(|(_, label)| label.as_str())
                .collect::<Vec<_>>(),
            ["17", "18.25", "19.5", "20.75", "22"]
        );
        let ticks = color_bar_ticks(Some(NumericRange {
            min: -f64::MAX,
            max: 1.0,
        }));
        assert_eq!(ticks.last().unwrap().1, "1");
    }

    #[test]
    fn constant_and_all_missing_slices_use_a_uniform_color_bar() {
        let view = ImageView {
            width: 1,
            height: 2,
            stride_x: 1,
            stride_y: 1,
        };
        for (values, expected) in [([2.5, 2.5], viridis(0.0)), ([f64::NAN; 2], [0; 3])] {
            let axes = [PlotAxis::indices("x", 1), PlotAxis::indices("y", 2)];
            let (bitmap, (width, _)) = render(
                &values,
                view,
                "Sample",
                &axes,
                "Value",
                ColorLimits::default(),
            )
            .unwrap();
            let pixel = |x, y| {
                let index = (y * width as usize + x) * 3;
                &bitmap[index..index + 3]
            };
            assert_eq!(pixel(LEFT + 210, TOP + 150), expected);
            assert_eq!(pixel(LEFT + 420 + BAR_GAP + BAR_WIDTH / 2, TOP), expected);
            assert_eq!(
                pixel(LEFT + 420 + BAR_GAP + BAR_WIDTH / 2, TOP + 299),
                expected
            );
        }
    }

    #[test]
    fn fixed_color_bar_is_visible_when_all_cells_are_missing() {
        let view = ImageView {
            width: 1,
            height: 1,
            stride_x: 1,
            stride_y: 1,
        };
        let axes = [PlotAxis::indices("x", 1), PlotAxis::indices("y", 1)];
        let limits = ColorLimits::new(Some(-10.0), Some(10.0)).unwrap();
        let (bitmap, (width, _)) =
            render(&[f64::NAN], view, "Sample", &axes, "Value", limits).unwrap();
        let pixel = |x, y| {
            let index = (y * width as usize + x) * 3;
            &bitmap[index..index + 3]
        };
        let bar_x = LEFT + 420 + BAR_GAP + BAR_WIDTH / 2;
        assert_eq!(pixel(LEFT + 210, TOP + 150), &[0; 3]);
        assert_eq!(pixel(bar_x, TOP), viridis(1.0));
        assert_eq!(pixel(bar_x, TOP + 299), viridis(0.0));
    }
}
