"""Draw the two published Fastpath latency figures. Requires Pillow and Noto Sans.

From the repository root, run `python3 docs/images/render_latency.py` to regenerate. Both GIFs play
once. Their first and last frames show the complete data. The sweep illustrates
the reported p95 endpoints on a shared time axis, not an individual request.
"""
import argparse
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont, PngImagePlugin

SOURCE = ('https://github.com/steliosx/alerta-fastpath/blob/'
          '1dbcf5e454ca5a986977bb13463dffb37db4c117/'
          'bench/results/2026-12-03-sustained-stock-desk.md')
W = 760
MARGIN = 36
X0, X1 = 42, 583
MAX_TIME = 450
BG = '#101d2a'
TEXT = '#f3f5ee'
SECONDARY = '#b8c8cb'
FAINT = '#8da6b0'
GRID = '#334855'
TRACK = '#263c48'
AMBER, MINT = '#ffbe79', '#66e4bc'
DIM_AMBER, DIM_MINT = '#82644b', '#3d766c'
GUIDE = '#f2f6ed'
COLORS = (AMBER, MINT)
DIM = (DIM_AMBER, DIM_MINT)


@dataclass(frozen=True)
class Chart:
    slug: str
    title: str
    subtitle: str
    rows: tuple
    context: str


CHARTS = (
    Chart('confirmed-ack', 'Time to confirm an alert',
          'Operator ACK + authenticated readback',
          (('Runner A', 'Alerta ran first', 418.5, 13.5),
           ('Runner B', 'Fastpath ran first', 407.1, 24.8)),
          'Two independent runners · 35 min per build'),
    Chart('operator-flows', 'Four alert operations',
          'Runner A · tuned Alerta ran first',
          (('Confirm an alert', 'ACK + readback', 418.5, 13.5),
           ('Read one alert', 'Detail GET', 255.9, 9.0),
           ('Load a full list', '10 alerts + exact counts', 220.4, 39.9),
           ('Send a duplicate', 'Direct alert API', 169.7, 4.0)),
          'Same 200,000-alert fixture · 96 operations/s offered'),
)


@lru_cache(None)
def font(size, weight='regular'):
    if weight == 'mono':
        names = ('LiberationMono-Bold.ttf', 'DejaVuSansMono-Bold.ttf')
    elif weight == 'bold':
        names = ('NotoSans-Bold.ttf', 'DejaVuSans-Bold.ttf')
    else:
        names = ('NotoSans-Regular.ttf', 'DejaVuSans.ttf')
    # Search the intended font at every location before trying a fallback.
    locations = ('/usr/share/fonts/noto', '/usr/share/fonts/truetype/noto',
                 '/usr/share/fonts/liberation', '/usr/share/fonts/truetype/liberation2',
                 '/usr/share/fonts/TTF', '/usr/share/fonts/truetype/dejavu')
    for name in names:
        for directory in locations:
            path = Path(directory) / name
            if path.is_file():
                return ImageFont.truetype(str(path), size)
    raise FileNotFoundError(f'Install Noto Sans and Liberation Mono or DejaVu: {names}')


def pos(ms):
    return X0 + round((X1 - X0) * ms / MAX_TIME)


def type_at(draw, xy, content, size, color=TEXT, weight='regular', anchor='lm'):
    f = font(size, weight)
    draw.text(xy, content, font=f, fill=color, anchor=anchor)
    return draw.textbbox(xy, content, font=f, anchor=anchor)


def legend(draw, x, center_y, label, color, circle=False):
    if circle:
        draw.ellipse((x, center_y - 6, x + 12, center_y + 6), fill=color)
    else:
        draw.rectangle((x, center_y - 6, x + 12, center_y + 6), fill=color)
    type_at(draw, (x + 23, center_y - 1), label, 23, TEXT, 'bold')


def frame(chart, elapsed=None):
    dense = len(chart.rows) == 4
    pitch = 104 if dense else 122
    top = 218
    end_chart = top + (len(chart.rows) - 1) * pitch + 93
    height = end_chart + 96
    im = Image.new('RGB', (W, height), BG)
    d = ImageDraw.Draw(im)
    # A small signal mark anchors the chart title and remains legible in light/dark GitHub themes.
    d.rectangle((MARGIN, 24, MARGIN + 30, 28), fill=MINT)
    type_at(d, (MARGIN, 67), chart.title, 44, TEXT, 'bold')
    type_at(d, (MARGIN, 110), chart.subtitle, 25, SECONDARY)
    legend(d, MARGIN, 155, 'Tuned Alerta', AMBER)
    legend(d, 274, 155, 'Fastpath', MINT, circle=True)

    # Grid and endpoints share exactly one zero origin and linear 0..450 ms transform.
    ticks = (0, 100, 200, 300, 400, 450)
    for tick in ticks:
        x = pos(tick)
        d.line((x, 205, x, 210), fill=FAINT, width=1)
        type_at(d, (x, 192), str(tick), 19, SECONDARY, 'mono', 'mm')
    d.line((X0, 209, X1, 209), fill=GRID, width=1)
    type_at(d, (W - MARGIN, 192), 'p95 (ms)', 21, SECONDARY, 'bold', 'rm')

    for index, (title, detail, stock, fast) in enumerate(chart.rows):
        base = top + index * pitch
        label = type_at(d, (MARGIN, base + 17), title, 26, TEXT, 'bold')
        type_at(d, (label[2] + 16, base + 17), detail, 20, SECONDARY)
        lanes = (base + 51, base + 80)
        for x in map(pos, ticks):
            d.line((x, lanes[0] - 8, x, lanes[1] + 8), fill=GRID)
        for series, (cy, value) in enumerate(zip(lanes, (stock, fast))):
            endpoint = pos(value)
            d.line((X0, cy, X1, cy), fill=TRACK, width=2)
            d.rectangle((X0, cy - 4, endpoint, cy + 4),
                        fill=COLORS[series] if elapsed is None else DIM[series])
            if elapsed is not None and elapsed > 0:
                d.rectangle((X0, cy - 4, pos(min(value, elapsed)), cy + 4), fill=COLORS[series])
            # The endpoint sits on the measured coordinate (not beyond a rounded cap).
            if series == 0:
                d.line((endpoint, cy - 7, endpoint, cy + 7), fill=COLORS[series], width=2)
            else:
                d.ellipse((endpoint - 3, cy - 3, endpoint + 3, cy + 3), fill=COLORS[series])
            type_at(d, (W - MARGIN, cy), f'{value:.1f}', 27, COLORS[series], 'mono', 'rm')
        if elapsed is not None:
            x = pos(elapsed)
            for y in range(lanes[0] - 10, lanes[1] + 10, 7):
                d.line((x, y, x, min(y + 3, lanes[1] + 9)), fill=GUIDE)
        if index < len(chart.rows) - 1:
            y = base + pitch - 3
            d.line((MARGIN, y, W - MARGIN, y), fill=GRID)
    if elapsed is not None:
        x = pos(elapsed)
        d.polygon([(x-4,210),(x+4,210),(x,216)], fill=GUIDE)
    d.line((MARGIN, end_chart + 5, W - MARGIN, end_chart + 5), fill=GRID)
    type_at(d, (MARGIN, end_chart + 34), 'p95 of admitted operations · lower is faster', 23, TEXT)
    type_at(d, (MARGIN, end_chart + 66), chart.context, 21, SECONDARY)
    return im


def save_chart(chart, directory):
    poster = frame(chart)
    info = PngImagePlugin.PngInfo()
    info.add_text('Source', SOURCE)
    info.add_text('Description', 'Completed operations conditional on admission; shared linear time axis in ms.')
    poster.save(directory / f'{chart.slug}.png', pnginfo=info, optimize=True)

    # Use one global palette for every frame; fixed chart labels never flicker.
    palette_source = poster.copy()
    palette_draw = ImageDraw.Draw(palette_source)
    for i, color in enumerate((DIM_AMBER, DIM_MINT, GUIDE)):
        palette_draw.rectangle((i*20,0,i*20+18,8),fill=color)
    pal = palette_source.quantize(colors=128, method=Image.Quantize.MEDIANCUT,
                                  dither=Image.Dither.NONE)
    def indexed(rgb):
        return rgb.quantize(palette=pal, dither=Image.Dither.NONE)
    still = indexed(poster)
    steps = list(range(0, MAX_TIME, 9)) + [MAX_TIME]
    # No Netscape loop extension: GitHub-compatible finite single playback.
    frames = [still, *(indexed(frame(chart, t)) for t in steps), still.copy()]
    frames[0].save(directory / f'{chart.slug}.gif', save_all=True, append_images=frames[1:],
                   duration=[2100] + [80]*len(steps) + [4000], optimize=True, disposal=1,
                   comment=SOURCE.encode('ascii'))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, default=Path(__file__).resolve().parent)
    args=parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for chart in CHARTS:
        save_chart(chart, args.out)


if __name__ == '__main__':
    main()
