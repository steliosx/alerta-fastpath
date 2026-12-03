"""Render Fastpath's looping whiteboard benchmark with Pillow and system Noto or DejaVu fonts.

Run python3 docs/images/render_whiteboard.py to rebuild the GIF and its reduced-motion poster.
Each bar reveals the smaller of the shared elapsed time and its measured p95 latency.
"""
from functools import lru_cache
import math
from pathlib import Path
import random

from PIL import Image, ImageDraw, ImageFont, PngImagePlugin


OUTPUT = Path(__file__).resolve().parent
SOURCE = ('https://github.com/steliosx/alerta-fastpath/blob/'
          '1dbcf5e454ca5a986977bb13463dffb37db4c117/'
          'bench/results/2026-12-03-sustained-stock-desk.md')
WIDTH, HEIGHT, SCALE = 800, 480, 2
COLUMN_STARTS = (35, 433)
TRACK_WIDTH, MAX_MS = 318, 450
SLOWDOWN, STEP_MS, HOLD_MS = 20, 2.5, 2450
PAPER, INK = 255, 17
RUNS = (
    ('A', 'Alerta ran first', 418.5, 13.5, 252),
    ('B', 'Fastpath ran first', 407.1, 24.8, 360),
)

# Original marker lettering. Each pair is a point on a five-by-nine pen grid.
SHAPES={
 'A':'08 02 20 31 48|05 35','B':'08 00 30 41 42 33 04|24 44 45 47 38 08',
 'C':'41 30 20 01 03 06 17 28 47','D':'08 00 20 41 43 46 37 18 08',
 'E':'40 00 08 48|04 34','F':'08 00 40|04 34','G':'41 30 20 01 03 06 17 28 47 44 24',
 'H':'00 08|40 48|04 44','I':'00 40|20 28|08 48','J':'10 40 46 37 28 18 07',
 'K':'00 08|40 04 48','L':'00 08 48','M':'08 00 24 40 48','N':'08 00 48 40',
 'O':'10 30 41 46 37 28 17 06 02 10','P':'08 00 30 41 43 34 04',
 'Q':'10 30 41 46 37 28 17 06 02 10|25 48','R':'08 00 30 41 43 24 04|24 48',
 'S':'41 30 10 01 03 14 35 46 47 38 18 07','T':'00 40|20 28','U':'00 06 17 28 37 46 40',
 'V':'00 28 40','W':'00 18 24 38 40','X':'00 48|40 08','Y':'00 24 40|24 28',
 'Z':'00 40 08 48','0':'10 30 41 46 37 28 17 06 02 10','1':'02 20 28|08 48',
 '2':'01 10 30 41 42 33 05 07 08 48','3':'00 40 40 14 34 45 46 37 28 08',
 '4':'30 03 05 45|30 38','5':'40 00 03 23 34 45 47 38 18 07',
 '6':'40 20 11 02 06 17 28 37 46 45 34 14 04','7':'00 40 18',
 '8':'10 30 41 42 33 14 05 06 17 28 37 46 45 34 13 02 01 10','9':'44 34 14 03 01 10 30 41 45 36 28 08',
 '.':'08 18'}


def scale(point):
    return tuple(round(n * SCALE) for n in point)


def stroke(draw, points, width=1.5, ink=INK):
    pixels = [scale(point) for point in points]
    weight = max(1, round(width * SCALE))
    draw.line(pixels, fill=ink, width=weight, joint="curve")


def rough(points, seed, amplitude=0.55):
    """Introduce gentle, fixed variations along long strokes."""
    rng = random.Random(seed)
    result = [points[0]]
    for a, b in zip(points, points[1:]):
        divisions = max(1, round(math.dist(a, b) / 13))
        for step in range(1, divisions):
            fraction = step / divisions
            result.append(tuple(x + (y-x)*fraction + rng.uniform(-amplitude, amplitude)
                                for x, y in zip(a, b)))
        result.append(b)
    return result


def lettering(draw, value, x, y, height, width, spacing, seed):
    """Original single-line marker alphabet on a five-by-nine grid."""
    rng = random.Random(seed)
    for char in value:
        if char == ' ':
            x += height * .41
            continue
        skew = rng.uniform(.018, .068)
        lift = rng.uniform(-.45, .45)
        for path in SHAPES[char].split('|'):
            points = []
            for token in path.split():
                gx, gy = map(int, token)
                points.append((x + (gx + (8-gy)*skew) * height/8 + rng.uniform(-.19, .19),
                               y + gy*height/8 + lift + rng.uniform(-.19, .19)))
            stroke(draw, points, width)
        x += height * (.34 if char == '.' else .5 + spacing)


@lru_cache
def font(size, bold):
    weight = 'Bold' if bold else 'Regular'
    paths = [
        f'/usr/share/fonts/noto/NotoSans-{weight}.ttf',
        f'/usr/share/fonts/truetype/noto/NotoSans-{weight}.ttf',
        '/usr/share/fonts/truetype/dejavu/DejaVuSans' + ('-Bold' if bold else '') + '.ttf',
    ]
    for path in paths:
        if Path(path).is_file():
            return ImageFont.truetype(path, size*SCALE)
    raise RuntimeError('Install Noto Sans or DejaVu Sans to render the whiteboard.')


def text(draw, x, y, value, size, bold=False, anchor='lm'):
    draw.text(scale((x,y)), value, font=font(size,bold), fill=INK, anchor=anchor)


def span(ms):
    return TRACK_WIDTH * ms / MAX_MS


def blank_board():
    board = Image.new('L', (WIDTH * SCALE, HEIGHT * SCALE), PAPER)
    draw = ImageDraw.Draw(board)
    lettering(draw, 'TIME TO CONFIRM AN ALERT', 33, 27, 32, 3.7, .17, 5)
    stroke(draw, rough([(33, 68), (135, 69), (237, 66), (308, 67)], 16), 2.2)
    stroke(draw, rough([(39, 72), (122, 71), (174, 71)], 22), .9, 80)
    text(draw, 35, 94, 'Operator ACK write + authenticated readback', 20)
    text(draw, 765, 36, 'Elapsed time', 16, anchor='rm')
    stroke(draw, rough([(399, 127), (398, 256), (399, 392)], 11, .3), 1, 185)

    for col, (x, name) in enumerate(zip(COLUMN_STARTS, ('TUNED ALERTA', 'FASTPATH'))):
        lettering(draw, name, x, 125, 24, 2.8, .17, 30 + col)
        for tick in (0, 100, 200, 300, 400, 450):
            at = x + span(tick)
            text(draw, at, 168, str(tick), 15, anchor='mm')
            stroke(draw, [(at, 181), (at, 188)], 1.1)
        stroke(draw, rough([(x, 185), (x + TRACK_WIDTH, 185)], 15), 1.5)
        text(draw, x + TRACK_WIDTH + 17, 168, 'ms', 13)

    for row, (label, order, _, _, y) in enumerate(RUNS):
        lettering(draw, 'RUN ' + label, 35, y - 43, 19, 2.3, .15, 70 + row)
        text(draw, 110, y - 32, order, 16)
        for x in COLUMN_STARTS:
            stroke(draw, rough([(x, y), (x + TRACK_WIDTH, y)], row, .25), .85, 172)
            stroke(draw, [(x, y - 8), (x, y + 8)], 1, 128)
    stroke(draw, rough([(34, 411), (286, 411), (598, 410), (765, 412)], 81), 1.25, 74)
    text(draw, 34, 435, '200,000 synthetic alerts   ·   96 operations/s offered', 19, True)
    text(draw, 34, 462, 'p95 of completed ACKs   ·   Shared clock at 20× slow motion', 17)
    return board


def draw_bar(draw, x, y, value, hatched, seed):
    end = x + span(value)
    half = 6
    if not hatched:
        stroke(draw, [(x, y), (end, y)], 2 * half)
        return
    outline = [(x, y - half), (end, y - half), (end, y + half), (x, y + half), (x, y - half)]
    stroke(draw, rough(outline, seed, .35), 1.7)
    for offset in range(-2 * half, math.ceil(end - x), 8):
        a = max(0, offset)
        b = min(end - x, offset + 2 * half)
        if a < b:
            stroke(draw, [(x + a, y + half - (a - offset)),
                          (x + b, y + half - (b - offset))], 1.4)


def render():
    board = blank_board()
    ink = board.copy()
    draw = ImageDraw.Draw(ink)
    bars = []
    for row, (_, _, stock, fast, y) in enumerate(RUNS):
        for col, (x, value) in enumerate(zip(COLUMN_STARTS, (stock, fast))):
            bars.append((x, y, value))
            draw_bar(draw, x, y, value, hatched=(col == 0), seed=45 + row)

    values = {value for _, _, value in bars}
    last = max(values)
    # Preserve exact finishes and leave at least 20 ms between GIF frames in browsers.
    regular = (i * STEP_MS for i in range(math.ceil(last / STEP_MS)))
    times = sorted(values | {ms for ms in regular if all(abs(ms - v) >= 1 for v in values)})
    palette = Image.new('P', (1, 1))
    palette.putpalette([round(k * 255 / 63) for k in range(64) for _ in range(3)] + [255] * 576)
    frames = []
    for elapsed in times:
        canvas = board.copy()
        draw = ImageDraw.Draw(canvas)
        text(draw, 765, 68, f'{elapsed:.1f} ms', 26, True, 'rm')
        for x, y, value in bars:
            # Reveal the finished ink with one clock so the hatching stays still behind the front.
            if elapsed > 0:
                width = span(min(elapsed, value))
                box = (*scale((x - 1, y - 10)), *scale((x + width, y + 10)))
                canvas.paste(ink.crop(box), box)
            if elapsed >= value:
                label = f'{value:.1f} ms'
                text(draw, x + max(0, span(value) - 53), y + 23, label, 18, True)
        small = canvas.resize((WIDTH, HEIGHT), Image.Resampling.LANCZOS)
        frames.append(small.convert('RGB').quantize(palette=palette, dither=Image.Dither.NONE))

    # GIF delays are in centiseconds; round the absolute times to avoid drift.
    clock = [round(ms * SLOWDOWN / 10) * 10 for ms in times]
    durations = [b - a for a, b in zip(clock, clock[1:])] + [HOLD_MS]
    info = PngImagePlugin.PngInfo()
    info.add_text('Source', SOURCE)
    small.save(OUTPUT / 'confirmed-ack-whiteboard.png', pnginfo=info, optimize=True)
    frames[0].save(OUTPUT / 'confirmed-ack-whiteboard.gif', save_all=True, append_images=frames[1:],
                   duration=durations, loop=0, optimize=True, disposal=1, comment=SOURCE.encode())


if __name__ == '__main__':
    render()
