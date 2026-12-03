"""Render Fastpath's looping whiteboard benchmark with Pillow and system Noto or DejaVu fonts.

Run python3 docs/images/render_whiteboard.py to rebuild the GIF and its reduced-motion poster.
The pen travels in drawing order; the horizontal ruler gives the measured latency in milliseconds.
"""
from bisect import bisect_right
from dataclasses import dataclass
from functools import lru_cache
from itertools import accumulate
import math
from pathlib import Path
import random

from PIL import Image, ImageDraw, ImageFont, PngImagePlugin


OUTPUT = Path(__file__).resolve().parent
SOURCE = ('https://github.com/steliosx/alerta-fastpath/blob/'
          '1dbcf5e454ca5a986977bb13463dffb37db4c117/'
          'bench/results/2026-12-03-sustained-stock-desk.md')
WIDTH, HEIGHT, SCALE = 800, 480, 2
LEFT, RIGHT, MAX_MS = 197, 648, 450
PAPER, INK = 255, 17
RUNS = (
    ('A', 'Alerta ran first', 418.5, 13.5, 228),
    ('B', 'Fastpath ran first', 407.1, 24.8, 354),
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


def position(ms):
    return LEFT + (RIGHT-LEFT)*ms/MAX_MS


def blank_board():
    board = Image.new('L', (WIDTH*SCALE, HEIGHT*SCALE), PAPER)
    draw = ImageDraw.Draw(board)
    lettering(draw, 'TIME TO CONFIRM AN ALERT', 33, 27, 32, 3.7, .17, 5)
    stroke(draw, rough([(33,68),(135,69),(237,66),(308,67)], 16), 2.2)
    stroke(draw, rough([(39,72),(122,71),(174,71)], 22), .9, 80)
    text(draw, 35, 93, 'Operator ACK write + authenticated readback', 22)
    text(draw, LEFT, 125, 'Elapsed time (ms)', 17, True)
    for tick in (0,100,200,300,400,450):
        x = position(tick)
        text(draw, x, 148, str(tick), 16, anchor='mm')
        stroke(draw, [(x,158),(x,165)], 1.2)
    stroke(draw, rough([(LEFT,162),(RIGHT,162)], 15), 1.7)
    text(draw, 729, 148, 'p95 (ms)', 17, True, 'mm')
    for run, (label, order, stock, fast, y) in enumerate(RUNS):
        lettering(draw, 'RUN '+label, 35, y-43, 19, 2.6, .18, 7+run)
        text(draw, 142, y-31, order, 18)
        for i, (software, value) in enumerate((('Tuned Alerta', stock), ('Fastpath', fast))):
            lane = y + i*37
            text(draw, 50, lane, software, 21, bold=bool(i))
            stroke(draw, rough([(LEFT,lane),(RIGHT,lane)], 27+i), .8, 168)
            stroke(draw, [(LEFT,lane-6),(LEFT,lane+6)], 1, 99)
            lettering(draw, f'{value:.1f}', 687, lane-10.5, 21, 2.3, .19, 72+i)
    stroke(draw, rough([(34,411),(286,411),(598,410),(765,412)], 81), 1.25, 74)
    text(draw, 34, 435, '200,000 synthetic alerts   ·   96 operations/s offered', 19, True)
    text(draw, 34, 462, '95th percentile of completed operations. Shorter is faster.', 17)
    return board


@dataclass
class Mark:
    points: list
    width: float
    frames: int
    elapsed: list

    @classmethod
    def make(cls, points, width, frames):
        lengths = [math.dist(a, b) for a, b in zip(points, points[1:])]
        return cls(points, width, frames, [0., *accumulate(lengths)])

    def portion(self, fraction):
        if fraction >= 1:
            return self.points
        distance = self.elapsed[-1] * fraction
        i = min(bisect_right(self.elapsed,distance)-1, len(self.points)-2)
        a, b = self.points[i:i+2]
        segment = self.elapsed[i+1]-self.elapsed[i]
        t = (distance-self.elapsed[i])/segment if segment else 0.
        return self.points[:i+1] + [(a[0]+(b[0]-a[0])*t, a[1]+(b[1]-a[1])*t)]


def hatched_marks(y, value, seed):
    right = position(value)
    h = 6.4
    outline = rough([(LEFT,y-h),(right,y-h),(right,y+h),(LEFT,y+h),(LEFT,y-h)], seed, .35)
    # Alternate the direction of parallel hatch marks, joining successive marks along an edge.
    # Following this continuous line makes the nib touch the actual ink throughout the fill.
    hatch = [(LEFT,y-h)]
    rising = True
    for bottom in range(LEFT-12, math.ceil(right), 9):
        x0, x1 = max(LEFT, bottom), min(right, bottom+12)
        if x0 >= x1:
            continue
        a = (x0, y+h - (x0-bottom)*(h/6))
        b = (x1, y+h - (x1-bottom)*(h/6))
        hatch.extend([a,b] if rising else [b,a])
        rising = not rising
    return [Mark.make(outline, 1.9, 25), Mark.make(hatch, 1.65, 23)]


def solid_mark(y, value):
    right = position(value)
    points = [(LEFT,y), ((LEFT+right)/2,y-.25), (right,y)]
    return Mark.make(points, 11, 8)


def draw_pen(draw, nib, lift=0.):
    """The chisel tip is the origin of this angled barrel."""
    x, y = nib
    angle = math.radians(-35 - lift*12)
    du, dv = math.cos(angle), math.sin(angle)

    def at(u, v):
        return (x+u*du-v*dv, y+u*dv+v*du)

    def polygon(coords, fill):
        pts = [at(*p) for p in coords]
        draw.polygon([scale(p) for p in pts], fill=fill)
        stroke(draw, [*pts,pts[0]], 1.9)

    polygon([(0,0),(2,-3.5),(12,-4),(12,3),(5,3)],INK)
    polygon([(9,-4),(15,-6.4),(20,-6.4),(20,6.4),(15,6.4),(9,4)],PAPER)
    polygon([(18,-7),(48,-7.8),(56,-6),(58,-3),(58,5),(52,7.5),(18,7)],PAPER)
    polygon([(44,-7.5),(50,-7.8),(56,-6),(58,-3),(58,5),(52,7.5),(45,7.2)],INK)
    stroke(draw, [at(24,-3.5),at(40,-3.8)], 1.6)
    stroke(draw, [at(26,3.8),at(41,3.5)], .9, 77)


def timeline():
    marks = []
    for run, (_, _, stock, fast, y) in enumerate(RUNS):
        marks.extend(hatched_marks(y, stock, 45+run))
        marks.append(solid_mark(y+37, fast))
    return marks


def travel(a, b, fraction):
    t = fraction*fraction*(3-2*fraction)
    lift = math.sin(math.pi*fraction)
    return (a[0]+(b[0]-a[0])*t, a[1]+(b[1]-a[1])*t-13*lift), lift


def render():
    board = blank_board()
    complete = board.copy()
    palette = Image.new('P',(1,1))
    palette.putpalette([round(k*255/63) for k in range(64) for _ in range(3)] + [255]*576)

    def indexed(im):
        small = im.resize((WIDTH,HEIGHT), Image.Resampling.LANCZOS)
        return small.convert('RGB').quantize(palette=palette, dither=Image.Dither.NONE)

    frames, durations = [], []
    def capture(canvas, nib=None, lift=0., hold=50):
        if nib is not None:
            canvas = canvas.copy()
            draw_pen(ImageDraw.Draw(canvas), nib, lift)
        frames.append(indexed(canvas))
        durations.append(hold)

    marks = timeline()
    for i, mark in enumerate(marks):
        if i and math.dist(marks[i-1].points[-1],mark.points[0]) > 1:
            a, b = marks[i-1].points[-1], mark.points[0]
            for j in range(1,9):
                point,lift = travel(a,b,j/8)
                capture(complete, point, lift)
        for j in range(mark.frames):
            # Drawing starts in frame zero with visible pen motion from the very next frame.
            fraction = (j+.25)/(mark.frames-.75)
            line = mark.portion(fraction)
            canvas = complete.copy()
            stroke(ImageDraw.Draw(canvas), line, mark.width)
            capture(canvas, line[-1])
        stroke(ImageDraw.Draw(complete), mark.points, mark.width)

    # Lift the marker off the last bar before leaving the full measurements on the board.
    x, y = marks[-1].points[-1]
    for j in range(1,7):
        t = j/6
        capture(complete, (x+22*t, y-19*t), t)
    capture(complete, hold=2450)
    # Only the ink on the four tracks clears; the table of p95s and labels remain readable.
    for j in range(1,13):
        capture(Image.blend(complete, board, j/12))

    info = PngImagePlugin.PngInfo()
    info.add_text('Source', SOURCE)
    complete.resize((WIDTH,HEIGHT), Image.Resampling.LANCZOS).save(
        OUTPUT/'confirmed-ack-whiteboard.png', pnginfo=info, optimize=True)
    frames[0].save(OUTPUT/'confirmed-ack-whiteboard.gif', save_all=True, append_images=frames[1:],
                   duration=durations, loop=0, optimize=True, disposal=1, comment=SOURCE.encode())


if __name__=='__main__':
    render()
