"""Rebuild the ten README gallery GIFs and reduced-motion posters with Pillow.

Run python3 docs/images/render_gallery.py from the repository root.
Measurements and links to their exact sources are in the two card JSON files.
"""

import json
from math import isclose
from pathlib import Path

from PIL import Image, ImageDraw, PngImagePlugin

from render_whiteboard import (
    COLUMN_STARTS, PAPER, SCALE, TRACK_WIDTH, WIDTH,
    draw_bar, font, lettering, rough, scale, stroke, text,
)

HERE = Path(__file__).resolve().parent
OUTPUT = HERE / 'benchmark-gallery'
HOLD = 2400


def latency_frames(values):
    """Stretch both arms by the same factor, sampling the measured finishes explicitly."""
    last = max(values)
    choices = (4, 5, 6, 8, 10, 12, 16, 20, 25, 50, 100, 200, 400, 500, 800)
    factor = min(choices, key=lambda n: abs(n * last - 4200))
    stops = set(values) | {0}
    regular = (t / factor for t in range(60, round(last * factor), 60))
    # Browsers handle GIF delays of at least two centiseconds consistently.
    times = sorted(stops | {t for t in regular if all(abs(t - s) * factor >= 20 for s in stops)})
    clock = [10 * round(t * factor / 10) for t in times]
    delays = [b - a for a, b in zip(clock, clock[1:])] + [HOLD]
    assert min(delays) >= 20
    return times, delays, factor


def frames_for(card):
    if card['kind'] == 'latency':
        values = [row[side] for row in card['rows'] for side in ('left', 'right')]
        return latency_frames(values)
    if card['kind'] == 'completion':
        for row in card['rows']:
            for side in ('left', 'right'):
                bins = row[side + '_bins']
                total = row[side + '_count']
                if (len(bins) != 7 or min(bins) < 0 or sum(bins) != total
                        or row['denominator'] <= 0 or total > row['denominator']
                        or not isclose(row[side], 100 * total / row['denominator'])):
                    raise ValueError(f"Inconsistent five-minute counts for {row['label']} ({side})")
        return list(range(8)), [640] * 7 + [HOLD], None
    if card['kind'] == 'rate':
        return [i / 24 for i in range(25)], [60] * 24 + [HOLD], None
    raise ValueError(card['kind'])


def board_for(card, tracks, factor):
    height = tracks[-1] + 125
    board = Image.new('L', (WIDTH * SCALE, height * SCALE), PAPER)
    draw = ImageDraw.Draw(board)
    title = card['title'].upper()
    size = min(32, 860 / len(title))
    lettering(draw, title, 34, 28, size, 3.1, .14, 5)
    stroke(draw, rough([(34, 71), (126, 71), (230, 69)], 16), 1.7)
    text(draw, 35, 94, card['statistic'], 20)
    for x, name in zip(COLUMN_STARTS, (card['left_title'], card['right_title'])):
        lettering(draw, name.upper(), x, 127, 24, 2.6, .17, 30)
        for tick in card['ticks']:
            tx = x + TRACK_WIDTH * tick / card['axis_max']
            text(draw, tx, 170, str(tick), 15, anchor='mm')
            stroke(draw, [(tx, 181), (tx, 188)], 1.1)
        stroke(draw, rough([(x, 185), (x + TRACK_WIDTH, 185)], 15), 1.5)
        text(draw, x + TRACK_WIDTH + 18, 170, card['unit'], 14)
    if card['kind'] != 'rate':
        label = 'Elapsed time' if card['kind'] == 'latency' else 'Trial time'
        text(draw, 765, 35, label, 16, anchor='rm')
    else:
        text(draw, 765, 35, 'Verified writes', 16, anchor='rm')
        text(draw, 765, 66, 'per second', 23, True, 'rm')
    stroke(draw, rough([(399, 126), (399, tracks[-1] + 34)], 11, .25), 1, 186)
    for i, (row, y) in enumerate(zip(card['rows'], tracks)):
        text(draw, 35, y - 28, row['label'], 17, True)
        for x in COLUMN_STARTS:
            stroke(draw, rough([(x, y), (x + TRACK_WIDTH, y)], i + 5, .22), .85, 175)
            stroke(draw, [(x, y - 8), (x, y + 8)], .9, 130)
    footer = tracks[-1] + 52
    stroke(draw, rough([(34, footer), (420, footer - 1), (765, footer)], 81), 1.2, 75)
    text(draw, 34, footer + 24, card['setup'], 17, True)
    if card['kind'] == 'latency':
        note = f'Shorter is faster   ·   Shared clock at {factor}× slow motion'
    elif card['kind'] == 'completion':
        note = 'Higher is better   ·   Cumulative totals at five-minute checkpoints'
    else:
        note = 'Longer is faster   ·   Each pair shows a measured 24-second repetition'
    text(draw, 34, footer + 51, note, 16)
    return board


def frame_value(card, row, side, moment, digits):
    value = row[side]
    if card['kind'] == 'completion':
        count = sum(row[side + '_bins'][:moment])
        percent = 100 * count / row['denominator']
        return percent, f'{count:,} ({percent:.2f}%)'
    if card['kind'] == 'rate':
        return value * moment, f'{value:.3f}/s'
    label = f'{value:.{digits}f} ms' if moment >= value else ''
    return min(moment, value), label


def render(card):
    rows = card['rows']
    times, delays, factor = frames_for(card)
    tracks = [247 + i * 91 for i in range(len(rows))]
    board = board_for(card, tracks, factor)
    art = board.copy()
    drawing = ImageDraw.Draw(art)
    bars = []
    digits = max(len(str(row[side]).partition('.')[2]) for row in rows for side in ('left', 'right'))
    for i, (row, y) in enumerate(zip(rows, tracks)):
        for x, side in zip(COLUMN_STARTS, ('left', 'right')):
            assert 0 <= row[side] <= card['axis_max']
            width = TRACK_WIDTH * row[side] / card['axis_max']
            draw_bar(drawing, x, y, width, hatched=(side == 'left'), seed=45 + i)
            bars.append((x, y, row, side))
    palette = Image.new('P', (1, 1))
    palette.putpalette([round(k * 255 / 63) for k in range(64) for _ in range(3)] + [255] * 576)
    frames = []
    for moment in times:
        canvas = board.copy()
        draw = ImageDraw.Draw(canvas)
        if card['kind'] == 'latency':
            text(draw, 765, 66, f'{moment:.{digits}f} ms', 25, True, 'rm')
        elif card['kind'] == 'completion':
            text(draw, 765, 66, f'{moment * 5} min', 25, True, 'rm')
        for x, y, row, side in bars:
            value, label = frame_value(card, row, side, moment, digits)
            width = TRACK_WIDTH * value / card['axis_max']
            if value > 0:
                box = (*scale((x - 1, y - 10)), *scale((x + width, y + 10)))
                canvas.paste(art.crop(box), box)
            if label:
                advance = font(18, True).getlength(label) / SCALE
                # Use final label positions for rates; the reveal itself has no time units.
                end = TRACK_WIDTH * row[side] / card['axis_max'] if card['kind'] == 'rate' else width
                text(draw, x + max(0, end - advance), y + 24, label, 18, True)
        small = canvas.resize((WIDTH, canvas.height // SCALE), Image.Resampling.LANCZOS)
        frames.append(small.convert('RGB').quantize(palette=palette, dither=Image.Dither.NONE))
    info = PngImagePlugin.PngInfo()
    info.add_text('Source', card['source'])
    small.save(OUTPUT / (card['slug'] + '.png'), pnginfo=info, optimize=True)
    frames[0].save(OUTPUT / (card['slug'] + '.gif'), save_all=True, append_images=frames[1:],
                   duration=delays, loop=0, optimize=True, disposal=1, comment=card['source'].encode())


if __name__ == '__main__':
    OUTPUT.mkdir(exist_ok=True)
    for filename in ('desk_cards.json', 'backend_cards.json'):
        for entry in json.loads((HERE / filename).read_text()):
            render(entry)
