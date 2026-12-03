"""Text formatting shared by `atools monitor` and `atools doctor`."""
from __future__ import annotations

import re
import shutil

import click

_COLORS = {'red', 'green', 'yellow', 'blue', 'magenta', 'cyan'}
MAX_WIDTH = 100  # longer lines are hard to read, even on a wide terminal
_CODE = re.compile(r'`([^`]+)`')


def style(text, *styles: str) -> str:
    """``click.style`` with a color name and/or 'bold'; 'dim' means gray.

    'dim' is rendered as the gray ANSI color (bright black), not with the faint attribute (SGR 2): terminals
    draw faint text at reduced opacity, and with thin fonts the GPU renderer of VS Code drops parts of the
    glyphs, leaving holes in the text.
    """
    color = next((s for s in styles if s in _COLORS), None)
    if color is None and 'dim' in styles:
        color = 'bright_black'
    # None (not False) for an unused bold: bold=False would emit "normal intensity" (SGR 22)
    return click.style(str(text), fg=color, bold=True if 'bold' in styles else None)


def key(label: str = '') -> str:
    """Indented, aligned field name of a parent block, e.g. '    doing    : '."""
    return '    ' + (style(f'{label:<8} : ', 'dim') if label else ' ' * 11)


def fmt_duration(seconds: float | None) -> str:
    if seconds is None:
        return '?'
    s = int(max(seconds, 0))
    d, s = divmod(s, 86400)
    h, s = divmod(s, 3600)
    m, s = divmod(s, 60)
    if d:
        return f'{d}d {h:02d}h'
    if h:
        return f'{h}h{m:02d}m'
    if m:
        return f'{m}m{s:02d}s'
    return f'{s}s'


def shorten(text: str, width: int) -> str:
    text = ' '.join(str(text).split())
    return text if len(text) <= width else text[: width - 1] + '…'


def width() -> int:
    """Columns to format for: the terminal (or $COLUMNS), at most MAX_WIDTH; MAX_WIDTH when not on a terminal."""
    return max(40, min(shutil.get_terminal_size((MAX_WIDTH, 24)).columns, MAX_WIDTH))


def visible_len(text: str) -> int:
    return len(click.unstyle(text))


def _style_words(text: str, *styles: str) -> str:
    # one styled span per word: a line break between two words never cuts a span
    return re.sub(r'\S+', lambda m: style(m.group(0), *styles), text) if styles else text


def inline_code(text: str, *styles: str) -> str:
    """``text`` with its `code` spans in cyan (without the backticks) and the rest in ``styles``."""
    out, pos = [], 0
    for m in _CODE.finditer(text):
        out += [_style_words(text[pos:m.start()], *styles), _style_words(m.group(1), 'cyan')]
        pos = m.end()
    out.append(_style_words(text[pos:], *styles))
    return ''.join(out)


def wrap(text: str, first: str, rest: str, columns: int | None = None) -> list[str]:
    """Greedy word wrap of a (styled) text: the first line starts with ``first``, the others with ``rest``.

    Lengths are measured without the ANSI codes; a word longer than a line is not broken.
    """
    columns = columns or width()
    lines, line, used, empty = [], first, visible_len(first), True
    for word in text.split():
        n = visible_len(word)
        if not empty and used + 1 + n > columns:
            lines.append(line)
            line, used, empty = rest, visible_len(rest), True
        if not empty:
            line, used = line + ' ', used + 1
        line, used, empty = line + word, used + n, False
    lines.append(line)
    return lines


def rule(title: str, columns: int | None = None) -> str:
    """Section header: '── Title ─────' up to the width, in bold."""
    head = f'── {title} '
    return style(head + '─' * max(3, (columns or width()) - len(head)), 'bold')
