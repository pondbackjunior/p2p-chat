"""Terminal output: colors and the chat line format.

The terminal shows four kinds of lines, styled so they are easy to tell apart:

    12:05:21  #4    node 2 (you): still here?                  chat message
    12:05:15  -- node 2 (you) is now leader (term 2) --        notice (log_setup.py)
    12:05:13  election    starting election (...)              log line (log_setup.py)
    12:05:30  leader: node 3 (term 2)                          command output (commands.py)

Every line starts with the time and two spaces, so the columns line up.
Colors are used only when the output is a terminal and NO_COLOR is not set,
so log files and piped output stay plain.
"""
import os
import sys
from datetime import datetime
from typing import TextIO

from .messages import OrderedMessage

# --- shared layout --- #
TIME_FORMAT = "%H:%M:%S"
GAP = "  "               # between the time and the rest of the line
MODULE_WIDTH = 11        # width of the module column in log lines ("replication")
NUMBER_WIDTH = 4         # width of the message number column in chat lines ("#999")

# --- ANSI styles (standard colors, so they follow the terminal's theme) --- #
RESET = "\033[0m"
BOLD = "\033[1m"
GRAY = "\033[90m"
RED = "\033[31m"
YELLOW = "\033[33m"
MAGENTA = "\033[35m"
CYAN = "\033[36m"
BOLD_BLUE = "\033[1;34m"

_ERASE_PREVIOUS_LINE = "\033[1A\033[2K\r"   # cursor up one line, clear it


def supports_color(stream: TextIO) -> bool:
    """True if colors should be written to this stream."""
    if "NO_COLOR" in os.environ:             # https://no-color.org
        return False
    try:
        return stream.isatty()
    except ValueError:                       # the stream is closed
        return False


def colorize(text: str, style: str, enabled: bool) -> str:
    """Wrap text in an ANSI style, or return it unchanged if colors are off."""
    return f"{style}{text}{RESET}" if enabled else text


def message_label(seq: int) -> str:
    """How a message number is shown: '#1' for seq 0.

    Sequence numbers start at 0 internally, so that node.log[i] holds seq i.
    On screen they start at 1, which is what people expect.
    """
    return f"#{seq + 1}"


def format_time(timestamp: float) -> str:
    """Local wall-clock time, or a placeholder for messages saved without one."""
    if not timestamp:
        return "--:--:--"
    return datetime.fromtimestamp(timestamp).strftime(TIME_FORMAT)


def format_chat_line(m: OrderedMessage, own_id: int, color: bool) -> str:
    """One chat line, e.g. '12:05:21  #4    node 2 (you): still here?'."""
    name = colorize(f"node {m.sender_id}", BOLD, color)
    if m.sender_id == own_id:
        name += " " + colorize("(you)", GRAY, color)
    return (colorize(format_time(m.timestamp), GRAY, color) + GAP
            + f"{message_label(m.seq):<{NUMBER_WIDTH}}" + GAP
            + f"{name}: {_printable(m.text)}")


def print_chat(m: OrderedMessage, own_id: int) -> None:
    print(format_chat_line(m, own_id, supports_color(sys.stdout)), flush=True)


def print_info(text: str) -> None:
    """Print a line of command output, with the current time like other lines."""
    now = datetime.now().strftime(TIME_FORMAT)
    print(colorize(now, GRAY, supports_color(sys.stdout)) + GAP + text, flush=True)


def erase_typed_line() -> None:
    """Remove the line the user just typed, which the terminal echoed.

    The message is printed again once the leader has numbered it, so without
    this the author would see it twice.
    """
    if sys.stdin.isatty() and sys.stdout.isatty():
        sys.stdout.write(_ERASE_PREVIOUS_LINE)
        sys.stdout.flush()


def _printable(text: str) -> str:
    """Replace control characters, so a message cannot inject terminal codes."""
    return "".join(ch if ch.isprintable() else "?" for ch in text)
