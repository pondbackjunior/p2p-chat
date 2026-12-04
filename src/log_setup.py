"""Logging to the terminal and to one file per node.

The terminal gets a short, colored format (see terminal.py):

    12:05:13  election    starting election (contacting nodes with higher ID: 3)
    12:05:15  -- node 2 (you) is now leader (term 2) --

Events logged with notice() are highlighted like the second line and are
shown even with --quiet. The log file gets every record, including DEBUG, in
a full format with the date, node ID, module and level.
"""
import logging
import sys
from pathlib import Path

from .terminal import (
    BOLD_BLUE,
    CYAN,
    GAP,
    GRAY,
    MAGENTA,
    MODULE_WIDTH,
    RED,
    RESET,
    TIME_FORMAT,
    YELLOW,
    colorize,
    supports_color,
)

LOG_DIR = Path(__file__).resolve().parent.parent / "logs"
FILE_FORMAT = "[node %(node_id)s] %(asctime)s %(name)s %(levelname)s: %(message)s"

# Module colors in the terminal: purple for the election, cyan for ordering and sync.
MODULE_COLORS = {"election": MAGENTA, "replication": CYAN}


def notice(logger: logging.Logger, msg: str, *args: object) -> None:
    """Log a key event (leader change, reconnect, sync result).

    The terminal highlights it and shows it even with --quiet.
    """
    logger.info(msg, *args, extra={"notice": True})


def _is_notice(record: logging.LogRecord) -> bool:
    return getattr(record, "notice", False)


class NodeIdFilter(logging.Filter):
    """Adds the node ID to every log record."""

    def __init__(self, node_id: int):
        super().__init__()
        self.node_id = node_id

    def filter(self, record: logging.LogRecord) -> bool:
        record.node_id = self.node_id
        return True


class ConsoleFilter(logging.Filter):
    """Lets through records at min_level or above, and every notice."""

    def __init__(self, min_level: int):
        super().__init__()
        self.min_level = min_level

    def filter(self, record: logging.LogRecord) -> bool:
        return record.levelno >= self.min_level or _is_notice(record)


class ConsoleFormatter(logging.Formatter):
    """Short terminal format: time, module and message, aligned with chat lines."""

    def __init__(self, color: bool):
        super().__init__(datefmt=TIME_FORMAT)
        self.color = color

    def format(self, record: logging.LogRecord) -> str:
        time_str = self.formatTime(record, self.datefmt)
        message = record.getMessage()
        if record.exc_info:
            message += "\n" + self.formatException(record.exc_info)

        if _is_notice(record):
            return colorize(f"{time_str}{GAP}-- {message} --", BOLD_BLUE, self.color)

        module = record.name.rsplit(".", 1)[-1]   # "src.election" -> "election"
        column = f"{module:<{MODULE_WIDTH}}"
        if not self.color:
            return f"{time_str}{GAP}{column} {message}"

        # Errors stay fully red: they are rare and must not be missed.
        if record.levelno >= logging.ERROR:
            return colorize(f"{time_str}{GAP}{column} {message}", RED, self.color)

        # Warnings color only the module name; other lines use the module's own color.
        if record.levelno >= logging.WARNING:
            module_color = YELLOW
        else:
            module_color = MODULE_COLORS.get(module, GRAY)
        return (f"{GRAY}{time_str}{GAP}{RESET}{module_color}{column}{RESET} "
                f"{GRAY}{message}{RESET}")


def setup_logging(node_id: int, level: int = logging.INFO, quiet: bool = False) -> None:
    """Configure terminal and per-node file logging.

    quiet=True limits the terminal to warnings, errors and notices.
    """
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    for handler in root_logger.handlers[:]:      # avoid duplicate output
        root_logger.removeHandler(handler)
        handler.close()

    console_handler = logging.StreamHandler(sys.stderr)
    console_handler.addFilter(ConsoleFilter(logging.WARNING if quiet else level))
    console_handler.setFormatter(ConsoleFormatter(color=supports_color(sys.stderr)))

    file_handler = logging.FileHandler(LOG_DIR / f"node-{node_id}.log",
                                       mode="a", encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.addFilter(NodeIdFilter(node_id))
    file_handler.setFormatter(logging.Formatter(FILE_FORMAT, datefmt="%Y-%m-%d %H:%M:%S"))

    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)
