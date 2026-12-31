"""Project logger with rotating files and sanitized exception reporting."""
import logging
import os
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOGS = ROOT / "logs"
TEXT = ROOT / "logs_text"
PROJECT = os.getenv("PROJECT_LOG_NAME", "agent_c1")
MAX = int(os.getenv("PER_MODULE_MAX_LINES", "1000"))
BACKUPS = int(os.getenv("PER_MODULE_BACKUP_COUNT", "3"))
COMBINED_MAX = int(os.getenv("COMBINED_MAX_LINES", "50000"))
COMBINED_BACKUPS = int(os.getenv("COMBINED_BACKUP_COUNT", "10"))
QUIET = os.getenv("V5_QUIET_LOGS", "false").lower() in {"1", "true", "yes", "on"}
_shared = None


def project_relative_path(source_file):
    """Return a project-relative path only; never expose an absolute path."""
    try:
        return Path(source_file).resolve().relative_to(ROOT).as_posix()
    except (ValueError, OSError, TypeError):
        return Path(str(source_file)).name


def _safe_exception_message(exception):
    """Return useful exception context while masking common credential formats."""
    message = str(exception).replace("\\r", " ").replace("\\n", " ").strip()
    # Mask bearer credentials and common secret-bearing key/value pairs.
    message = re.sub(
        r"(?i)(bearer\\s+)[A-Za-z0-9._~+/-]+=*",
        r"\\1[REDACTED]",
        message,
    )
    message = re.sub(
        r"(?i)(access[_-]?token|api[_-]?token|refresh[_-]?token|password|passwd|secret|authorization)"
        r"(\\s*[:=]\\s*)([^\\s,;&]+)",
        r"\\1\\2[REDACTED]",
        message,
    )
    # Avoid excessively large provider/client exception strings in logs.
    return message[:500] if message else "(no exception message)"


def log_safe_error(logger, action, exception, source_file):
    """Log concise exception details with common credentials redacted."""
    logger.error(
        "%s failed at %s exception_type=%s exception_message=%s",
        action,
        project_relative_path(source_file),
        type(exception).__name__,
        _safe_exception_message(exception),
    )


class QuietFilter(logging.Filter):
    def filter(self, record):
        return not (QUIET and record.levelno < logging.WARNING and record.name != "main")


class LineCountRotatingHandler(logging.FileHandler):
    def __init__(self, path, maxLines=1000, backupCount=3):
        super().__init__(path, mode="a", encoding="utf-8")
        self.maxLines = maxLines
        self.backupCount = backupCount
        try:
            with open(self.baseFilename, encoding="utf-8", errors="ignore") as file:
                self.line_count = sum(1 for _ in file)
        except OSError:
            self.line_count = 0

    def emit(self, record):
        try:
            line_count = self.format(record).count("\n") + 1
            if self.line_count and self.line_count + line_count > self.maxLines:
                self.doRollover()
            super().emit(record)
            self.line_count += line_count
        except Exception:
            self.handleError(record)

    def doRollover(self):
        if self.stream:
            self.stream.close()
            self.stream = None
        for index in range(self.backupCount - 1, 0, -1):
            source = f"{self.baseFilename}.{index}"
            destination = f"{self.baseFilename}.{index + 1}"
            if os.path.exists(source):
                if os.path.exists(destination):
                    os.remove(destination)
                os.replace(source, destination)
        first_backup = self.baseFilename + ".1"
        if os.path.exists(first_backup):
            os.remove(first_backup)
        if os.path.exists(self.baseFilename):
            os.replace(self.baseFilename, first_backup)
        self.stream = self._open()
        self.line_count = 0


class PlainTextHandler(logging.FileHandler):
    def __init__(self, path):
        super().__init__(path, mode="a", encoding="utf-8")


def get_logger(filename, log_level=logging.DEBUG):
    global _shared
    LOGS.mkdir(exist_ok=True)
    TEXT.mkdir(exist_ok=True)
    name = Path(filename).stem
    log = logging.getLogger(name)
    log.setLevel(log_level)
    log.propagate = False
    if log.handlers:
        return log

    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] [%(name)s] [%(filename)s:%(lineno)d] "
        "[%(funcName)s]: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handlers = [
        logging.StreamHandler(),
        LineCountRotatingHandler(LOGS / f"{name}.log", MAX, BACKUPS),
        PlainTextHandler(TEXT / f"{name}.txt"),
    ]
    if os.name != "nt":
        if _shared is None:
            _shared = (
                LineCountRotatingHandler(LOGS / f"{PROJECT}.log", COMBINED_MAX, COMBINED_BACKUPS),
                PlainTextHandler(TEXT / f"{PROJECT}.txt"),
            )
        handlers.extend(_shared)

    for handler in handlers:
        handler.addFilter(QuietFilter())
        handler.setLevel(log_level)
        handler.setFormatter(formatter)
        log.addHandler(handler)
    return log
