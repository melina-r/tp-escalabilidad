import logging


class ColorFormatter(logging.Formatter):
    GREY = "\x1b[38;20m"
    GREEN = "\x1b[32;20m"
    YELLOW = "\x1b[33;20m"
    RED = "\x1b[31;20m"
    BOLD_RED = "\x1b[31;1m"
    RESET = "\x1b[0m"
    FORMAT = "%(asctime)s | %(levelname)-8s | %(service)s | %(message)s"

    FORMATS = {
        logging.DEBUG: GREY + FORMAT + RESET,
        logging.INFO: GREEN + FORMAT + RESET,
        logging.WARNING: YELLOW + FORMAT + RESET,
        logging.ERROR: RED + FORMAT + RESET,
        logging.CRITICAL: BOLD_RED + FORMAT + RESET,
    }

    def __init__(self, service):
        super().__init__()
        self.service = service

    def format(self, record):
        log_fmt = self.FORMATS.get(record.levelno)
        formatter = logging.Formatter(
            log_fmt, datefmt="%H:%M:%S", defaults={"service": self.service}
        )
        return formatter.format(record)


def setup_logging(service, level=logging.INFO):
    """Configura el logger raíz y silencia librerías ruidosas."""
    root_logger = logging.getLogger()

    # Evitar duplicar handlers si la función se llama más de una vez
    if not root_logger.handlers:
        root_logger.setLevel(level)
        handler = logging.StreamHandler()
        handler.setFormatter(ColorFormatter(service))
        root_logger.addHandler(handler)

    # Silenciar logs ruidosos globalmente para todos los servicios
    logging.getLogger("pika").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
