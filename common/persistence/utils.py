
import os


def fsync_dir(dir_path: str) -> None:
    """Hace durables las entradas (archivos y carpetas creados, renombrados o
    borrados) dentro de `dir_path`."""
    if os.name == "nt":
        return
    dir_fd = os.open(dir_path, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)

    