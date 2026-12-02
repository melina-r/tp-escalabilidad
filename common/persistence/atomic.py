import os
from .utils import fsync_dir

def atomic_write(path: str, data: bytes) -> None:
    """Reemplaza el contenido de `path` por `data` de forma atómica y durable.

    Después de una caída, `path` tiene el contenido viejo completo o el nuevo
    completo, nunca uno parcial. 

    No soporta escritores concurrentes sobre el mismo `path` (compartirían el
    `.tmp`); cada nodo escribe sólo su propia carpeta de estado.

    Ejemplo:
        >>> import json
        >>> state = {"sum": 1234, "n": 10}
        >>> atomic_write("/state/mean_aggregation_0/client_1/snapshot.bin",
        ...              json.dumps(state).encode())
        >>> with open("/state/mean_aggregation_0/client_1/snapshot.bin", "rb") as f:
        ...     json.loads(f.read())
        {'sum': 1234, 'n': 10}
    """
    dir_path = os.path.dirname(path) or "."
    os.makedirs(dir_path, exist_ok=True)

    tmp = path + ".tmp"
    temp_file = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        bytes_total = 0
        bytes_written = 0
        while bytes_total < len(data):
            bytes_written = os.write(temp_file, data[bytes_total:])
            if bytes_written == 0:
                raise OSError("Error writing to temporary file")
            bytes_total += bytes_written

        os.fsync(temp_file)
    finally:
        os.close(temp_file)
    os.replace(tmp, path)
    fsync_dir(dir_path)
