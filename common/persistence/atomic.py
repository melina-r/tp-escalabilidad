import os


def atomic_write(path: str, data: bytes) -> None:
    """Reemplaza el contenido de `path` por `data` de forma atómica y durable.

    Después de una caída, `path` tiene el contenido viejo completo o el nuevo
    completo, nunca uno parcial. 

    No soporta escritores concurrentes sobre el mismo `path` (compartirían el
    `.tmp`); cada nodo escribe sólo su propia carpeta de estado.

    Ejemplo:
        >>> import pickle
        >>> state = {"sum": 1234, "n": 10}
        >>> atomic_write("/state/mean_aggregation_0/client_1/snapshot.bin",
        ...              pickle.dumps(state))
        >>> with open("/state/mean_aggregation_0/client_1/snapshot.bin", "rb") as f:
        ...     pickle.loads(f.read())
        {'sum': 1234, 'n': 10}
    """
    if len(data) == 0: return

    os.makedirs(os.path.dirname(path), exist_ok=True)
    
    tmp = path + ".tmp"
    temp_file = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)

    bytes_written = os.write(temp_file, data[bytes_written:])
    while bytes_written < len(data):
        if bytes_written == 0:
            raise RuntimeError("Error writing to temporary file")
        bytes_written += os.write(temp_file, data[bytes_written:])

    temp_file.flush()
    os.fsync(temp_file.fileno())

    os.replace(tmp, path)

    if os.name != "nt":
        dir_fd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
