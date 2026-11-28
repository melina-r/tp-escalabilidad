
import socket
import os
import subprocess
import logging
import time
import threading

PING_TIMEOUT = float(os.getenv("PING_TIMEOUT", "0.5"))
HEARTBEAT_PORT = int(os.getenv("HEARTBEAT_PORT", "9500"))
PING_INTERVAL = int(os.getenv("PING_INTERVAL", "1"))
MAX_MISSES = int(os.getenv("MAX_MISSES", "3"))
MONITORED_NODES = [n for n in os.getenv("MONITORED_NODES", "").split(",") if n]
RESTART_GRACE = int(os.getenv("RESTART_GRACE", "10"))
REPORT_PORT = int(os.getenv("REPORT_PORT", "9501"))
STARTUP_GRACE = int(os.getenv("STARTUP_GRACE", "15"))

def ping(host):
    """True si 'host' responde PONG dentro de PING_TIMEOUT"""
    try: 
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(PING_TIMEOUT)
        sock.sendto(b"PING", (host, HEARTBEAT_PORT))
        data, _ = sock.recvfrom(1024)
        return data == b"PONG"
    except OSError:
        return False
    finally:
        sock.close()

def resolve_container(service):
    """Nombre del container Docker para un servicio de compose."""
    out = subprocess.run(
        ["docker", "ps", "-a", "--filter", f"label=com.docker.compose.service={service}", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
        check=False
    )
    names = out.stdout.split() 
    return names[0] if names else None

def restart(service):
    name = resolve_container(service)
    if not name:
        logging.error(f"[MONITOR] No se encontró container para {service}")
        return
    
    logging.info(f"[MONITOR] Reiniciando {service} ({name})")
    result = subprocess.run(["docker", "start", name], check=False, capture_output=True)
    if result.returncode == 0:
        logging.info(f"[MONITOR] {service} reiniciado correctamente")
    else:
        logging.error(f"[MONITOR] Error al reiniciar {service}: {result.stderr}")

def watch_nodes():
    misses = {n: 0 for n in MONITORED_NODES}
    while True:
        now = time.time()
        for node in MONITORED_NODES:
            if now < _grace_until.get(node, 0):
                continue
            if ping(node):
                if node in _dead:
                    logging.info(f"[MONITOR] {node} responde nuevamente")
                    _dead.discard(node)
                if misses[node]:
                    logging.info(f"[MONITOR] {node} responde nuevamente")
                misses[node] = 0
            else:
                misses[node] += 1
                logging.warning(f"[MONITOR] {node} no responde (intento {misses[node]})")
                if misses[node] == MAX_MISSES:
                    declare_dead(node)
                    misses[node] = 0
        time.sleep(PING_INTERVAL)

_lock = threading.Lock()
_grace_until = {}
_dead = set()

def declare_dead(node):
    """Reinicia el nodo si no está dentro del grace period. Lo llaman el watch loop
    (por misses) y el listener (por REPORTs)."""
    with _lock:
        if time.time() < _grace_until.get(node, 0):
            return
        logging.warning(f"[MONITOR] {node} no responde, reiniciando...")
        restart(node)
        _dead.add(node)
        _grace_until[node] = time.time() + RESTART_GRACE

def listen_reports():
    """Escucha REPORTs de los nodos y marca como alive si llegan."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", REPORT_PORT))
    while True:
        data, addr = sock.recvfrom(1024)
        try:
            node = data.decode().split()[1]
        except (IndexError, UnicodeDecodeError):
            logging.error(f"[MONITOR] Error procesando REPORT: {data}")
            continue
        if node not in MONITORED_NODES:
            continue
        if not ping(node) and not ping(node):
            declare_dead(node)

def main():
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s | %(levelname)-8s | %(message)s")
    logging.info(f"[MONITOR] Vigilando {len(MONITORED_NODES)} nodos: {MONITORED_NODES}")
    threading.Thread(target=listen_reports, daemon=True).start()
    time.sleep(STARTUP_GRACE) # Esperar a que los nodos arranquen
    watch_nodes()                                    # bloquea para siempre
 
 
if __name__ == "__main__":
    main()