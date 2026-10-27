"""
Código del cliente: lectura del dataset + solicitudes
Actualmente dejo este código dummy para probar el docker-compose

1. descargar ambos datasets en paralelo
2. Crear una cola de mensajes general para recibir los datos de ambos datasets
3. seleccionar un subset de datos de cada dataset en paralelo y enviarlos a la cola de mensajes
4. parsear los datos de la cola y enviar solicitudes al gateway
5. recibir respuestas y persistirlas en un archivo de salida

"""
import os
import signal
from datetime import time

CLIENT_ID = os.getenv("CLIENT_ID", f"client_{os.getpid()}")
SERVER_HOST = os.getenv("SERVER_HOST", "gateway")
SERVER_PORT = int(os.getenv("SERVER_PORT", 8080))
DATASET_PATH = os.getenv("DATASET_PATH", "/app/dataset/input.csv")

print(f"[{CLIENT_ID}] Iniciando cliente. Conectando a {SERVER_HOST}:{SERVER_PORT}...")

running = True


def handle_sigterm(signum, frame):
    global running
    print(f"[{CLIENT_ID}] Señal {signum} recibida en el cliente. Apagando limpiamente...")
    running = False


signal.signal(signal.SIGTERM, handle_sigterm)
signal.signal(signal.SIGINT, handle_sigterm)

print(f"[{CLIENT_ID}] Cliente iniciado y esperando mensajes...")

while running:
    time.sleep(1)

print(f"[{CLIENT_ID}] Cliente detenido exitosamente.")
