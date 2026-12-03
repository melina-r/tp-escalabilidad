# Monitor

El monitor comprueba la disponibilidad de los nodos del pipeline mediante
heartbeats UDP. Si un nodo deja de responder durante varios intentos, intenta
iniciar su contenedor con Docker y aplica un período de gracia antes de volver
a comprobarlo.

## Cómo funciona

1. Espera `STARTUP_GRACE` segundos para que los servicios tengan tiempo de
   arrancar.
2. Envía `PING` por UDP a cada contenedor de `MONITORED_NODES`, en
   `HEARTBEAT_PORT`, cada `PING_INTERVAL` segundos.
3. Si no recibe `PONG` dentro de `PING_TIMEOUT`, cuenta un fallo. Al llegar a
   `MAX_MISSES`, intenta iniciar el contenedor con `docker start` y evita
   nuevos intentos durante `RESTART_GRACE`.
4. También escucha datagramas en `REPORT_PORT`. Un mensaje de reporte cuyo
   segundo elemento identifica un nodo monitoreado provoca una comprobación
   inmediata de su heartbeat.

Los nodos deben tener activo el responder de `common.utils.heartbeat` y usar
el mismo `HEARTBEAT_PORT` que el monitor. El compose principal configura el
puerto `9500` y monitorea el gateway y las réplicas de los workers.

> **Alcance del reinicio:** el monitor ejecuta `docker start`, no `docker
> restart`. Esto inicia contenedores detenidos, pero no reinicia un proceso que
> no responde si su contenedor continúa en ejecución.

## Ejecución

El monitor forma parte del compose principal. Desde la raíz del repositorio,
construí e iniciá el stack:

```bash
docker compose up --build -d
```

Para revisar su estado y actividad:

```bash
docker compose ps monitor
docker compose logs -f monitor
```

Para detener el stack, desde la raíz:

```bash
docker compose down
```

La imagen está definida en `monitor/Dockerfile` y ejecuta `monitor/src/main.py`.
El monitor usa la biblioteca estándar de Python y el cliente de Docker instalado
en la imagen.

## Variables de entorno

| Variable | Valor predeterminado | Valor en el compose principal | Descripción |
| --- | --- | --- | --- |
| `MONITORED_NODES` | Vacío | Lista de contenedores del gateway y workers | Nombres separados por comas que se resolverán en la red Docker. El monitor no se incluye a sí mismo ni incluye RabbitMQ en la configuración actual. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP donde cada nodo responde `PONG`. Debe coincidir con el puerto configurado en los nodos. |
| `PING_TIMEOUT` | `0.5` segundos | No definido | Tiempo máximo de espera por cada respuesta `PONG`. |
| `PING_INTERVAL` | `1` segundo | No definido | Pausa entre rondas de comprobación. |
| `MAX_MISSES` | `3` | No definido | Fallos consecutivos antes de declarar un nodo no disponible e intentar iniciarlo. |
| `RESTART_GRACE` | `10` segundos | No definido | Período durante el que se omiten comprobaciones después de intentar iniciar un nodo. |
| `STARTUP_GRACE` | `15` segundos | `15` | Espera inicial antes de comenzar las comprobaciones. |
| `REPORT_PORT` | `9501` | `9501` | Puerto UDP donde escucha reportes de nodos. Un reporte debe tener el nombre del nodo como segundo elemento, por ejemplo `REPORT gateway`. |
| `PYTHONUNBUFFERED` | No definido | `1` | Hace que los logs de Python se emitan sin buffering. |

El compose principal define `MONITORED_NODES` explícitamente. Para agregar o
quitar servicios monitoreados, actualizá esa lista y asegurate de que cada
contenedor tenga habilitado el heartbeat.

## Acceso a Docker

El compose monta `/var/run/docker.sock` dentro del contenedor para que el
monitor pueda ejecutar `docker start`. El socket da al proceso acceso de
control sobre Docker en el host; ejecutá el monitor solo en un entorno de
confianza.