# FACULTAD DE INGENIERÍA

## Universidad de Buenos Aires

**Trabajo Práctico de Escalabilidad**

*Wikipedia Article Analysis*

Sistemas distribuidos I - Cátedra Roca

| Integrante | Email | Padrón |
| ----- | ----- | ----- |
| Retamozo, Melina | mretamozo@fi.uba.ar | 110065 |
| Liceri Martinez, Lucia Maria | lliceri@fi.uba.ar | 105964 |

---

## Introducción

El presente trabajo práctico tiene como objetivo el diseño de la arquitectura de un sistema distribuido capaz de procesar y analizar grandes volúmenes de datos extraídos de un conjunto de artículos de Wikipedia en idioma inglés y francés. El sistema está concebido para funcionar en un entorno de multicomputadoras, permitiendo escalar de forma horizontal la capacidad de cómputo para atender solicitudes aisladas de múltiples clientes simultáneamente.

En este diseño se plantea la solución mediante un sistema distribuído de datos en formato de "pipeline" donde las distintas consultas se construyen por etapas, evitando repetir las operaciones ya realizadas para una consulta anterior.

Para la comunicación entre los distintos componentes del sistema se utilizará además un Middleware orientado a mensajes implementado en entregas anteriores de la materia.

---

## Requerimientos del sistema

El sistema debe procesar el conjunto de datos de artículos de Wikipedia para resolver las siguientes consultas y retornar los resultados solicitados:

1. **Artículos históricos en inglés:** Filtrar y obtener la URL y la fecha de última modificación de todos los artículos redactados en idioma inglés cuya fecha de publicación sea hasta el año 2020 inclusive.

2. **Biografías e imágenes:** Identificar los artículos redactados en inglés o francés (hasta el año 2020 inclusive) que contengan las secciones "biography" o "biographie". Para estos artículos, obtener su nombre, URL y descargar sus correspondientes imágenes (formato en bytes) a través de la API de Wikimedia.

   *(En la entrega del Trabajo práctico de escalabilidad no se incluye entre las funcionalidades esperadas).*

3. **Intersección de vocabulario entre idiomas:** Identificar y generar un listado de palabras únicas que estén presentes en al menos un artículo en inglés y, simultáneamente, en al menos un artículo en francés.

4. **Top 20 de palabras frecuentes en abstracts:** Calcular el top 20 de pares (palabra, cantidad) más utilizados considerando la totalidad de los abstracts de los artículos.

   *Criterio de conteo:* Dentro de un mismo abstract, cada palabra se contabiliza como máximo una sola vez. Se deben filtrar y excluir explícitamente las palabras triviales (stopwords).

5. **Artículos con abstracts extensos posteriores a 2020:** Filtrar y devolver la URL y la cantidad de palabras del abstract para aquellos artículos redactados a partir del año 2021 cuya cantidad de palabras en el abstract sea estrictamente superior al promedio de palabras por abstract de todos los artículos escritos hasta el año 2020 inclusive. Se aplicará el mismo criterio de conteo y filtrado de palabras que en la consulta anterior.

---

## Arquitectura del sistema

### Casos de uso

En el sistema diseñado se requiere de un cliente que envíe datos de artículos de Wikipedia para poder procesarlos generando cada una de las consultas requeridas por el enunciado.

Aunque se podría tomar cada consulta por separado a petición del cliente, este sistema está implementado para responder a todas ellas y no hay opción de solo responder algunas de ellas. En cada conexión de los clientes se aplicarán todos los casos de uso.

```mermaid
graph LR
    Client((client)) --> CU1[CU1<br/>inglés hasta 2020]
    Client --> CU3[CU3<br/>palabras compartidas]
    Client --> CU4[CU4<br/>top 20 palabras]
    Client --> CU5[CU5<br/>articulos que superen<br/>el promedio de palabras]
```

---

### Vista lógica

Este diagrama de clases modela los componentes principales del sistema como los distintos workers:

```mermaid
classDiagram
    class Middleware {
        +binding_keys
        +queue
        +recv() data
        +send(msg, routing_key)
    }

    class MessageProtocol {
        +serialize_msg(msg) data
        +deserialize_msg(data) client_id, msg
    }

    class MessageHandler {
        +client_id
        +serialize_msg(msg) data
        +deserialize_msg(data) client_id, msg
    }

    class YearFilter {
        -input_exchange
        -output_exchange
        +definer() client, msg
        +process(message, ack, nack) Article, year
    }

    class BioFilter {
        -input_exchange
        -output_exchange
        +check_bio(data, client)
    }

    class Agregation {
        <<abstract>>
        +input_exchange
        +output_exchange
        +control_exchange
        +process()
        +send_results()
        +propagate_eof()
    }

    class CountAgregation {
        +count_by_client
        +process()
        +send_results()
    }

    class MeanAgregation {
        -mean_by_client
        +save_to_file()
        +process()
        +send_results()
    }

    class Join {
        +input_exchange
        +output_exchange
        +words_by_client
        +eof_by_client
        +calculate_top()
        +get_shared_words()
        +send_results()
    }

    YearFilter o-- Middleware
    BioFilter o-- Middleware
    Agregation o-- Middleware
    YearFilter ..> MessageProtocol : Use
    BioFilter ..> MessageProtocol : Use
    Agregation ..> MessageProtocol : Use
    Join ..> MessageProtocol : Use
    MessageHandler ..> MessageProtocol : Use
    Agregation <|-- CountAgregation
    Agregation <|-- MeanAgregation
```

---

### Vista de procesos

```mermaid
flowchart TD
    A([recibir fila]) --> B[parsear a Article]
    B --> C{año < 2020}

    C -- Sí --> C1[Consulta 1<br/>url, fecha_mod]
    C --> D[separador de palabras]

    D --> E1[word counter article]
    D --> E2[word counter]

    E1 --> F1[calcular promedios]
    F1 --> G1[articulos con mas palabras<br/>que el promedio]
    G1 --> C5[Consulta 5<br/>url, cant]

    E2 --> F2[Agg word counter]
    F2 --> G2[join]

    G2 --> H1[frances e ingles]
    G2 --> H2[top]

    H1 --> C3[Consulta 3<br/>palabras compartidas]
    H2 --> C4[Consulta 4<br/>top 20]
```

En este diagrama se modela el flujo de procesamiento de la información a través de las distintas consultas para reutilizar el procesamiento realizado para una consulta anterior.

Inicialmente se lee la información de un artículo enviada por el cliente, se toman los campos necesarios y se descartan todos aquellos que no aporten información.

Como primera etapa de procesamiento se filtra la información por el año de creación, en caso de ser menor a 2020 se envía a los nodos de procesamiento de la consulta 1.

Luego de pasar por el filtro del año, la información llega a un nodo que se encarga de limpiar el texto del abstract para eliminar stopwords y separar el texto en palabras para luego distribuir esa lista de palabras hacia dos nodos que se encargarán de llevar la cuenta de las palabras. El primer nodo cuenta las palabras por cada artículo para resolver la consulta 5, mientras que el otro nodo lleva una cuenta total de palabras para resolver las consultas 3 y 4.

El nodo que se encarga de llevar una cuenta global podría estar replicado, por lo tanto es necesario incluir dos nodos extras: el agregation y el join. Ambos se encargan de unificar la información recibida de las distintas réplicas y el join será el que genere la respuesta.

Por otro lado, la consulta 5 debe resolverse primero haciendo un promedio de todas las palabras por abstract de los artículos hasta 2020, para esto se almacenará temporalmente los artículos con año mayor a 2020 y una vez obtenido el promedio total se procederá a filtrar aquellos que superen el promedio calculado.

---

### Diagramas de Secuencia

#### Consulta 1

```mermaid
sequenceDiagram
    participant message_handler
    participant year_filter

    message_handler->>year_filter: Article, client_id
    activate year_filter
    year_filter-->>message_handler: client_id, url, date_modified
    deactivate year_filter
```

#### Consultas 3 y 4

```mermaid
sequenceDiagram
    participant message_handler
    participant year_filter
    participant word_cleaner
    participant word_counter
    participant count_aggregation
    participant join

    message_handler->>year_filter: Article, client_id
    year_filter->>word_cleaner: Article(year=2020/2021), client_id
    word_cleaner->>word_counter: client_id, in_language, id_article, url, year, [words]

    year_filter->>word_cleaner: end of file
    word_cleaner->>word_counter: end of file

    word_counter->>count_aggregation: client_id, word, in_language, cant
    word_counter->>count_aggregation: end of file

    count_aggregation->>join: client_id, (word, language, cant)
    join-->>message_handler: client_id, [words]
    join-->>message_handler: client_id, [(word, cant)]
```

#### Consulta 5

```mermaid
sequenceDiagram
    participant message_handler
    participant year_filter
    participant word_cleaner
    participant article_word_counter
    participant mean_aggregation

    message_handler->>year_filter: Article, client_id
    year_filter->>word_cleaner: Article(year=2020/2021), client_id
    word_cleaner->>article_word_counter: client_id, in_language, id_article, url, year, [words]

    year_filter->>word_cleaner: end of file
    word_cleaner->>article_word_counter: end of file

    article_word_counter->>mean_aggregation: client_id, url, word, cant
    activate mean_aggregation
    mean_aggregation->>mean_aggregation: record_article_count_to_file
    article_word_counter->>mean_aggregation: end of file
    mean_aggregation->>mean_aggregation: read_article_count
    mean_aggregation-->>message_handler: client, [url, cant]
    deactivate mean_aggregation
```

Estos diagramas de secuencia buscan explicar cuál es el proceso de la generación del resultado de cada una de estas consultas.

---

### Diagramas de Actividades y Coordinación

#### Manejo de Conexiones en Servidor

```mermaid
stateDiagram-v2
    state gateway {
        [*] --> SocketCreation: creación de socket para recibir conexiones
        SocketCreation --> AcceptorWait
        SocketCreation --> SigtermWait: esperando sigterm
        SigtermWait --> EliminarTodas: eliminar todas las conexiones
        EliminarTodas --> CloseConnection: Close
        CloseConnection --> [*]
    }

    state acceptor {
        AcceptorWait --> EsperandoNuevos: Esperando recibir nuevos clientes
        EsperandoNuevos --> NuevoCliente: Nuevo cliente
        NuevoCliente --> ManejaPeticiones
        NuevoCliente --> EliminarViejas: Eliminar conexiones viejas
        EliminarViejas --> EsperandoNuevos
    }

    state message_handler {
        ManejaPeticiones --> ManejaRespuestas: maneja las peticiones / respuestas del cliente
        ManejaRespuestas --> ManejaPeticiones
    }

```

En este diagrama de actividades se puede observar cómo se manejan las conexiones de los clientes dentro del sistema del servidor.


---

### Vista de desarrollo

![Vista de desarrollo](imgs\despliegue.png)

Este diagrama describe la organización modular del código fuente y la separación en componentes lógicos reutilizables. Todos ellos utilizan el middleware de colas y exchanges para comunicarse entre sí.

---

### Vista física

```mermaid
graph TD
    subgraph ClientNode[Client Node]
        Client[Client]
        CSV[input.csv]
    end

    subgraph GatewayNode[Gateway Node]
        GH[Message_handler]
    end

    subgraph MomNode[MOM Node]
        MOM[Middleware]
    end

    subgraph YFGroup[Year Filter Nodes]
        YF[Year_filter]
    end

    subgraph WCGroup[Word Cleaner Nodes]
        WC[Word_Cleaner]
    end

    subgraph JoinGroup[Join Nodes]
        JN[Join]
    end

    subgraph WCounterGroup[Word Counter Nodes]
        WCo[Word_Counter]
    end

    subgraph WAggGroup[Word Aggregation Nodes]
        WAgg[Word_Aggregation]
    end

    Client --> GH
    GH --> MOM
    YF <--> MOM
    WC <--> MOM
    JN <--> MOM
    WCo <--> MOM
    WAgg <--> MOM
```

En este diagrama se muestra que cada uno de los nodos de procesamiento pueden instanciarse en una computadora independiente. Esta segregación en nodos diferenciados permite escalar de manera individual aquellos componentes que requieran mayor capacidad de cómputo (como los workers de conteo de palabras) en múltiples instancias, satisfaciendo los requerimientos de escalabilidad en entornos multicomputadoras.

---

## Planificación de tareas

### Fase 1: Ingesta, Filtros y Despliegue Base
**Asignada a:** Melina

* **Cliente:** Desarrollar el script que lee el dataset de Kaggle y envía los mensajes iniciales.
* **Gateway & MessageHandler:** Implementar el punto de entrada del servidor, aceptar conexiones de los clientes y deserializar los mensajes para extraer los campos útiles.
* **YearFilter:** Desarrollar el worker que recibe el artículo parseado y lo rutea hacia las siguientes colas dependiendo de si el año es $año \le 2020$ o $año \ge 2021$.
* **BioFilter:** Implementar la lógica para buscar las secciones "biography" o "biographie" e integrar la API de Wikimedia para descargar los bytes de las imágenes correspondientes.
* **Docker Compose:** Armar el archivo `docker-compose.yml` definiendo la topología de la red, el middleware (RabbitMQ/ZeroMQ) y configurando las réplicas de los workers.

### Fase 2: Análisis, Motor de Texto y Conteo Distribuido
**Asignada a:** Lucía

* **Análisis del Dataset:** Crear un script de exploración (ej. con Pandas) para perfilar el tamaño de los abstracts y el volumen de artículos del 2021, definiendo si la agregación usará RAM o disco.
* **WordCleaner:** Implementar el worker que recibe los artículos, elimina las stopwords y tokeniza (separa) las palabras del abstract.
* **WordCounter (Global):** Desarrollar el worker replicable que recibe las palabras limpias y lleva el conteo parcial (necesario para el Top 20 y las palabras compartidas EN/FR).
* **Article WordCounter (Local):** Desarrollar el worker replicable que cuenta cuántas palabras tiene el abstract de cada artículo de forma individual.
* **Lógica de EOF (End Of File):** Configurar los workers de conteo para que, al recibir la señal de fin de datos, reenvíen sus conteos parciales a la capa de agregación y propaguen el EOF.

### Fase 3: Agregación, Sincronización y Cierre
**Asignada a:** Lisandro

* **CountAggregation:** Implementar el nodo que unifica los conteos parciales provenientes de todas las réplicas de WordCounter.
* **MeanAggregation:** Desarrollar la lógica que calcula el promedio de palabras de los abstracts (hasta 2020) y luego filtra los artículos (desde 2021) que lo superan.
* **Join:** Desarrollar el nodo final que cruza los datos para obtener las palabras únicas compartidas entre Inglés y Francés, y el Top 20 de palabras más utilizadas.
* **Barreras de Sincronización:** Asegurar que el Join y el MeanAggregation bloqueen la emisión de sus resultados hasta haber recibido el EOF de todas las réplicas anteriores.
* **Graceful Quit (SIGTERM):** Implementar la captura de señales del sistema operativo en el Gateway y los workers para liberar recursos, cerrar sockets y apagar la topología limpiamente.

---

### Replanificación de tareas (Ajustes de Alcance)

Durante la realización del trabajo de escalabilidad hubo modificaciones en el equipo y en consecuencia cambiaron también los requisitos del sistema:
* La consulta 2 ya no es obligatoria.
* La concurrencia de múltiples clientes conectados en simultáneo se posterga a la próxima entrega.

Al mismo tiempo se adaptaron las tareas para dividirlas nuevamente entre dos integrantes:

#### Frente 1: Ingesta, Arquitectura y Cierre
**Asignado a:** Melina

* **Cliente:** Armar el script que procesa el dataset de Kaggle y emite los eventos iniciales.
* **Gateway & MessageHandler:** Implementar el punto de recepción (ahora simplificado a un solo flujo por vez) y extraer los campos útiles.
* **YearFilter:** Enrutar los artículos según su año de publicación.
* **Join (Nodo Final):** Programar el cruce de datos para calcular el Top 20 y encontrar las palabras compartidas entre inglés y francés.
* **Docker Compose:** Configurar la red, levantar el middleware y dejar listas las réplicas de los workers.
* **Graceful Quit (SIGTERM):** Garantizar la captura de señales del sistema para un apagado limpio de los contenedores.

#### Frente 2: Análisis, Motor Textual y Agregaciones
**Asignado a:** Lucía

* **Análisis del Dataset:** Script exploratorio para decidir si el MeanAggregation va a guardar los artículos de 2021 en memoria o en disco.
* **WordCleaner:** Desarrollar la tokenización de los abstracts y el filtrado de stopwords.
* **Workers de Conteo (Global y Local):** Implementar la lógica de sumarización de palabras distribuyéndola en las réplicas.
* **Nodos de Agregación (Count y Mean):** Consolidar los conteos parciales y calcular el promedio histórico para filtrar los artículos de la última query.
* **Sincronización de Flujo (EOF):** Armar las barreras lógicas para que las agregaciones y el Join esperen el fin de archivo de todas las réplicas antes de procesar los resultados finales.

---

## Conclusión

El diseño presentado busca garantizar la escalabilidad del sistema ante la demanda de procesamiento de grandes volúmenes de datos. Además, permite reutilizar etapas de procesamiento repetitivas entre las distintas consultas manteniendo el aislamiento entre cada una de ellas.

Es posible que al momento de desarrollar este sistema algunas características especificadas en este documento resulten inviables y se deban modificar para cumplir con el objetivo del trabajo práctico por lo que posteriormente podríamos seguir iterando este diseño.
