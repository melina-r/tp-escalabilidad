# tp-escalabilidad
Trabajo práctico de escalabilidad para la materia Sistemas Distribuidos I - Grupo 19

El cliente envia mensajes del estilo:

MSG_TYPE | TOTAL_SIZE | BODY
- MSG_TYPE = ARTICLE
Body -> [(size | field)] en un orden preestablecido
EOF  -> ""
ACK  -> 1

El CSV de entrada debe tener las columnas en este orden:
`,abstract,date_created,date_modified,in_language,name,url`.
La primera columna es un índice vacío y no se envía al gateway. El cliente
envía las otras seis columnas en ese mismo orden dentro de cada mensaje
`ARTICLE`.

Y recibe results con el formato listo para escribir en un archivo csv:
el primer resultado de cada tipo podria ser el encabezado del archivo csv que indica en qué orden se envian los resultados?

(PENDIENTE: batches?)

El gateway lee primero el MSG_TYPE, después el total_size y ahí todo el resto que sería el articulo.
El message handler parsea el articulo y agrega el client_uuid




Consulta 1 - Url y fecha de modificación para artículos escritos en inglés hasta 2020 inclusive. -> "before_2020_article"
[( url , fecha_mod)]

Resultado parcial:
Before2020En:
    url: string
    fecha_mod: string

TYPE_RESULT | TOTAL_SIZE | TYPE_FIELD | SIZE_FIELD | ...


Consulta 2 - No se realiza

Consulta 3 - Listado de palabras únicas compartidas entre cualquier artículo escrito en inglés y  cualquier artículo escrito en francés. -> "shared_words"
[ words ]

Resultado parcial:
SharedWord:
    word: string

TYPE_RESULT | TOTAL_SIZE | TYPE_FIELD | SIZE_FIELD

Consulta 4 - Pares (palabra, cantidad) del top 20 palabras más utilizadas entre todos los abstracts. Dentro de un mismo abstract las palabras se cuentan una sola vez y las palabras triviales (stopwords) se excluyen del top. -> "top_20"
[ (word, cant) ]

Resultado parcial:
Top20:
    word: string
    cant: int

TYPE_RESULT | TOTAL_SIZE | TYPE_FIELD | SIZE_FIELD | ...

Consulta 5 - Url y cantidad de palabras de abstract para los artículos escritos a partir del 2021 cuya  cantidad de palabras en el abstract sea superior al promedio de palabras de abstract de  todos los artículos escritos hasta el 2020 inclusive. Se aplica el mismo criterio para contabilizar palabras que la query anterior. -> "long_articles"

Resultado parcial:
LongArticle:
    url: string
    word_count: int

TYPE_RESULT | TOTAL_SIZE | TYPE_FIELD | SIZE_FIELD | ...


--------------------------------------

Cadena de consultas

Cliente -> Article -> Gateway

Gateway -> Article -> YearFilter

YearFilter -> Before2020En -> Gateway
YearFilter -> Article -> WordCleaner

Gateway -> Before2020En -> Cliente

WordCleaner -> CleanedWords -> WordCounter
WordCleaner -> CleanedWords -> ArticleWordCounter

WordCounter -> WordCount -> CountAggregation
CountAggregation -> WordCount -> Join

Join -> Top20 -> Gateway
Join -> SharedWords -> Gateway

Gateway -> Top20 -> Cliente
Gateway -> SharedWords -> Gateway

ArticleWordCounter -> ArticleWords -> MeanAggregation
MeanAggregation -> LongArticle -> Gateway

Gateway -> LongArticle -> Cliente

Resumen de objetos necesarios:
    Resultados:
        Before2020En
        SharedWord
        Top20
        LongArticle

    Intermedios:
        CleanedWords
        WordCount
        ArticleWords


CleanedWords:
    in_language: string
    url: string
    year: int
    words: [string]

TYPE_RESULT | TOTAL_SIZE | TYPE_FIELD(in_lang) | TYPE_SIZE(len(in_lang)) | in_lang
| TYPE_FIELD(url) | TYPE_SIZE(len(url)) | url | TYPE_FIELD(year) | TYPE_SIZE(4) | year | TYPE_FIELD(word) | TYPE_SIZE(len(word)) | word | ...

WordCount:
    word: string
    cant: int
    lang: dict{"en": 0, "fr": 0}

TYPE_RESULT | TOTAL_SIZE | TYPE_FIELD(word) | TYPE_SIZE(len(word)) | word
| TYPE_FIELD (count) | TYPE_SIZE (4) | cant | TYPE_FIELD (en_cant) | FIELD_SIZE (4) | en_cant | TYPE_FIELD(fr_cant) | FIELD_SIZE(4) | fr_cant

ArticleWordCount:
    year: int
    word_count: int
    url: string

TYPE_RESULT | TOTAL_SIZE | TYPE_FIELD(year) | FIELD_SIZE(4) | year
| FIELD_SIZE(4) | word_count | TYPE_FIELD(url) | FIELD_SIZE(len(url)) | url

