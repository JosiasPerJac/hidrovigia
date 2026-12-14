# HidroVigía

HidroVigía es un prototipo académico de alerta temprana de dengue y leptospirosis en Ecuador. Estima el riesgo a dos a cuatro semanas para las 24 provincias. El tablero reúne el mapa de riesgo, el ranking de intervención y la comparación semanal de casos y lluvia.

`HDFS → productores → Kafka → Spark Structured Streaming → Kafka y HDFS → tablero`

[Video de la demostración](https://youtu.be/HdvAiW8_l0k) (YouTube, 9 min): problema, arquitectura y recorrido de Kafka a Spark, la alerta y el tablero.

## Requisitos

- Docker Engine con Docker Compose v2 y acceso a Internet para construir las imágenes. Se recomiendan 8 GiB de memoria disponibles para Docker.
- Git y Bash. En Windows, usa Docker Desktop con contenedores Linux y ejecuta los comandos en **Git Bash**.
- El paquete de datos de entrega `hidrovigia-datos-v1-handoff.tar.gz` para la primera instalación con datos. El paquete se distribuye por separado y conserva los datos procesados y la cartografía. Si ya tienes esos datos en HDFS, puedes reutilizarlos.

## Despliegue rápido

Clona el repositorio y entra al directorio.

```bash
git clone https://github.com/JosiasPerJac/hidrovigia.git
cd hidrovigia
mkdir -p data
```

Coloca el paquete en `data/hidrovigia-datos-v1-handoff.tar.gz` y ejecuta:

```bash
bash demo/desplegar.sh
```

El comando inicia HDFS, Kafka, Spark y el tablero principal, espera a que los servicios estén disponibles e importa los datos que falten. Después genera las etiquetas y los modelos si aún no están publicados, reproduce siete semanas y verifica la salida. La demo queda abierta en [localhost:8502](http://localhost:8502/). El primer arranque incluye la descarga de imágenes y el entrenamiento cuando no hay modelos en HDFS.

Si guardaste el paquete en otro lugar, pasa su ruta entre comillas.

```bash
bash demo/desplegar.sh demo "/ruta/al/hidrovigia-datos-v1-handoff.tar.gz"
```

Elige el modo de arranque según lo que quieras ejecutar.

| Comando | Resultado |
| --- | --- |
| `bash demo/desplegar.sh servicios` | Inicia los servicios y el tablero de 8501. Funciona sin el paquete. |
| `bash demo/desplegar.sh preparar` | Inicia los servicios e importa los datos y entrena los modelos cuando hacen falta. |
| `bash demo/desplegar.sh demo` | Ejecuta la preparación y la demo completa. Es el modo predeterminado. |

## Interfaces locales

| Interfaz | URL | Contenido |
| --- | --- | --- |
| Tablero de la demo | [localhost:8502](http://localhost:8502/) | Resultados de la reproducción corta que acaba de verificar el script. |
| Tablero principal | [localhost:8501](http://localhost:8501/) | Alertas del flujo principal en `/streaming/riesgo/alertas`. |
| Kafka UI | [localhost:8082](http://localhost:8082/) | Tópicos de casos, clima y alertas en modo de consulta. |
| Spark master | [localhost:8080](http://localhost:8080/) | Aplicaciones y estado del clúster. |
| Spark worker | [localhost:8081](http://localhost:8081/) | Estado del nodo de ejecución. |
| HDFS NameNode | [localhost:9870](http://localhost:9870/) | Estado de HDFS y explorador de archivos. |

Los tableros se sirven desde Docker Compose. Después de la primera carga, 8501 muestra datos al procesar un flujo en su ruta principal. Para explorar los resultados de inmediato, abre el tablero aislado de 8502.

## Repetir la demo

La demo reproduce de **2025-SE06 a 2025-SE12**. Las primeras cuatro semanas proporcionan los rezagos. El comando de verificación comprueba **168 mensajes en cada tópico de entrada**, **144 alertas en Kafka y HDFS** y **cero duplicados en Kafka**.

Para repetirla en un entorno que ya contiene los datos y los modelos, ejecuta `bash demo/desplegar.sh`. El script cierra el tablero anterior de la demo de este proyecto antes de abrir el nuevo en el puerto 8502. El tablero principal sigue disponible en 8501 y las alertas anteriores se conservan en Kafka y HDFS. El nuevo identificador aparece en la terminal y en el selector de reproducción.

Para observar el proceso por etapas, prepara el entorno y ejecuta los comandos por separado. En Git Bash se exportan las variables siguientes para conservar las rutas internas de HDFS y Docker.

```bash
export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*'
bash demo/desplegar.sh preparar
id="demo-$(date -u +%Y%m%d-%H%M%S)"
bash demo/ejecutar.sh iniciar "$id"
bash demo/ejecutar.sh reproducir "$id"
bash demo/ejecutar.sh verificar "$id"
```

Abre [el tablero de la demo](http://localhost:8502/) después de iniciar. Cuando aparezcan las alertas, selecciona una enfermedad, una semana y una provincia. El nivel alto indica una puntuación alta de superar el **canal endémico de esa provincia**. En semanas con umbrales bajos, uno o dos casos pueden bastar para etiquetar un brote. Usa el historial para consultar el conteo observado.

## Cargar el histórico en el tablero principal

Con los datos y modelos preparados, publica el histórico y procesa la reproducción en el estado principal.

```bash
export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*'
bash demo/desplegar.sh preparar
historico="historico-$(date -u +%Y%m%d-%H%M%S)"
bash kafka/productores/ejecutar.sh ambos --pausa 0 --id-reproduccion "$historico"
bash spark/streaming/ejecutar.sh --hasta-agotar --reproduccion-id "$historico"
bash spark/streaming/ejecutar.sh --verificar
```

Abre [el tablero principal](http://localhost:8501/) y selecciona la reproducción indicada. El paquete de entrega completo contiene **361 semanas** para la publicación: 8664 mensajes por tópico de entrada y 17 136 alertas a partir de las 357 semanas evaluables. El procesamiento histórico requiere más tiempo que la demo.

## Operación y diagnóstico

| Situación | Acción |
| --- | --- |
| Consultar el estado de los servicios | `docker compose ps --all`. `init` termina con código 0 después de preparar HDFS y Kafka. |
| Verificar HDFS, Kafka y Spark | `bash infra/verificar-cluster.sh` con Bash, Python 3 y las variables de Git Bash indicadas arriba. |
| Consultar los registros | `docker compose logs --tail=100` o `docker compose logs --tail=100 dashboard`. |
| Cerrar el tablero aislado | `bash demo/ejecutar.sh detener demo-id`, con el identificador que imprimió el script. |
| Otro servicio ocupa el puerto 8502 | Identifica el servicio que escucha en ese puerto y libéralo antes de iniciar la demo. Para contenedores, consulta `docker ps`. |
| Detener el clúster | Cierra primero la demo si está abierta y ejecuta `docker compose down`. Los volúmenes se conservan. |

## Documentación

- [Informe editable](docs/informe-hidrovigia.docx) y [fuente del informe](docs/informe.md).
- [Guía técnica](docs/operacion.md) para reconstruir el histórico desde las fuentes, entrenar los modelos y operar Kafka y Spark.
- [Diccionario de datos](docs/diccionario-datos.md) y [diagrama de arquitectura](docs/figuras/arquitectura.png).
- [Video de la demostración](https://youtu.be/HdvAiW8_l0k) y [guion](docs/guion-video.md).

Los paisajes del río Napo y el volcán Cotopaxi se generaron con OpenAI Image Generation para el portal. [Términos de uso de OpenAI](https://openai.com/policies/terms-of-use/).
