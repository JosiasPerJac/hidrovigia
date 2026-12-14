# G7 · Guion de grabación de HidroVigía

Apunta a **7 min 30 s**, con un máximo de **10 minutos**. Graba primero la pantalla en tres clips y después la narración con cámara. Usa una sola reproducción desde el tablero vacío hasta las alertas verificadas.

## Preparación antes de grabar

1. Abre Docker Desktop. Desde la raíz del repositorio, usa Git Bash en Windows o una terminal Bash en macOS. Prepara los servicios y los modelos fuera de cámara. En un entorno limpio, coloca primero el paquete de datos en `data/hidrovigia-datos-v1-handoff.tar.gz`.

   ```bash
   export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*'
   bash demo/desplegar.sh preparar
   id="demo-video-$(date -u +%Y%m%d-%H%M%S)-$RANDOM"
   bash demo/ejecutar.sh iniciar "$id"
   ```

2. Abre [el tablero de la demo](http://localhost:8502/), [Kafka UI](http://localhost:8082/) y [Spark Master](http://localhost:8080/). Espera a que Spark muestre `hidrovigia-alertas` y comprueba que el tablero todavía no tenga alertas. Al iniciar, HidroVigía cierra automáticamente el tablero anterior de la demo del mismo proyecto.
3. Ten a mano el [diagrama de arquitectura](figuras/arquitectura.png), la [captura de métricas](capturas/06-metricas-modelos.png) y el [README](../README.md#repetir-la-demo). Conserva la misma terminal y el mismo valor de `$id` durante toda la toma.
4. En OBS Studio, agrega una fuente de captura de pantalla para alternar entre el navegador y la terminal. Usa formato horizontal, 1080p y 30 fps si el equipo lo permite. Cierra las notificaciones y aumenta el tamaño de la letra en la terminal. Graba una prueba de 15 segundos y confirma que se lean los comandos, los conteos y los nombres del mapa. [Guía oficial de OBS](https://obsproject.com/kb/quick-start-guide).

## Tomas de pantalla

Graba con el micrófono silenciado. Deja unos segundos quietos al inicio y al final de cada toma para el montaje.

| Archivo | Qué debe quedar grabado |
| --- | --- |
| `01-portada-arquitectura.mp4` | Portada animada y diagrama de arquitectura. Inicia la grabación antes de abrir el tablero para capturar la transición del mapa al paisaje. |
| `02-flujo-en-vivo.mp4` | En una toma, muestra el tablero vacío, ejecuta `reproducir`, abre un mensaje de casos y otro de clima, muestra el trabajo en Spark y una alerta de la misma ejecución. Vuelve al tablero para registrar cómo cambia al llegar las alertas. Las esperas se recortan en la edición. |
| `03-tablero-verificacion.mp4` | Explora el mapa, cambia la enfermedad y la semana, muestra la gráfica y el ranking. Registra el comando `verificar` y deja el resultado visible. Abre las métricas de dengue y el README. |

Completa las tomas 2 y 3 con el mismo `$id`. Si necesitas otro intento desde cero después de ejecutar `reproducir`, crea un identificador nuevo y vuelve a grabar el flujo y la verificación con él. La portada y el diagrama se pueden conservar si el identificador anterior queda fuera de cuadro.

Si te resulta más cómodo grabar la pantalla de corrido, conserva el mismo orden y deja una pausa al pasar a la siguiente toma. Puedes conservar la extensión que genere OBS, como `.mkv`.

## Narración con cámara

Graba después de revisar las tomas para que lo que digas coincida con lo que aparece. Coloca la cámara a la altura de los ojos, en horizontal, con luz de frente y en un lugar silencioso. Usa los bloques de «Qué mostrar y qué decir» como guía. Puedes grabar un archivo llamado `04-narracion.mp4`, dejando dos segundos de silencio entre bloques, o enviar los bloques numerados por separado. Si te equivocas, haz una pausa y repite la frase completa.

## Qué mostrar y qué decir

### 0:00–0:35 · Presenta el problema

**En pantalla.** Abre la portada del tablero de la demo.

> Hola, soy Gabriel Miño. Junto con Josias Perez desarrollamos HidroVigía, un prototipo académico de alerta temprana para dengue y leptospirosis en Ecuador. Estimamos el riesgo de brote para las 24 provincias con dos a cuatro semanas de anticipación. Hoy voy a mostrar el recorrido desde los datos en Kafka hasta una alerta en el tablero.

### 0:35–1:20 · Recorre la arquitectura

**En pantalla.** Muestra el diagrama y señala HDFS, los productores, Kafka, Spark y las salidas.

> Los casos y las variables ambientales se guardan en HDFS. Los productores envían los históricos de casos y clima a Kafka semana por semana. Spark une los mensajes por reproducción, provincia y semana, recupera los antecedentes y aplica un modelo para cada enfermedad. Spark publica las alertas en Kafka y guarda una copia en HDFS. El tablero lee esa copia.

### 1:20–2:00 · Muestra el estado inicial

**En pantalla.** Muestra el comando `iniciar` que ya ejecutaste, el tablero sin alertas y la aplicación `hidrovigia-alertas` en Spark Master.

> Esta demo tiene un identificador propio para distinguirla de los ensayos anteriores. Spark ya está escuchando y el tablero está vacío. Voy a reproducir siete semanas, de la semana epidemiológica seis a la doce de 2025.

### 2:00–3:00 · Publica en Kafka

**En pantalla.** Ejecuta este comando en la misma terminal.

```bash
bash demo/ejecutar.sh reproducir "$id"
```

Abre `casos-reportados` y `clima` en Kafka UI. Muestra un mensaje de esta ejecución con provincia, semana e identificador de reproducción. Vuelve al resumen del productor y señala **168** en cada tópico.

> Cada semana se envían 24 mensajes de casos y 24 de clima, uno por provincia en cada tópico. Siete semanas dan 168 mensajes por tópico. Kafka UI también conserva otros ensayos. El identificador y el resumen de la terminal permiten comprobar el conteo de esta toma.

### 3:00–4:05 · Sigue el cálculo en Spark y muestra una alerta

**En pantalla.** Muestra el trabajo de Spark, una línea de lote en los logs y un mensaje del tópico `alertas-riesgo` con el mismo `reproduccion_id`. Señala `provincia`, `enfermedad`, `probabilidad` y `nivel`.

```bash
docker logs --tail 60 "hidrovigia-flujo-$id"
```

> Las primeras cuatro semanas sirven para calcular los rezagos. Spark puede emitir alertas para las tres restantes, de la semana diez a la doce. Usa GBT para dengue y Random Forest como modelo provisional para leptospirosis. Tres semanas por 24 provincias y dos enfermedades dan 144 alertas.

### 4:05–5:30 · Usa el tablero y explica el nivel alto

**En pantalla.** Vuelve al [tablero de la demo](http://localhost:8502/) y muestra cómo aparece el mapa. Deja «Última disponible» para enseñar la semana 2025-SE12. Después elige **Leptospirosis → 2025-SE10 → Guayas**, selecciona 52 semanas en la gráfica y pulsa otra provincia en el ranking.

> El mapa muestra el nivel de riesgo por provincia. El ranking ordena las puntuaciones del modelo. El riesgo alto indica que el modelo asigna una puntuación alta a la posibilidad de superar el canal endémico de esa provincia, que es su referencia histórica por enfermedad y semana. En semanas con umbrales bajos, uno o dos casos pueden bastar para etiquetar un brote en Azuay, Carchi o Tungurahua. Para ver el conteo observado, usamos la gráfica. La línea muestra los casos y las barras muestran la lluvia. Un hueco indica que falta un conteo verificado.

### 5:30–6:35 · Verifica la demo y compara el modelo

**En pantalla.** Ejecuta la verificación cuando el productor haya terminado. Recorta la espera de Spark y conserva los conteos finales. Luego selecciona dengue y muestra **AUC ROC** y **F1** en la sección Modelos. Usa la tabla de métricas como apoyo.

```bash
bash demo/ejecutar.sh verificar "$id"
```

> El verificador confirma los 168 mensajes por tópico y encuentra 144 alertas coincidentes entre Kafka y HDFS, con cero duplicados en Kafka para este ensayo. El modelo de dengue se evaluó aparte. El GBT obtuvo un AUC ROC de 0,606, cerca de 0,61, lo que indica capacidad limitada para distinguir brotes. Su F1 fue 0,776. Una regla que alertara siempre habría dado 0,795 en la misma prueba, un valor similar y ligeramente mayor.

### 6:35–7:30 · Cierra con el README

**En pantalla.** Muestra «Despliegue rápido» y «Repetir la demo» en el README. Termina con el tablero y el mapa visibles.

> La demo confirma el recorrido de los registros desde Kafka hasta el tablero. El README incluye el arranque automatizado, los enlaces de las interfaces y los comandos de verificación. Con el paquete de datos y el comando que ves en pantalla puedes repetir la demo completa. Gracias.

## Edición y entrega

- Conserva los archivos originales de pantalla y cámara. En el montaje, usa la cámara a pantalla completa para saludar y cerrar. Durante la demo, usa el audio de la narración sobre la pantalla y reduce la cámara a una esquina solo si queda espacio sin tapar el texto o el mapa.
- Recorta las esperas de Docker y Spark. Conserva el tablero antes y después de la publicación, el mensaje en Kafka, el trabajo de Spark, la alerta y los conteos finales.
- Revisa el audio y confirma que la versión final dure menos de 10 minutos. Título sugerido **HidroVigía | Demostración de alerta temprana**.
- Publica en **YouTube como no listado** o **Google Drive con acceso por enlace**. Abre el enlace en una ventana privada y verifica que se reproduzca. Después agrega el enlace al README.

Si necesitas repetir una toma desde el tablero vacío, genera otro `$id` y vuelve a ejecutar `iniciar`. El tablero anterior cede el puerto 8502 y los datos del ensayo quedan disponibles en Kafka y HDFS.
