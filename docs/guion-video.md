# Guion de grabación de HidroVigía

Duración objetivo **8 min 20 s**, con **1 min 40 s de margen**. El video presenta el problema, la arquitectura y una reproducción histórica que pasa de Kafka a Spark y termina en el tablero. Al menos un integrante participa con la voz o en cámara.

## Preparar la toma

1. Ensaya primero con las instrucciones del [README](../README.md#repetir-la-demo). Comprueba que la carga histórica y los modelos estén disponibles antes de grabar.
2. Abre [Kafka UI](http://localhost:8082/), la [interfaz de Spark](http://localhost:8080/) y el [tablero de la demo](http://localhost:8502/). Ten a mano el [diagrama de arquitectura](figuras/arquitectura.png) y la [captura de métricas](capturas/06-metricas-modelos.png).
3. Prepara una terminal para los comandos y otra para `docker logs -f hidrovigia-flujo-ID`. Usa un identificador nuevo y reemplaza `ID` por el valor completo que muestra el script.
4. Ajusta la captura a 1080p, amplía la fuente de la terminal y comprueba diez segundos de audio. Durante la edición, recorta la espera entre la publicación y el primer lote de Spark. Conserva el momento en que el tablero pasa de vacío a mostrar datos.

## Qué mostrar y qué decir

### 0:00–0:40 · Problema

**Pantalla.** Título del proyecto y presentación del integrante que narra.

> HidroVigía es un proyecto de Josias Perez y Gabriel Miño. El proyecto estima qué provincias podrían experimentar un brote de dengue o leptospirosis dentro de dos a cuatro semanas. Después de lluvias e inundaciones, una señal temprana puede ayudar a decidir dónde revisar primero. Trabajamos con una observación por provincia y semana epidemiológica.

### 0:40–1:30 · Arquitectura y datos

**Pantalla.** Diagrama de arquitectura. Señala HDFS, los productores, los tópicos, Spark y el tablero en ese orden.

> En HDFS guardamos los casos del Ministerio de Salud Pública y variables como la lluvia, la humedad y el agua superficial. Los productores recuperan los históricos y los envían semana por semana a Kafka. Spark une ambos mensajes por provincia y semana, agrega los rezagos y aplica el modelo de la enfermedad. La alerta se publica en Kafka y se guarda en HDFS, desde donde la lee el tablero.

### 1:30–2:20 · Estado inicial

**Pantalla.** Ejecuta `bash demo/ejecutar.sh iniciar "$id"` con un ID nuevo. Muestra el tablero sin alertas y la aplicación `hidrovigia-alertas` activa en Spark. El arranque cierra el tablero de la demo anterior en el puerto 8502. Puedes empezar a grabar tras el arranque y mostrar el comando ya ejecutado.

> Esta ejecución tiene su propio identificador y su propio checkpoint. El tablero de la demo empieza vacío. En Spark ya está registrada la aplicación que espera los mensajes de entrada. Voy a reproducir siete semanas de 2025.

### 2:20–3:40 · Entrada a Kafka

**Pantalla.** Ejecuta `bash demo/ejecutar.sh reproducir "$id"`. Muestra las confirmaciones en la terminal, abre `casos-reportados` y `clima` en Kafka UI e inspecciona un mensaje reciente con el identificador de la demo.

> Por cada semana entran 24 mensajes de casos y 24 de clima. Cada mensaje lleva el código de provincia, el año y la semana. La cabecera identifica esta reproducción. Las primeras cuatro semanas sirven para reconstruir los rezagos. Tras los siete envíos, el productor confirma 168 mensajes por tópico. Kafka UI conserva el histórico de otros ensayos, así que la cabecera y el resumen de la terminal identifican este conteo.

### 3:40–5:00 · Procesamiento y alerta

**Pantalla.** Vuelve a Spark y a los logs del driver. Abre `alertas-riesgo` y muestra una alerta de la demo con `reproduccion_id`, `provincia`, `enfermedad`, `probabilidad` y `nivel`.

> Spark espera los casos y el clima de la misma provincia y semana. Aplica GBT para dengue y Random Forest como modelo provisional para leptospirosis. La alerta contiene la puntuación del modelo y el nivel de riesgo. Para el tablero se conserva el mismo contenido en HDFS. Con cuatro semanas de antecedentes, las tres semanas evaluables generan 144 alertas, una por provincia y enfermedad en cada semana.

### 5:00–6:45 · Dashboard

**Pantalla.** En `localhost:8502`, deja «Última disponible» para mostrar 2025-SE12. Cambia a **Leptospirosis, Guayas, 2025-SE10** y señala el mapa. Selecciona **52 semanas** en la gráfica. Pulsa una provincia del ranking y muestra cómo cambia la selección en el mapa y la serie histórica.

> El tablero incorpora las alertas a medida que se guardan en HDFS. El mapa muestra el nivel de riesgo estimado y el ranking ordena las provincias por probabilidad. Para Guayas, la línea muestra casos semanales y las barras muestran lluvia. Un hueco en la línea indica que faltó un conteo verificado. El eje de la derecha mide la lluvia en milímetros. El nivel alto señala una puntuación alta de superar el canal endémico de esa provincia en las próximas dos a cuatro semanas. El canal cambia por enfermedad y por semana según la historia local. En semanas con umbrales bajos de Azuay, Carchi o Tungurahua, uno o dos casos pueden bastar para etiquetar un brote. El ranking ordena puntuaciones de alerta. La cantidad de casos se consulta en la gráfica.

### 6:45–7:40 · Evidencia y alcance

**Pantalla.** Muestra la salida de `bash demo/ejecutar.sh verificar "$id"` o grábala tras la prueba. Enfoca los 168 mensajes por tópico, las 144 alertas coincidentes y los cero duplicados. Abre la pestaña Modelos para mostrar AUC ROC y F1 de dengue. Compara el GBT con la regla de alertar siempre.

> La verificación leyó Kafka de nuevo y contrastó su contenido con HDFS. En este ensayo coinciden las 144 alertas. La evaluación predictiva se hizo aparte, con separación temporal. GBT para dengue obtuvo un AUC ROC de 0,606, cerca de 0,61 y con capacidad limitada de distinguir brotes. Su F1 fue 0,776. Alertar en todas las filas habría dado 0,795, un valor parecido y ligeramente superior. Estas cifras permiten separar la comprobación del flujo del desempeño predictivo. La cobertura parcial de las gacetas también limita la evaluación.

### 7:40–8:20 · Cierre

**Pantalla.** Deja abierto el tablero y muestra el enlace a la sección de la demo en el README.

> HidroVigía completa el recorrido desde los datos semanales hasta una alerta consultable para cada provincia. El repositorio incluye cómo levantar el clúster, reproducir los mensajes y comprobar las salidas. Gracias.

## Antes de entregar

- Comprueba que el montaje final dure como máximo diez minutos y que se lean los mensajes de Kafka y el tablero.
- Publica con la visibilidad indicada en la entrega. Prueba el enlace en una ventana privada y agrégalo a la sección **Video** del README.
