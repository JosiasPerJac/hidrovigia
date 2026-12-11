"""Reproduce semana a semana los históricos de casos y clima de HDFS en Kafka."""

import argparse
import json
import math
import re
from collections import defaultdict
from time import monotonic, sleep
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from pyspark.sql import SparkSession, functions as F

import calendario
from comun import CLAVES, N_PROVINCIAS, ErrorDatos, leer_json


FUENTES = {
    "casos": ("casos-reportados", ("casos_dengue", "casos_lepto")),
    "clima": ("clima", ("lluvia_mm", "temp_media", "humedad_media", "pct_agua", "agua_imputada", "n_imagenes_s1")),
}
CABECERA = "reproduccion_id"


def agrupar(registros, semanas, topico):
    """Valida la rejilla del rango y prepara JSON estricto antes de publicar."""
    grupos = defaultdict(dict)
    for fila in registros:
        semana = fila["anio"], fila["semana_epi"]
        provincia = fila["provincia_cod"]
        if not isinstance(provincia, str) or not re.fullmatch(r"[0-9]{2}", provincia):
            raise ErrorDatos(f"{topico}: código provincial inválido en {semana}: {provincia!r}")
        clave = provincia.encode("ascii")
        if clave in grupos[semana]:
            raise ErrorDatos(f"{topico}: registro duplicado para {provincia}, {calendario.etiqueta(*semana)}")
        grupos[semana][clave] = json.dumps(fila, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()

    provincias = set(grupos.get(semanas[0], {}))
    for semana in semanas:
        claves = set(grupos.get(semana, {}))
        if len(claves) != N_PROVINCIAS or claves != provincias:
            raise ErrorDatos(f"{topico}: cobertura provincial incompleta o distinta en {calendario.etiqueta(*semana)}")
    return grupos


def cargar(spark, processed, fuentes, desde, hasta):
    directorio = processed.rstrip("/")
    controles = {f: leer_json(spark, f"{directorio}/{f}/_control.json")[0] for f in fuentes}
    generaciones = {control.get("ejecucion") for control in controles.values()}
    if None in generaciones or len(generaciones) != 1:
        raise ErrorDatos("Los históricos seleccionados deben provenir de la misma integración")
    periodos = [(calendario.leer_etiqueta(c["desde"]), calendario.leer_etiqueta(c["hasta"]))
                for c in controles.values()]
    inicio_comun = max(inicio for inicio, _ in periodos)
    fin_comun = min(fin for _, fin in periodos)
    desde, hasta = desde or inicio_comun, hasta or fin_comun
    if not inicio_comun <= desde <= hasta <= fin_comun:
        raise ErrorDatos(f"El rango solicitado debe estar entre {calendario.etiqueta(*inicio_comun)} "
                         f"y {calendario.etiqueta(*fin_comun)} y tener el inicio antes del fin")
    semanas = [(s["anio"], s["semana_epi"]) for s in calendario.rango(desde, hasta)]
    periodo = F.col("anio") * 100 + F.col("semana_epi")
    grupos = {}
    for fuente, (topico, columnas) in fuentes.items():
        filas = (spark.read.parquet(f"{directorio}/{fuente}").select(*CLAVES, *columnas)
                 .where(periodo.between(desde[0] * 100 + desde[1], hasta[0] * 100 + hasta[1])).collect())
        grupos[topico] = agrupar((fila.asDict() for fila in filas), semanas, topico)
    if len({frozenset(historial[desde]) for historial in grupos.values()}) != 1:
        raise ErrorDatos("Casos y clima cubren grupos de provincias distintos")
    return semanas, grupos


def particiones(cliente, topico):
    metadatos = cliente.list_topics(topico, timeout=10).topics.get(topico)
    if metadatos is None or metadatos.error is not None or not metadatos.partitions:
        raise ErrorDatos(f"Kafka no tiene particiones disponibles para {topico}")
    return sorted(metadatos.partitions)


def publicar(servidor, semanas, grupos, identificador, pausa):
    productor = Producer({"bootstrap.servers": servidor, "client.id": "hidrovigia-replay",
                         "allow.auto.create.topics": False, "enable.idempotence": True,
                         "message.timeout.ms": 20000, "partitioner": "murmur2_random"})
    for topico in grupos:
        particiones(productor, topico)

    confirmados = defaultdict(int)
    errores = []

    def entrega(error, mensaje):
        if error is None:
            confirmados[mensaje.topic()] += 1
        else:
            errores.append(str(error))

    print(f"Reproducción {identificador}", flush=True)
    for i, semana in enumerate(semanas):
        for topico, historial in grupos.items():
            for clave, mensaje in sorted(historial[semana].items()):
                productor.produce(topico, key=clave, value=mensaje,
                                  headers={CABECERA: identificador.encode()}, on_delivery=entrega)
        pendientes = productor.flush(timeout=25)
        if errores or pendientes or any(confirmados[t] != (i + 1) * N_PROVINCIAS for t in grupos):
            detalle = errores[0] if errores else f"{pendientes} mensajes pendientes"
            raise ErrorDatos(f"Entrega incompleta en {calendario.etiqueta(*semana)}: {detalle}")
        print(calendario.etiqueta(*semana), dict(confirmados), flush=True)
        if i + 1 < len(semanas) and pausa:
            sleep(pausa)
    return dict(confirmados)


def verificar(servidor, semanas, grupos, identificador):
    """Lee las particiones del broker y contrasta cada mensaje de la reproducción con HDFS."""
    consumidor = Consumer({"bootstrap.servers": servidor, "group.id": f"verificar-{uuid4().hex}",
                           "allow.auto.create.topics": False, "enable.auto.commit": False,
                           "enable.partition.eof": True})
    pendientes, asignacion = {}, []
    vistos, ultimo = defaultdict(int), {}
    try:
        for topico in grupos:
            for part in particiones(consumidor, topico):
                inicio, fin = consumidor.get_watermark_offsets(TopicPartition(topico, part), timeout=10)
                if inicio < fin:
                    pendientes[topico, part] = fin
                    asignacion.append(TopicPartition(topico, part, inicio))
        consumidor.assign(asignacion)
        limite = monotonic() + 90
        while pendientes and monotonic() < limite:
            mensaje = consumidor.poll(1)
            if mensaje is None:
                continue
            topico, part, offset = mensaje.topic(), mensaje.partition(), mensaje.offset()
            fin = pendientes.get((topico, part))
            if fin is None:
                continue
            error = mensaje.error()
            if error is not None and error.code() != KafkaError._PARTITION_EOF:
                raise KafkaException(error)
            if offset >= fin - 1:
                del pendientes[topico, part]
            if error is not None or offset >= fin or (CABECERA, identificador.encode()) not in (mensaje.headers() or []):
                continue
            fila = json.loads(mensaje.value())
            semana = fila["anio"], fila["semana_epi"]
            clave = mensaje.key()
            if grupos[topico].get(semana, {}).get(clave) != mensaje.value():
                raise ErrorDatos(f"{topico}: contenido o clave distinto de HDFS en {semana}")
            anterior = ultimo.get((topico, clave))
            if anterior is not None and (part != anterior[0] or semana <= anterior[1]):
                raise ErrorDatos(f"{topico}: publicación repetida o desordenada para {clave!r} en {semana}")
            ultimo[topico, clave] = part, semana
            vistos[topico] += 1
    finally:
        consumidor.close()
    esperado = {t: len(semanas) * N_PROVINCIAS for t in grupos}
    if pendientes or dict(vistos) != esperado:
        raise ErrorDatos(f"Verificación incompleta para {identificador}: encontrados {dict(vistos)}, esperados {esperado}")
    return dict(vistos)


def pausa_valida(texto):
    valor = float(texto)
    if valor < 0 or not math.isfinite(valor):
        raise argparse.ArgumentTypeError("la pausa debe ser un número finito mayor o igual a cero")
    return valor


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("modo", choices=(*FUENTES, "ambos"))
    parser.add_argument("--desde", type=calendario.leer_etiqueta, metavar="AAAA-SESS")
    parser.add_argument("--hasta", type=calendario.leer_etiqueta, metavar="AAAA-SESS")
    parser.add_argument("--pausa", type=pausa_valida, default=1.0, help="segundos entre semanas (por defecto, 1)")
    parser.add_argument("--processed", default="/processed")
    parser.add_argument("--bootstrap-server", default="kafka:29092")
    identificadores = parser.add_mutually_exclusive_group()
    identificadores.add_argument("--id-reproduccion", help="identificador de una reproducción nueva")
    identificadores.add_argument("--verificar-id", help="lee y verifica esa reproducción, sin publicar")
    args = parser.parse_args()
    identificador = args.verificar_id or args.id_reproduccion or uuid4().hex
    fuentes = FUENTES if args.modo == "ambos" else {args.modo: FUENTES[args.modo]}
    spark = SparkSession.builder.appName("hidrovigia-productores").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        semanas, grupos = cargar(spark, args.processed, fuentes, args.desde, args.hasta)
    finally:
        spark.stop()
    if args.verificar_id:
        resultado = {"verificados": verificar(args.bootstrap_server, semanas, grupos, identificador)}
    else:
        resultado = {"confirmados": publicar(args.bootstrap_server, semanas, grupos, identificador, args.pausa)}
    print(json.dumps({"reproduccion_id": identificador, "semanas": len(semanas),
                      "desde": calendario.etiqueta(*semanas[0]), "hasta": calendario.etiqueta(*semanas[-1]),
                      **resultado}), flush=True)


if __name__ == "__main__":
    main()
