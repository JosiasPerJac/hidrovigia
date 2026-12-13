"""Genera el informe con ReportLab y las fuentes Calibri de Windows.

Uso desde el repositorio: python docs/generar-informe.py docs/informe.md salida.pdf
"""
import html
import re
import sys
from pathlib import Path

from PIL import Image as ImagenRaster

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_LEFT, TA_RIGHT
from reportlab.lib.pagesizes import letter
from reportlab.lib.utils import ImageReader
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (BaseDocTemplate, Frame, Image, KeepTogether, PageBreak, PageTemplate,
                               Paragraph, Spacer, Table, TableStyle)


fuente, salida = map(Path, sys.argv[1:3])
fonts = Path('C:/Windows/Fonts')
for face, archivo in [('Calibri', 'calibri'), ('Calibri-Bold', 'calibrib'),
                      ('Calibri-Italic', 'calibrii'), ('Calibri-BoldItalic', 'calibriz')]:
    pdfmetrics.registerFont(TTFont(face, str(fonts / (archivo + '.ttf'))))
pdfmetrics.registerFontFamily('Calibri', normal='Calibri', bold='Calibri-Bold', italic='Calibri-Italic',
                              boldItalic='Calibri-BoldItalic')

ANCHO = 468
base = ParagraphStyle('APA', fontName='Calibri', fontSize=11, leading=22, alignment=TA_LEFT,
                      textColor=colors.black, splitLongWords=1, allowWidows=0, allowOrphans=0)
estilos = {
    'p': ParagraphStyle('Párrafo', base, firstLineIndent=36),
    'portada': ParagraphStyle('Portada', base, alignment=TA_CENTER),
    'titulo': ParagraphStyle('Título', base, fontName='Calibri-Bold', alignment=TA_CENTER, keepWithNext=True),
    'h2': ParagraphStyle('Nivel 1', base, fontName='Calibri-Bold', alignment=TA_CENTER, keepWithNext=True),
    'h3': ParagraphStyle('Nivel 2', base, fontName='Calibri-Bold', keepWithNext=True),
    'h4': ParagraphStyle('Nivel 3', base, fontName='Calibri-BoldItalic', keepWithNext=True),
    'etiqueta': ParagraphStyle('Número', base, fontName='Calibri-Bold'),
    'epigrafe': ParagraphStyle('Epígrafe', base, fontName='Calibri-Italic'),
    'nota': base,
    'resumen': base,
    'palabras': ParagraphStyle('Palabras clave', base, firstLineIndent=36),
    'ref': ParagraphStyle('Referencia', base, leftIndent=36, firstLineIndent=-36),
    'celda': ParagraphStyle('Celda', base, leading=12.5, allowWidows=1, allowOrphans=1),
    'celda-derecha': ParagraphStyle('Celda derecha', base, leading=12.5, alignment=TA_RIGHT,
                                   allowWidows=1, allowOrphans=1),
    'lista': ParagraphStyle('Lista', base, leftIndent=18, firstLineIndent=-18),
}

patron_linea = re.compile(r'`([^`]+)`|\*\*([^*]+)\*\*|\*([^*]+)\*|\[([^\]]+)\]\((https?://[^)]+)\)|(https?://[^\s<>]+)')


def texto_inline(texto):
    cursor, partes = 0, []
    for coincidencia in patron_linea.finditer(texto):
        partes.append(html.escape(texto[cursor:coincidencia.start()]))
        codigo, negrita, cursiva, rotulo, enlace, url = coincidencia.groups()
        if codigo:
            partes.append(html.escape(codigo))
        elif negrita:
            partes.append(f'<b>{html.escape(negrita)}</b>')
        elif cursiva:
            partes.append(f'<i>{html.escape(cursiva)}</i>')
        else:
            destino = enlace or url
            partes.append(f'<link href="{html.escape(destino, quote=True)}">{html.escape(rotulo or destino)}</link>')
        cursor = coincidencia.end()
    partes.append(html.escape(texto[cursor:]))
    return ''.join(partes)


def p(texto, estilo='p'):
    return Paragraph(texto_inline(' '.join(texto.split())), estilos[estilo])


anchos = {1: [119, 98, 106, 145], 2: [150, 159, 159], 3: [131, 105, 67, 65, 100],
          4: [95, 83, 47, 69, 63, 49, 62]}


def tabla(bloque, numero):
    matriz = [ln.strip().strip('|').split('|') for ln in bloque.splitlines()]
    derecha = [x.strip().endswith(':') for x in matriz[1]]
    filas = [[p(f'**{v.strip()}**' if i == 0 else v, 'celda-derecha' if derecha[j] else 'celda')
              for j, v in enumerate(fila)] for i, fila in enumerate([matriz[0], *matriz[2:]])]
    resultado = Table(filas, colWidths=anchos.get(numero, [ANCHO / len(derecha)] * len(derecha)), repeatRows=1)
    resultado.setStyle(TableStyle([
        ('VALIGN', (0, 0), (-1, -1), 'TOP'), ('LEFTPADDING', (0, 0), (-1, -1), 5),
        ('RIGHTPADDING', (0, 0), (-1, -1), 5), ('TOPPADDING', (0, 0), (-1, -1), 3),
        ('BOTTOMPADDING', (0, 0), (-1, -1), 3), ('LINEABOVE', (0, 0), (-1, 0), .75, colors.black),
        ('LINEBELOW', (0, 0), (-1, 0), .45, colors.black), ('LINEBELOW', (0, -1), (-1, -1), .75, colors.black),
    ]))
    return resultado


def figura(bloque, numero):
    ruta = re.fullmatch(r'!\[[^\]]*\]\(([^)]+)\)', bloque).group(1)
    objeto = Image(str(fuente.parent / ruta))
    max_alto = {1: 275, 2: 210, 3: 218, 4: 182, 5: 207, 6: 210, 7: 275, 8: 480}.get(numero, 360)
    escala = min(ANCHO / objeto.imageWidth, max_alto / objeto.imageHeight)
    objeto.drawWidth, objeto.drawHeight = objeto.imageWidth * escala, objeto.imageHeight * escala
    objeto.hAlign = 'CENTER'
    return objeto


bloques = re.split(r'\n\s*\n', fuente.read_text(encoding='utf-8').strip())
titulo = bloques[0].removeprefix('# ')
inicio_resumen = bloques.index('## Resumen')
portada = bloques[1:inicio_resumen]
contenido = [Spacer(1, 1), PageBreak()]
en_ref, en_resumen = False, False
figuras = []
i = inicio_resumen
while i < len(bloques):
    bloque = bloques[i]
    if bloque == '## Resumen':
        en_resumen = True
        contenido.append(p('Resumen', 'h2'))
    elif bloque == '## Introducción':
        en_resumen = False
        contenido.extend([PageBreak(), p(titulo, 'titulo')])
    elif bloque == '## Referencias':
        en_ref = True
        contenido.extend([PageBreak(), p('Referencias', 'h2')])
    elif bloque.startswith('#'):
        nivel, encabezado = bloque.split(' ', 1)
        contenido.append(p(encabezado, 'h' + str(len(nivel))))
    elif coincidencia := re.fullmatch(r'\*\*(Tabla|Figura) (\d+)\*\*', bloque):
        clase, numero = coincidencia.group(1), int(coincidencia.group(2))
        elemento = tabla if clase == 'Tabla' else figura
        conjunto = [p(f'{clase} {numero}', 'etiqueta'), p(bloques[i+1].strip('*'), 'epigrafe'),
                    elemento(bloques[i+2], numero), Spacer(1, 3)]
        i += 2
        if i + 1 < len(bloques) and bloques[i+1].startswith('*Nota.*'):
            i += 1
            conjunto.append(p(bloques[i], 'nota'))
        if clase == 'Figura':
            figuras.append(KeepTogether(conjunto))
        else:
            contenido.append(KeepTogether(conjunto))
    elif re.match(r'^1\. ', bloque):
        for elemento in re.split(r'\n(?=\d+\. )', bloque):
            contenido.append(p(elemento, 'lista'))
    else:
        estilo = 'ref' if en_ref else 'resumen' if en_resumen else 'p'
        if bloque.startswith('*Palabras clave:*'):
            estilo = 'palabras'
        contenido.append(p(bloque, estilo))
    i += 1

if figuras:
    contenido.extend([PageBreak(), *figuras])


GRIS = colors.HexColor('#51484B')
ruta_portada = fuente.parent / 'portada'
autores, universidad, asignatura, fecha = portada
logo_uees = ImageReader(str(ruta_portada / 'uees.png'))
distintivo_qs = ImageReader(str(ruta_portada / 'qs.png'))

# Usar la transparencia del distintivo blanco para dibujarlo en tinta sobre papel.
with ImagenRaster.open(ruta_portada / 'the-2025.png') as emblema:
    distintivo_tinta = ImagenRaster.new('RGBA', emblema.size, '#2E2528')
    distintivo_tinta.putalpha(emblema.getchannel('A'))
distintivo_the = ImageReader(distintivo_tinta)


def dibujar_imagen(canvas, recurso, centro_x, centro_y, ancho_max, alto_max, recorte, mascara='auto'):
    ancho, alto = recurso.getSize()
    x0, y0, x1, y1 = recorte
    escala = min(ancho_max / (x1 - x0), alto_max / (y1 - y0))
    izquierda = centro_x - (x1 - x0) * escala / 2
    inferior = centro_y - (y1 - y0) * escala / 2
    canvas.saveState()
    marco = canvas.beginPath()
    marco.rect(izquierda, inferior, (x1 - x0) * escala, (y1 - y0) * escala)
    canvas.clipPath(marco, stroke=0, fill=0)
    canvas.drawImage(recurso, izquierda - x0 * escala, inferior - (alto - y1) * escala,
                     width=ancho * escala, height=alto * escala, mask=mascara)
    canvas.restoreState()


def componer_portada(canvas):
    # Título en negrita, una línea en blanco y datos académicos a doble espacio.
    y = letter[1] - 138
    for texto, estilo, espacio in [
        (titulo, 'titulo', 22),
        (autores, 'portada', 0),
        (universidad, 'portada', 0),
        (asignatura, 'portada', 0),
        (fecha, 'portada', 0),
    ]:
        elemento = p(texto, estilo)
        _, altura = elemento.wrap(ANCHO, 200)
        elemento.drawOn(canvas, 72, y - altura)
        y -= altura + espacio

    dibujar_imagen(canvas, distintivo_the, 134, 117, 124, 58, (16, 58, 536, 332))
    dibujar_imagen(canvas, distintivo_qs, letter[0] - 134, 117, 124, 58,
                   (89, 215, 565, 528), mascara=[253, 255, 253, 255, 253, 255])


def encabezado_y_pie(canvas, doc):
    canvas.saveState()
    izquierda, derecha = 72, letter[0] - 72
    y = letter[1] - 44
    dibujar_imagen(canvas, logo_uees, izquierda + 21, y + 2, 42, 37, (72, 27, 513, 478))
    canvas.setFillColor(colors.black)
    canvas.setFont('Calibri', 11)
    canvas.drawRightString(derecha, y, str(doc.page))

    canvas.setStrokeColor(colors.HexColor('#D9CED2'))
    canvas.setLineWidth(.55)
    canvas.line(izquierda, 49, derecha, 49)
    canvas.setFillColor(GRIS)
    canvas.setFont('Calibri', 10)
    canvas.drawString(izquierda, 32, asignatura)
    canvas.drawRightString(derecha, 32, autores)
    if doc.page == 1:
        componer_portada(canvas)
    canvas.restoreState()


salida.parent.mkdir(parents=True, exist_ok=True)
doc = BaseDocTemplate(str(salida), pagesize=letter, rightMargin=72, leftMargin=72,
                      topMargin=72, bottomMargin=72, title=titulo, author=portada[0])
marco = Frame(72, 72, ANCHO, letter[1] - 144, leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)
doc.addPageTemplates(PageTemplate(id='APA', frames=[marco], onPage=encabezado_y_pie))
doc.build(contenido)
