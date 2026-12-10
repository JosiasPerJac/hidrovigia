// Mapa de agua anómala detectada con Sentinel-1 VH en una semana epidemiológica.
// Reproduce en el Code Editor de Earth Engine el cálculo de ingesta/sentinel/sentinel.py para verlo
// en un mapa. Requiere que `python -m ingesta.sentinel.sentinel exportar` haya creado las
// provincias y las referencias en la carpeta de assets.

var CARPETA = 'projects/ID_DEL_PROYECTO/assets/hidrovigia';  // reemplazar por el proyecto de EE_PROJECT
var INICIO = '2023-03-12';  // domingo de la semana epidemiológica (2023-SE11)
var ZONA = 'America/Guayaquil';
var UMBRAL = 1.25;
var PENDIENTE_MAX = 5;
var ESTACIONALIDAD_PERMANENTE = 10;
var MIN_CONECTADOS = 8;
var MALLA = ee.Projection('EPSG:4326', [0.0009, 0, -92.1, 0, -0.0009, 1.5]);

var inicio = ee.Date(INICIO, ZONA);
var fin = inicio.advance(7, 'day');
var provincias = ee.FeatureCollection(CARPETA + '/provincias');
var referencias = ee.ImageCollection(CARPETA + '/referencias');

var semana = ee.ImageCollection('COPERNICUS/S1_GRD')
  .filter(ee.Filter.eq('instrumentMode', 'IW'))
  .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VH'))
  .select('VH')
  .filterDate(inicio, fin)
  .filterBounds(provincias.geometry().bounds());

// Los rellenos amplían la huella (segundo argumento false): la huella declarada del DEM
// deja fuera a Ecuador y, con la original, la máscara anularía toda detección.
var pendiente = ee.Terrain.slope(ee.Image('WWF/HydroSHEDS/03VFDEM')).unmask(0, false);
var permanente = ee.Image('JRC/GSW1_4/GlobalSurfaceWater').select('seasonality')
  .gte(ESTACIONALIDAD_PERMANENTE).unmask(0, false);
var apta = pendiente.lt(PENDIENTE_MAX).and(permanente.not());
var vacio = ee.Image.constant([0, 0]).rename(['agua', 'obs']).toByte().updateMask(0);

// Referencia: la más reciente de la misma órbita y pasada de un año anterior al de la imagen.
var mapas = semana.map(function (img) {
  var anio = ee.Number.parse(ee.Date(img.get('system:time_start')).format('YYYY', ZONA));
  var candidatas = referencias
    .filter(ee.Filter.eq('orbita', img.get('relativeOrbitNumber_start')))
    .filter(ee.Filter.eq('pasada', ee.String(img.get('orbitProperties_pass')).slice(0, 1)))
    .filter(ee.Filter.lt('anio_referencia', anio))
    .sort('anio_referencia', false);
  var antes = ee.Image(candidatas.first()).select('vh').divide(100);
  var despues = img.select('VH');
  var obs = despues.mask().gt(0).and(antes.mask().gt(0));
  var agua = despues.divide(antes).gt(UMBRAL).and(despues.lt(antes)).and(apta).and(obs);
  var mapa = agua.rename('agua').toByte().addBands(obs.rename('obs').toByte());
  return ee.Image(ee.Algorithms.If(candidatas.size().gt(0), mapa, vacio));
}).merge(ee.ImageCollection([vacio]));

var agua = mapas.select('agua').max().unmask(0, false).reproject(MALLA).selfMask();
agua = agua.updateMask(agua.connectedPixelCount(MIN_CONECTADOS, true).gte(MIN_CONECTADOS));
var observado = mapas.select('obs').max().unmask(0, false).reproject(MALLA);

Map.setCenter(-79.6, -1.7, 9);
Map.setOptions('HYBRID');
Map.addLayer(semana.mosaic(), {min: -25, max: -5}, 'Sentinel-1 VH de la semana (dB)', false);
Map.addLayer(observado.selfMask(), {palette: ['f0f0f0'], opacity: 0.25}, 'Área observada', false);
Map.addLayer(agua, {palette: ['0050ff']}, 'Agua anómala');
Map.addLayer(ee.Image().byte().paint(provincias, 1, 1), {palette: ['ffff00']}, 'Provincias');

var titulo = ui.Label('Agua anómala (Sentinel-1 VH), semana del ' + INICIO,
  {fontWeight: 'bold', fontSize: '16px', padding: '6px'});
Map.add(ui.Panel([titulo], null, {position: 'top-center'}));
print('Imágenes de la semana', semana.size());
