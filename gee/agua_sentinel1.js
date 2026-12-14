// =====================================================================================
// Agua superficial temporal por provincia y semana epidemiológica (Sentinel-1, 2020-2026)
// Proyecto: Sistema de alerta temprana de brotes post-inundación (dengue y leptospirosis)
//
// Uso: pegar en https://code.earthengine.google.com, pulsar "Run" y luego, en la pestaña
// "Tasks", ejecutar las exportaciones (una por año). Los CSV llegan a Google Drive, carpeta
// "alerta_temprana". Descargarlos en data/raw/gee/ (integrar.py los une).
//
// Método (UN-SPIDER, recomendado para mapeo de inundaciones con Sentinel-1):
//  - Sentinel-1 GRD, modo IW, polarización VH. Compuesto de 12 días que termina el sábado de la
//    semana (desde 2022 solo queda Sentinel-1A: revisita de 12 días).
//  - Agua: retrodispersión VH < -20 dB.
//  - Se excluye el agua permanente (JRC Global Surface Water, ocurrencia >= 50 %) y las
//    pendientes > 5° (SRTM), donde las sombras de radar imitan agua.
//  - agua = % del área provincial observada que queda como agua temporal.
//  - lluvia = lluvia semanal (mm) de CHIRPS diario (UCSB-CHG/CHIRPS/DAILY), promedio de la provincia.
//    Solo se calcula si están los 7 días de la semana; si no, queda vacía y se usa ERA5.
// =====================================================================================

var provincias = ee.FeatureCollection('WM/geoLab/geoBoundaries/600/ADM1')
  .filter(ee.Filter.eq('shapeGroup', 'ECU'))
  .select(['shapeName'], ['provincia']);

var UMBRAL_VH = -20;
var permanente = ee.Image('JRC/GSW1_4/GlobalSurfaceWater').select('occurrence').gte(50).unmask(0);
var pendiente = ee.Terrain.slope(ee.Image('USGS/SRTMGL1_003'));
var apta = permanente.not().and(pendiente.lte(5));

var s1 = ee.ImageCollection('COPERNICUS/S1_GRD')
  .filterBounds(provincias)
  .filter(ee.Filter.eq('instrumentMode', 'IW'))
  .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VH'))
  .select('VH');

var chirps = ee.ImageCollection('UCSB-CHG/CHIRPS/DAILY').select('precipitation');

// Semana epidemiológica: domingo a sábado. La SE 1 de 2020 empieza el domingo 29/12/2019.
var PRIMER_DOMINGO = ee.Date('2019-12-29');

function aguaSemana(inicioSemana) {
  inicioSemana = ee.Date(inicioSemana);
  var fin = inicioSemana.advance(7, 'day');
  var imgs = s1.filterDate(fin.advance(-12, 'day'), fin);
  var sinDatos = ee.Image.constant(0).rename('VH').updateMask(0);
  var vh = ee.Image(ee.Algorithms.If(imgs.size().gt(0), imgs.median(), sinDatos)).focal_median(30, 'circle', 'meters');
  var agua = vh.lt(UMBRAL_VH).and(apta).updateMask(vh.mask()).multiply(100).rename('agua');
  var dias = chirps.filterDate(inicioSemana, fin);
  var vacia = ee.Image.constant(0).rename('lluvia').updateMask(0);
  var lluvia = ee.Image(ee.Algorithms.If(dias.size().eq(7), dias.sum().rename('lluvia'), vacia)).toFloat();
  return agua.toFloat().addBands(lluvia).reduceRegions({
    collection: provincias, reducer: ee.Reducer.mean(), scale: 250, tileScale: 8
  }).map(function (f) {
    return f.set('fecha', inicioSemana.format('YYYY-MM-dd'))
      .select(['provincia', 'fecha', 'agua', 'lluvia'], null, false);
  });
}

function exportarAnio(anio) {
  // Semanas cuyo domingo cae entre el 26/12 del año anterior y el 31/12 (integrar.py asigna la SE exacta).
  var desde = ee.Date.fromYMD(anio, 1, 1).advance(-6, 'day').millis();
  var hasta = ee.Date.fromYMD(anio, 12, 31).millis();
  var n = ee.Date.fromYMD(anio, 12, 31).difference(PRIMER_DOMINGO, 'week').ceil();
  var semanas = ee.List.sequence(0, n)
    .map(function (i) { return PRIMER_DOMINGO.advance(ee.Number(i).multiply(7), 'day').millis(); })
    .filter(ee.Filter.rangeContains('item', desde, hasta));
  var tabla = ee.FeatureCollection(semanas.map(aguaSemana)).flatten();
  Export.table.toDrive({
    collection: tabla, description: 'agua_sentinel1_' + anio, folder: 'alerta_temprana',
    fileFormat: 'CSV', selectors: ['provincia', 'fecha', 'agua', 'lluvia']
  });
}

[2020, 2021, 2022, 2023, 2024, 2025, 2026].forEach(exportarAnio);

// ---------- Mapa para la captura del informe: inundaciones de El Niño (marzo de 2023, Costa) ----------
var semanaMapa = ee.Date('2023-03-12');
var vhMapa = s1.filterDate(semanaMapa.advance(-5, 'day'), semanaMapa.advance(7, 'day')).median().focal_median(30, 'circle', 'meters');
var aguaMapa = vhMapa.lt(UMBRAL_VH).and(apta).selfMask();
Map.setCenter(-79.9, -1.8, 8);
Map.addLayer(vhMapa, {min: -25, max: 0}, 'Sentinel-1 VH (dB), SE 11 de 2023', false);
Map.addLayer(permanente.selfMask(), {palette: ['#08306b']}, 'Agua permanente (JRC)');
Map.addLayer(aguaMapa, {palette: ['#00bfff']}, 'Agua temporal (VH < -20 dB)');
Map.addLayer(ee.Image().paint(provincias, 0, 1), {palette: ['#444444']}, 'Límites provinciales');

var leyenda = ui.Panel({style: {position: 'bottom-left', padding: '8px'}});
leyenda.add(ui.Label('Agua estancada - Sentinel-1, 12 al 23 de marzo de 2023', {fontWeight: 'bold'}));
[['#00bfff', 'Agua temporal (VH < -20 dB)'], ['#08306b', 'Agua permanente (JRC, ocurrencia >= 50 %)']]
  .forEach(function (x) {
    leyenda.add(ui.Panel([ui.Label('', {backgroundColor: x[0], padding: '8px', margin: '0 6px 0 0'}), ui.Label(x[1])],
      ui.Panel.Layout.Flow('horizontal')));
  });
leyenda.add(ui.Label('Fuente: Copernicus Sentinel-1 GRD; JRC GSW 1.4; SRTM; geoBoundaries.'));
Map.add(leyenda);
print('Provincias', provincias.aggregate_array('provincia'));
