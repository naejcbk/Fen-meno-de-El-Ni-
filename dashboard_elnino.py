"""
================================================================================
SISTEMA DE MONITOREO EL NIÑO 2026 — GUAYAQUIL
================================================================================
Objetivo del sistema:
  Construir un dashboard web interactivo que muestre:
    (a) El estado y evolución del fenómeno de El Niño a nivel nacional/regional
        (anomalía de temperatura superficial del mar, alerta nacional, estado
        por región: Costa, Sierra, Amazonía, Galápagos, y su tendencia en el
        tiempo).
    (b) Un mapa de Guayaquil basado en OpenStreetMap con capas seleccionables
        de vulnerabilidad a inundación (riesgo en tiempo real por sector,
        vulnerabilidad estructural histórica, albergues y rutas de
        evacuación).

Arquitectura (contexto del proyecto):
  Kafka (ingesta) -> Spark (procesamiento/streaming) -> HDFS/PostgreSQL
  (almacenamiento) -> este servicio Flask (visualización). Este archivo
  representa la capa de visualización: lee de PostgreSQL y expone una API
  + un frontend Leaflet. El hilo `simulador_pipeline()` sustituye al
  consumidor real de Kafka mientras no esté desplegado el resto del
  pipeline, y puede reemplazarse por un KafkaConsumer real sin tocar el
  resto del código (ver sección "INGESTA").
================================================================================
"""

import os
import json
import time
import random
import logging
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta

import psycopg2
from psycopg2.extras import RealDictCursor
from flask import Flask, jsonify, render_template_string

# --------------------------------------------------------------------------
# CARGA DE .env LOCAL
# --------------------------------------------------------------------------
# `set VAR=valor` en cmd.exe solo dura mientras esa ventana de terminal esté
# abierta: al cerrarla o reiniciar la máquina/contenedores se pierde y toca
# volver a escribirlo. Si existe un archivo .env junto a este script, sus
# valores se cargan aquí (sin pisar variables de entorno reales que ya
# estén seteadas), así las credenciales quedan guardadas en disco.
def _cargar_env_local():
    ruta_env = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.exists(ruta_env):
        return
    with open(ruta_env, encoding="utf-8") as f:
        for linea in f:
            linea = linea.strip()
            if not linea or linea.startswith("#") or "=" not in linea:
                continue
            clave, _, valor = linea.partition("=")
            os.environ.setdefault(clave.strip(), valor.strip())


_cargar_env_local()

# --------------------------------------------------------------------------
# CONFIGURACIÓN
# --------------------------------------------------------------------------
# Nunca se hardcodean credenciales: se leen de variables de entorno (o del
# .env local de arriba) con un valor por defecto solo para desarrollo local.
DB_CONFIG = {
    "host": os.environ.get("ELNINO_DB_HOST", "127.0.0.1"),
    "dbname": os.environ.get("ELNINO_DB_NAME", "elnino_db"),
    "user": os.environ.get("ELNINO_DB_USER", "admin_elnino"),
    "password": os.environ.get("ELNINO_DB_PASSWORD", "changeme"),
    "port": os.environ.get("ELNINO_DB_PORT", "5433"),
}

INTERVALO_SIMULACION_SEG = int(os.environ.get("ELNINO_INTERVALO_SEG", "5"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("elnino-dashboard")

app = Flask(__name__)

# --------------------------------------------------------------------------
# SECTORES Y VULNERABILIDAD ESTRUCTURAL
# --------------------------------------------------------------------------
# vulnerabilidad_base: capa estática (no cambia con el clima) que resume qué
# tan expuesto es cada sector estructuralmente (cota baja, cercanía a
# esteros/estuario, historial de anegamiento). Es independiente del riesgo
# en tiempo real y se muestra como una capa seleccionable aparte.
SECTORES = {
    "SAUCES_4":               {"coords": [-2.138, -79.889], "vulnerabilidad_base": "MEDIA"},
    "SAUCES_6":                {"coords": [-2.131, -79.887], "vulnerabilidad_base": "MEDIA"},
    "SAUCES_9":                {"coords": [-2.128, -79.892], "vulnerabilidad_base": "MEDIA"},
    "ALBORADA_IV_ETAPA":       {"coords": [-2.141, -79.897], "vulnerabilidad_base": "MEDIA"},
    "GUAYACANES":              {"coords": [-2.122, -79.884], "vulnerabilidad_base": "MEDIA"},
    "SAMANES":                 {"coords": [-2.111, -79.893], "vulnerabilidad_base": "BAJA"},
    "MUCHO_LOTE_1":            {"coords": [-2.095, -79.897], "vulnerabilidad_base": "MEDIA"},
    "URDESA_CENTRAL":          {"coords": [-2.162, -79.914], "vulnerabilidad_base": "BAJA"},
    "KENNEDY_NORTE":           {"coords": [-2.157, -79.899], "vulnerabilidad_base": "BAJA"},
    "MALECON_2000":            {"coords": [-2.195, -79.878], "vulnerabilidad_base": "MEDIA"},
    "AV_BARCELONA_SAN_EDUARDO":{"coords": [-2.185, -79.921], "vulnerabilidad_base": "ALTA"},
    "SUBURBIO_CISNE_II":       {"coords": [-2.215, -79.929], "vulnerabilidad_base": "ALTA"},
    "GUASMO_SUR":              {"coords": [-2.274, -79.884], "vulnerabilidad_base": "ALTA"},
    "ISLA_TRINITARIA":         {"coords": [-2.238, -79.911], "vulnerabilidad_base": "ALTA"},
    "SAMBORONDON_LA_PUNTILLA": {"coords": [-2.143, -79.866], "vulnerabilidad_base": "BAJA"},
    "DAULE_LA_AURORA":         {"coords": [-2.055, -79.875], "vulnerabilidad_base": "MEDIA"},
}

ALBERGUES = [
    {"nombre": "Coliseo Abel Gilbert", "coords": [-2.13, -79.90]},
    {"nombre": "Escuela Municipal Sur", "coords": [-2.24, -79.89]},
    {"nombre": "UE Aguirre Abad", "coords": [-2.15, -79.90]},
    {"nombre": "Polideportivo Huancavilca", "coords": [-2.21, -79.91]},
    {"nombre": "Complejo Samanes", "coords": [-2.10, -79.89]},
]

REGIONES_NACIONAL = {
    "Costa": "Naranja",
    "Sierra": "Amarilla",
    "Amazonía": "Normal",
    "Galápagos": "Normal",
}

# --------------------------------------------------------------------------
# BASE DE DATOS
# --------------------------------------------------------------------------
@contextmanager
def get_conn():
    """Context manager: abre y cierra la conexión de forma segura, con
    commit/rollback automático."""
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def inicializar_base_datos():
    with get_conn() as conn:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS alertas_streaming (
                id SERIAL PRIMARY KEY,
                sector VARCHAR(50),
                lluvia_mm_h REAL,
                marea_m REAL,
                sst_anomalia_c REAL,
                embalse_msnm REAL,
                elevacion_msnm REAL,
                indice_riesgo REAL,
                nivel_alerta VARCHAR(50),
                ultima_actualizacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        # Migración: agrega columnas nuevas si la tabla ya existía de una
        # corrida anterior con un esquema más viejo.
        cur.execute("ALTER TABLE alertas_streaming ADD COLUMN IF NOT EXISTS elevacion_msnm REAL;")
        cur.execute("ALTER TABLE alertas_streaming ADD COLUMN IF NOT EXISTS indice_riesgo REAL;")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS tendencia_nacional (
                id SERIAL PRIMARY KEY,
                sst_anomalia_c REAL,
                fecha TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS lluvia_acumulada_ventana (
                id SERIAL PRIMARY KEY,
                sector VARCHAR(50),
                ventana_inicio TIMESTAMP,
                ventana_fin TIMESTAMP,
                lluvia_acumulada_mm REAL,
                insertado_en TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        cur.close()
    log.info("Base de datos inicializada (tablas verificadas/creadas).")


def clasificar_alerta(lluvia, marea):
    if lluvia >= 40.0 and marea >= 4.0:
        return "CRITICO - TAPON HIDRAULICO"
    if lluvia >= 50.0:
        return "ALTO"
    if lluvia >= 25.0:
        return "MODERADO"
    return "BAJO"


# --------------------------------------------------------------------------
# INGESTA (simulador de pipeline Kafka -> Spark -> PostgreSQL)
# --------------------------------------------------------------------------
# Sustituir este hilo por un KafkaConsumer real cuando el resto del pipeline
# esté desplegado: el contrato es el mismo (insertar filas en
# alertas_streaming y tendencia_nacional).
def simulador_pipeline():
    sst_actual = 3.28
    while True:
        try:
            filas = []
            for sector in SECTORES:
                lluvia = round(random.uniform(0, 60), 2)
                marea = round(random.uniform(1.2, 5.1), 2)
                sst = round(random.uniform(2.0, 4.2), 2)
                embalse = round(random.uniform(75.0, 84.5), 2)
                alerta = clasificar_alerta(lluvia, marea)
                filas.append((sector, lluvia, marea, sst, embalse, alerta))

            sst_actual = round(max(0, sst_actual + random.uniform(-0.05, 0.05)), 2)

            with get_conn() as conn:
                cur = conn.cursor()
                cur.executemany(
                    """INSERT INTO alertas_streaming
                       (sector, lluvia_mm_h, marea_m, sst_anomalia_c, embalse_msnm, nivel_alerta)
                       VALUES (%s, %s, %s, %s, %s, %s);""",
                    filas,
                )
                cur.execute(
                    "INSERT INTO tendencia_nacional (sst_anomalia_c) VALUES (%s);",
                    (sst_actual,),
                )
                cur.close()
        except Exception as e:
            log.error("Error en simulador_pipeline: %s", e)
        time.sleep(INTERVALO_SIMULACION_SEG)


# --------------------------------------------------------------------------
# API
# --------------------------------------------------------------------------
@app.route("/api/alertas")
def api_alertas():
    try:
        with get_conn() as conn:
            cur = conn.cursor(cursor_factory=RealDictCursor)
            cur.execute("""
                SELECT sector, lluvia_mm_h, marea_m, sst_anomalia_c,
                       embalse_msnm, nivel_alerta, ultima_actualizacion
                FROM alertas_streaming a
                WHERE ultima_actualizacion = (
                    SELECT MAX(ultima_actualizacion) FROM alertas_streaming b
                    WHERE a.sector = b.sector
                );
            """)
            rows = cur.fetchall()
            cur.close()
        data = [
            {
                "sector": r["sector"],
                "lluvia": r["lluvia_mm_h"],
                "marea": r["marea_m"],
                "sst": r["sst_anomalia_c"],
                "embalse": r["embalse_msnm"],
                "alerta": r["nivel_alerta"],
                "vulnerabilidad_base": SECTORES.get(r["sector"], {}).get("vulnerabilidad_base", "N/D"),
                "fecha": r["ultima_actualizacion"].strftime("%Y-%m-%d %H:%M:%S"),
            }
            for r in rows
        ]
        return jsonify(data)
    except Exception as e:
        log.error("Error en /api/alertas: %s", e)
        return jsonify([])


@app.route("/api/tendencia")
def api_tendencia():
    """Serie histórica de la anomalía SST para el gráfico de evolución
    nacional/regional."""
    try:
        with get_conn() as conn:
            cur = conn.cursor(cursor_factory=RealDictCursor)
            cur.execute("""
                SELECT sst_anomalia_c, fecha FROM tendencia_nacional
                ORDER BY fecha DESC LIMIT 60;
            """)
            rows = cur.fetchall()
            cur.close()
        rows.reverse()
        return jsonify([
            {"sst": r["sst_anomalia_c"], "fecha": r["fecha"].strftime("%H:%M:%S")}
            for r in rows
        ])
    except Exception as e:
        log.error("Error en /api/tendencia: %s", e)
        return jsonify([])


@app.route("/api/acumulado")
def api_acumulado():
    """Último acumulado de lluvia por ventana de tiempo (1h), por sector.
    Alimenta la capa 'Lluvia acumulada (última hora)' del mapa — requisito
    de la sección 7.1 del PDF del proyecto."""
    try:
        with get_conn() as conn:
            cur = conn.cursor(cursor_factory=RealDictCursor)
            cur.execute("""
                SELECT sector, lluvia_acumulada_mm, ventana_fin
                FROM lluvia_acumulada_ventana a
                WHERE ventana_fin = (
                    SELECT MAX(ventana_fin) FROM lluvia_acumulada_ventana b
                    WHERE a.sector = b.sector
                );
            """)
            rows = cur.fetchall()
            cur.close()
        return jsonify([
            {
                "sector": r["sector"],
                "lluvia_acumulada_mm": r["lluvia_acumulada_mm"],
                "ventana_fin": r["ventana_fin"].strftime("%Y-%m-%d %H:%M:%S"),
            }
            for r in rows
        ])
    except Exception as e:
        log.error("Error en /api/acumulado: %s", e)
        return jsonify([])


@app.route("/api/sectores")
def api_sectores():
    """Metadatos estáticos: coordenadas, vulnerabilidad estructural y
    albergues. Se separa de /api/alertas porque no cambia en tiempo real."""
    return jsonify({
        "sectores": {k: v for k, v in SECTORES.items()},
        "albergues": ALBERGUES,
        "regiones": REGIONES_NACIONAL,
    })


# --------------------------------------------------------------------------
# FRONTEND
# --------------------------------------------------------------------------
HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<title>Sistema de Monitoreo El Niño 2026 — Guayaquil</title>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<link rel="stylesheet" href="https://unpkg.com/leaflet-routing-machine@3.2.12/dist/leaflet-routing-machine.css" />
<script src="https://unpkg.com/leaflet-routing-machine@3.2.12/dist/leaflet-routing-machine.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.0/chart.umd.min.js"></script>
<style>
  * { box-sizing: border-box; }
  body { margin:0; padding:0; font-family: 'Segoe UI', sans-serif; background:#0f172a; color:#f8fafc; }
  #header { padding:12px 16px; background:#1e293b; border-bottom:2px solid #38bdf8; display:flex; justify-content:space-between; align-items:center; }
  #header h2 { margin:0; font-size:1.1em; }
  #reloj { font-size:0.8em; color:#94a3b8; }

  #panel-nacional { display:flex; gap:14px; background:#020617; padding:10px 16px; border-bottom:2px solid #38bdf8; align-items:center; flex-wrap:wrap; }
  .metric-nacional { font-size:0.85em; background:#0f172a; padding:6px 10px; border-radius:6px; border:1px solid #1e293b; }
  #chart-tendencia-wrap { flex:1; min-width:220px; height:60px; }

  #regiones-fila { display:flex; gap:8px; padding:8px 16px; background:#0f172a; border-bottom:1px solid #1e293b; flex-wrap:wrap; }
  .region-chip { font-size:0.75em; padding:4px 10px; border-radius:12px; background:#1e293b; }
  .chip-Naranja { border:1px solid #f97316; color:#fb923c; }
  .chip-Amarilla { border:1px solid #eab308; color:#fde047; }
  .chip-Normal { border:1px solid #22c55e; color:#4ade80; }
  .chip-Roja { border:1px solid #ef4444; color:#f87171; }

  #container { display:flex; height: calc(100vh - 178px); }
  #map { flex:3; }
  #sidebar { flex:1; min-width:260px; background:#1e293b; padding:10px; overflow-y:auto; }
  #sidebar h3 { font-size:0.9em; margin:6px 0; color:#38bdf8; }

  .card { background:#334155; padding:9px 10px; margin-bottom:7px; border-radius:5px; border-left:5px solid #64748b; font-size:0.75em; cursor:pointer; transition: transform .1s; }
  .card:hover { transform: translateX(2px); }
  .CRITICO { border-left-color:#ef4444; color:#f87171; }
  .ALTO { border-left-color:#f97316; color:#fb923c; }
  .MODERADO { border-left-color:#eab308; color:#fde047; }
  .BAJO { border-left-color:#22c55e; color:#4ade80; }
  .badge-vuln { float:right; font-size:0.85em; opacity:0.8; }

  .leaflet-routing-container { display:none !important; }
  .leaflet-control-layers { background:#1e293b !important; color:#f8fafc; }
  .leaflet-control-layers-toggle { filter: invert(1); }

  #estado-pipeline { font-size:0.7em; color:#64748b; padding:4px 16px; }
</style>
</head>
<body>

<div id="header">
  <h2>⚠️ SISTEMA DE MONITOREO Y CONTROL DE INUNDACIONES — GUAYAQUIL 2026</h2>
  <div id="reloj"></div>
</div>

<div id="panel-nacional">
  <div class="metric-nacional">🌡️ Anomalía SST actual: <b id="sst-actual">--</b> °C</div>
  <div class="metric-nacional">📢 Alerta Nacional: <b>Naranja</b></div>
  <div class="metric-nacional">🌊 Estado: <b>El Niño </b></div>
  <div id="chart-tendencia-wrap"><canvas id="chart-tendencia"></canvas></div>
</div>

<div id="regiones-fila">
  <span style="font-size:0.75em; color:#94a3b8;">🗺️ MONITOREO REGIONAL:</span>
  <span id="regiones-chips"></span>
</div>

<div id="container">
  <div id="map"></div>
  <div id="sidebar">
    <h3>🚨 ALERTAS POR SECTOR (tiempo real)</h3>
    <div id="panel-alertas">Cargando…</div>
  </div>
</div>
<div id="estado-pipeline">Fuente: pipeline Kafka → Spark → PostgreSQL · actualizado cada 3s</div>

<script>
document.getElementById('reloj').textContent = new Date().toLocaleString('es-EC');
setInterval(() => { document.getElementById('reloj').textContent = new Date().toLocaleString('es-EC'); }, 1000);

var map = L.map('map').setView([-2.17, -79.90], 12);
L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', {
  attribution: '&copy; OpenStreetMap contributors'
}).addTo(map);

var capaTiempoReal = L.layerGroup().addTo(map);
var capaVulnerabilidad = L.layerGroup();
var capaAlbergues = L.layerGroup().addTo(map);
var capaAcumulado = L.layerGroup();

var routingControl = null;
var sectoresMeta = {};
var albergues = [];

var COLOR_VULN = { "ALTA": "#7c3aed", "MEDIA": "#3b82f6", "BAJA": "#0ea5e9", "N/D": "#64748b" };
var COLOR_ALERTA = { "CRITICO": "red", "ALTO": "orange", "MODERADO": "#eab308", "BAJO": "green" };

function trazarRuta(lat, lng) {
  if (routingControl) map.removeControl(routingControl);
  var cercano = albergues.reduce((prev, curr) => {
    var dP = Math.pow(prev.coords[0]-lat,2) + Math.pow(prev.coords[1]-lng,2);
    var dC = Math.pow(curr.coords[0]-lat,2) + Math.pow(curr.coords[1]-lng,2);
    return dP < dC ? prev : curr;
  });
  routingControl = L.Routing.control({ waypoints: [L.latLng(lat,lng), L.latLng(cercano.coords[0], cercano.coords[1])] }).addTo(map);
}

var chartTendencia = new Chart(document.getElementById('chart-tendencia'), {
  type: 'line',
  data: { labels: [], datasets: [{ data: [], borderColor:'#38bdf8', borderWidth:2, pointRadius:0, tension:0.3 }] },
  options: {
    responsive:true, maintainAspectRatio:false,
    plugins:{ legend:{ display:false } },
    scales:{ x:{ display:false }, y:{ ticks:{ color:'#94a3b8', font:{ size:9 } }, grid:{ color:'#1e293b' } } }
  }
});

function cargarMetadatos() {
  fetch('/api/sectores').then(r => r.json()).then(meta => {
    sectoresMeta = meta.sectores;
    albergues = meta.albergues;

    albergues.forEach(a => L.marker(a.coords).addTo(capaAlbergues).bindPopup(`<b>🟢 ALBERGUE:</b> ${a.nombre}`));

    Object.keys(sectoresMeta).forEach(sKey => {
      var v = sectoresMeta[sKey].vulnerabilidad_base;
      L.circleMarker(sectoresMeta[sKey].coords, {
        radius: 14, weight: 0, fillOpacity: 0.35, fillColor: COLOR_VULN[v] || '#64748b'
      }).addTo(capaVulnerabilidad).bindPopup(`<b>${sKey.replace(/_/g,' ')}</b><br>Vulnerabilidad estructural: ${v}`);
    });

    var chips = "";
    Object.keys(meta.regiones).forEach(r => {
      chips += `<span class="region-chip chip-${meta.regiones[r]}">${r}: ${meta.regiones[r]}</span> `;
    });
    document.getElementById('regiones-chips').innerHTML = chips;

    L.control.layers(null, {
      "🚨 Riesgo en tiempo real": capaTiempoReal,
      "🏚️ Vulnerabilidad estructural": capaVulnerabilidad,
      "🟢 Albergues": capaAlbergues,
      "🌧️ Lluvia acumulada (última hora)": capaAcumulado,
    }, { collapsed: false }).addTo(map);
  });
}

function actualizarAcumulado() {
  fetch('/api/acumulado').then(r => r.json()).then(data => {
    capaAcumulado.clearLayers();
    data.forEach(item => {
      var coords = sectoresMeta[item.sector] && sectoresMeta[item.sector].coords;
      if (!coords) return;
      var mm = item.lluvia_acumulada_mm || 0;
      var radio = 6 + Math.min(24, mm / 2);
      var color = mm >= 40 ? '#7c3aed' : (mm >= 20 ? '#3b82f6' : '#0ea5e9');
      L.circleMarker(coords, { radius: radio, fillColor: color, fillOpacity: 0.45, weight: 0 })
        .addTo(capaAcumulado)
        .bindPopup(`<b>${item.sector.replace(/_/g,' ')}</b><br>Acumulado última hora: ${mm.toFixed(1)} mm`);
    });
  });
}

function actualizarDashboard() {
  fetch('/api/alertas').then(r => r.json()).then(data => {
    capaTiempoReal.clearLayers();
    var html = "";
    Object.keys(sectoresMeta).forEach(sKey => {
      var item = data.find(d => d.sector === sKey);
      var al = item ? item.alerta : "SIN DATOS";
      var clase = item ? item.alerta.split(' ')[0] : "BAJO";
      var col = item ? (item.alerta.includes("CRITICO") ? COLOR_ALERTA.CRITICO
                        : COLOR_ALERTA[item.alerta] || 'gray') : 'gray';
      var vuln = item ? item.vulnerabilidad_base : 'N/D';
      var coords = sectoresMeta[sKey].coords;

      html += `<div class="card ${clase}" onclick="trazarRuta(${coords[0]}, ${coords[1]})">
                 <span class="badge-vuln">🏚️ ${vuln}</span>
                 <strong>${sKey.replace(/_/g,' ')}</strong><br>
                 ${al}<br>
                 🌧️ ${item ? item.lluvia : 0}mm/h | 🌊 ${item ? item.marea : 0}m
               </div>`;

      L.circleMarker(coords, { radius:8, fillColor: col, fillOpacity:0.9, color:"#fff", weight:1 })
        .addTo(capaTiempoReal)
        .bindPopup(`<b>${sKey}</b><br>${al}<br><button onclick="trazarRuta(${coords[0]}, ${coords[1]})">Evacuar</button>`);
    });
    document.getElementById('panel-alertas').innerHTML = html;
  });
}

function actualizarTendencia() {
  fetch('/api/tendencia').then(r => r.json()).then(data => {
    if (!data.length) return;
    document.getElementById('sst-actual').textContent = data[data.length-1].sst.toFixed(2);
    chartTendencia.data.labels = data.map(d => d.fecha);
    chartTendencia.data.datasets[0].data = data.map(d => d.sst);
    chartTendencia.update('none');
  });
}

cargarMetadatos();
setTimeout(() => { actualizarDashboard(); actualizarTendencia(); actualizarAcumulado(); }, 500);
setInterval(actualizarDashboard, 3000);
setInterval(actualizarTendencia, 5000);
setInterval(actualizarAcumulado, 10000);
</script>
</body>
</html>
"""


@app.route("/")
def index():
    return render_template_string(HTML_TEMPLATE)


# --------------------------------------------------------------------------
# ARRANQUE
# --------------------------------------------------------------------------
# Se inicializa a nivel de módulo (no solo dentro de __main__) para que
# también funcione si el servicio se levanta con `flask run` o con un
# servidor WSGI (gunicorn, etc.), no únicamente con `python dashboard_elnino.py`.
_ya_iniciado = False


MODO_DEMO = os.environ.get("ELNINO_MODO_DEMO", "1") == "1"


def iniciar_pipeline():
    global _ya_iniciado
    if _ya_iniciado:
        return
    _ya_iniciado = True
    inicializar_base_datos()
    if MODO_DEMO:
        # Simulador interno: útil mientras no tengas productor_clima.py +
        # spark_processor.py corriendo de verdad. En cuanto ese pipeline
        # real esté escribiendo en la misma tabla, arranca este dashboard
        # con ELNINO_MODO_DEMO=0 para no mezclar datos falsos con reales.
        threading.Thread(target=simulador_pipeline, daemon=True).start()
        log.info("Modo demo activo: simulador interno iniciado (cada %ss).", INTERVALO_SIMULACION_SEG)
    else:
        log.info("Modo demo desactivado: esperando datos del pipeline real (Kafka/Spark).")


iniciar_pipeline()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=os.environ.get("FLASK_DEBUG", "0") == "1")
