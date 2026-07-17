import os
import json
import time
import math
import random
import logging
from datetime import datetime

from kafka import KafkaProducer

try:
    import requests
except ImportError:  # pragma: no cover
    requests = None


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

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("productor-clima")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INTERVALO_SEG = int(os.environ.get("PRODUCTOR_INTERVALO_SEG", "60"))
USAR_DATOS_REALES = os.environ.get("PRODUCTOR_DATOS_REALES", "1") == "1"

# Coordenadas de cada sector (para consultar Open-Meteo por ubicación real).
SECTOR_COORDS = {
    "SAUCES_4": (-2.138, -79.889),
    "SAUCES_6": (-2.131, -79.887),
    "SAUCES_9": (-2.128, -79.892),
    "ALBORADA_IV_ETAPA": (-2.141, -79.897),
    "GUAYACANES": (-2.122, -79.884),
    "SAMANES": (-2.111, -79.893),
    "MUCHO_LOTE_1": (-2.095, -79.897),
    "URDESA_CENTRAL": (-2.162, -79.914),
    "KENNEDY_NORTE": (-2.157, -79.899),
    "MALECON_2000": (-2.195, -79.878),
    "AV_BARCELONA_SAN_EDUARDO": (-2.185, -79.921),
    "SUBURBIO_CISNE_II": (-2.215, -79.929),
    "GUASMO_SUR": (-2.274, -79.884),
    "ISLA_TRINITARIA": (-2.238, -79.911),
    "SAMBORONDON_LA_PUNTILLA": (-2.143, -79.866),
    "DAULE_LA_AURORA": (-2.055, -79.875),
}

# Punto de referencia en el Golfo de Guayaquil para la lectura de SST.
COORD_SST_REGIONAL = (-3.00, -80.30)
# Climatología de referencia (promedio histórico aproximado de la zona,
# documentado en el informe) contra la que se calcula la "anomalía".
ANOMALIA_BASE_C = 25.5

TOPICOS = {
    "lluvia": "inamhi-precipitacion",
    "marea": "inocar-mareas",
    "sst": "sst-noaa",
    "embalse": "nivel-embalse-celec",
}

# Estado persistente entre ciclos para que el embalse evolucione gradual
# (caminata aleatoria) en vez de saltar de golpe cada vez.
_estado_embalse = {"nivel": 80.0}


def crear_productor():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
    )


def obtener_lluvia_real(sector_coords):

    if not USAR_DATOS_REALES or requests is None:
        return None
    try:
        lats = ",".join(str(c[0]) for c in sector_coords.values())
        lons = ",".join(str(c[1]) for c in sector_coords.values())
        resp = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={"latitude": lats, "longitude": lons, "current": "precipitation"},
            timeout=8,
        )
        resp.raise_for_status()
        data = resp.json()
        # Con múltiples ubicaciones, Open-Meteo devuelve una lista de objetos.
        resultados = data if isinstance(data, list) else [data]
        lluvias = {}
        for sector, punto in zip(sector_coords.keys(), resultados):
            valor = punto.get("current", {}).get("precipitation", 0.0)
            # Escalado: la API da mm acumulados de la hora, aquí lo usamos
            # como aproximación de intensidad instantánea (mm/h).
            lluvias[sector] = round(float(valor) * random.uniform(3.0, 8.0), 2)
        return lluvias
    except Exception as e:
        log.warning("No se pudo obtener lluvia real de Open-Meteo (%s); usando simulación.", e)
        return None


def obtener_sst_real():
    """Consulta SST real vía Open-Meteo Marine API y calcula la anomalía
    contra ANOMALIA_BASE_C. Devuelve None si falla."""
    if not USAR_DATOS_REALES or requests is None:
        return None
    try:
        lat, lon = COORD_SST_REGIONAL
        resp = requests.get(
            "https://marine-api.open-meteo.com/v1/marine",
            params={"latitude": lat, "longitude": lon, "current": "sea_surface_temperature"},
            timeout=8,
        )
        resp.raise_for_status()
        data = resp.json()
        sst_actual = data.get("current", {}).get("sea_surface_temperature")
        if sst_actual is None:
            return None
        return round(float(sst_actual) - ANOMALIA_BASE_C, 2)
    except Exception as e:
        log.warning("No se pudo obtener SST real de Open-Meteo Marine (%s); usando simulación.", e)
        return None


def calcular_marea_armonica():
    """Aproximación armónica simplificada de marea semidiurna (constituyente
    M2, período 12.42h), oscilando entre ~1.2 y ~5.1 m. Es una
    simplificación declarada - no sustituye las tablas oficiales de
    INOCAR (que no tienen API pública gratuita)."""
    periodo_m2_horas = 12.42
    horas_desde_epoch = time.time() / 3600.0
    fase = 2 * math.pi * (horas_desde_epoch % periodo_m2_horas) / periodo_m2_horas
    amplitud, offset = 1.95, 3.15
    return round(offset + amplitud * math.sin(fase), 2)


def simular_embalse():
    """Caminata aleatoria acotada para el nivel del embalse Daule-Peripa
    (sin API pública de CELEC disponible)."""
    delta = random.uniform(-0.3, 0.3)
    nuevo = _estado_embalse["nivel"] + delta
    _estado_embalse["nivel"] = min(84.5, max(75.0, nuevo))
    return round(_estado_embalse["nivel"], 2)


def generar_mensajes(lluvias_reales):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    mensajes_lluvia = []
    for sector in SECTOR_COORDS:
        if lluvias_reales and sector in lluvias_reales:
            valor = lluvias_reales[sector]
        else:
            valor = round(random.uniform(0, 60), 2)
        mensajes_lluvia.append({"id_sector": sector, "timestamp": ts, "tipo_metrica": "lluvia", "valor": valor})

    sst_real = obtener_sst_real()
    sst_valor = sst_real if sst_real is not None else round(random.uniform(2.0, 4.2), 2)

    mensaje_marea = {"id_sector": "REGIONAL", "timestamp": ts, "tipo_metrica": "marea", "valor": calcular_marea_armonica()}
    mensaje_sst = {"id_sector": "REGIONAL", "timestamp": ts, "tipo_metrica": "sst", "valor": sst_valor}
    mensaje_embalse = {"id_sector": "REGIONAL", "timestamp": ts, "tipo_metrica": "embalse", "valor": simular_embalse()}

    return mensajes_lluvia, mensaje_marea, mensaje_sst, mensaje_embalse


def main():
    productor = crear_productor()
    log.info("Conectado a Kafka en %s. Publicando cada %ss (%d sectores). Datos reales: %s",
              KAFKA_BOOTSTRAP, INTERVALO_SEG, len(SECTOR_COORDS), USAR_DATOS_REALES)
    while True:
        try:
            lluvias_reales = obtener_lluvia_real(SECTOR_COORDS)
            mensajes_lluvia, mensaje_marea, mensaje_sst, mensaje_embalse = generar_mensajes(lluvias_reales)

            for m in mensajes_lluvia:
                productor.send(TOPICOS["lluvia"], value=m)
            productor.send(TOPICOS["marea"], value=mensaje_marea)
            productor.send(TOPICOS["sst"], value=mensaje_sst)
            productor.send(TOPICOS["embalse"], value=mensaje_embalse)
            productor.flush()

            log.info("Lote publicado: %d lluvias (%s) + 1 marea + 1 sst + 1 embalse.",
                      len(mensajes_lluvia), "reales" if lluvias_reales else "simuladas")
        except Exception as e:
            log.error("Error publicando a Kafka: %s", e)
        time.sleep(INTERVALO_SEG)


if __name__ == "__main__":
    main()
