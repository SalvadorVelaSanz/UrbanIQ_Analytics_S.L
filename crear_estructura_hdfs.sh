#!/bin/bash
# =============================================================================
# crear_estructura_hdfs.sh
# =============================================================================
# Crea toda la estructura de carpetas HDFS del proyecto UrbanIQ Analytics.
# Fuente: §2.4 del documento de proyecto.
#
# Uso (desde el host, con Docker en marcha):
#   chmod +x crear_estructura_hdfs.sh
#   ./crear_estructura_hdfs.sh
#
# O ejecutarlo directamente dentro del namenode:
#   docker exec -it <contenedor_namenode> bash /ruta/crear_estructura_hdfs.sh
# =============================================================================

set -e   # abortar si algún comando falla

NAMENODE_CONTAINER="${NAMENODE_CONTAINER:-}"

if [ -z "$NAMENODE_CONTAINER" ]; then
	for candidate in namenode namenode_SVS; do
		if docker ps --format '{{.Names}}' | grep -qx "$candidate"; then
			NAMENODE_CONTAINER="$candidate"
			break
		fi
	done
fi

if [ -z "$NAMENODE_CONTAINER" ]; then
	echo "Error: no se ha encontrado un contenedor namenode activo."
	echo "Arranca Docker Compose y asegúrate de que el servicio HDFS esté en marcha."
	exit 1
fi

HDFS="docker exec $NAMENODE_CONTAINER hdfs dfs"

echo "=============================================="
echo " UrbanIQ Analytics — Creando estructura HDFS"
echo "=============================================="

#  /raw/apis/ 
echo ""
echo "[1/6] /raw/apis/ — JSONs crudos de APIs"
$HDFS -mkdir -p /raw/apis/ree
$HDFS -mkdir -p /raw/apis/ree/precio
$HDFS -mkdir -p /raw/apis/ree/balance
$HDFS -mkdir -p /raw/apis/openmeteo
$HDFS -mkdir -p /raw/apis/openweather

#  /procesado/apis/ 
echo ""
echo "[2/6] /procesado/apis/ — APIs limpias y última hora"
$HDFS -mkdir -p /procesado/apis/ree/precio
$HDFS -mkdir -p /procesado/apis/ree/balance
$HDFS -mkdir -p /procesado/apis/openmeteo
$HDFS -mkdir -p /procesado/apis/openweather
$HDFS -mkdir -p /procesado/apis/ultima_hora
$HDFS -mkdir -p /procesado/apis/ultima_hora/ree_precio
$HDFS -mkdir -p /procesado/apis/ultima_hora/openmeteo
$HDFS -mkdir -p /procesado/apis/ultima_hora/openweather

#  /procesado/sensores/ 
echo ""
echo "[3/6] /procesado/sensores/ — Agregados horarios de sensores"
$HDFS -mkdir -p /procesado/sensores/electrico
$HDFS -mkdir -p /procesado/sensores/trafico
$HDFS -mkdir -p /procesado/sensores/agua
$HDFS -mkdir -p /procesado/sensores/contaminacion
$HDFS -mkdir -p /procesado/sensores/ruido

#  /procesado/cruzado/ 
echo ""
echo "[4/6] /procesado/cruzado/ — JOINs sensor + API (batch)"
$HDFS -mkdir -p /procesado/cruzado/energia
$HDFS -mkdir -p /procesado/cruzado/trafico_clima
$HDFS -mkdir -p /procesado/cruzado/contaminacion
$HDFS -mkdir -p /procesado/cruzado/ruido_clima

#  /errores/ 
echo ""
echo "[5/6] /errores/ — Errores técnicos de sensor (→ Proceso 4)"
$HDFS -mkdir -p /errores/agua
$HDFS -mkdir -p /errores/electrico

#  /resultados/ 
echo ""
echo "[6/6] /resultados/ — Salida de los 7 procesos Spark históricos"
$HDFS -mkdir -p /resultados
$HDFS -mkdir -p /resultados/proceso1_consumo_zona_mes
$HDFS -mkdir -p /resultados/proceso2_ranking_trafico
$HDFS -mkdir -p /resultados/proceso3_renovables_historico
$HDFS -mkdir -p /resultados/proceso4_anomalias_sensores
$HDFS -mkdir -p /resultados/proceso5_contaminacion_zona
$HDFS -mkdir -p /resultados/proceso6_correlacion_lluvia_trafico
$HDFS -mkdir -p /resultados/proceso7_correlacion_calor_ruido

#  trazabilidad de JOINs batch 
echo ""
echo "[+] /procesado/cruzado/ — JOINs batch persistidos por los procesos 6 y 7"
$HDFS -mkdir -p /procesado/cruzado/trafico_clima
$HDFS -mkdir -p /procesado/cruzado/ruido_clima

# ── /checkpoints/ 
echo ""
echo "[+] /checkpoints/ — Checkpoints de Spark Streaming"
$HDFS -mkdir -p /checkpoints

# ── Verificación 
echo ""
echo "=============================================="
echo " Estructura creada. Verificando..."
echo "=============================================="
$HDFS -ls -R / | grep "^d" | awk '{print $NF}' | sort

echo ""
echo " Listo."