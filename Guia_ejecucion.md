# Guía de Ejecución del Sistema
## UrbanIQ Analytics S.L. — Plataforma de Datos de Sevilla

> Ejecutar todos los comandos en **PowerShell** desde la carpeta raíz del proyecto (donde está `docker-compose.yml`).
> Ejemplo: `cd "C:\ruta\donde\hayas\clonado\UrbanIQ_Analytics_S.L"`

---

## URLs del sistema

| Servicio | URL |
|---|---|
| Kafka UI | http://kafka.localhost |
| Grafana | http://localhost:3000 (admin/admin) |
| HDFS | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Elasticsearch | http://localhost:9200 |

---

## Lo que se pierde al reiniciar el contenedor `spark-master_SVS`

- El fichero `/tmp/streaming_sensores.py` (y cualquier script copiado a `/tmp`)
- El módulo Python `requests`

Los **checkpoints** no se pierden al reiniciar: están en HDFS (`hdfs://namenode:9000/checkpoints`).
Si se quieren limpiar manualmente:
```powershell
docker exec namenode_SVS hdfs dfs -rm -r /checkpoints
```

---

## FASE 0 — Crear la estructura de carpetas HDFS (solo la primera vez)

> Solo hay que ejecutarlo una vez. Si el cluster ya tiene la estructura creada de una sesión anterior, se puede saltar esta fase. Si se ha hecho `docker compose down -v` (borrado de volúmenes), hay que repetirlo.

El script autodetecta el contenedor namenode activo (`namenode` o `namenode_SVS`).

**Desde el host (PowerShell):**
```powershell
bash crear_estructura_hdfs.sh
```

Señal de éxito: el script imprime `Listo.` al final y lista todas las carpetas creadas.

La estructura que crea cubre todas las rutas que usa el sistema:

| Carpeta HDFS | Qué contiene |
|---|---|
| `/raw/apis/ree/{balance,precio}/` | JSONs crudos de REE |
| `/raw/apis/openmeteo/` | JSONs crudos de Open-Meteo |
| `/raw/apis/openweather/` | JSONs crudos de OpenWeather |
| `/procesado/apis/ree/{balance,precio}/` | REE limpio (ETL batch) |
| `/procesado/apis/openmeteo/` | Open-Meteo limpio (ETL batch) |
| `/procesado/apis/openweather/` | OpenWeather limpio (ETL batch) |
| `/procesado/apis/ultima_hora/{ree_precio,openmeteo,openweather}/` | Contexto API para el streaming |
| `/procesado/sensores/{electrico,trafico,agua,contaminacion,ruido}/` | Agregados horarios del streaming |
| `/procesado/cruzado/{energia,trafico_clima,contaminacion,ruido_clima}/` | JOINs sensor+API (Procesos 6 y 7) |
| `/errores/{agua,electrico}/` | Errores técnicos de sensor (→ Proceso 4) |
| `/resultados/proceso1_consumo_zona_mes/` … `/proceso7_/` | Salida de los 7 procesos históricos |
| `/checkpoints/` | Checkpoints de Spark Streaming |

---

## FASE 0.2 — Index templates en Elasticsearch (solo la primera vez)

> Hay que ejecutarlo **antes del primer arranque del streaming**. Define los tipos de cada campo en los índices `alertas-sensores`, `conocimiento-enriquecido` e `historico-proceso-*` para que Grafana pueda filtrar por tiempo y agrupar correctamente. Si no se ejecuta, ES infiere los tipos al primer documento que llega y `@timestamp` puede acabar como `text` en vez de `date`, lo que rompe los filtros temporales de Grafana.
>
> Como FASE 0, solo hay que repetirlo si se hace `docker compose down -v` (los templates viven en el volumen de Elasticsearch).

**Desde el host (PowerShell), con Elasticsearch expuesto en localhost:9200:**
```powershell
python scripts\spark\setup_elasticsearch.py
```

Señal de éxito: el script imprime `Setup completado.` y lista los tres templates creados con sus patrones (`alertas-sensores*`, `conocimiento-enriquecido*`, `historico-proceso-*`).

El script es idempotente: si los templates ya existen, los sobreescribe sin error y los datos previos en ES no se ven afectados.

---

## FASE 0.5 — Generar 3 meses de datos históricos sintéticos (opcional pero recomendado)

> Solo hay que ejecutarlo si los dashboards históricos de Grafana van a presentarse en demo. Sin este paso, los paneles con ventana `now-3M` aparecerán vacíos en una ejecución recién arrancada — el streaming en tiempo real funciona igualmente, pero los Procesos 1-7 no encuentran histórico que agregar.

El script `generar_datos_historicos.py` simula 90 días de datos en los formatos exactos que produciría el pipeline real (sensores → streaming → HDFS) y los sube directamente a las carpetas que leen los Procesos 1-7. Es un script **Python puro** (no Spark) que se ejecuta desde el host.

**Desde el host (PowerShell):**
```powershell
python scripts\ingesta\generador_historico.py
```

Lo que hace:
1. Genera ficheros JSONL locales en `scripts\spark\historico\datos_historicos\` (un fichero por carpeta de destino, con todos los registros de los 90 días dentro).
2. Detecta el contenedor namenode (`namenode_SVS` o `namenode`).
3. Sube cada fichero a la ruta HDFS correspondiente con `docker cp` + `hdfs dfs -put -f`.

Señal de éxito al final: `Datos históricos listos en HDFS.`

Carpetas HDFS que se pueblan:

| Ruta HDFS | Lo consume |
|---|---|
| `/procesado/sensores/electrico/` | Proceso 1 |
| `/procesado/sensores/trafico/` | Procesos 2 y 6 |
| `/procesado/sensores/contaminacion/` | Proceso 5 |
| `/procesado/sensores/ruido/` | Proceso 7 |
| `/procesado/apis/ree/balance/` | Proceso 3 |
| `/procesado/apis/openmeteo/` | Procesos 6 y 7 (JOIN interno) |
| `/errores/agua/` y `/errores/electrico/` | Proceso 4 |

> El script borra y regenera la carpeta local `datos_historicos/` en cada ejecución, pero **solo añade** al HDFS (uso de `hdfs dfs -put -f`, que sobreescribe ficheros con el mismo nombre). Si quieres partir de un HDFS limpio, borra antes las carpetas con `docker exec namenode_SVS hdfs dfs -rm -r /procesado/sensores/* /errores/* /procesado/apis/openmeteo/* /procesado/apis/ree/balance/*`.

> Después de esta fase, los Procesos 1-7 (Fase 5) ya tienen datos para procesar; no es necesario tener el streaming corriendo previamente. Si además se quiere demostrar el flujo en tiempo real, se pueden ejecutar las Fases 1-4 (streaming) en paralelo: los datos del streaming se acumulan junto a los sintéticos sin conflicto.

---

## FASE 1 — Preparación del cluster

### Paso 1.1 — Verificar que el cluster está levantado

```powershell
docker ps --format "{{.Names}}\t{{.Status}}" | Select-String "SVS"
```

Todos los contenedores deben aparecer como `Up`. Si alguno está caído:

```powershell
docker compose up -d
```

### Paso 1.2 — Verificar que los topics de Kafka existen

Ir a **http://kafka.localhost** → Topics y comprobar que existen estos 5:

- `sensores-trafico`
- `sensores-electrico`
- `sensores-agua`
- `sensores-contaminacion`
- `sensores-ruido`

Si no existen, crearlos desde la UI:
```
Topics → + Create Topic
Partitions: 1 | Replication: 2
```

### Paso 1.3 — Instalar `requests` en el contenedor de Spark

> Hay que repetirlo cada vez que se reinicia el contenedor.

```powershell
docker exec spark-master_SVS pip install requests
```

---

## FASE 2 — Ingesta de APIs (scripts Python)

> Estos scripts descargan los datos crudos de cada API y los guardan en `data/raw/apis/` localmente y en `HDFS /raw/apis/`. Deben ejecutarse antes que cualquier ETL de Spark, ya que los ETL leen de esas rutas.
> Ejecutar desde la carpeta raíz del proyecto, en terminales separadas o uno por uno.

### Open-Meteo (meteorología horaria)

```powershell
python scripts\ingesta\script_api_openmeteo.py
```

Señal de éxito: `Ingesta Open-Meteo completada.`

### OpenWeather (calidad del aire)

```powershell
python scripts\ingesta\script_api_openweather.py
```

Señal de éxito: `Ingesta OpenWeather completada.`

### REE (balance eléctrico y precio de mercado)

```powershell
python scripts\ingesta\script_api_ree.py
```

Señal de éxito: `Ingesta REE completada.`

---

## FASE 3 — ETL batch de APIs en Spark

> Procesan los datos crudos de HDFS `/raw/apis/` y escriben el resultado limpio en `/procesado/apis/`. Deben ejecutarse después de la Fase 1 y antes del streaming (el streaming lee de `/procesado/apis/ultima_hora/` para el enriquecimiento en tiempo real).
> En los batch no hace falta el paquete `--packages` de Kafka.

### ETL Open-Meteo

```powershell
docker cp "scripts\spark\API_BATCH\batch_etl_openmeteo.py" spark-master_SVS:/tmp/batch_etl_openmeteo.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/batch_etl_openmeteo.py
```

### ETL OpenWeather

```powershell
docker cp "scripts\spark\API_BATCH\batch_etl_openweather.py" spark-master_SVS:/tmp/batch_etl_openweather.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/batch_etl_openweather.py
```

### ETL REE

```powershell
docker cp "scripts\spark\API_BATCH\batch_etl_ree.py" spark-master_SVS:/tmp/batch_etl_ree.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/batch_etl_ree.py
```

> Para cualquier ETL batch nuevo, la estructura es siempre la misma: copiar el script a `/tmp` y lanzarlo con `spark-submit` sin el paquete de Kafka.

---

## FASE 4 — Streaming de sensores

### Paso 4.1 — Limpiar checkpoints anteriores (si los hay)

```powershell
docker exec namenode_SVS hdfs dfs -rm -r /checkpoints
```

### Paso 4.2 — Matar procesos zombie de Spark (si había uno corriendo)

```powershell
docker exec spark-master_SVS bash -c "pkill -f streaming_sensores; pkill -f SparkSubmit"
```

Esperar 5 segundos antes de continuar.

### Paso 4.3 — Copiar el script de streaming al contenedor

> Hay que repetirlo cada vez que se reinicia el contenedor.

```powershell
docker cp "scripts\spark\streaming\streaming_sensores.py" spark-master_SVS:/tmp/streaming_sensores.py
```

### Paso 4.4 — Lanzar el streaming

> Abrir una **terminal nueva** y dejarla abierta mientras el streaming corra.

```powershell
docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.sql.streaming.numShufflePartitions=2 `
  --conf spark.default.parallelism=2 `
  /tmp/streaming_sensores.py
```

Señal de éxito: `[STREAMING] 24 queries activas. Ctrl+C para detener.`

### Paso 4.5 — Lanzar los sensores IoT

Cada sensor en una **terminal separada**:

```powershell
# Terminal A — Sensor eléctrico
cd scripts\Sensores
$env:KAFKA_BROKER="localhost:9094"
python sensor_electrico.py
```

```powershell
# Terminal B — Sensor tráfico
cd scripts\Sensores
$env:KAFKA_BROKER="localhost:9094"
python sensor_trafico.py
```

```powershell
# Terminal C — Sensor agua
cd scripts\Sensores
$env:KAFKA_BROKER="localhost:9094"
python sensor_agua.py
```

```powershell
# Terminal D — Sensor contaminación
cd scripts\Sensores
$env:KAFKA_BROKER="localhost:9094"
python sensor_contaminacion.py
```

```powershell
# Terminal E — Sensor ruido
cd scripts\Sensores
$env:KAFKA_BROKER="localhost:9094"
python sensor_ruido.py
```

### Paso 4.6 — Verificar que llegan datos a Kafka

**http://kafka.localhost** → Topics → `sensores-electrico` → Messages

Deben aparecer mensajes llegando cada ~15 segundos.

### Paso 4.7 — Verificar que llegan alertas a Elasticsearch

```powershell
Invoke-RestMethod -Uri "http://localhost:9200/_cat/indices?v" | Select-String "alertas"
```

Debe aparecer `alertas-sensores` con `docs.count > 0`.

### Paso 4.8 — Verificar que se escriben agregados en HDFS

```powershell
docker exec namenode_SVS hdfs dfs -ls /procesado/sensores/trafico/
```

Deben aparecer ficheros `.json` con tamaño > 0. Para leer uno:

```powershell
docker exec namenode_SVS hdfs dfs -cat "/procesado/sensores/trafico/part-00000-XXXXXXXX.json"
```

---

## FASE 5 — Procesos históricos de Spark (Procesos 1-7)

> Prerequisito: las Fases 1, 2 y 3 deben haber escrito datos en HDFS antes de ejecutar estos procesos. Cada proceso lee de su propia carpeta de entrada (ver tabla de especificaciones al final).
> Ejecutar **uno a uno en orden**, esperando a que cada proceso termine antes de lanzar el siguiente.

### Paso 5.1 — Copiar la carpeta de scripts al contenedor

```powershell
docker cp "scripts/spark/historico" spark-master_SVS:/tmp/historico
```

### Paso 5.2 — Ejecutar los procesos secuencialmente

```powershell
docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/historico/proceso1_consumo_zona_mes.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/historico/proceso2_ranking_trafico.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/historico/proceso3_renovables_historico.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/historico/proceso4_anomalias_sensores.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/historico/proceso5_contaminacion_zona.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/historico/proceso6_correlacion_lluvia_trafico.py

docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/historico/proceso7_correlacion_calor_ruido.py
```

> Los procesos históricos son batch (no streaming), no usan checkpoints. No hay que borrar nada entre ejecuciones.

### Especificaciones de cada proceso

| Proceso | Lee de | Escribe HDFS | Índice Elasticsearch |
|---|---|---|---|
| **1** — Consumo por zona y mes | `/procesado/sensores/electrico/` | `/resultados/proceso1_consumo_zona_mes/` | `historico-proceso-01-consumo-zona-mes` |
| **2** — Ranking tráfico por franja | `/procesado/sensores/trafico/` | `/resultados/proceso2_ranking_trafico/` | `historico-proceso-02-ranking-trafico` |
| **3** — Renovables histórico | `/procesado/apis/ree/balance/` | `/resultados/proceso3_renovables_historico/` | `historico-proceso-03-renovables-historico` |
| **4** — Anomalías técnicas de sensor | `/errores/` (recursivo) | `/resultados/proceso4_anomalias_sensores/` | `historico-proceso-04-anomalias-sensores` |
| **5** — Contaminación por zona | `/procesado/sensores/contaminacion/` | `/resultados/proceso5_contaminacion_zona/` | `historico-proceso-05-contaminacion-zona` |
| **6** — Correlación lluvia–tráfico | `/procesado/sensores/trafico/` + `/procesado/apis/openmeteo/` | `/procesado/cruzado/trafico_clima/` + `/resultados/proceso6_correlacion_lluvia_trafico/` | `historico-proceso-06-correlacion-lluvia-trafico` |
| **7** — Correlación calor–ruido | `/procesado/sensores/ruido/` + `/procesado/apis/openmeteo/` (filtra 23:00–06:59) | `/procesado/cruzado/ruido_clima/` + `/resultados/proceso7_correlacion_calor_ruido/` | `historico-proceso-07-correlacion-calor-ruido` |

### Variables de entorno opcionales

```powershell
docker exec -e ES_HOST=http://elasticsearch:9200 -e HDFS_BASE=hdfs://namenode:9000 `
  spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.default.parallelism=2 `
  /tmp/historico/proceso1_consumo_zona_mes.py
```

---

## Anexo — Modo prueba con ventana de 2 minutos

Para verificar que las agregaciones horarias funcionan sin esperar 1 hora. Sustituye el streaming normal por la versión de prueba.

**Paso 1 — Parar el streaming actual y limpiar:**
```powershell
docker exec spark-master_SVS bash -c "pkill -f streaming_sensores"
docker exec namenode_SVS hdfs dfs -rm -r /checkpoints
```

**Paso 2 — Copiar el script de prueba:**
```powershell
docker cp "scripts\spark\streaming\streaming_sensores_2min.py" spark-master_SVS:/tmp/streaming_sensores_2min.py
```

**Paso 3 — Lanzar con ventanas de 2 minutos:**
```powershell
docker exec spark-master_SVS /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 `
  --conf spark.executor.memory=512m `
  --conf spark.driver.memory=500m `
  --conf spark.cores.max=2 `
  --conf spark.sql.streaming.numShufflePartitions=2 `
  --conf spark.default.parallelism=2 `
  /tmp/streaming_sensores_2min.py
```

**Paso 4 — Esperar 3-4 minutos con los sensores corriendo y verificar:**
```powershell
docker exec namenode_SVS hdfs dfs -ls /procesado/sensores/trafico/
docker exec namenode_SVS hdfs dfs -cat "/procesado/sensores/trafico/part-00000-XXXXXXXX.json"
docker exec namenode_SVS hdfs dfs -cat "/procesado/sensores/electrico/part-00000-XXXXXXXX.json"
```

Señal de éxito: ficheros con bytes > 0 y campos como `vehiculos_hora`, `congestion_media_hora`, `hora_local`.

> Diferencias respecto al streaming de producción (`streaming_sensores.py`):
> - Ventana de agregación HDFS: **2 minutos** (en vez de 1 hora)
> - Ventana de anomalía sostenida de tráfico: **2 minutos** (en vez de 10 min)
> - Ventana de PM2.5 episodio prolongado: **2 minutos** (en vez de 3 horas)
> - Trigger de escritura HDFS: **30 segundos** (en vez de 5 minutos)
> - Trigger de alertas inmediatas ES: **15 segundos** (en vez de 20 segundos)
> - Trigger de alertas con watermark ES: **20 segundos** (en vez de 30 segundos)
> - Trigger de cruces ES: **15 segundos** (en vez de 20 segundos)
>
> Los eventos críticos programados de los sensores (`sensor_trafico.py` y
> `sensor_contaminacion.py`) están ajustados a la versión 2min (4 min cada 10 min).
> En producción, para que se vea disparar `congestion_critica_sostenida` o
> `pm25_episodio_prolongado` en una demo razonable, hay que ajustar
> `DURACION_EVENTO_S` e `INTERVALO_EVENTOS_S` en los sensores como se documenta
> en sus comentarios de cabecera.

---
