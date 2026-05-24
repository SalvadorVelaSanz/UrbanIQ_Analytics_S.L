# Business Intelligence — UrbanIQ Sevilla
## Dashboards de Grafana: paneles, conocimiento y decisiones

> Este documento describe el Business Intelligence del sistema UrbanIQ desde la perspectiva
> de los dashboards de Grafana: qué muestra cada panel, qué conocimiento genera sobre la
> ciudad de Sevilla y qué decisiones operativas o estratégicas habilita.
>
> El origen del dato se indica brevemente en cada panel (índice de Elasticsearch y proceso
> que lo produce). La documentación técnica completa del ETL se recoge en dos documentos
> separados: *proyecto.md* (ETL del streaming y los 6 cruces de enriquecimiento) y
> *ETL_Procesos_Historicos.md* (ETL de los 7 procesos batch históricos).

---

## Visión general del sistema de BI

UrbanIQ expone el conocimiento sobre la ciudad en **5 dashboards temáticos** en Grafana,
alimentados por dos capas de datos complementarias:

| Capa | Qué aporta | Índice ES | Latencia |
|---|---|---|---|
| **Streaming en tiempo real** | Alertas operativas + contexto enriquecido con APIs | `alertas-sensores` / `conocimiento-enriquecido` | segundos |
| **Batch histórico** | Tendencias, correlaciones y rankings agregados | `historico-proceso-0N-*` | horas/días |

Los dashboards de Grafana son la interfaz entre ambas capas y el usuario final
(operadores municipales, técnicos de UrbanIQ, responsables de movilidad y medio ambiente).

> **Nota sobre datasources de Elasticsearch:** Grafana se conecta al mismo clúster
> Elasticsearch a través de **tres datasources distintos**, uno por familia de índice:
>
> | Datasource | Apunta al patrón | Lo usa |
> |---|---|---|
> | `urbaniq-alertas` (UID `P6D420552C3A37BE2`) | `alertas-sensores*` | Panel de Alertas |
> | `urbaniq-enriquecido` (UID `P4BD9CBAD37C7313D`) | `conocimiento-enriquecido*` | Paneles tiempo real de los 4 dashboards temáticos |
> | `urbaniq-historico` (UID `P20B346CF00D3BFAD`) | `historico-proceso-0N-*` | Paneles de histórico batch de los 4 dashboards temáticos |
>
> No son tres clústeres distintos: es el mismo Elasticsearch con tres configuraciones
> separadas en Grafana, lo que permite fijar el patrón de índice por defecto de cada
> tipo de consulta y simplificar las queries.

---

## Los 6 cruces de enriquecimiento — origen del conocimiento en tiempo real

El índice `conocimiento-enriquecido` de Elasticsearch es la fuente de todos los paneles
de tiempo real. Lo produce Spark Streaming cruzando cada sensor con una o más APIs
externas en el momento en que llega el dato. El ETL técnico completo de cada cruce está
documentado en `proyecto.md`; aquí se recoge únicamente qué combina cada uno y qué
tipo de conocimiento clasificado produce:

| Cruce | Sensor | API externa | Clasificación que produce | Dashboard |
|---|---|---|---|---|
| **Cruce 1** | Tráfico | Open-Meteo (precipitación + weathercode WMO) | `congestion_lluvia`, `congestion_tormenta`, `congestion_niebla`, `congestion_anom_despejado`, `congestion_anom_variable`, `congestion_sin_clasificar` | Tráfico |
| **Cruce 2** | Ruido | Open-Meteo (temperature_2m) | `ocio_esperado_calor`, `contexto_termico_ambiguo`, `ruido_anom_sin_causa_climatica` | Contaminación |
| **Cruce 3** | Eléctrico | REE (precio €/MWh en tiempo real) | `impacto_economico_anom`, `consumo_alto_precio_bajo`, `situacion_controlada` | Energía |
| **Cruce 4** | Eléctrico | Open-Meteo (temperature_2m + humedad) | `consumo_esperado_calor_humedo`, `consumo_esperado_calor_seco`, `consumo_anom_sin_causa_climatica` | Energía |
| **Cruce 5** | Contaminación | OpenWeather AQ (PM2.5, NO₂) + Open-Meteo (dirección viento) | `discrepancia_posible_evento_local_viento`, `discrepancia_posible_sensor_defectuoso`, `lecturas_coherentes` | Contaminación |
| **Cruce 6** | Agua | Open-Meteo (temperature_2m) | `caida_esperada_calor`, `rotura_confirmada_sin_calor`, `fuga_probable_incluso_con_calor`, `presion_baja_causa_indeterminada` | Agua |

La clave del modelo es que ningún cruce emite simplemente un valor numérico: emite una
**clasificación con contexto**. Saber que la presión de agua es 1.2 bar no es suficiente;
saber que es 1.2 bar con 38°C exterior y caudal normal (`caida_esperada_calor`) es
radicalmente distinto a saber que es 1.2 bar con 20°C y caudal de 250 l/s
(`rotura_confirmada_sin_calor`). Esa diferencia determina completamente la respuesta
operativa.

---

# Dashboard 1 — Panel de Alertas

**Índice ES:** `alertas-sensores`
**Fuente:** Spark Streaming (alertas inmediatas + anomalías sostenidas)
**Refresco:** 30 segundos

Este es el dashboard de guardia: el operador lo tiene abierto en todo momento para detectar
incidencias que requieren actuación inmediata. Está organizado en tres secciones.

---

### Sección 1 — Contadores de severidad

Tres paneles `stat` en la cabecera, uno por nivel de severidad.

#### Panel: EMERGENCIA

![Descripción de la imagen](img/alertas/panel_emergencia.png)

**Origen del dato:** `alertas-sensores`, filtro `severidad:EMERGENCIA`

Muestra el número de alertas de nivel EMERGENCIA activas en la ventana temporal seleccionada.
Solo se genera un evento de este nivel cuando el sensor de agua detecta simultáneamente
**presión baja (< 1.5 bar) Y caudal alto (> 200 l/s)** en el mismo nodo: la combinación
de dos métricas contradictorias que solo puede explicarse por una rotura de tubería activa.

**Conocimiento que genera:** La mera presencia de un valor > 0 en este panel es suficiente
para saber que hay una fuga activa confirmada por dos métricas independientes en algún punto
de la red de Sevilla. No es una sospecha ni una anomalía aislada.

**Decisión que habilita:** Activación inmediata del protocolo de emergencia de EMASESA
(empresa municipal de aguas): cierre de la válvula de sectorización del tramo afectado,
desvío del suministro por tramos redundantes, movilización del equipo de intervención
rápida. Cada minuto de retraso en una rotura de tubería implica decenas de metros cúbicos
de agua perdida y riesgo de socavón en la vía pública.

---

#### Panel: CRÍTICA

![Descripción de la imagen](img/alertas/panel_critica.png)


**Origen del dato:** `alertas-sensores`, filtro `severidad:CRITICA`

Agrupa dos tipos de alerta de severidad CRÍTICA:
- **Presión baja en red de agua** (`presion_baja`): presión < 1.5 bar sin caudal anómalo
  confirmado aún. Precursor de fuga o caída por calor extremo.
- **Congestión crítica sostenida** (`congestion_critica_sostenida`): velocidad media < 2.5 km/h
  durante más de 10 minutos continuos en una intersección → `congestion_pct > 95%` sostenido.
  En el entorno de laboratorio (`streaming_sensores_2min.py`) la ventana se reduce a 2 minutos
  para que la alerta sea observable durante la demo sin esperar 10 minutos.

**Conocimiento que genera:** Diferencia situaciones que requieren intervención urgente
(tráfico colapsado, posible avería en la red de agua) de las operativas habituales.
La congestión sostenida >95% es el umbral a partir del cual los vehículos de emergencia
tienen dificultad real para circular por esa intersección.

**Decisión que habilita:**
- Presión baja: investigación inmediata del tramo (inspección visual, cruce con datos de
  temperatura para descartar caída por calor antes de movilizar equipos).
- Congestión sostenida: activación del protocolo de gestión de tráfico de emergencia:
  regulación semafórica manual en la intersección afectada, desvío por rutas alternativas,
  coordinación con Policía Local.

---

#### Panel: ALTA

![Descripción de la imagen](img/alertas/panel_alta.png)


**Origen del dato:** `alertas-sensores`, filtro `severidad:ALTA`

Agrupa alertas que requieren atención en minutos pero no en segundos:
- **pH fuera de rango** (`alerta_sanitaria_ph`): pH < 6.5 o > 8.5 en la red de agua.
- **Episodio de PM2.5 prolongado** (`pm25_episodio_prolongado`): PM2.5 > 50 µg/m³
  sostenido durante más de 3 horas en producción. En el entorno de laboratorio
  (`streaming_sensores_2min.py`) la ventana se reduce a 2 minutos para que la alerta
  sea observable durante la demo sin esperar 3 horas.
- **Tensión baja en red eléctrica** (`tension_baja_red`): tensión entre 200 V y 215 V,
  en el límite inferior operativo.

**Conocimiento que genera:** El pH fuera de rango indica una posible contaminación del agua
en ese punto de la red, antes de que llegue al consumidor. El PM2.5 > 50 µg/m³ supera el
límite diario de la OMS (15 µg/m³ de media anual; 50 µg/m³ es el umbral de episodio agudo).

**Decisión que habilita:**
- pH anómalo: análisis de muestra urgente en el laboratorio de EMASESA, posible aviso
  sanitario preventivo a los vecinos del tramo afectado.
- PM2.5 elevado sostenido: activación del protocolo de calidad del aire: comunicación
  pública de episodio de contaminación, recomendación de reducir actividad al aire libre
  para grupos vulnerables (niños, mayores, asmáticos).

---

> **Nota sobre las alertas de severidad MEDIA:** la sección 1 sólo tiene contadores
> de EMERGENCIA, CRÍTICA y ALTA. Las alertas de severidad MEDIA
> (`ruido_nocturno_excesivo`, `consumo_electrico_alto`) no tienen su propio panel `stat`
> en la cabecera porque son eventos operativos habituales que no exigen actuación
> inmediata. Sí son visibles en el resto del dashboard: aparecen como serie propia
> ("MEDIA" en azul) en el panel "Alertas en el tiempo — por severidad", se cuentan en
> el bargauge "Alertas por tipo" cuando se agrupan por `tipo_alerta`, y se listan en la
> tabla de detalle "Alertas activas — detalle por sensor".

### Sección 2 — Evolución temporal y distribución geográfica

#### Panel: Alertas en el tiempo — por severidad
![Descripción de la imagen](img/alertas/alertas_tiempo_severidad.png)


**Origen del dato:** `alertas-sensores`, todas las severidades

Serie temporal que muestra la evolución del número de alertas por nivel de severidad a lo
largo del tiempo seleccionado. Cada línea corresponde a un nivel: EMERGENCIA (rojo),
CRÍTICA (naranja), ALTA (amarillo), MEDIA (azul).

**Conocimiento que genera:** Permite detectar **picos de incidencias**: un aumento repentino
de alertas CRÍTICAS a las 17:30 del martes puede correlacionarse con el inicio de una tormenta
o con el arranque de la hora punta de tráfico. La simultaneidad de picos en diferentes tipos
de alerta (agua + tráfico al mismo tiempo) puede indicar un evento común (tormenta, accidente
grave que corta la red viaria y genera presión anómala por mangueras de bomberos).

**Decisión que habilita:** La evolución temporal permite al operador anticipar patrones
recurrentes y dimensionar los turnos de guardia: si los lunes entre 18h y 20h siempre hay
pico de alertas de tráfico, se refuerza la guardia en ese tramo horario.

---

#### Panel: Alertas críticas y de emergencia por zona

![Descripción de la imagen](img/alertas/alertas_criticas_emergencia_zona.png)

**Origen del dato:** `alertas-sensores`, filtro `severidad:CRITICA OR severidad:EMERGENCIA`

Bar gauge horizontal que muestra las zonas de Sevilla con mayor número de alertas de los
dos niveles más graves en el período seleccionado.

**Conocimiento que genera:** Identifica las **zonas de mayor riesgo operativo** de la ciudad.
Una zona que acumula alertas CRÍTICAS de forma recurrente (no puntual) tiene un problema
estructural: infraestructura de agua envejecida, intersección de tráfico mal diseñada,
sensor eléctrico degradado.

**Decisión que habilita:** Priorización de inversiones de mantenimiento y renovación de
infraestructura. La zona en el primer puesto del ranking es la candidata prioritaria a una
auditoría técnica completa, independientemente de si el último evento ya fue resuelto.

---

### Sección 3 — Listado de alertas activas

#### Panel: Alertas por tipo
![Descripción de la imagen](img/alertas/alertas_tipo.png)


**Origen del dato:** `alertas-sensores`, todos los tipos

Bar gauge que muestra cuántas alertas de cada tipo (`tipo_alerta`) se han generado en el
período. Permite ver de un vistazo qué tipo de incidencia domina: si `presion_baja` es el
tipo más frecuente, el problema es la red de agua; si `congestion_critica_sostenida` lidera,
el problema es la movilidad.

**Conocimiento que genera:** El mix de tipos de alerta del período es el **diagnóstico
agregado de la ciudad**: una semana con predominio de alertas de pH y presión indica
estrés en la red hídrica (posiblemente por calor o por obras); una semana con predominio
de congestión indica problemas de movilidad (evento, accidente, obras viarias).

**Decisión que habilita:** Reasignación de recursos de guardia hacia el tipo de infraestructura
más estresada en ese período. Comunicación proactiva a los departamentos municipales
afectados (Aguas, Movilidad, Medio Ambiente).

---

#### Panel: Alertas activas — detalle por sensor

![Descripción de la imagen](img/alertas/alertas_activas.png)

**Origen del dato:** `alertas-sensores`, datos raw

Tabla completa de alertas ordenadas por timestamp descendente. Muestra zona, sensor,
tipo de alerta, descripción, severidad y timestamp exacto de cada evento. Incluye también
los errores técnicos del sensor (`severidad:ERROR`, generados desde `/errores/agua/` y
`/errores/electrico/` por Spark Streaming), que aparecen aquí como traza adicional aunque
no se cuenten en los stat panels de severidad de la sección 1.

**Conocimiento que genera:** Es el **registro de incidencias** del sistema: la traza
completa de qué pasó, dónde, cuándo y con qué severidad. Permite auditar la respuesta
del sistema a posteriori y reconstruir la secuencia de eventos en una incidencia compleja.

**Decisión que habilita:** Soporte a la investigación de incidencias post-evento,
cumplimiento del registro de incidencias exigido en los SLA con el Ayuntamiento,
base para el informe mensual de operaciones de UrbanIQ.

---

# Dashboard 2 — Tráfico

**Índice ES (tiempo real):** `conocimiento-enriquecido`, fuente `cruce1_trafico_meteo`
**Índice ES (histórico):** `historico-proceso-02-ranking-trafico` / `historico-proceso-06-correlacion-lluvia-trafico`
**Refresco:** 30 segundos

---

### Sección 1 — Tiempo real

#### Panel: Intersecciones con congestión activa

![Descripción de la imagen](img/trafico/numero_intersecciones_activas.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce1_trafico_meteo`

Panel `stat` que muestra el número de intersecciones con congestión activa en el momento
actual. Incluye cualquier intersección con `congestion_pct > 50%` en la última ventana
de 60 segundos procesada por Spark Streaming.

**Conocimiento que genera:** Visión instantánea del estado de la red viaria de Sevilla.
Un valor de 0 indica circulación fluida en toda la ciudad. Un valor > 3 indica que la
ciudad está entrando en un estado de congestión generalizada.

**Decisión que habilita:** Activación del modo de gestión de tráfico activo: el operador
pasa de monitorización pasiva a intervención (ajuste de semáforos, comunicación a paneles
informativos de tráfico, alerta a Policía Local).

---

#### Panel: Zonas con congestión activa por nivel (%)

![Descripción de la imagen](img/trafico/zonas_congestion_activa_porcentaje.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce1_trafico_meteo`

Bar gauge que muestra, ordenadas de mayor a menor, las zonas cuya `congestion_pct` supera
el umbral de clasificación contextual del Cruce 1 (>50%). Las zonas con tráfico fluido
no aparecen — la idea del panel es localizar de un vistazo los focos de congestión activa,
no inventariar todas las zonas de la ciudad. La congestión se calcula como
`(1 - velocidad_media / 50) × 100`, donde 50 km/h es la velocidad libre de referencia.
Una barra al 80% significa que el tráfico circula a 10 km/h de media en esa zona.

**Conocimiento que genera:** Mapa instantáneo de los focos de congestión de la ciudad,
ordenados por severidad. Permite ver al instante qué zona está más colapsada y cuánto se
desvía de la circulación normal.

**Decisión que habilita:** Información en tiempo real para los paneles ciudadanos de
tráfico, las apps de movilidad y los servicios de emergencia para elegir la ruta de menor
congestión en cada momento.

---

#### Panel: Congestión en el tiempo por zona (%)

![Descripción de la imagen](img/trafico/congestion_tiempo_zona_porcentaje.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce1_trafico_meteo`

Serie temporal con una línea por zona. Muestra la evolución de la congestión en los
últimos minutos u horas (según la ventana temporal seleccionada).

**Conocimiento que genera:** Permite distinguir entre una congestión puntual (pico breve
en la gráfica que ya está bajando) y una congestión sostenida (línea que permanece alta
durante 10, 20, 30 minutos). Esta distinción es crítica: una congestión que no baja
puede indicar un accidente, un corte de calle no notificado o un evento masivo.

**Decisión que habilita:** Una congestión sostenida que no baja por sí sola en 5 minutos
activa el protocolo de investigación de causa: consulta a Policía Local, revisión de
incidencias de tráfico declaradas, cruce con el calendario de eventos de la ciudad.

---

#### Panel: Clasificación de congestión por causa meteorológica

![Descripción de la imagen](img/trafico/clasificacion_congestion_tiempo.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce1_trafico_meteo`

Tabla que muestra cada lectura de congestión clasificada por su causa meteorológica:
`congestion_lluvia`, `congestion_tormenta`, `congestion_niebla`,
`congestion_anom_despejado` (sin causa climática, cielo completamente despejado),
`congestion_anom_variable` (sin causa climática, cielo variable con weathercode 1-3) o
`congestion_sin_clasificar` (weathercode no contemplado por el sistema).
La clasificación la produce Spark Streaming en tiempo real cruzando el sensor de tráfico
con los datos de Open-Meteo (precipitación y weathercode WMO).

**Conocimiento que genera:** Contextualiza la congestión: no es lo mismo que Nervión esté
al 80% porque está lloviendo (`congestion_lluvia`, situación esperada y transitoria) que
porque está despejado y soleado (`congestion_anom_despejado`, situación que requiere
investigación de causa). El primer caso se gestiona; el segundo se investiga.

**Decisión que habilita:**
- `congestion_lluvia` / `congestion_tormenta`: refuerzo preventivo del transporte público,
  alerta a conductores en paneles informativos, extensión del tiempo de ciclo semafórico.
- `congestion_niebla`: refuerzo preventivo y aviso ciudadano de visibilidad reducida.
- `congestion_anom_despejado` / `congestion_anom_variable`: investigación de incidencia: posible accidente, evento no
  notificado, obra sin señalizar, fallo de semáforo. La distinción entre las dos no cambia la respuesta operativa;
  solo refleja la severidad de la anomalía meteorológica (cielo completamente despejado vs cielo con nubes que no llegan a producir precipitación ni niebla).
- `congestion_sin_clasificar`: weathercode raro; el operador valida que la fuente de Open-Meteo está reportando con normalidad.

---

### Sección 2 — Histórico batch

#### Panel: Ranking histórico por franja horaria

![Descripción de la imagen](img/trafico/ranking_historico.png)

**Origen del dato:** `historico-proceso-02-ranking-trafico`, Proceso 2 batch

Tabla con el top 10 de zonas más congestionadas por semana y franja horaria. Columnas:
semana, franja (`09:00`, `17:00`...), zona, `congestion_media` (%), `velocidad_media`
(km/h), `vehiculos_hora` y `puesto` en el ranking.

**Conocimiento que genera:** El **patrón estructural de la congestión de Sevilla**: qué
zonas colapsan sistemáticamente y a qué hora, semana tras semana. Una zona que lleva 6
semanas en el puesto 1 de la franja `08:00` tiene un problema crónico, no una incidencia
puntual. Una zona que de repente salta al top 3 en una franja donde antes era irrelevante
está desarrollando un problema nuevo.

**Decisión que habilita:**
- Rediseño del plan de tiempos semafóricos en las franjas y zonas del top 3 histórico.
- Planificación de obras: los cortes de calle se programan en las franjas con menor
  `congestion_media` histórica de esa semana, minimizando el impacto.
- Justificación ante el Ayuntamiento de inversiones en infraestructura de movilidad con
  datos objetivos de semanas de histórico.

---

#### Panel: Correlación lluvia-congestión (histórico)

![Descripción de la imagen](img/trafico/correlacion_lluvia_trafico.png)

**Origen del dato:** `historico-proceso-06-correlacion-lluvia-trafico`, Proceso 6 batch

Serie temporal que muestra la evolución mensual de `correlacion_lluvia_congestion` y
`delta_congestion` (diferencia de congestión entre horas de lluvia y horas secas) por zona.

**Conocimiento que genera:** Cuantifica **cuánto empeora el tráfico con la lluvia en cada
zona de Sevilla** mes a mes, y si ese efecto es consistente (correlación alta) o variable.
Una zona con `delta_congestion = 25 pp` y `correlacion = 0.75` sufre de forma predecible
y severa cuando llueve. Una zona con `delta = 3 pp` es prácticamente inmune a la lluvia.

**Decisión que habilita:**
- Los días con previsión de lluvia, el sistema puede activar anticipadamente medidas en
  las zonas con mayor `delta_congestion` histórico: refuerzo de semáforos, más frecuencia
  de autobuses, alertas en paneles informativos, antes de que el colapso ocurra.
- Las zonas con alta correlación sostenida son candidatas a mejorar el drenaje viario:
  la congestión en lluvia responde a un problema estructural de la calzada (inundación,
  pérdida de carriles), no solo al comportamiento del conductor.

---

# Dashboard 3 — Energía

**Índice ES (tiempo real):** `conocimiento-enriquecido`, fuentes `cruce3_electrico_ree` y `cruce4_electrico_temperatura`
**Índice ES (histórico):** `historico-proceso-01-consumo-zona-mes` / `historico-proceso-03-renovables-historico`
**Refresco:** 30 segundos

---

### Sección 1 — Tiempo real

#### Panel: Precio actual de la luz
![Descripción de la imagen](img/energia/Precio_actual_luz.png)


**Origen del dato:** `conocimiento-enriquecido`, `cruce3_electrico_ree`

Panel `stat` que muestra el precio actual de la electricidad en €/MWh según los datos
de la API de Red Eléctrica de España (REE), cruzados en tiempo real con el consumo de
los sensores eléctricos.

**Conocimiento que genera:** Contextualiza el coste energético en tiempo real. Saber que
el precio está en 180 €/MWh a las 19h del lunes en verano cambia la valoración de un
consumo alto en ese momento: es un consumo esperado (hora punta de verano) pero con un
coste económico elevado.

**Decisión que habilita:** En un precio alto y consumo alto simultáneos, el gestor
energético puede activar mecanismos de reducción de demanda diferible (bajar la
temperatura del aire acondicionado de edificios municipales 1°C, diferir el encendido
del alumbrado público 15 minutos) para reducir el impacto económico.

---

#### Panel: Coste eléctrico medio por zona (€/hora)


![Descripción de la imagen](img/energia/coste_electrico_medio_por_zona.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce3_electrico_ree`

Bar gauge con el coste eléctrico estimado por zona en €/hora, calculado como
`consumo_mw × precio_mwh`. Muestra en tiempo real qué barrio está costando más en
este momento.

**Conocimiento que genera:** Traduce el consumo en kW a coste económico real en €,
usando el precio de mercado de cada hora. Permite responder en tiempo real: "ahora mismo
el alumbrado y los servicios del Centro cuestan 42 €/hora y el Polígono Norte (industrial)
está costando 87 €/hora".

**Decisión que habilita:** Detección de zonas con impacto económico anómalo
(`impacto_economico_anom`: consumo > 800 kW Y precio > 100 €/MWh simultáneos). Estas
situaciones activan revisión de la eficiencia energética de los servicios de esa zona.

---

#### Panel: Consumo eléctrico por zona (kW)

![Descripción de la imagen](img/energia/consumo_electrico_por_zona.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce3_electrico_ree`

Serie temporal con una línea por zona mostrando la evolución del consumo en kW en los
últimos minutos u horas.

**Conocimiento que genera:** Permite detectar **saltos bruscos de consumo** que no
corresponden al patrón horario esperado: un pico a las 3 de la madrugada en una zona
residencial, un consumo que no baja en el tramo nocturno, un consumo que sube de forma
escalonada y no vuelve al nivel base.

**Decisión que habilita:** Un pico no explicado por el patrón horario activa una revisión
manual del sensor y, si se confirma, una investigación de posibles consumos irregulares
o fallos en la infraestructura eléctrica de esa zona.

---

#### Panel: Zonas con consumo anómalo
**Origen del dato:** `conocimiento-enriquecido`, `cruce3_electrico_ree`

Tabla que muestra las zonas clasificadas como `impacto_economico_anom` o
`consumo_alto_precio_bajo` por el Cruce 3. Columnas: zona, consumo actual (kW), precio
actual (€/MWh), coste estimado (€/hora) y clasificación económica.

**Conocimiento que genera:** Lista concreta de qué zonas tienen un comportamiento
energético que requiere atención, con el contexto completo (cuánto consume, a qué precio,
cuánto cuesta). No es una alerta binaria sino un diagnóstico graduado.

**Decisión que habilita:** Inicio de investigación dirigida: consumo alto con precio bajo
(`consumo_alto_precio_bajo`) puede ser aceptable si hay una razón (evento, calor extremo);
consumo alto con precio alto (`impacto_economico_anom`) casi siempre requiere actuación.

---

#### Panel: Consumo eléctrico anómalo sin causa climática

![Descripción de la imagen](img/energia/consumo_electrico_anomalo_sin_causa_climatica.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce4_electrico_temperatura`

Panel `stat` que cuenta los eventos clasificados como `consumo_anom_sin_causa_climatica`
por el Cruce 4 (eléctrico + temperatura + humedad de Open-Meteo). Se produce cuando el
consumo supera 600 kW pero la temperatura exterior está por debajo de 35°C y la humedad
no es extrema: el consumo alto no tiene explicación climática.

**Conocimiento que genera:** Aísla los consumos verdaderamente anómalos de los esperados
por calor. En verano en Sevilla, consumo alto = calor es lo normal. Un consumo alto
cuando hace fresco (`consumo_anom_sin_causa_climatica`) es el que requiere investigación.

**Decisión que habilita:** Investigación técnica prioritaria: revisión del sensor eléctrico,
inspección de la instalación en esa zona, comprobación de si hay una actividad no registrada
que explique el consumo.

---

#### Panel: Consumo eléctrico clasificado por contexto térmico

![Descripción de la imagen](img/energia/consumo_electrico_clasificado_termico.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce4_electrico_temperatura`

Tabla que muestra cada lectura del sensor eléctrico clasificada según el contexto
meteorológico: `consumo_esperado_calor_humedo` (>35°C y >60% humedad),
`consumo_esperado_calor_seco` (>35°C y humedad moderada), o
`consumo_anom_sin_causa_climatica` (consumo alto sin temperatura extrema).

**Conocimiento que genera:** Contextualiza el consumo eléctrico de la ciudad con el
clima del momento. Permite distinguir el coste energético inevitable del verano sevillano
(calor húmedo → máxima demanda de refrigeración) del consumo anómalo que debe investigarse.

**Decisión que habilita:**
- `consumo_esperado_calor_humedo`: situación normal, sin actuación. Alimenta la
  planificación energética de días de máxima demanda.
- `consumo_anom_sin_causa_climatica`: inspección técnica de la zona y revisión del sensor.

---

### Sección 2 — Histórico batch

#### Panel: Consumo mensual por zona (batch)

![Descripción de la imagen](img/energia/consumo_mesual_por_zona.png)

**Origen del dato:** `historico-proceso-01-consumo-zona-mes`, Proceso 1 batch

Bar gauge con el consumo total mensual por zona en kWh para el período seleccionado.

**Conocimiento que genera:** El **inventario energético mensual de Sevilla por barrios**.
Permite comparar zonas entre sí (el Polígono Norte siempre consume más que Heliopolis,
pero ¿cuánto más?) y seguir la evolución de cada zona mes a mes (¿está el Centro
consumiendo más en julio que en junio? ¿Cuánto más?).

**Decisión que habilita:** Detección de barrios con consumo estructuralmente alto respecto
a su tamaño y actividad, candidatos a un programa de eficiencia energética (auditoría
del alumbrado público, optimización de la climatización de edificios municipales). Base
para la factura energética mensual de los servicios municipales por zona.

---

#### Panel: Detalle histórico mensual

![Descripción de la imagen](img/energia/detalle_historico_mensual.png)

**Origen del dato:** `historico-proceso-01-consumo-zona-mes`, Proceso 1 batch

Tabla con el desglose mensual completo: zona, mes, `consumo_total_kwh`,
`consumo_medio_kw`, `consumo_max_kw` y número de muestras válidas.

**Conocimiento que genera:** La combinación de `consumo_medio_kw` y `consumo_max_kw`
revela la **volatilidad energética** de cada zona: si el pico es muy superior a la media,
esa zona tiene consumos puntuales intensos (eventos, actividad comercial concentrada).
Si son similares, el consumo es estable y predecible.

**Decisión que habilita:** El `consumo_max_kw` por zona es el dato que dimensiona la
infraestructura eléctrica necesaria: la red debe poder soportar ese pico sin cortes.
Si el pico de una zona crece mes a mes, el operador de la red necesita planificar un
refuerzo antes de que supere la capacidad instalada.

---

#### Panel: Días al mes con >70% renovable

![Descripción de la imagen](img/energia/dias_renovables.png)

**Origen del dato:** `historico-proceso-03-renovables-historico`, Proceso 3 batch

Tabla con el número de días al mes en que la red eléctrica nacional operó con más del
70% de energía renovable, el porcentaje renovable medio del mes y la demanda total nacional.

**Conocimiento que genera:** Cuantifica la **sostenibilidad del mix eléctrico** con el
que opera Sevilla cada mes. Un mes con 22 días renovables >70% significa que la mayoría
de los días los servicios municipales se alimentaron mayoritariamente de energía limpia.
Un mes con solo 5 días así indica alta dependencia de combustibles fósiles ese mes
(posiblemente por sequía que redujo la hidráulica, o por baja producción eólica).

**Decisión que habilita:** Identificar los meses con más días renovables (primavera y
otoño típicamente) para programar en ellos las cargas eléctricas diferibles de la ciudad:
carga de la flota de vehículos eléctricos municipales, bombeo de agua a depósitos elevados,
climatización intensiva de edificios públicos. Reducción de emisiones y coste eléctrico
al concentrar el consumo en horas y días de alta penetración renovable.

---

#### Panel: % medio renovable mensual

![Descripción de la imagen](img/energia/porcentaje_renovable.png)

**Origen del dato:** `historico-proceso-03-renovables-historico`, Proceso 3 batch

Serie temporal que muestra la evolución del `porcentaje_medio_renovable` mes a mes.

**Conocimiento que genera:** La **tendencia de descarbonización** del sistema eléctrico
nacional a lo largo del tiempo. Una línea ascendente confirma que el mix eléctrico se
está volviendo más limpio. Una caída brusca en un mes concreto puede deberse a condiciones
hidrológicas (sequía que reduce la hidráulica) o meteorológicas (semanas sin viento).

**Decisión que habilita:** Base objetiva para los informes anuales de sostenibilidad del
Ayuntamiento y los compromisos climáticos europeos. Permite comunicar con datos concretos
el avance hacia los objetivos de descarbonización.

---

# Dashboard 4 — Contaminación

**Índice ES (tiempo real):** `conocimiento-enriquecido`, fuentes `cruce5_contaminacion_openweather` y `cruce2_ruido_temperatura`
**Índice ES (histórico):** `historico-proceso-05-contaminacion-zona` / `historico-proceso-07-correlacion-calor-ruido`
**Refresco:** 30 segundos

---

### Sección 1 — Tiempo real

#### Panel: Sensores con discrepancia vs OpenWeather

![Descripción de la imagen](img/contaminacion/numero_sensores_discrepancia.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce5_contaminacion_openweather`

Panel `stat` que muestra el número de sensores cuya lectura de PM2.5 difiere en más de
15 µg/m³ de los datos de calidad del aire de OpenWeather API para Sevilla. Cuando la
diferencia es > 15 µg/m³ con viento del sur (dirección 180–360°), se clasifica como
`discrepancia_posible_evento_local_viento`; si el viento no justifica la diferencia, como
`discrepancia_posible_sensor_defectuoso`.

**Conocimiento que genera:** Valida la fiabilidad de los sensores locales cruzándolos
con una fuente externa independiente. Una discrepancia persistente en el mismo sensor
indica que ese dispositivo puede estar fallando o mal calibrado, no que haya un episodio
de contaminación local real.

**Decisión que habilita:**
- `discrepancia_posible_evento_local_viento`: el valor elevado del sensor puede ser real (foco
  de contaminación local no captado por la red regional). Se investiga la zona.
- `discrepancia_posible_sensor_defectuoso`: el sensor se marca para revisión técnica y
  sus lecturas se marcan como no fiables hasta la intervención.

---

#### Panel: PM2.5 — Sensor urbano vs OpenWeather

![Descripción de la imagen](img/contaminacion/pm25_vs_openweather.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce5_contaminacion_openweather`

Serie temporal que superpone dos líneas: `pm2_5` del sensor urbano de UrbanIQ y `ow_pm2_5`
de OpenWeather. Cuando las líneas se separan significativamente, algo está ocurriendo
(evento local de contaminación o fallo del sensor).

**Conocimiento que genera:** La comparación continua entre la lectura local y la referencia
regional es el mecanismo de **control de calidad del dato en tiempo real**. Un sensor que
siempre lee por encima de OpenWeather puede estar junto a una fuente local de emisiones
(taller, aparcamiento subterráneo, obra). Un sensor que de repente diverge hacia arriba
puede estar detectando un episodio real antes de que la red regional lo detecte.

**Decisión que habilita:** Activación temprana de alertas de calidad del aire en zonas
concretas, antes de que el episodio sea captado por la red oficial de la Junta de Andalucía.

---

#### Panel: Discrepancias sensor vs OpenWeather por zona

![Descripción de la imagen](img/contaminacion/discrepancias_sensor_openweather_zona.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce5_contaminacion_openweather`

Tabla filtrada a los registros con `clasificacion_contaminacion` de tipo discrepancia.
Muestra zona, `diff_pm25_abs` (diferencia absoluta en µg/m³), `diff_no2_abs`,
dirección del viento y clasificación.

**Conocimiento que genera:** Lista concreta de qué zonas tienen lecturas inconsistentes
con la referencia regional, cuánto difieren y si hay un factor meteorológico que lo
explique. La columna de dirección del viento es clave: si el viento sopla desde una zona
industrial o una autovía, la discrepancia puede ser un evento local real.

---

#### Panel: NO2 medio por zona (µg/m³)

![Descripción de la imagen](img/contaminacion/NO2_medio_zona.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce5_contaminacion_openweather`

Bar gauge con la concentración media de NO₂ por zona en tiempo real. El umbral legal
de la UE es 40 µg/m³ como media anual. El sistema usa un umbral operativo más restrictivo
de 60 µg/m³ para alertas en tiempo real (episodio agudo, no media anual).

**Conocimiento que genera:** Mapa instantáneo de la calidad del aire en términos de NO₂
(indicador directo de la intensidad del tráfico de vehículos de combustión). Las zonas
con mayor NO₂ en tiempo real son las de mayor actividad de tráfico en ese momento, lo
que correlaciona con el dashboard de tráfico.

**Decisión que habilita:** Coordinación entre la gestión de tráfico y la calidad del aire:
si Nervión tiene alta congestión (dashboard de tráfico) Y alto NO₂ (este panel) al mismo
tiempo, se activa la alerta conjunta tráfico+contaminación y se prioriza la descongestión
de esa zona para reducir las emisiones.

---

#### Panel: Ruido (dB) y temperatura exterior (°C) — correlación

![Descripción de la imagen](img/contaminacion/correlacion_ruido_temperatura.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce2_ruido_temperatura`

Serie temporal con doble eje: nivel de ruido en dB (eje izquierdo) y temperatura
exterior en °C (eje derecho). Solo incluye registros nocturnos (23:00–07:00) con ruido
> 65 dB. Clasificación por contexto: `ocio_esperado_calor` (>25°C), `contexto_termico_ambiguo`
(18–25°C), `ruido_anom_sin_causa_climatica` (<18°C).

**Conocimiento que genera:** Muestra en tiempo real si el ruido nocturno elevado está
siendo impulsado por el calor (`ocio_esperado_calor`: gente en terrazas, ventanas abiertas,
actividad nocturna mayor) o si es anómalo (`ruido_anom_sin_causa_climatica`: ruido alto
con temperatura fresca, posible evento puntual, obra nocturna, incidente).

**Decisión que habilita:**
- `ocio_esperado_calor`: situación esperada en verano. Refuerzo de vigilancia acústica
  en zonas de ocio, control de aforo en terrazas si el nivel supera 75 dB.
- `ruido_anom_sin_causa_climatica`: investigación inmediata de la causa (obra no autorizada,
  evento sin permiso, incidente de seguridad).

---

### Sección 2 — Histórico batch

#### Panel: PM2.5 medio mensual por zona

![Descripción de la imagen](img/contaminacion/pm25_medio_mensual_zona.png)

**Origen del dato:** `historico-proceso-05-contaminacion-zona`, Proceso 5 batch

Bar gauge con el promedio mensual de PM2.5 por zona para el período seleccionado.
Permite comparar visualmente qué barrio tiene la peor calidad del aire de forma estructural.

**Conocimiento que genera:** El **perfil crónico de calidad del aire de Sevilla por barrios**.
Si Polígono Sur tiene sistemáticamente el PM2.5 más alto mes a mes, no es una casualidad
puntual: hay un factor estructural (mayor densidad de tráfico pesado, actividad industrial
ligera, peor ventilación urbana) que explica la diferencia. Este conocimiento es el que
justifica una intervención de política pública, no una alerta operativa puntual.

**Decisión que habilita:** Priorización de zonas para la implantación o ampliación de
Zonas de Bajas Emisiones (ZBE). Las zonas en el top del ranking de PM2.5 histórico son
las candidatas objetivas. La evidencia mensual acumulada durante meses es la base para
presentar el proyecto de ZBE ante el Ayuntamiento y justificarlo ante los vecinos.

---

#### Panel: Correlación temperatura nocturna-ruido (histórico)

![Descripción de la imagen](img/contaminacion/correlacion_ruido_temperatura_historico.png)

**Origen del dato:** `historico-proceso-07-correlacion-calor-ruido`, Proceso 7 batch

Serie temporal con la evolución mensual de `correlacion_temp_ruido` y `delta_leq`
(diferencia de dB entre noches cálidas >25°C y noches frescas ≤25°C) por zona.

**Conocimiento que genera:** Cuantifica **cuánto aumenta el ruido nocturno en Sevilla
cuando hace calor**, dato especialmente relevante en una ciudad con veranos de hasta 40°C.
Un `delta_leq = 9 dB` en Triana en agosto significa que las noches cálidas son 9 dB más
ruidosas que las frescas. En escala logarítmica, 10 dB equivale a percibir el doble de
volumen: la diferencia es muy significativa para los vecinos.

**Decisión que habilita:**
- Durante olas de calor, refuerzo automático de la vigilancia acústica nocturna en las
  zonas con mayor `delta_leq` histórico: más inspecciones, limitación de aforo en terrazas,
  restricciones horarias de establecimientos de ocio.
- Justificación de inversiones en reducción de temperatura urbana (arbolado, fuentes,
  pavimento frío) como medida indirecta de reducción del ruido nocturno.
- Evidencia objetiva para revisar las ordenanzas municipales de ruido nocturno en verano.

---

# Dashboard 5 — Agua

**Índice ES (tiempo real):** `conocimiento-enriquecido`, fuente `cruce6_agua_temperatura`
**Índice ES (histórico):** `historico-proceso-04-anomalias-sensores`
**Refresco:** 30 segundos

---

### Sección 1 — Tiempo real

#### Panel: Presión en la red por zona (bar)

![Descripción de la imagen](img/agua/presion_red_zona.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce6_agua_temperatura`

Serie temporal que muestra la presión por zona **únicamente cuando ésta ha caído por
debajo del umbral de alerta (1.5 bar)**. El Cruce 6 solo procesa y emite registros con
presión baja, por lo que este panel permanece vacío en condiciones normales y se activa
cuando hay una incidencia. La presión normal de la red de Sevilla está entre 3.2 y 4.2 bar;
cualquier dato que aparezca aquí ya está en zona de alerta.

**Conocimiento que genera:** La presencia de datos en este panel ya es en sí misma la
señal: hay uno o varios tramos con presión insuficiente. La forma de la caída orienta
la causa antes incluso de consultar la tabla de estado:
- Caída rápida y pronunciada en una zona → rotura probable.
- Caída gradual y sostenida → demanda por calor extremo o pérdida difusa.
- Caída simultánea en varias zonas → problema en la estación de bombeo o tramo principal.

**Decisión que habilita:** La velocidad y amplitud de la caída determina la urgencia
de la respuesta: una caída en picado activa el protocolo de emergencia de EMASESA
inmediatamente; una caída suave activa la revisión programada del tramo sin necesidad
de movilizar al equipo de intervención rápida.

---

#### Panel: Estado de la red de agua por zona

![Descripción de la imagen](img/agua/estado_red_zona.png)

**Origen del dato:** `conocimiento-enriquecido`, `cruce6_agua_temperatura`

Tabla con el estado actual de cada nodo de la red, incluyendo `presion_bar`, `caudal_lts_s`,
`ph` y la clasificación producida por el Cruce 6 (agua + temperatura Open-Meteo):
- `caida_esperada_calor`: presión baja con temperatura > 35°C y caudal normal → demanda
  pico por calor, sin rotura confirmada.
- `rotura_confirmada_sin_calor`: presión baja + caudal alto con temperatura ≤ 35°C → fuga.
- `fuga_probable_incluso_con_calor`: presión baja + caudal alto + temperatura > 35°C →
  fuga, aunque el calor también esté contribuyendo.
- `presion_baja_causa_indeterminada`: presión baja sin patrón claro → investigar.

**Conocimiento que genera:** La clasificación por contexto térmico es el aporte BI
fundamental de este panel: no solo dice "hay presión baja" sino **por qué** la hay, y
eso determina completamente la respuesta operativa.

**Decisión que habilita:**
- `caida_esperada_calor`: no se moviliza el equipo de emergencia; se monitoriza y se
  activa el protocolo de gestión de demanda pico (apertura de refuerzos de caudal desde
  depósitos elevados).
- `rotura_confirmada_sin_calor` / `fuga_probable_incluso_con_calor`: movilización
  inmediata del equipo de intervención y cierre de la válvula de sectorización del tramo.

---

### Sección 2 — Histórico batch

#### Panel: Anomalías técnicas de agua por sensor

![Descripción de la imagen](img/agua/anomalias_sensor.png)

**Origen del dato:** `historico-proceso-04-anomalias-sensores`, Proceso 4 batch

Bar gauge con el total de errores técnicos acumulados por sensor de agua en los últimos
3 meses. Muestra `SUM(anomalias_dia)` por `id_sensor`, ordenado de mayor a menor.

**Conocimiento que genera:** El **ranking de fiabilidad de los sensores de agua**: los
dispositivos en la cabecera del ranking son los que más fallos técnicos han generado en
los últimos meses y los que más incertidumbre introducen en las decisiones operativas
(si un sensor que falla mucho emite una alerta de presión baja, ¿es real o es otro fallo?).

**Decisión que habilita:** Planificación del mantenimiento preventivo: el equipo técnico
programa las revisiones comenzando por los sensores en el top del ranking de anomalías,
no por criterio geográfico ni de antigüedad. Un sensor con muchos errores técnicos acumulados
es un riesgo operativo antes de que falle definitivamente.

---

#### Panel: Detalle histórico de incidencias de agua

![Descripción de la imagen](img/agua/detalle_historico_agua.png)

**Origen del dato:** `historico-proceso-04-anomalias-sensores`, Proceso 4 batch

Tabla con el listado completo de errores técnicos de los sensores de agua en los últimos
3 meses: sensor, zona, día, tipo de error y número de anomalías ese día.

**Conocimiento que genera:** La **traza histórica de fallos** de cada sensor: permite ver
si los errores son aleatorios (un día aquí, otro allá, sin patrón) o sistemáticos (siempre
el mismo tipo de error, siempre en los mismos días de la semana o en las mismas franjas
horarias). Un sensor que falla siempre los martes por la mañana puede estar siendo afectado
por una actividad recurrente cercana (una obra, un evento semanal, un arranque de maquinaria).

**Decisión que habilita:** Diagnóstico del tipo de fallo antes de enviar al técnico:
- Error de pH recurrente en el mismo sensor → posible contaminación del punto de medición
  o deterioro del electrodo → sustitución del sensor.
- Error de caudal negativo en múltiples sensores del mismo tramo el mismo día → posible
  problema de la infraestructura de red o de interferencia electromagnética en esa zona.

---

# Síntesis — De los paneles al conocimiento de ciudad

Los 5 dashboards de UrbanIQ no son colecciones de métricas aisladas: forman un sistema
de inteligencia urbana en el que los paneles se complementan entre sí.

| Pregunta de gestión urbana | Dashboard | Panel clave | Conocimiento |
|---|---|---|---|
| ¿Hay alguna emergencia ahora mismo? | Alertas | Contadores EMERGENCIA / CRÍTICA | Tipo, zona y severidad en segundos |
| ¿Qué zona tiene más incidencias crónicas? | Alertas | Alertas críticas por zona | Ranking de zonas de mayor riesgo estructural |
| ¿Dónde está colapsado el tráfico y por qué? | Tráfico | Congestión por zona + clasificación meteorológica | Causa de la congestión (lluvia, accidente, evento) |
| ¿Qué zonas siempre colapsan a la misma hora? | Tráfico | Ranking histórico por franja | Patrón estructural de congestión semanal |
| ¿Cuánto cuesta la electricidad ahora? | Energía | Precio luz + coste por zona | Coste en tiempo real para activar eficiencia energética |
| ¿Cuánta energía renovable hemos consumido? | Energía | Días >70% renovable + % medio mensual | Sostenibilidad del mix eléctrico mes a mes |
| ¿El aire de ese barrio es bueno o malo? | Contaminación | PM2.5 mensual por zona | Perfil crónico de calidad del aire por barrio |
| ¿El ruido nocturno sube con el calor? | Contaminación | Correlación temp-ruido histórico | Cuantificación del impacto del calor en el ruido nocturno |
| ¿La red de agua está bien en este momento? | Agua | Estado por zona + clasificación | Diagnóstico de presión con contexto térmico |
| ¿Qué sensores de agua necesitan revisión? | Agua | Ranking de anomalías por sensor | Priorización objetiva del mantenimiento preventivo |