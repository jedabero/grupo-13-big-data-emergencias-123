# Emergencias 123 Bogotá | Proyecto integrador de Big Data

**Universidad de La Sabana · Herramientas de Big Data · Unidad 5: Casos prácticos integrados**

Ana Victoria Perdomo · Nicolás Caro Casas · Jeison David Berdugo

## 1. Propósito y alcance

Sistema integral de adquisición, procesamiento optimizado y visualización de incidentes de la Línea 123. La versión V2 utiliza un único notebook Python/PySpark, compatible con Google Colab y Databricks Free Edition (Serverless), con arquitectura Medallion, Prefect, Plotly e IPyWidgets. Se verificaron 24 archivos originales equivalentes y ocho tablas con firmas semánticas idénticas.

- Fuente: [Datos Abiertos Bogotá — llamadas de urgencias y emergencias de la Línea 123](https://datosabiertos.bogota.gov.co/dataset/llamadas-de-urgencias-y-emergencias-que-ingresan-a-traves-de-la-linea-123).
- Ventana: noviembre de 2024 a octubre de 2026, 730 días. Octubre de 2024 se excluyó por duplicidad del recurso con noviembre de 2024 detectada durante la adquisición original.
- Unidad analítica: incidente único (`NUMERO_INCIDENTE`), representado por el primer desplazamiento válido y sus atributos asociados. No equivale a una llamada ni permite estimar tiempos de respuesta.

## 2. Diseño metodológico y arquitectura

Se adopta TDSP como marco de referencia para organizar el problema, la adquisición y comprensión de datos, el procesamiento, la validación y la entrega. La infraestructura se selecciona mediante detección de entorno, mientras las reglas de negocio y la reconciliación son comunes.

```mermaid
flowchart TD
    A[Portal Datos Abiertos Bogotá] --> B[Raw: Google Drive]
    A --> C[Raw precargado: Unity Catalog]
    B --> D[Bronze]
    C --> D
    D --> E[Silver]
    E --> Q[Cuarentena]
    E --> G[Gold: modelo estrella]
    G --> V[Vista analítica Parquet]
    V --> P[Pandas en memoria]
    P --> I[Dashboard Plotly e IPyWidgets]
    O[Prefect: orquestación y validación] -.-> D
    O -.-> E
    O -.-> G
```

| Capa | Resultado | Función |
|---|---:|---|
| Raw | 24 CSV / 243.924 filas | Inventario, esquema, cobertura y SHA-256 |
| Bronze | 243.924 | Consolidación con trazabilidad por archivo y período |
| Silver | 243.059 | Deduplicación, tipado, homologación y calidad |
| Cuarentena | 141 | 136 fechas no interpretables y 5 registros fuera de ventana |
| Gold | 223.978 | Incidentes únicos y modelo dimensional |

Reconciliación: 243.924 = 243.059 + 724 duplicados exactos + 141 registros en cuarentena. Gold conserva 243.059 registros asociados.

| Tabla Gold | Filas | Clave o función |
|---|---:|---|
| fact_incidentes | 223.978 | NUMERO_INCIDENTE |
| dim_tiempo | 730 | FECHA |
| dim_localidad | 22 | CODIGO_LOCALIDAD_EST: 20 localidades y 2 categorías especiales |
| dim_emergencia | 27 | ID_EMERGENCIA: SHA-256 de categoría homologada |
| vista_analitica | 223.978 | 14 columnas; partición física PERIODO |

## 3. Despliegue reproducible

### Entornos observados

| Componente | Colab | Databricks |
|---|---|---|
| Python | 3.13.18 | 3.12.3 |
| Motor Spark | 4.0.0 local[*] | 4.2.0 Serverless / Spark Connect |
| Prefect | 3.9.8 | 3.9.8 |
| Pandas | 2.2.3 | 2.3.3 |
| Plotly | 5.24.1 | 7.2.0 |
| Recursos | 2 CPU; 12,67 GiB RAM observada | Standard v6, memoria Standard 16 GB; motor remoto administrado |
| Shuffle inicial | 4 | auto |
| Zona horaria | America/Bogota | America/Bogota |

### Google Colab

1. Abrir el notebook V2 en Colab, con CPU y acceso a Google Drive.
2. Preparar la ruta raíz que espera la celda 6: `/content/drive/MyDrive/MAA/Fundamentos de Big Data/BigData_Emergencias_123`. Para reproducir el mismo código sin modificaciones, conservar esta ruta. Para otras instalaciones puede configurarse la ruta de despliegue antes de congelar una nueva versión.
3. Ejecutar desde el inicio. La celda 4 instala `pyspark==4.0.0`, `prefect==3.9.8`, `plotly==5.24.1`, `ipywidgets`, `beautifulsoup4`, `requests`, `pyarrow` y `psutil`; la celda 5 monta Drive. Las dependencias no fijadas pueden variar.
4. Raw se ubica en `Unidad5/Data/Raw`. Si hay CSV válidos se reutilizan. En su ausencia se consulta la fuente oficial (también puede recuperar archivos de Unidad3/Raw). Para reproducir exactamente el estudio, utilizar los archivos identificados en [equivalencia_raw.csv](Evidence/equivalencia_raw.csv). La descarga futura depende de la disponibilidad y estabilidad de los recursos originales.
5. Ejecutar todas las celdas y autorizar Drive cuando se solicite. Se construyen las capas para los benchmarks y se vuelven a publicar mediante Prefect. La celda 44 presenta el dashboard y la 47 genera las firmas semánticas.

### Databricks Free Edition (PoC)

1. Crear o utilizar el catálogo `workspace`, esquema `default` y volumen administrado `emergencias_123`. Crear el directorio `Raw` y cargar los 24 CSV originales con nombres `emergencias_YYYY_MM.csv`, de 2024_11 a 2026_10. Verificar las huellas del inventario de referencia.
2. Importar **el mismo notebook V2** en la carpeta personal de Workspace y conectarlo a Serverless.
3. En Configuration / Environment seleccionar Standard v6, Accelerator None, Memory Standard (16 GB). En Dependencies agregar `prefect==3.9.8` y `plotly==7.2.0`; aplicar. No instalar PySpark adicional. El resto de dependencias fue comprobado en el entorno utilizado.
4. Ejecutar todas las celdas. El notebook detecta Databricks automáticamente. Las etapas de ingesta y Medallion se ejecutan en el flow de la celda 39. Los benchmarks exclusivos de Spark local se omiten de forma explícita. El dashboard y las firmas se ejecutan en ambos entornos.
5. Verificar las salidas: 24 meses, 223.978 incidentes, 20 controles aprobados, 5 escenarios de dashboard y 8 firmas semánticas. La republicación de las celdas 39 y 47 sin volver a ejecutar la 6 mantiene el mismo directorio de salida, como en la prueba de idempotencia.

### Almacenamiento generado

Colab: `<raíz>/Unidad5_Portabilidad/Ejecuciones/<UUID>/`; Databricks: `/Volumes/workspace/default/emergencias_123/Ejecuciones/<UUID>/`. Cada ejecución crea `Data/Bronze`, `Data/Silver`, `Data/Quarantine`, `Data/Gold`, `Logs`, `Benchmarks`, `Evidence`, `Code`, `Notebooks` y `Docs`. Raw permanece compartido dentro de cada entorno. Databricks usa también `Temporal` en el volumen para los intermedios visibles por Spark Connect; Colab utiliza almacenamiento temporal local. El UUID aísla las ejecuciones completas; no es un identificador de incidente.

### Navegación del notebook

| Celdas | Bloque |
|---|---|
| 1–6 | Portada, ambiente y configuración |
| 7–10 | Ingesta |
| 11–24 | Spark, persistencia y Medallion |
| 25–35 | Benchmarking (Colab) |
| 36–39 | Orquestación Prefect |
| 40–45 | Dashboard y validación |
| 46–47 | Equivalencia semántica |

## 4. Optimización y confiabilidad

- Broadcast Join: las dimensiones y catálogos pequeños se difunden para evitar redistribuir innecesariamente la tabla de hechos. Las dimensiones Gold ocupan entre 0,0012 y 0,0064 MiB en Parquet.
- Particionamiento: Colab inicia con cuatro particiones (dos por núcleo observado) mientras Databricks conserva `auto`. Bronze y Silver se particionan por `PERIODO_ORIGEN` y la vista por `PERIODO` para facilitar filtros mensuales. 
- Formato Parquet con Snappy, proyección de columnas y persistencia selectiva de DataFrames reutilizados, con liberación explícita. 
- Modularidad, try-except, reintentos de adquisición, logs de Prefect, cuarentena, reconciliación y manifiestos de persistencia. La publicación utiliza staging, inventario de archivos, SHA-256 físico, lectura verificada y recuperación ante excepciones ordinarias. No se garantiza atomicidad transaccional entre tablas ni recuperación de cualquier interrupción de infraestructura. `refreshByPath` solo se utiliza en Colab puesto que Databricks realiza nuevas lecturas verificadas.

## 5. Evaluación experimental (Colab V2)

Se realizaron calentamientos, repeticiones y verificaciones de equivalencia. Las medianas corresponden a operaciones concretas, no al pipeline completo.

| Experimento | Base / alternativa | Resultado optimizado |
|---|---|---|
| Consolidación (5 repeticiones por motor) | PySpark 14,8300 s | Pandas 1,2813 s; 11,57×; reducción 91,36 % |
| Joins (5 por estrategia) | SortMergeJoin 2,7251 s | BroadcastHashJoin 0,9667 s; 2,82×; reducción 64,52 % |
| Pruning (3 por estrategia) | 0,1953 s | 0,1564 s; reducción 19,89 % |

Pandas resulta más rápido para este volumen y operación más no se extrapola a datos mayores. El plan de joins pasa de tres SortMergeJoin a tres BroadcastHashJoin y de siete a cuatro Exchange. Evidencias: [motores](Evidence/Colab/celda_28_tabla_02.csv), [joins](Evidence/Colab/celda_31_tabla_02.csv), [plan físico](Evidence/Colab/celda_31_tabla_04.csv).

| Particiones shuffle | Mediana (s) | Promedio (s) |
|---:|---:|---:|
| 1 | 4,4799 | 4,5684 |
| 2 | 4,1373 | 4,6659 |
| 4 | 4,2380 | 4,4541 |
| 8 | 4,7498 | 4,7660 |

Dos particiones obtienen la menor mediana; cuatro, el menor promedio, menor dispersión que dos y la regla inicial de la guía. [Detalle](Evidence/Colab/celda_35_tabla_01.csv).

| Meses | Filas Silver | Incidentes | Mediana (s) |
|---:|---:|---:|---:|
| 6 | 66.028 | 60.438 | 1,3518 |
| 12 | 129.193 | 118.409 | 2,2936 |
| 18 | 187.881 | 172.739 | 3,2702 |
| 24 | 243.059 | 223.978 | 4,2380 |

El volumen crece 3,6812× y el tiempo 3,1350× entre extremos; crecimiento sublineal observado, no una garantía para volúmenes mayores. En pruning, ambas estrategias recuperan 8.740 incidentes; los archivos elegibles pasan de 2 a 1 y de 3,6901 a 0,1557 MiB (95,78 % menos tamaño elegible, no bytes realmente leídos). [Escalabilidad](Evidence/Colab/celda_35_tabla_02.csv) · [Pruning](Evidence/Colab/celda_35_tabla_03.csv).

## 6. Validación multiplataforma

- Raw: 24/24 nombres, tamaños y SHA-256 coincidentes (26.971.471 bytes). [Inventario original comparado](Evidence/equivalencia_raw.csv).
- Código: 47 celdas idénticas entre candidato y dos exportaciones ejecutadas. [Método y firma](Evidence/control_fuente.json). SHA-256 canónico: `3134f7907be00c5820080ba109986e1035309f92b202380e5a81d62bcba6015f`.
- Tablas: 8/8 firmas SHA-256 semánticas coincidentes. Se ordenan columnas, serializan valores y nulos, calculan hashes de filas y ordenan estos hashes conservando multiplicidad; se incorpora el esquema y se excluye `FECHA_INGESTA`. [Comparación](Evidence/equivalencia_semantica.csv).
- Pipeline: 20/20 controles aprobados en ambas plataformas; tres ejecuciones de Databricks, incluida republicación sobre el mismo destino. No se observaron errores de memoria. [Tiempos por etapa](Evidence/ejecuciones_pipeline.csv).

| Ejecución | Total flow (s) | Controles |
|---|---:|---:|
| Colab V2 | 176,4686 | 20/20 |
| Databricks E1 | 435,0249 | 20/20 |
| Databricks E2 (nuevo UUID) | 419,5293 | 20/20 |
| Databricks E3 (mismo destino E2) | 421,7709 | 20/20 |


### Evidencia de Databricks (PoC)

![Pipeline inicial de Databricks: 24 meses y 20 controles](Evidence/Databricks/01_pipeline_inicial.png)

![Controles aprobados al republicar en Databricks](Evidence/Databricks/07_controles_republicacion.png)

### Evidencia de Colab

![Pipeline exitoso en Colab](Evidence/Colab/colab_pipeline.png)

[Registro Prefect](Evidence/Colab/colab_prefect_log.txt) · [Controles Colab](Evidence/Colab/celda_39_tabla_03.csv) · [Controles Databricks](Evidence/Databricks/celda_39_tabla_03.csv).

## 7. Dashboard ejecutivo y hallazgos

La vista Gold alimenta siete visualizaciones y seis KPI. Filtros por fechas, localidad y tipos de emergencia. En ambos entornos: cinco escenarios aprobados, 35 validaciones numéricas de gráficos, 30 tarjetas generadas, diferencias de registros igual a cero e interacción manual confirmada. El HTML exportado por la celda 45 conserva gráficos interactivos de la vista general, pero no los filtros IPyWidgets del notebook.

![Filtros e indicadores del dashboard Colab](Evidence/Colab/colab_dashboard.png)

- 223.978 incidentes, promedio de 306,8 por día.
- Noviembre 2024–octubre 2025: 118.403; noviembre 2025–octubre 2026: 105.575; reducción observada de 10,83 %.
- Entre 07:00 y 16:59 se registra el 59,05 % de los incidentes; 10:00–10:59 es la hora pico (22,23 al día), frente a 5,09 a las 05:00–05:59.
- Kennedy, Engativá, Suba, Bosa y Ciudad Bolívar concentran 49,80 %; los seis tipos principales, 71,50 %. Heridos accidentales representa 23,28 %.

**Recomendación:** evaluar una planificación operativa diferenciada por franja horaria, localidad y tipo de emergencia. Además, contrastar con capacidad instalada y tiempos de respuesta antes de redistribuir recursos. Los datos son descriptivos, las frecuencias no son tasas poblacionales y el primer desplazamiento no equivale al momento de recepción de la llamada. 


## 8. Entregables académicos

- [Informe técnico (PDF) — Google Drive](https://drive.google.com/file/d/1hvgNIUNKbh-el-g5SZBeOS5rB9JgNkWD/view?usp=drive_link)
- [Presentación — Google Slides](https://docs.google.com/presentation/d/115oA3u62WDYuPNTcDsSK8JnWegl7I6O2/edit?usp=sharing&ouid=115316459611523017591&rtpof=true&sd=true)
- [Video de sustentación — Google Drive](https://drive.google.com/file/d/1Qwcsvg1V-mu4F1PB6z25VwHr4miCc9pO/view?usp=drive_link)
