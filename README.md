# ETL de riesgo de crédito con PySpark

> **Resultado verificado:** sobre la cartera real de LendingClub (10,000 préstamos), EAD **$144,768,200** y pérdida esperada **$13,646,385.34** — las mismas cifras en Spark y en pandas, dos motores independientes. 46 pruebas en verde.

Un pipeline ETL chico y honesto: lee una cartera de créditos, revisa
que los datos tengan sentido, calcula las métricas de riesgo que un
analista miraría cada mañana y las deja guardadas en Parquet y en CSV.
Corre en modo local, sin clúster, y trae una implementación gemela en
pandas para que los números se puedan verificar por dos caminos
distintos.

## El problema que resuelve

Una cartera de crédito es, en el fondo, un sistema de muchas partes:
cada crédito tiene una exposición (EAD), una probabilidad de impago
(PD) y una pérdida dado el impago (LGD). Lo que importa no es ningún
crédito aislado, sino los promedios pesados del conjunto: cuánto dinero
hay expuesto en total, cuánta pérdida se espera en promedio y dónde se
concentra el riesgo. Eso es lo que calcula este ETL, todas las mañanas
si se programa, sin intervención manual.

## Datos

`data/lendingclub_sample.csv` es una muestra de **10,000 préstamos
reales de LendingClub** (Estados Unidos, préstamos personales sin
garantía, originados entre 2007-07 y 2018-03). Es la misma cartera
real que usan los demás proyectos de crédito de este portafolio, así
que las cifras de aquí son comparables con las de los otros repos.
No es una cartera inventada: cada préstamo existió, cada impago
ocurrió y cada recuperación se cobró de verdad.

### Procedencia

- **Fuente:** Hugging Face, dataset `zyplai/stabilization-uplift`,
  archivo `lending_club/train.parquet` (subconjunto documentado de
  los datos originales de LendingClub).
- **URL:** https://huggingface.co/datasets/zyplai/stabilization-uplift/resolve/main/lending_club/train.parquet
- **Descargado:** 4 de diciembre de 2026. **Tamaño:** 7,116,352 bytes.
  **SHA-256:** `5780cb1819e822325946db81ad2280e6bbab92c1c0412e9ac4d5f234d4eb69ab`.
- **Archivo completo:** 50,000 préstamos × 112 columnas. El archivo
  canónico completo de LendingClub (2007–2018Q4, ~1.35M préstamos,
  1.67 GB) no se descargó: el split train de 50,000 ya es cartera
  real suficiente para este ETL y cabe en el repo.
- **Regeneración:** `scripts/prepare_lendingclub_sample.py` reproduce
  la muestra desde el parquet y verifica el SHA-256 antes de hacer
  nada. Si el archivo cambió, el script se niega.

### La muestra: criterio, filas y semilla

Muestra aleatoria **estratificada por `loan_status`**, n = 10,000,
**semilla 42**, reparto proporcional por resto mayor. Se estratifica
por estatus para que la tasa de impago de la muestra reproduzca la
del archivo completo (19.41%): un sorteo simple podría salir con más
o menos impagos por azar y la PD dejaría de ser la medida. El reparto
resultante: Fully Paid 7,849; Charged Off 1,936; Late (31-120 days)
129; In Grace Period 44; Late (16-30 days) 23; "Does not meet the
credit policy, Status:Fully Paid" 15; "...Status:Charged Off" 4. Los
2 préstamos con estatus "Default" no entran: su cuota proporcional
es 0.4 préstamos y el resto mayor no les alcanza.

### De LendingClub al esquema del ETL

Un préstamo personal no trae su PD ni su LGD escritas en ninguna
columna: trae el desenlace (`loan_status`) y lo que se recuperó
(`recoveries`). La PD y la LGD se **calibran con lo que de verdad
pasó, grado por grado, sobre el archivo completo de 50,000**
(la misma idea que medir la tasa de fallos de cada clase de muestra
antes de aplicarla a cada ejemplar):

| Columna     | Qué es                                                     |
|-------------|------------------------------------------------------------|
| id_credito  | `LC-` + posición del préstamo en el archivo original (6 dígitos) |
| segmento    | grado de LendingClub (A–G)                                 |
| ead         | `funded_amnt`: lo financiado, en dólares                   |
| pd          | tasa de impago observada del grado (ver tabla)             |
| lgd         | pérdida realizada del grado: Σ max(funded − total_pymnt, 0) / Σ funded sobre sus impagados |
| estatus     | vigente o vencido (ver abajo)                              |

- **Impago (default)** = `loan_status` contiene "Charged Off" o es
  "Default": 9,703 de 50,000 (19.41%).
- **PD por grado** = impagos del grado / préstamos del grado.
- **LGD por grado (primaria)** = pérdida realizada sobre lo
  financiado, medida en los impagados del grado:
  Σ max(`funded_amnt` − `total_pymnt`, 0) / Σ `funded_amnt`. De cada
  dólar financiado a un préstamo que acabó impagando, cuánto no se
  recuperó nunca. Lo pagado (`total_pymnt`) ya incluye las
  recuperaciones post-castigo, y el suelo en cero por préstamo
  impide que un préstamo que pagó más de lo financiado (por los
  intereses) genere una "pérdida negativa". El denominador es lo
  financiado de los impagados del grado: en este archivo la columna
  `out_prncp` vale cero para 9,701 de los 9,703 impagados
  (LendingClub lo pone a cero al castigar el préstamo), así que esa
  columna no mide el principal vivo al impago y la fórmula literal
  con ella daría una LGD sin sentido (negativa). Esta es la misma
  definición que usa el proyecto hermano
  `credit-risk-portfolio-analytics` a nivel de segmento (PRIME
  45.19%, NEAR_PRIME 46.63%, SUBPRIME 46.39%; EL $67.6M sobre los
  50,000): la columna cuadra porque el denominador es el mismo.
  (A nivel de grado el EL de los 50,000 es $67,720,632.86; la
  diferencia con sus $67,645,508.69 es solo el nivel de agregación:
  7 grados en vez de 3 segmentos.)
- **LGD secundaria** = 1 − `recoveries` / `funded_amnt` sobre los
  impagados del grado (~91–94%). Es la que usó el tablero para su
  EL ~$135M: mide solo lo recuperado tras el castigo contra todo lo
  financiado, ignorando lo que el préstamo ya había pagado antes de
  impagar. Por eso da una LGD mucho mayor y un EL mucho mayor. Se
  reporta solo como referencia, no es la LGD de este repo.
- **Estatus "vencido"** = el préstamo está en mora (Late 16-30,
  Late 31-120, In Grace Period) o castigado (Charged Off, Default);
  "vigente" si se pagó. La morosidad del ETL es, por tanto, la
  exposición en mora o castigada sobre la exposición total.

| Grado | Préstamos | Impagos | PD | LGD (realizada) | LGD sec. (rec./funded) |
|-------|----------:|--------:|----:|----:|----:|
| A | 8,679 | 522 | 6.01% | 43.95% | 94.37% |
| B | 14,483 | 1,857 | 12.82% | 45.55% | 93.07% |
| C | 14,209 | 3,113 | 21.91% | 46.71% | 92.19% |
| D | 7,489 | 2,208 | 29.48% | 46.53% | 91.91% |
| E | 3,626 | 1,350 | 37.23% | 45.42% | 91.23% |
| F | 1,166 | 500 | 42.88% | 48.74% | 90.64% |
| G | 348 | 153 | 43.97% | 46.79% | 91.46% |

La LGD realizada apenas varía por grado (44–49%): una vez que un
préstamo de LendingClub impaga, el resultado de la recuperación es
parecido sea cual sea el grado — el riesgo vive en la PD, no en la
LGD. La pérdida realizada total sobre los impagados de los 50,000
es $69,132,969.80, contra un EL del modelo de $67.6M: el modelo se
queda 2.2% por debajo de lo que de verdad se perdió.

### Las cifras (verificadas por dos motores)

| Métrica | Valor |
|---------|------:|
| Créditos | 10,000 |
| EAD total | $144,768,200 |
| Pérdida esperada (EAD × PD × LGD) | $13,646,385.34 |
| PD ponderada por exposición | 20.38% |
| Cartera vencida (mora + castigo) | $33,260,900 |
| Morosidad | 22.98% |
| Tasa de impago observada en la muestra | 19.40% (1,940 de 10,000) |

Spark y pandas dan lo mismo al centavo (los tests lo comprueban):
si no coinciden, algo está mal en el ETL.

### Limitación honesta

Son préstamos personales **sin garantía**: no hay LTV ni colateral
hipotecario, y la PD y la LGD son **por grado, no por préstamo** —
dos préstamos del mismo grado llevan la misma PD aunque sus FICO y
sus DTI difieran. Eso es una calibración de cartera, no un score
individual: para un modelo de PD por préstamo está el proyecto
hermano `credit-risk-scoring-engine`. La muestra es un split train
de 50,000 sobre el universo LendingClub 2007–2018, no el universo
entero.

## Arquitectura por capas (Bronce → Plata → Oro)

El pipeline está organizado en tres capas, como un yacimiento
estratificado: cada capa es un estado de los datos y solo se llega a
la siguiente pasando por la anterior. La regla es simple — una capa
no lee nunca de una capa superior, solo de la inmediata inferior.

```
data/lendingclub_sample.csv
        │  to_bronze: lectura con esquema fijo, sin tocar nada
        ▼
┌─ BRONCE ─────────────────────────────────────────────┐
│ outputs/bronze/cartera_cruda     (Parquet + CSV)     │
│ Los datos tal como llegan. Si una fila viene rota,   │
│ aquí se guarda igual: el Bronce preserva, no juzga.  │
└───────────────────────────┬────────────────────────────┘
                            │  to_silver: validación (la compuerta)
                            │  si falla, se aborta (código 3) y no se
                            │  escribe nada en Plata ni en Oro
                            ▼
┌─ PLATA ──────────────────────────────────────────────┐
│ outputs/silver/cartera_limpia    (Parquet + CSV)     │
│ Limpios y validados: sin nulos, PD/LGD en [0,1],     │
│ EAD > 0, estatus conocidos, sin duplicados. Además    │
│ enriquecidos: perdida_esperada = EAD x PD x LGD y    │
│ buckets de PD.                                        │
└───────────────────────────┬────────────────────────────┘
                            │  to_gold: agregaciones
                            ▼
┌─ ORO ────────────────────────────────────────────────┐
│ outputs/gold/resumen_cartera     (una fila: todo)    │
│ outputs/gold/resumen_segmento    (por segmento)      │
│ outputs/gold/resumen_estatus     (vigente / vencido) │
│ outputs/gold/resumen_buckets_pd  (por bucket de PD)  │
│ Listos para el negocio: es lo que leen el tablero,   │
│ el Excel (outputs/portfolio.xlsx) y Access.          │
└──────────────────────────────────────────────────────┘
```

La implementación gemela en pandas (`reference_impl.py`) refleja
las mismas tres capas — `to_bronze`, `to_silver`, `to_gold` — con
las mismas reglas y los mismos archivos de salida, así que los
números de Spark y de pandas se pueden comparar capa por capa.

## Las tres capas del proyecto

Bronce → Plata → Oro es el flujo de los datos; estas tres capas son
la arquitectura del proyecto (y son las que mandan sobre quién puede
llamar a quién):

- **Capa del cliente (presentación)** — `cli.py`, `run_etl.py`,
  `run_etl.sh`, `Makefile`: lo que el usuario corre. No toca el
  almacenamiento directo ni los formatos de salida.
- **Capa de reglas de negocio** — `etl.py`, `reference_impl.py`:
  la validación, el enriquecimiento (pérdida esperada = EAD x PD x
  LGD, buckets de PD) y los agregados Oro. No depende del formato de
  salida: las reglas corren igual sin Excel ni SQLite (hay una prueba
  que lo comprueba con esas librerías bloqueadas).
- **Capa de consultas o análisis** — las agregaciones Oro expresadas
  como consultas Spark SQL / DataFrame, más `excel_export.py`,
  `pivot_table.py` y `access/`: lo de Oro, preguntado y exportado.

Las pruebas de `tests/test_layers.py` verifican que las capas no se
mezclen (análisis estático de imports) además del contrato
Bronce → Plata → Oro.

La pérdida esperada es el valor esperado de la pérdida, en el sentido
literal de la probabilidad: si el crédito impaga (probabilidad PD), se
pierde la fracción LGD de lo expuesto (EAD). Y la PD ponderada no es el
promedio de las PD: cada crédito pesa lo que pesa su exposición, como
un centro de masa.

## Cómo correrlo

Requisitos: Python 3.10+, Java 11 o 17 (Spark lo necesita) y las
dependencias de `requirements.txt`.

```bash
make venv            # crea .venv e instala dependencias
make test            # corre todas las pruebas
./run_etl.sh         # corre el ETL con Spark (usa spark-submit si existe)
make run-reference   # lo mismo, pero con pandas (sin Java)
```

Otras formas, todas equivalentes:

```bash
python -m spark_credit_risk_etl.cli --input data/lendingclub_sample.csv
spark-submit run_etl.py --input data/lendingclub_sample.csv --master local[2]
python -m spark_credit_risk_etl.cli --input data/otra.csv --output-dir outputs/ene --reference
```

Códigos de salida: 0 = bien, 2 = argumentos mal, 3 = la cartera no
pasó la validación, 1 = cualquier otro error. El `run_etl.sh` guarda
un log por corrida en `logs/` y devuelve el mismo código que el ETL.

## Espejo opcional en Azure Data Lake Storage Gen2

El ETL escribe las salidas en disco; con `--upload-adls` además las
sube a un lago de Azure, con los mismos nombres de blob que usa el
proyecto hermano `azure-data-lake-credit-risk` (`bronze/`,
`silver/`, `gold/`). Es un espejo, no una segunda implementación:
Spark sigue siendo el protagonista y el lago local sigue siendo el
comportamiento por defecto. Solo se suben los CSV de zona (los
Parquet, el Excel y el Access no van al lago).

```bash
export AZURE_STORAGE_CONNECTION_STRING='DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;EndpointSuffix=core.windows.net'
# ... o, en vez de la cadena: AZURE_STORAGE_ACCOUNT + AZURE_STORAGE_KEY
python -m spark_credit_risk_etl.cli --reference --upload-adls
python -m spark_credit_risk_etl.cli --upload-adls   # igual, con Spark
```

Si la subida falla, el ETL ya terminó y las salidas locales ya
existen: el programa lo dice y sale con código 1. La cadena de
conexión y la clave son secretos: van en variables de entorno, nunca
en el código ni en Git. El módulo está en
`spark_credit_risk_etl/adls.py` (capa Cliente) y se prueba contra un
falso en memoria en `tests/test_adls.py`; `azure-storage-blob` solo
se necesita para este flag y está marcado como opcional en
`requirements.txt`.

## Excel con tablas dinámicas y Access

El ETL deja Parquet y CSV, que son para máquinas y para mirar. Para
el analista que trabaja en Excel o en Access hay dos exportaciones
más, con las mismas cifras (EAD $144,768,200, pérdida esperada
$13,646,385.34):

- **Excel** (`outputs/portfolio.xlsx`, se genera con `make excel`):
  las hojas "Cartera" (los 10,000 créditos con su bucket de PD),
  "Por segmento", "Por estatus" y "Buckets PD", más tres tablas
  dinámicas NATIVAS sobre la cartera — por segmento, por estatus y
  por bucket de PD — que Excel y LibreOffice dibujan con los valores
  correctos sin tener que recalcular nada a mano. El código está en
  `spark_credit_risk_etl/excel_export.py` y el motor de las tablas
  en `spark_credit_risk_etl/pivot_table.py` (copia verbatim de la
  receta probada en `../_recipes/`). Si no hay salidas del ETL, el
  programa lo dice y sale con código 2: primero `make run`.
- **Access** (`access/spark-credit-risk-etl.accdb`, se genera con
  `make access` o `./access/build_access.sh`): una base REAL de
  Microsoft Access (formato ACE14, construida con Jackcess en Java)
  con las tablas `cartera` (24 filas), `por_segmento` (4),
  `por_estatus` (2) y `buckets_pd` (4). El detalle, incluido por qué
  el `.accdb` binario no puede subir por el push por lotes de GitHub
  (eso va por la web, desde el celular) y qué archivos sí van por
  texto, está en `access/README.md`.

## La implementación gemela (pandas)

` spark_credit_risk_etl/reference_impl.py` hace exactamente lo mismo
con pandas, sin JVM. Existe por dos motivos: corre en máquinas sin
Java, y — más importante — los tests comparan los números de Spark
contra los de pandas. Si dos motores distintos dan lo mismo, el
cálculo es el que es y no un accidente de una librería.

## Automatización (Linux)

En `automation/` hay dos formas de programar el ETL diario, con el
mismo comando:

- **cron** (`cron.example`): `0 6 * * 1-5 .../run_etl.sh`, de lunes a
  viernes a las 06:00. Se instala con `crontab -e`.
- **systemd timer** (`spark-credit-risk-etl.service` +
  `spark-credit-risk-etl.timer`): lo mismo, con `Persistent=true`
  (si la máquina estaba apagada a las 06:00, corre al encenderse).
  La sintaxis de ambos archivos se verificó con
  `systemd-analyze verify`.

## Una limitación honesta de esta máquina

En la VM donde se desarrolló esto, el puente Python↔JVM de PySpark
(el que usan `createDataFrame` y `toPandas`) se cae: el demonio de
Python acepta la conexión y la cierra de inmediato
(`SocketException: Connection reset / Broken pipe`). El Spark del lado
de la JVM funciona bien — lo probé con `spark.range` y con el ETL
completo — así que el pipeline está diseñado para no necesitar ese
puente: lee CSV, transforma con SQL y escribe Parquet, todo del lado
de la JVM, y los resultados vuelven a Python con `collect()`. En una
máquina normal ese puente funciona; aquí simplemente no hace falta.

## Pruebas

```bash
make test             # 46 pruebas: 9 de Spark + 6 de la referencia
                      # + 5 de la exportación a Excel + 3 de Access
                      # + 8 de Bronce/Plata/Oro + 3 de las tres capas
                      # + 8 del espejo ADLS + 4 de la muestra de LendingClub
make test-reference   # solo pandas, sin Java ni Spark
```

Las pruebas verifican que la muestra se lea (10,000 créditos), que la
validación atrape PD fuera de rango e ids duplicados, que las cifras
sean exactas (EAD $144,768,200, pérdida esperada $13,646,385.34,
morosidad 22.98%), que los segmentos sumen al total y que Spark y pandas den
lo mismo. También que `run_etl` aborte con datos rotos en vez de
inventar números, y que cada capa cumpla su contrato: el Bronce
preserva lo crudo sin juzgarlo, la Plata no deja pasar filas
inválidas y el Oro reproduce las cifras conocidas.

## Qué demuestra este proyecto

- **Arquitectura por capas (Bronce → Plata → Oro)**: lo crudo se
  preserva, lo limpio se valida y lo agregado está listo para el
  negocio; cada capa solo lee de la inmediata inferior.
- **PySpark (SQL/DataFrame API)**: lectura con esquema explícito,
  validación, agregaciones y escritura en Parquet/CSV.
- **SQL**: las métricas son agregaciones (sumas ponderadas, `groupBy`)
  que en un motor SQL se escribirían igual.
- **Linux**: orquestación en bash (`run_etl.sh`: argumentos, preflight,
  logging, códigos de salida), Makefile y automatización con cron y
  systemd timer.

## Limitaciones

- Es un ETL por lotes sobre un CSV de 10,000 préstamos reales, no
  un pipeline en streaming ni un clúster.
- No hay modelo de PD ni de LGD por préstamo: las probabilidades son
  la tasa observada de cada grado, calibrada sobre el archivo
  completo de LendingClub. Calcular una PD individual sería otro
  proyecto (ver `credit-risk-scoring-engine`).
- La LGD es realizada (financiado menos pagado) sobre los impagados:
  mezcla recuperaciones, comisiones y calendario, y no está
  descontada a valor presente.
- El ETL no inventa datos: si la cartera no pasa la validación,
  aborta.

## Autor

Wembley Emmanuel Ibarra Tepato — noviembre 2026.

## Licencia

MIT.

---

## Contacto

¿Tienes una cartera de crédito y necesitas medir su riesgo? Ofrezco diagnóstico de riesgo de crédito y tableros Power BI para cajas populares, SOFOMs y fintechs: wembleibarra@gmail.com · [LinkedIn](https://www.linkedin.com/in/wembley-ibarra) · [github.com/Wembley003](https://github.com/Wembley003)
