# Especificación — Fase 1A: ingesta batch de Binance Public Data USDⓈ-M

**Estado:** propuesta documental; no autoriza ejecución ni ingesta.  
**Fecha de diseño:** 2026-12-18 UTC.  
**Fuente:** exclusivamente `https://data.binance.vision`.  
**Universo de esta fase:** `BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `XRPUSDT`.  
**Alcance:** definir la ingesta histórica batch de precios de contrato, mark, index, premium, métricas y funding. No incluye señales, backtest, scanner, ejecución ni endpoints REST privados.

> Esta especificación reemplaza para la ingesta el universo de muestra del inventario: DAMDUSDT y LITUSDT no forman parte de Fase 1A. XRPUSDT sí. El inventario previo solo verificó seis muestras de checksum y dejó 68/70 extremos sin resolver; por tanto, no acredita todavía cobertura histórica completa de los cuatro símbolos ni de todas las series.

## 1. Principios, alcance y precedencia

1. Solo GET públicos sobre el host exacto `data.binance.vision`; sin credenciales, API keys, endpoints de cuenta, proxies, VPN, hostname regional S3 ni mecanismos para sortear restricciones.
2. No se usan listados de directorio ni navegador. Las rutas de objetos se construyen con los patrones documentados en el README y helpers oficiales de `binance/binance-public-data`.
3. Antes de descargar un ZIP, obtener su `.CHECKSUM`; verificar SHA-256 del ZIP completo antes de extraer o procesar.
4. Los datos crudos son inmutables durante el procesamiento. Cada transformación debe poder reconstruirse desde ZIPs verificados y parámetros versionados.
5. Un 404 se registra como ausencia observada para ese objeto/fecha, no como cero ni como prueba automática de que el mercado no existía. Errores de red, 403, 429, 5xx, redirecciones rechazadas y timeouts no son ausencias.
6. No se inventan filas ni se hace forward-fill a través de huecos. Los desfases de publicación se separan de los huecos confirmados.
7. La Fase 1A no determina el universo completo de contratos. El universo de altcoins y la identidad histórica de contratos deslistados se resolverán en Fase B mediante un colector en una ubicación permitida, si el operador lo aprueba expresamente.
8. No cambiar la ingesta Spot ni reutilizar su manifiesto/data gate: USDⓈ-M tiene su propio manifiesto, estados, checks y reporte.

## 2. Matriz de datasets y rutas de archivo

### 2.1 Familias incluidas

| Dataset lógico | Periodicidad histórica | Intervalos | Ruta base del archivo | Uso |
|---|---|---|---|---|
| Klines de contrato | Mensual para meses completos; diario para el mes UTC en curso | **1h descargado**; 4h/1d derivados | `data/futures/um/{monthly\\|daily}/klines/{SYMBOL}/1h/{SYMBOL}-1h-{YYYY-MM[ -DD]}.zip` | OHLCV de contratos; 4h/1d derivados |
| Mark price klines | Mensual para meses completos; diario para mes en curso | **1h descargado**; 4h/1d derivados | `.../{monthly\\|daily}/markPriceKlines/{SYMBOL}/1h/...` | OHLCV mark; 4h/1d derivados |
| Index price klines | Mensual para meses completos; diario para mes en curso | **1h descargado**; 4h/1d derivados | `.../{monthly\\|daily}/indexPriceKlines/{SYMBOL}/1h/...` | OHLCV index; 4h/1d derivados |
| Premium index klines | Mensual para meses completos; diario para mes en curso | **1h descargado**; 4h/1d derivados | `.../{monthly\\|daily}/premiumIndexKlines/{SYMBOL}/1h/...` | OHLCV premium; 4h/1d derivados |
| Metrics | Diario, incluido el mes en curso | Snapshot observado de 5 minutos | `data/futures/um/daily/metrics/{SYMBOL}/{SYMBOL}-metrics-{YYYY-MM-DD}.zip` | OI, ratios y taker ratios disponibles en el CSV |
| Funding rate | Mensual para meses completos; confirmar disponibilidad por sidecar | Evento de funding | `data/futures/um/monthly/fundingRate/{SYMBOL}/{SYMBOL}-fundingRate-{YYYY-MM}.zip` | Tasa y timestamp de funding |

Los nombres anteriores son plantillas; el constructor de rutas debe probarse contra el README/helper vigente antes de implementarse. Para los datasets de precio, las carpetas diarias/mensuales y el segmento de intervalo son parte de la clave. Para metrics y funding se conserva exactamente la convención de nombre indicada por la muestra/inventario.

**Política de selección de archivos:**
- Meses UTC completamente cerrados: preferir un ZIP mensual por símbolo/dataset/intervalo si el sidecar existe.
- Mes UTC en curso: usar ZIPs diarios para no volver a descargar/reprocesar el mes completo en cada actualización.
- Metrics: usar siempre ZIP diario; no se presupone una variante mensual.
- Funding: usar ZIP mensual mientras exista y su checksum sea verificable. No asumir una variante diaria.
- Si un ZIP mensual de precios no existe (404 confirmado fuera del margen de publicación), registrar el objeto ausente. Una eventual sustitución por ZIPs diarios históricos requiere un plan explícito de fallback y debe reflejarse en el manifiesto; no cambiar silenciosamente de granularidad.
- Para el mes en curso, el día UTC actual no se considera faltante: todavía está abierto. El último día elegible depende del margen de publicación descrito en §4.3.

### 2.2 Estimación de peticiones para el backfill

El inventario dejó 68/70 extremos sin resolver. No hay fechas iniciales/finales exactas para todas las familias. El cálculo es un **presupuesto de planificación**, no una declaración de cobertura ni garantía de que cada objeto exista.

**Precios y funding (supuesto de calendario):**
- 83 meses completos: enero de 2020 a noviembre de 2026.
- 17 días cerrados del mes en curso: 1–17 de diciembre de 2026.
- Se supone, solo para dimensionar, que las cuatro familias de precio y funding están disponibles para los cuatro símbolos durante esa ventana. El inventario no demostró esa continuidad ni todos esos límites.

**Metrics: fechas de inicio parciales informadas por el inventario**, hasta 2026-12-17 inclusive:
- BTCUSDT: inicio posible entre 2020-06-07 y 2020-11-13: 2.385–2.226 días calendario.
- ETHUSDT y SOLUSDT: inicio posible entre 2021-09-27 y 2022-08-11: 1.908–1.590 días por símbolo.
- XRPUSDT: sin fecha/dato de inicio observado; se cuentan **cero ZIPs confirmados** en la estimación base, no como afirmación de inexistencia histórica. Debe volver a explorarse.

| Grupo | Cálculo | ZIPs estimados |
|---|---:|---:|
| Klines + mark + index + premium 1h, mensual | 4 símbolos × 4 familias × 83 meses | 1.328 |
| Las mismas cuatro familias 1h, diario en diciembre | 4 × 4 × 17 días | 272 |
| Metrics BTC, diario | 2.226–2.385 días | 2.226–2.385 |
| Metrics ETH + SOL, diario | 2 símbolos × 1.590–1.908 días | 3.180–3.816 |
| Metrics XRP, diario | Sin fecha observada; excluido hasta nuevas probes | 0 confirmados |
| Funding, mensual | 4 símbolos × 83 meses | 332 |
| Muestras directas de validación 4h/1d | 4 símbolos × 4 familias × 2 intervalos × 1 mes | 32 |
| **Total de ZIPs** | | **7.370–8.165** |

Cada objeto requiere un GET del sidecar `.CHECKSUM` y otro GET del ZIP. El escenario base queda en **14.740–16.330 peticiones HTTP**, incluidas las 32 muestras 4h/1d. No incluye probes extra de límites 1h, continuidad, reintentos, mensualidades ausentes ni nuevas fechas descubiertas para XRP metrics. Cada salto de redirección también cuenta.

**Cautelas:**
- Los rangos metrics son ventanas posibles del inventario parcial, no límites cerrados. El cálculo supone un archivo diario por fecha, todavía por verificar.
- Los 332 ZIPs funding y los 1.600 ZIPs de precio son supuestos; 6/6 checksums de muestra no prueban todos los meses ni símbolos.
- Recalcular el plan con límites reales antes de iniciar el backfill. Los 404 se conservan como ausencias observadas.

Fórmula:
`N_objetos = 4 × 4 × (M_precio_1h + D_precio_1h) + D_metrics_BTC + D_metrics_ETH + D_metrics_SOL + D_metrics_XRP + 4 × M_funding + N_muestras_4h_1d`
donde `M_precio_1h=83`, `D_precio_1h=17`, `D_metrics_XRP=0` solo para el dato observado (no cobertura demostrada), `M_funding=83` supuesto y `N_muestras_4h_1d=32`. Peticiones base = `2 × N_objetos`. Sumar probes, redirecciones y reintentos.

### 2.3 Reparto en ejecuciones

Los límites del inventario (400 solicitudes y 10 minutos) eran topes conservadores para una inspección exploratoria, no una cuota ni un límite publicado por Binance. Para la ingesta se propone ampliar **solo el presupuesto acumulado y el deadline por ejecución**, manteniendo la misma cadencia hacia Binance:
- Máximo propuesto: **4.500 peticiones HTTP por ejecución**, incluidos los saltos de redirección.
- Deadline por ejecución: **90 minutos**. Ventana operativa esperada: 60–75 minutos de solicitudes, dejando hasta 15 minutos para transferencias, validación, checkpoint y push.
- Pausa mínima entre inicios de solicitudes: **1 segundo**, secuencial, sin concurrencia HTTP. Timeout individual: 10 segundos. ZIP máximo: 20 MiB. Host, HTTPS, User-Agent y política de redirecciones no cambian.
- A 1 petición/segundo, 3.600 peticiones consumen unos 60 minutos y 4.500 unas 75. Si transferencias o procesamiento se alargan, el job se detiene antes y guarda checkpoint.
- El presupuesto base de 14.740–16.330 peticiones requiere aproximadamente **4 ejecuciones** al techo de 4.500, antes de probes extra, 404, redirecciones y reintentos.

Esto no aumenta la carga instantánea ni la tasa de solicitudes a Binance: se conserva una petición secuencial cada segundo, sin paralelismo ni ráfagas. Se alarga el tiempo durante el cual se mantiene esa misma cadencia y se eleva el contador local por ejecución; el tope 400/10 min era una restricción del inventario, no una protección de tasa impuesta por Binance. Ante 429, 5xx sostenido, timeout o instrucción del host, frenar y revisar; nunca acelerar.

- Reanudar desde el checkpoint persistido y omitir solo objetos con sidecar y ZIP verificados, CSV validado y SHA-256 registrado.
- Orden recomendado: búsqueda de límites 1h; backfill 1h por símbolo/familia; muestras 4h/1d; metrics; funding.
- Los commits/checkpoints se rigen por `6.4; el cursor no avanza antes de completar descarga, checksum y validación.

## 3. Descubrimiento de límites y continuidad

### 3.1 Búsqueda galopante solo sobre 1h

El descubrimiento de inicio/fin se realiza **solo con klines de contrato 1h** para BTCUSDT, ETHUSDT, SOLUSDT y XRPUSDT. No se ejecuta búsqueda de límites independiente para 4h, 1d, mark, index, premium, metrics ni funding. Sus coberturas se registran por separado a partir de los sidecars descargados y de probes puntuales.

Procedimiento por símbolo:
1. Elegir un archivo ancla mensual 1h cuyo sidecar §.CHECKSUM§ responda 200; si el ancla cae en el mes en curso, usar el archivo diario 1h.
2. Buscar hacia atrás con saltos exponenciales de períodos de archivo (1, 2, 4, 8, 16… meses), hasta un 404 fuera del margen de publicación o el límite histórico de búsqueda. Buscar hacia delante con la misma progresión hasta el último período publicado, sin clasificar fechas recientes como ausencias antes de su margen.
3. Una vez acotado el intervalo 404/200, hacer búsqueda binaria en el mismo eje de períodos: por mes cuando se consulta monthly y por día solo cuando se consulta daily. El inicio/fin informado debe declarar la granularidad del límite.
4. Descargar/validar el ZIP mensual 1h de los períodos frontera y comprobar el primer/último §open_time§ real de las filas. Solo refinar a fecha diaria si existe sidecar daily para esa fecha; no asumir archivos daily históricos ni presentar precisión diaria a partir de un ZIP mensual.
5. Registrar todas las probes, status, período, URL, tiempo y estado PRESENT, ABSENT_CONFIRMED o PENDING_PUBLICATION. Las búsquedas de límites no descargan 4h/1d ni ninguna otra familia.



La búsqueda galopante reduce probes en rangos largos, pero la hipótesis de frontera monotónica no demuestra que no haya archivos aislados anteriores o posteriores. Las probes de continuidad y los huecos internos siguen siendo necesarios. Si aparecen datos antes del supuesto inicio o después del supuesto fin, reabrir el límite y recalcularlo.

### 3.2 Cobertura de las otras familias

Para cada serie distinta de klines 1h:
- registrar la primera y última fecha realmente descargada/verificada, sin heredar automáticamente los límites de 1h;
- guardar 404, error HTTP, ausencia de sidecar y fecha no consultada como estados distintos;
- comprobar continuidad con probes deterministas (primer/último objeto, fechas intermedias espaciadas y fechas alrededor de cambios de mes/año);
- no interpretar unas pocas probes como prueba de continuidad completa. El data gate se basa en el inventario de objetos efectivamente descargados y en el calendario esperado.

## 4. Descarga, integridad y desfases de publicación

### 4.1 Transporte y límites

- Host permitido exacto: `data.binance.vision`, HTTPS.
- Método: GET solamente. User-Agent estable e identificado como cliente de investigación del repositorio, con versión/contacto del proyecto; no usar un User-Agent de navegador.
- Máximo propuesto de **4.500 solicitudes HTTP por ejecución**, contando cada salto de redirección (el inventario anterior estaba limitado a 400).
- Pausa mínima de 1 segundo entre inicios de solicitudes HTTP; secuencial, sin paralelismo.
- Deadline total propuesto de **5.400 segundos (90 minutos)** por ejecución (el inventario anterior era de 600 segundos); timeout de conexión/lectura por petición: 10 segundos.
- Redirecciones solo HTTPS al host exacto permitido; rechazar cualquier cambio de host, downgrade a HTTP o cadena excesiva.
- Sidecar de checksum: lectura acotada a pocos KB. ZIP: tamaño máximo 20 MiB por objeto mientras ese límite siga vigente. Si un ZIP supera el máximo, registrar `OVERSIZE_BLOCKED`; no elevar el límite automáticamente.
- No usar listados, UI, Playwright, Chromium, librerías externas, S3 regional, proxy ni VPN.
- Escribir primero a un temporal; comprobar tamaño y SHA-256; extraer solo tras verificar; luego mover atómicamente al destino.

### 4.2 Verificación de ZIP y contenido

El sidecar contiene el SHA-256 esperado. Comparar contra el hash del ZIP descargado byte a byte. Estados mínimos: `CHECKSUM_OK`, `CHECKSUM_MISMATCH`, `SIDECAR_MISSING_404`, `ZIP_MISSING_404`, `HTTP_ERROR`, `OVERSIZE_BLOCKED`, `ZIP_INVALID`, `CSV_SCHEMA_UNKNOWN`.

El manifiesto guarda la URL exacta, nombre de objeto, checksum esperado, SHA-256 observado, bytes, timestamps de petición/descarga, status HTTP, versión del parser y hash del archivo agregado resultante. Nunca registrar `CHECKSUM_OK` si no se compararon ambos hashes.

### 4.3 Desfase de publicación

La fecha del nombre del archivo representa un período UTC, no garantiza que el objeto esté disponible inmediatamente al cierre del período:
- Día UTC actual: §OPEN_PERIOD§, no se consulta ni se clasifica como hueco.
- Días recientes dentro de un margen configurable: §PENDING_PUBLICATION§; no cuentan como ausencia confirmada. Margen inicial propuesto: 72 horas desde el cierre UTC del día.
- El README oficial de Binance Public Data indica que los archivos diarios se publican al día siguiente y los mensuales el primer lunes del mes. Por ello, el ZIP mensual de un mes cerrado puede no existir durante varios días al comienzo del mes siguiente. Mantenerlo §PENDING_PUBLICATION§ hasta el primer lunes del mes siguiente más un margen operativo provisional de 24 horas. Este margen no es SLA oficial; verificarlo en varias ejecuciones ([README oficial](https://github.com/binance/binance-public-data)).
- Para el mes nuevo en curso, usar los ZIP diarios publicados; no duplicar períodos cuando aparezca el mensual.
- Tras el margen correspondiente, un 404 puede clasificarse §ABSENT_CONFIRMED§ para ese objeto, manteniendo evidencia y permitiendo reconsulta controlada. No confundir 404 con timeout, 429 o 5xx.
- Cada archivo registra §observed_available_at_utc§; medir así el desfase real de publicación y evitar que el gate marque stale datos por un calendario teórico.

## 5. Normalización y alineación temporal

### 5.1 Encabezados y esquemas

No asumir que todos los CSV traen cabecera. El parser:
1. inspecciona la primera fila y determina si es header mediante nombres reconocidos y anchura esperada;
2. para klines de 12 campos aplica los nombres posicionales documentados por Binance Public Data;
3. para métricas y funding usa encabezados observados cuando existan; si no existen, solo aplica un mapeo posicional después de contrastar anchura y semántica con la muestra y documentación oficial;
4. si la anchura, orden o tipo no coincide, marca `SCHEMA_MISMATCH` y bloquea ese dataset. No inventa nombres de columnas.

Nombres canónicos para klines de 12 campos: `open_time`, `open`, `high`, `low`, `close`, `volume`, `close_time`, `quote_asset_volume`, `number_of_trades`, `taker_buy_base_asset_volume`, `taker_buy_quote_asset_volume`, `ignore`. Conservar el valor original de `ignore` solo en la capa de auditoría si se necesita; no usarlo como feature.

Para metrics, la muestra observada contiene 8 columnas: `create_time`, `symbol`, `sum_open_interest`, `sum_open_interest_value`, `count_toptrader_long_short_ratio`, `sum_toptrader_long_short_ratio`, `count_long_short_ratio`, `sum_taker_long_short_vol_ratio`. Estas columnas son el esquema observado del ZIP de muestra, no garantía contractual para todos los períodos. Conservar nombres y tipos observados; columnas top-trader se mantienen como datos, pero su uso analítico queda fuera del alcance de esta especificación.

Funding mostró 3 columnas en el ZIP inspeccionado. El parser debe registrar el header exacto, orden, tipos y unidades observadas; no fijar nombres por intuición. Antes de habilitar normalización, confirmar el mapeo contra el README/helper o una muestra documentada. Si no se confirma, conservar como columnas posicionales y marcar semántica `UNCONFIRMED`.

### 5.2 Unidades de tiempo

- Normalizar internamente todos los timestamps a UTC.
- En los CSV de klines, los timestamps posicionales de Binance se interpretan como Unix epoch en milisegundos; preservar también el entero original.
- Metrics: `create_time` se convierte según la unidad observada y validada (la muestra debe comprobarse por magnitud y orden temporal); guardar `source_timestamp_unit`. No inferir segundos/milisegundos solo por el nombre.
- Funding: mantener el timestamp exacto del evento en su unidad fuente y normalizarlo a UTC después de validar la unidad.
- Rechazar timestamps fuera de rango, no monotónicos tras ordenar, NaN/inf en campos que deberían ser numéricos y cambios de unidad dentro de un mismo archivo.
- Guardar tanto `event_time_utc` como `event_time_ms` canónico, además del valor/unidad original para auditoría.

### 5.3 Deduplicación de metrics y caso de 576 filas

La muestra `metrics` de 2020-11-13 contiene 576 filas y se observó una fila duplicada al inicio. No eliminar la primera fila ni asumir que 576 es el tamaño correcto del día: 576 es compatible con 48 horas a 5 minutos, y el duplicado observado exige validar el rango temporal real del archivo.

Detección y tratamiento:
- Clave candidata: `(symbol, create_time)`, una vez normalizada la unidad temporal. La clave se valida con el contenido y no se considera suficiente si el proveedor reutiliza timestamps para snapshots distintos.
- Duplicado exacto: misma clave y todos los campos de negocio iguales. Mantener una sola fila y registrar `duplicate_exact_count`, claves afectadas y hash del conjunto antes/después.
- Duplicado conflictivo: misma clave con cualquier valor distinto. No elegir arbitrariamente “primero” o “último”; guardar las filas conflictivas en cuarentena, marcar `CONFLICTING_DUPLICATE` y bloquear la serie hasta resolver la semántica.
- Repetición al comienzo del archivo: comparar primera fila y fila siguiente, pero ejecutar la deduplicación por clave sobre todo el archivo, no solo sobre las dos primeras filas.
- Comprobar número de timestamps únicos, delta entre timestamps, rango [min,max], duplicados exactos/conflictivos, y si las 576 filas cubren 48h o un rango distinto. Comparar contra días adyacentes para detectar ventanas solapadas o una convención de fecha de archivo distinta de la fecha de `create_time`.
- El ZIP/CSV original y su hash se conservan como evidencia; la tabla deduplicada es derivada y no sustituye al crudo.

### 5.4 Agregación de metrics de 5m a 1h/4h/1d

Usar buckets UTC semiabiertos `[bucket_open, bucket_close)`, alineados al reloj UTC. No mezclar muestras que caen en el bucket siguiente.

Para cada columna de metrics:
- `sum_open_interest`, `sum_open_interest_value` y ratios: producir `last` (último snapshot válido dentro del bucket), `mean` y `sample_count`. El valor `last` es el valor canónico de alineación con la vela; mean es diagnóstico, no reemplaza al último snapshot.
- Para `sum_taker_long_short_vol_ratio` y ratios similares, aplicar el mismo esquema last/mean sin reinterpretar ratio como volumen.
- Añadir `first_event_time`, `last_event_time`, `sample_count`, `expected_sample_count` (12 para 1h, 48 para 4h, 288 para 1d) y `coverage_fraction`.
- Un bucket con muestras ausentes conserva el conteo real; no se completa con forward-fill. La última observación puede alinearse a la vela cerrada solo si su timestamp no supera el cierre del bucket y su antigüedad está dentro de la tolerancia fijada. Si no, el campo queda null y el bucket se marca parcial.
- El agregado 1d es la agregación directa de las muestras 5m del día UTC, no el promedio simple de los tres agregados 4h.

### 5.5 Agregación exacta de precios 1h a 4h y 1d

La fuente primaria para klines, mark price, index price y premium index será exclusivamente 1h. Derivar 4h y 1d desde velas 1h usando buckets UTC semiabiertos y alineados a 00:00 UTC:
- Open: primer `open` de la secuencia.
- High: máximo de los `high`; Low: mínimo de los `low`.
- Close: último `close` del bucket.
- Volumen, quote volume, número de trades y volúmenes taker: suma exacta de las velas 1h constituyentes solo cuando el campo exista y su semántica sea aditiva en esa familia. En mark/index/premium, no inventar volúmenes ni contadores si el CSV no los contiene.
- Preservar decimales con aritmética decimal, sin conversión intermedia a float. Los timestamps derivados son el open_time UTC del bucket y el close_time consistente con su intervalo.

Un bucket 4h requiere exactamente cuatro velas 1h consecutivas; un bucket 1d requiere 24. Si falta una hora, el agregado queda ausente/DEGRADED: no fabricar OHLC, no sumar un bucket parcial como si estuviera completo y no hacer forward-fill. El día UTC se calcula directamente de sus 24 velas 1h, no desde seis velas 4h.

**Validación contra archivos originales:** descargar, para cada símbolo y familia, una muestra mensual directa 4h y otra 1d (32 ZIPs si existen todas las combinaciones). Comparar agregados derivados con filas fuente de esos mismos períodos: timestamps y OHLC exactos; campos aditivos exactos después de normalizar tipos/precisión. Cualquier discrepancia se guarda por campo/fecha y bloquea esa combinación hasta aclarar redondeo, semántica o diferencias de publicación. Las muestras y sus hashes se conservan en el manifiesto, aunque los ZIP de validación no se conviertan en fuente histórica del dataset final.

### 5.6 Funding a la rejilla de velas

Funding es un evento irregular (no una serie de velas de 5m). Mantener una tabla de eventos sin resamplear y derivar para cada vela 1h/4h/1d:
- `funding_event_count`;
- `funding_rate_last` y `funding_rate_mean` de eventos cuyo timestamp pertenece al bucket;
- `funding_rate_sum_simple` como suma aritmética descriptiva de tasas dentro del bucket, claramente etiquetada como aproximación y no como retorno compuesto;
- `last_funding_event_time` y `next_event_unknown` (no inferir el próximo evento si el dataset no lo contiene).

No forward-fill la tasa a todas las velas ni asumir que un evento ausente equivale a funding cero. Una vela sin evento se representa con `funding_event_count=0` y tasa null. Si se requiere una feature “último funding conocido”, crearla aparte con edad explícita y límite de antigüedad; no ocultar ese carry-forward en el dataset base.

## 6. Datasets, manifiesto y data gate USDⓈ-M

### 6.1 Estructura propuesta

Los derivados USDⓈ-M se publicarán en una rama de datos **independiente**: `market-data-futures`. No se utilizará `market-data` ni un subdirectorio dentro de esa rama.

Motivo operativo: el workflow Spot `Update Binance Spot Market Data` se ejecuta cada hora (minuto 17 UTC), restaura `data/` y `reports/` desde `market-data` y vuelve a publicar esos directorios completos en esa misma rama. Aunque ambos pipelines usaran carpetas distintas dentro del árbol, el mecanismo de publicación Spot puede reemplazar el contenido de `data/` y `reports/`; acoplar USD-M allí crea riesgo de pérdida o carrera. La rama separada desacopla commits, estados y ciclos de publicación.

Estructura raíz de `market-data-futures`:

~~~text
market-data-futures/
  data/
    futures/
      um/
        klines/{1h,4h,1d}/{SYMBOL}.csv
        mark_price_klines/{1h,4h,1d}/{SYMBOL}.csv
        index_price_klines/{1h,4h,1d}/{SYMBOL}.csv
        premium_index_klines/{1h,4h,1d}/{SYMBOL}.csv
        metrics/{5m,1h,4h,1d}/{SYMBOL}.csv
        funding_rate/events/{SYMBOL}.csv
        funding_rate/{1h,4h,1d}/{SYMBOL}.csv
        manifest.json
  reports/
    futures_um_data_status.md
    futures_um_ingestion_summary.json
  state/
    usdm_ingestion_checkpoint.json
~~~

Los ZIPs de precio 1h son la fuente primaria; 4h y 1d son datasets derivados. Las muestras 4h/1d se usan para validación y su evidencia se incorpora al manifiesto. Metrics 5m se procesa pero no se publica como CSV crudo en Git (ver `8). El checkpoint persistente se almacena junto con el manifiesto en esta rama para que otra ejecución pueda reanudar aun cuando el runner anterior haya terminado.

### 6.2 Manifiesto

`data/futures/um/manifest.json`, en la rama `market-data-futures`, incluye como mínimo:
- `schema_version`, `pipeline_version`, `generated_at_utc`, `source_host`, `source_repository_readme_revision`, `git_commit`, `run_id`;
- universo explícito y versionado: los cuatro símbolos spot-like de esta fase, mercado `USD_M`, tipo de contrato y límites temporales observados;
- por objeto fuente: ruta remota, símbolo, dataset, intervalo, periodo, status HTTP, bytes, `checksum_expected_sha256`, `source_zip_sha256`, `downloaded_at_utc`, estado de validación y versión del parser; marcar `primary_source_interval=1h` y archivar hash/fecha de cada muestra 4h/1d;
- por dataset derivado: ruta, filas, columnas, primer/último timestamp, unidad fuente, duplicados exactos/conflictivos, huecos, cobertura y SHA-256 del archivo derivado;
- parámetros de transformación y agregación, incluyendo política de duplicados, buckets UTC, cobertura mínima y tolerancia de publicación;
- lista de 404, errores HTTP, períodos pendientes, series parciales y decisiones manuales;
- hashes de los ZIP fuente que permitan reconstruir cada dataset agregado.

Los hashes de los CSV derivados no sustituyen los hashes de ZIP fuente; ambos son obligatorios. El manifiesto también identifica el commit de `market-data-futures` que contiene los agregados y el checkpoint asociado.

### 6.3 Data gate propio

Implementar un gate independiente, por ejemplo `validate_futures_um_manifest`, con salida JSON y estados `CURRENT`, `STALE`, `DEGRADED`, `BLOCKED`. Lee exclusivamente `market-data-futures/data/futures/um/manifest.json` y los CSV de esa rama. No leer, llamar ni modificar `market-data`, ni reutilizar el data gate Spot.

Bloqueos mínimos:
- manifiesto ausente/mal formado, hash fuente no verificado o hash derivado incorrecto;
- checksum mismatch, schema mismatch o duplicados conflictivos sin resolver;
- timestamp inválido, unidades ambiguas, datos futuros o serie desordenada;
- huecos no clasificados o cobertura inferior al umbral requerido para el uso;
- antigüedad excedida frente al reloj de evaluación, calculada desde el último dato cerrado/publicado y no solo desde `generated_at_utc`;
- universo/símbolo no declarado o posible mezcla de incarnations de ticker.

El reporte muestra por separado hora actual de evaluación, hora de generación, última vela cerrada por serie, último snapshot metrics, último evento funding, edad en minutos, publicación pendiente, huecos y estado. No heredar `CURRENT` de una etiqueta calculada en la descarga.

### 6.4 Orquestación, reanudación y concurrencia

Esta sección describe el diseño de un futuro workflow de ingesta; **no crea ni modifica workflows** y no autoriza su ejecución.

**Lanzamiento y reanudación**
- El backfill inicial se lanzará manualmente desde Actions mediante `workflow_dispatch` del futuro workflow `Ingest USD-M Binance Public Data archive`, después de aprobar la implementación.
- Cada ejecución vuelve a leer `market-data-futures`: hace checkout del código de `main`, obtiene la rama de datos y restaura `data/`, `reports/`, `data/futures/um/manifest.json` y `state/usdm_ingestion_checkpoint.json`.
- Al terminar el presupuesto o acercarse al deadline, el operador puede volver a ejecutar el mismo workflow. El nuevo job continúa desde el checkpoint; no reinicia el backfill ni repite objetos con estado VERIFIED. Durante el backfill, la reanudación será manual y secuencial. Una programación automática incremental requerirá una decisión posterior.
- El checkpoint guarda cursor ordenado, objeto actual, objetos pendientes, último objeto completamente verificado, intentos, 404, errores, contadores de peticiones/bytes, `updated_at_utc`, versión del esquema y `run_id` que lo escribió. No guardar secretos ni datos de cuenta.

**Persistencia y commits**
- El estado duradero reside en la rama Git `market-data-futures`, no en el filesystem efímero del runner ni únicamente en un Actions artifact.
- Ruta: `state/usdm_ingestion_checkpoint.json`; el estado de cada archivo y los hashes permanecen además en `data/futures/um/manifest.json`.
- Commit atómico de los CSV agregados nuevos/actualizados, manifiesto, reporte y checkpoint **cada 15 minutos como máximo o cada 400 objetos fuente completamente verificados, lo que ocurra primero**. Hacer también un commit final al cerrar la ejecución si quedan cambios.
- Solo avanzar el checkpoint dentro del mismo commit que contiene los datos y manifiesto correspondientes. Un objeto parcial, sin SHA correcto o sin parseo válido no avanza el cursor.
- Si falla el push, no considerar persistido el checkpoint; la próxima ejecución debe comparar el remoto con el último commit confirmado y reconstruir el lote pendiente sin duplicar datos.
- No persistir ZIPs fuente ni CSV crudos de metrics 5m en Git; mantener hashes y metadatos en el manifiesto. La política de almacenamiento de crudos fuera de Git requiere aprobación aparte.

**Duración y checkpoints**
- `timeout-minutes` propuesto: 90. Deadline interno: 5.400 segundos. Presupuesto máximo por ejecución: 4.500 peticiones HTTP; la pausa de 1 segundo sigue siendo obligatoria.
- A 1 petición/segundo, 3.600 peticiones ocupan unos 60 minutos y 4.500 unas 75 minutos, dejando margen hasta los 90 minutos para transferencias, validación y cierre. El job debe parar ordenadamente antes del deadline y persistir el cursor.
- GitHub documenta un máximo de ejecución de 6 horas por job en runners GitHub-hosted; 90 minutos queda por debajo ([límites de GitHub Actions](https://docs.github.com/en/actions/reference/limits)).

**Concurrencia y aislamiento respecto de Spot**
- Grupo exclusivo propuesto: `usdm-archive-ingestion`, con `cancel-in-progress: false`. Como máximo una ejecución USD-M puede escribir `market-data-futures` a la vez; no iniciar otro lote hasta que el actual finalice.
- El workflow Spot actual utiliza el grupo `market-data-update`, corre cada hora al minuto 17 UTC y publica únicamente en `market-data`. USD-M usará `market-data-futures` y un grupo distinto. No comparten branch, checkpoint, manifiesto ni ruta de publicación.
- La concurrencia de GitHub Actions serializa ejecuciones que comparten el mismo grupo; por eso la separación de nombres y ramas es deliberada ([control de concurrencia](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency)).
- Ambos workflows pueden coincidir en el tiempo sin competir por los datos publicados: Spot restaura/publica `market-data`; USD-M restaura/publica `market-data-futures`. Ambos pueden hacer checkout del código de `main`, pero no modificar esa rama.
- No crear cron USD-M durante el backfill. Tras completar y validar el histórico, la actualización incremental y su frecuencia se decidirán por separado.

## 7. Huecos y calidad

Estados de cobertura por objeto/intervalo:
- `PRESENT_VERIFIED`: sidecar y ZIP descargados, SHA coincide, CSV válido.
- `ABSENT_CONFIRMED`: 404 tras el margen de publicación; no implica que el mercado no existiera.
- `PENDING_PUBLICATION`: período reciente dentro del margen.
- `NOT_PROBED`: aún no consultado.
- `HTTP_ERROR`: error distinto de 404.
- `SCHEMA_MISMATCH`, `CHECKSUM_MISMATCH`, `DUPLICATE_CONFLICT`, `OVERSIZE_BLOCKED`.

Política:
- Nunca sintetizar velas ni rellenar precios.
- No convertir funding ausente en cero.
- Mantener huecos explícitos con inicio/fin, duración, series afectadas y causa conocida/desconocida.
- Si una familia de precios tiene hueco, no combinarla con la rejilla de otra familia como si fueran observaciones sincronizadas.
- Los huecos de metrics se reflejan en `coverage_fraction`; no se interpolan snapshots.
- Los períodos que caen dentro del margen de publicación quedan pendientes, no degradados por ausencia.
- Un evento de interrupción de mercado solo se etiqueta como conocido con evidencia verificable; no reutilizar automáticamente los eventos Spot para USDⓈ-M.

## 8. Persistencia en Git y tamaño estimado

**Guardar en Git, rama independiente `market-data-futures`:**
- OHLCV 1h descargado más OHLCV 4h/1d derivados exactamente desde 1h para klines, mark, index y premium;
- metrics agregadas 1h/4h/1d;
- funding events normalizados y sus agregados 1h/4h/1d;
- `data/futures/um/manifest.json`, `state/usdm_ingestion_checkpoint.json`, resúmenes de cobertura/calidad y hashes de ZIP fuente;
- muestras pequeñas de auditoría solo si no contienen datos redundantes.

**No guardar en Git:**
- ZIP originales completos;
- CSV crudos de metrics 5m;
- temporales, cachés de descarga, checkpoints efímeros ni archivos superiores al límite;
- credenciales (no se necesitan).

Los CSV crudos de metrics 5m son reconstruibles desde los ZIPs archivados y sus SHA-256, pero si se requiere reproducibilidad byte a byte, los ZIP originales deben conservarse fuera de Git en almacenamiento de artefactos aprobado; esta especificación no autoriza crear ese storage. Si no se conservan, el repositorio registra hash y URL, pero no garantiza que Binance mantenga el archivo indefinidamente.

**Estimación de tamaño:** el orden de magnitud propuesto sigue siendo **100–250 MB de CSV agregados sin comprimir** para cuatro símbolos, cuatro familias de precio y tres rejillas (1h fuente + 4h/1d derivados), metrics 1h/4h/1d y funding. Es una estimación heredada de dimensionalidad equivalente, no una medición ni una garantía; debe volver a medirse con el piloto y se almacenará solo en `market-data-futures`. Para metrics, el intervalo calculado de 5.406–6.201 días equivale a aproximadamente **1,56–1,79 millones de filas** si se confirman 288 snapshots únicos/día. La muestra observada de 576 filas el 2020-11-13 impide dar por confirmada esa densidad diaria: si ese patrón de 576 se repitiese en todos los días, serían aproximadamente **3,11–3,57 millones de filas antes de deduplicar**. No se debe decidir almacenamiento basándose en esa extrapolación hasta resolver el duplicado y los límites de ventana. Los crudos metrics 5m no se guardan en Git. Medir bytes y filas del piloto por símbolo/familia y revisar el crecimiento de la rama antes de ampliar.

## 9. Tramo reciente no cubierto por el archivo

El archivo batch no debe suponerse completo hasta el instante actual. La cobertura termina en la última fecha/vela efectivamente publicada y verificada.

La propuesta para rellenar el tramo reciente es una fase separada:
1. Fase B evaluará un colector USDⓈ-M en una ubicación permitida, sujeto a confirmación legal/regional, límites oficiales y aprobación expresa del operador.
2. El colector no se ejecuta desde GitHub-hosted contra `fapi.binance.com`; el diagnóstico de este proyecto obtuvo HTTP 451 y la especificación vigente lo clasifica como no utilizable desde ese entorno.
3. El colector futuro deberá publicar snapshots/velas/eventos con timestamp de evento y captura, deduplicación, control de reloj, reintentos acotados y trazabilidad equivalente a los ZIP históricos.
4. Durante el solapamiento, comparar datos batch y recientes en ventanas coincidentes; validar diferencias de OHLC, timestamps, funding y métricas antes de unirlos.
5. El punto de corte se registra por dataset/símbolo. No interpolar el intervalo entre última fila batch y primera fila del colector.
6. No iniciar colector, runner, storage, polling ni workflow nuevo como parte de este documento.

## 10. Universo, tickers reutilizados y contratos deslistados

Fase 1A cubre únicamente BTCUSDT, ETHUSDT, SOLUSDT y XRPUSDT. **El universo de altcoins y los contratos deslistados quedan pendientes de Fase B**: el inventario por nombre de símbolo no descubre por sí mismo contratos que no estén en la muestra ni permite reconstruir su identidad histórica.

**Advertencia LITUSDT:** el ticker se ha reutilizado para incarnations distintas. Un path que contiene solo `LITUSDT` no identifica de forma inequívoca el contrato histórico. No unir series LITUSDT antiguas y nuevas solo por símbolo. Cualquier inclusión futura requiere identificador de contrato/incarnation, fechas de listado/settlement, fuente verificable y separación de segmentos. LITUSDT no pertenece al universo de Fase 1A.

DAMDUSDT tampoco forma parte del alcance de ingesta Fase 1A. El resultado inconcluyente del inventario por anclas fuera de rango no debe interpretarse como disponibilidad ni como ausencia.

## 11. Tests y criterios de aceptación

### 11.1 Tests unitarios requeridos

1. Constructor de rutas monthly/daily para klines, mark, index y premium 1h; metrics diario; funding mensual; cuatro símbolos exactos.
2. Validación de host, HTTPS, redirecciones, User-Agent y rechazo de destinos externos.
3. Contador global de solicitudes incluyendo redirecciones; pausa ≥1s; tope 4.500; deadline 5.400s; timeout individual de 10s.
4. Parser de sidecar, SHA-256 del ZIP, ZIP corrupto, ZIP mayor de 20 MiB y CSV ausente.
5. CSV con/sin encabezado; mapeo posicional klines 12 columnas; mismatch de anchura/tipos.
6. Normalización de timestamps ms/segundos, UTC, orden, duplicados y timestamps inválidos.
7. Metrics 576 filas con una fila duplicada inicial: dedup exacta por clave/contenido, conteos 576→575 si y solo si se confirma una repetición exacta, y prueba de duplicado conflictivo que bloquea.
8. Agregación de precio 1h→4h/1d: OHLC, volúmenes y contadores usando reglas exactas por campo, buckets UTC completos y rechazo de horas faltantes; comparar con muestras directas 4h/1d y registrar tolerancias.
9. Agregación metrics 5m→1h/4h/1d: 12/48/288 observaciones esperadas, buckets incompletos, último valor, media y cobertura sin forward-fill.
10. Funding: eventos irregulares, cero eventos en bucket, múltiples eventos y agregados sin inventar tasa cero.
11. Búsqueda galopante y refinamiento binario sobre 1h, límites exactos, frontera fuera del scope, gaps internos y margen de publicación.
12. Reanudación idempotente desde la rama `market-data-futures`, checkpoint/manifest coherentes y no redescarga de objetos VERIFIED.
13. Aislamiento de ramas y concurrencia: commits USD-M solo a `market-data-futures`, Spot solo a `market-data`, grupo `usdm-archive-ingestion` distinto de `market-data-update`.
14. Manifiesto: hashes fuente/derivado, timestamps, versión, cobertura, huecos, estado de publicación y data gate independiente de Spot.
15. Universo restringido a BTC/ETH/SOL/XRP y test que impida incluir DAMD/LIT por accidente.

### 11.2 Criterios de aceptación del piloto y del backfill

- Piloto de un símbolo y un mes por cada familia antes de iniciar backfill completo.
- Cada ZIP descargado tiene sidecar 200, SHA-256 coincidente, CSV parseable y esquema documentado.
- Los 4 símbolos y todas las series requeridas tienen cobertura/fechas/estados explícitos; los límites no descubiertos quedan null/incompletos, nunca estimados.
- Las métricas de 2020-11-13 explican las 576 filas y el duplicado mediante evidencia de timestamps/valores; se conserva el ZIP fuente y el conteo antes/después.
- Las series 5m agregadas conservan sample_count, expected_sample_count y coverage_fraction; no hay forward-fill.
- Funding conserva cada evento y no rellena buckets vacíos con cero.
- El manifiesto verifica los hashes fuente y derivados y el data gate USDⓈ-M falla de forma cerrada ante degradación.
- El backfill se puede reanudar sin duplicar ni descargar de nuevo objetos verificados.
- El resumen de ejecución reporta peticiones, bytes, duración, límites, errores, pendientes, huecos y tamaño en Git.
- Cada checkpoint intermedio se puede restaurar en una nueva ejecución; un push interrumpido no adelanta el cursor ni pierde el último estado confirmado.
- Ningún archivo ni checkpoint USD-M se escribe en `market-data`; las actualizaciones horarias Spot no pueden sobrescribir la rama `market-data-futures`.
- No se altera Spot, no se modifica estrategia/riesgo, no se ejecutan órdenes ni workflows no autorizados.

## 12. Decisiones pendientes antes de implementar

1. Confirmar el patrón exacto de archivo mensual/diario para cada familia contra el README/helper vigente y fijarlo con pruebas de rutas. Confirmar en el piloto cuándo aparece el monthly tras el primer lunes.
2. Confirmar semántica/columnas de funding y unidad temporal de metrics en más de una fecha.
3. Determinar si ZIP mensual supera 20 MiB para algún símbolo/intervalo; si ocurre, decidir partición por archivos diarios o un límite alternativo mediante autorización expresa.
4. Validar empíricamente los márgenes iniciales de publicación 72h/96h; no son SLA oficial.
5. Medir tamaño real de CSV agregados en el piloto y validar métricas de 576 filas antes de extrapolar su densidad diaria.
6. Aprobar por separado cualquier almacenamiento externo para ZIP originales y la Fase B del colector reciente/universo ampliado.
7. Aprobar la implementación posterior del workflow de 60–90 minutos, el presupuesto por ejecución de 4.500 requests y los commits/checkpoints a `market-data-futures`; esta documentación no lo ejecuta ni lo crea.

---

**Regla de cierre:** esta especificación define un diseño, no una autorización para ejecutarlo. La ingesta completa, cambios de workflows, colector en vivo, storage, expansión del universo y cualquier uso operativo requieren revisión y aprobación separadas del operador.
