# Especificación propuesta — Fase 1: datos de derivados USDⓈ-M

**Estado:** Plan B batch activado tras el diagnóstico manual de conectividad; el inventario del archivo público queda autorizado en un segundo workflow manual.  
**Verificación documental:** 2026-12-18 UTC (18/12/2026, hora de Argentina).  
**Alcance:** evaluar y catalogar archivos históricos públicos oficiales de Binance USDⓈ-M Futures. No define señales, estrategias, costes de ejecución, parámetros de riesgo, tamaños de posición ni apalancamiento.

> **Límite vigente:** además del diagnóstico manual ya ejecutado, solo está autorizado el workflow `.github/workflows/inventory-usdm-public-data.yml`, exclusivamente `workflow_dispatch`, para comprobar sidecars `.CHECKSUM` de rutas de archivo documentadas y verificar como máximo un ZIP por familia lógica. No usa listados ni automatización de interfaz. No está autorizada la ingesta histórica completa, un colector, polling continuo, scanner, backtester, runner propio, almacenamiento externo ni ningún otro trabajo de Fase 1. Este PR no ejecuta ninguno de los workflows.

## 1. Objetivo y principios

La Fase 1 debe proporcionar un conjunto reproducible y auditable de datos públicos del mercado USDⓈ-M para investigar contratos perpetuos USDT. El resultado es una fuente de datos, no un sistema operativo de trading.

Principios obligatorios:

- Solo endpoints públicos de mercado que no requieran credenciales. No se solicitarán ni utilizarán API keys, endpoints MARKET_DATA que requieran clave, datos de cuenta, permisos privados ni órdenes.
- No se opera. No se llaman endpoints TRADE, USER_DATA, USER_STREAM ni de gestión de cuenta.
- No se fabrican valores, no se hace forward-fill y no se interpreta un registro ausente como cero.
- Cada serie conserva el timestamp del evento y el timestamp de captura. Todos los timestamps se normalizan a UTC y se conserva el valor original en milisegundos.
- La pertenencia al universo se registra históricamente. No se construye un backtest usando solo contratos que siguen listados hoy.
- Si conectividad, calidad, cobertura o frescura no supera el data gate, el resultado es BLOCKED o DEGRADED; nunca un snapshot aparentemente vigente.

## 2. Conectividad: condición previa, no supuesto

### 2.1 Evidencia documental y resultado de conectividad

Binance documenta GET https://fapi.binance.com/fapi/v1/time como endpoint REST público de hora del servidor. Sin embargo, la conectividad desde GitHub-hosted ya no es una hipótesis pendiente: el diagnóstico ejecutado desde el runner GitHub-hosted obtuvo HTTP 451. Por decisión operativa, fapi.binance.com queda clasificado como **NO UTILIZABLE DESDE GITHUB-HOSTED** para este proyecto. No se configurarán reintentos sobre otras rutas, proxies, VPN, espejos ni hostnames para eludir la restricción.

La evidencia concreta describe el egress y la imagen probados; la decisión de ingeniería es no basar ningún colector de GitHub-hosted en fapi.binance.com. Un eventual colector en ubicación permitida sería una decisión posterior, independiente y sujeta a aprobación expresa del operador; no forma parte de este PR.

### 2.2 Workflow manual de diagnóstico autorizado

El workflow preexistente .github/workflows/diagnose-usdm-connectivity.yml conserva el alcance de diagnóstico que se autorizó y ya fue ejecutado. Su configuración es:

- Único disparador: workflow_dispatch. No incluye cron, workflow_run, push ni pull_request.
- Runner GitHub-hosted ubuntu-latest; timeout máximo del job: 5 minutos.
- Permiso mínimo contents: read; no usa secretos, API keys de Binance, tokens de storage ni credenciales de cuenta.
- Una sola petición HTTPS GET a https://fapi.binance.com/fapi/v1/time y una sola petición GET a un archivo pequeño .CHECKSUM de Binance Public Data. Sin reintentos, backfill ni descarga de velas.
- Captura DNS, resultado TLS, status HTTP, duración, bytes/respuesta acotada, error, tiempos locales y desfase del reloj respecto de serverTime.
- Registra SHA, run ID, imagen/variables disponibles del runner y un aviso de que GitHub no garantiza exponer la región exacta de egress.
- Publica resumen en el log y diagnostics/usdm-connectivity.json como artefacto con retención de 30 días. Un endpoint bloqueado queda representado en el informe; no se intenta sortear la restricción.

Campos principales: checked_at_utc, runner_image, dns_addresses, tls_ok, http_status, elapsed_ms, server_time_ms, clock_skew_ms, error_class, error_message, fapi_reachable y archive_reachable. Los estados DNS, TLS, timeout, HTTP 403/451/5xx y JSON inválido quedan diferenciados.

**Resultado confirmado del diagnóstico (ejecución #1, 2026-12-17 UTC):**

- Runner: AWS us-west-2; Ubuntu 26.04 LTS; imagen ubuntu-26.04, versión 20261129.15.1 (runner version 2.338.2).
- Comprobación: 2026-12-17T00:39:05Z (16/12/2026 21:39:05 en Argentina).
- fapi.binance.com: DNS correcto, TLS correcto, HTTP 451, fapi_reachable=false.
- Mensaje mostrado al operador: Service unavailable from a restricted location... 'b. Eligibility'.
- data.binance.vision: HTTP 200 para el sidecar CHECKSUM de BTCUSDT-1h-2025-01-01; el operador informa que el checksum del archivo se validó correctamente.
- Ejecución y evidencia: [Actions run #1](https://github.com/AegisTensor/btc-sol-quant-data/actions/runs/49943288083), artefacto usdm-connectivity-diagnostic-49943288083.

**Conclusión operativa:** fapi.binance.com se marca **NO UTILIZABLE DESDE GITHUB-HOSTED**. La finalización exitosa del job solo significa que el diagnóstico pudo registrar el resultado; no significa que fapi sea accesible. El workflow no sorteó ni reintentó la restricción. El resultado de data.binance.vision acredita una vía batch distinta y no demuestra conectividad REST.

### 2.3 Plan B activado: archivo público batch y decisión posterior sobre tiempo real

El diagnóstico anterior confirma HTTP 451 en el runner probado. En consecuencia, **no se utilizará fapi.binance.com desde GitHub-hosted**. El Plan B tiene dos fases separadas; la segunda no se puede iniciar sin una nueva autorización expresa del operador.

#### Fase A — investigación batch desde Binance Public Data

El archivo público oficial https://data.binance.vision queda como fuente de archivos históricos. La documentación y las observaciones del repositorio oficial sustentan el siguiente nivel de confianza:

| Dataset USD-M | Evidencia oficial disponible | Estado antes del inventario |
|---|---|---|
| Klines de contrato | README documenta USD-M klines desde /fapi/v1/klines; helper oficial download-kline.py -t um. | **PUBLICACIÓN DOCUMENTADA**; intervalos 1h/4h/1d se verifican por prefijo. |
| Mark price klines | Helper oficial download-futures-markPriceKlines.py admite um, ficheros diarios y mensuales. | **PUBLICACIÓN DOCUMENTADA**; inventariar disponibilidad real por símbolo/intervalo. |
| Index price klines | Helper oficial download-futures-indexPriceKlines.py admite um, ficheros diarios y mensuales. | **PUBLICACIÓN DOCUMENTADA**; inventariar disponibilidad real por símbolo/intervalo. |
| Premium index klines | Helper oficial download-futures-premiumIndexKlines.py admite um, ficheros diarios y mensuales. | **PUBLICACIÓN DOCUMENTADA**; inventariar disponibilidad real por símbolo/intervalo. |
| Daily metrics (OI, ratios y taker) | El issue oficial #211 muestra el prefijo data/futures/um/daily/metrics/BTCUSDT/ y una muestra con columnas create_time, symbol, sum_open_interest, sum_open_interest_value, count_toptrader_long_short_ratio, sum_toptrader_long_short_ratio, count_long_short_ratio, sum_taker_long_short_vol_ratio. El issue #558 informa de archivos diarios actuales, pero es un reporte de usuario, no una definición de esquema en el README. | **PREFIJO Y MUESTRA REPORTADOS EN EL REPOSITORIO OFICIAL**; esquema, vigencia por símbolo y semántica temporal requieren inventario. Las columnas top-trader no se utilizarán. |
| Funding rate | El issue oficial #495 reporta archivos bajo data/futures/um/monthly/fundingRate/{SYMBOL}/ y seis sidecars CHECKSUM verificados por su autor. | **ARCHIVO MENSUAL REPORTADO**; el README/helper no lo documenta formalmente. FundingRate diario no está confirmado. |
| Basis, OI histórico independiente, global long/short y liquidaciones | No se identificó una familia de archivos USD-M para estos datasets en el README ni en los helpers oficiales consultados. | **NO CONFIRMADO EN EL ARCHIVO PÚBLICO**; no asumir que existen ni reconstruir valores ausentes. |

El issue #491 documenta reportes de cambios silenciosos de la convención temporal de create_time (etiquetas de fin/inicio de ventana y cambio de 5 minutos). El issue #558 también reporta republicaciones de métricas. Son reportes del repositorio que exigen validación de filas; no son una especificación formal de Binance. No se debe alinear metrics con velas usando solo el texto de create_time sin comprobar el contenido y registrar las discontinuidades.

El issue #495 contiene una ruta mensual observada para fundingRate y checksums comprobados por el autor del issue. No se ha podido confirmar desde el README o helper oficial una ruta diaria ni una especificación formal de columnas/semántica. El inventario debe determinar lo observable en las muestras y dejar los campos no documentados como UNCONFIRMED.

La especificación REST USD-M publica estructuras de 12 posiciones para klines, mark-price, index-price y premium-index klines. La interpretación de columnas del archivo se contrastará con los esquemas REST oficiales, y el artefacto debe indicar si el CSV contiene cabecera o si los nombres son mapeos posicionales documentados. En caso de mismatch entre cantidad de campos, cabecera y esquema, marcar SCHEMA_MISMATCH y no inventar un mapeo.

El workflow manual `.github/workflows/inventory-usdm-public-data.yml` comprobará directamente en `data.binance.vision` los sidecars `.CHECKSUM` de las rutas de objeto. El patrón sigue el README y los helpers oficiales: `data/futures/um/{daily|monthly}/{dataset}/{SYMBOL}/...`; las familias de klines añaden `/{INTERVAL}/`. Para archivos diarios usa `{SYMBOL}-{INTERVAL}-{YYYY-MM-DD}.zip.CHECKSUM`, para métricas `{SYMBOL}-metrics-{YYYY-MM-DD}.zip.CHECKSUM`, y para funding mensual `{SYMBOL}-fundingRate-{YYYY-MM}.zip.CHECKSUM`. El inventario no construye un catálogo de todos los contratos ni realiza listados de directorio.

La matriz contiene BTCUSDT, ETHUSDT, SOLUSDT, DAMDUSDT y LITUSDT; las combinaciones son klines, markPriceKlines, indexPriceKlines y premiumIndexKlines en 1h/4h/1d, metrics diario y fundingRate mensual. Se prueban fechas ancla y se completan los límites mediante búsqueda binaria. Cada solicitud queda registrada, incluidos los HTTP 404 y fechas ausentes. La búsqueda se limita a la ventana declarada desde 2020-01-01; los límites que no se puedan cerrar dentro del presupuesto se marcan incompletos, nunca como fechas exactas. Las fechas de muestreo ayudan a detectar discontinuidades, pero una muestra no prueba continuidad diaria completa.

Se verifica como máximo un ZIP por cada una de seis familias lógicas (metrics, fundingRate, klines, markPriceKlines, indexPriceKlines y premiumIndexKlines); las familias de klines usan 1h para el ZIP de muestra. Solo se descarga tras obtener su sidecar, con tamaño máximo de 20 MiB. El ZIP se comprueba con SHA-256 y se inspeccionan cabecera/columnas, resolución observada y hasta tres filas de ejemplo. El resto de observaciones proviene únicamente de los sidecars pequeños; no se descargan históricos completos, no se llama a Futures REST y no se escriben datasets en Git.

**Transporte y límites:** solo HTTP GET a `https://data.binance.vision`, con User-Agent identificado, como máximo 400 solicitudes contando saltos de redirección, pausa mínima de 1 segundo entre solicitudes, timeout por solicitud de 10 segundos y deadline global de 10 minutos. Las redirecciones se siguen únicamente si permanecen en HTTPS y en el host exacto `data.binance.vision`; cualquier otro destino se rechaza. El script usa exclusivamente la biblioteca estándar de Python. No utiliza Playwright, Chromium, dependencias pip, interfaz web, listados, hostname S3 regional, proxies ni VPN.

El contrato reciente de muestra será DAMDUSDT, anunciado por Binance para lanzamiento el 2026-12-08. LITUSDT se incluye únicamente como ejemplo de ticker reutilizado: el issue #495 describe el settlement del antiguo perpetuo Litentry y una nueva incarnation posterior con el mismo símbolo. La ruta por símbolo no permite distinguir ambas incarnations por sí sola; el inventario debe conservar esa limitación y no mezclar series sin identidad/fechas verificadas.

#### Fase B — posible captura en vivo, requiere aprobación posterior expresa

Después de revisar el inventario batch, podrá presentarse una propuesta separada para evaluar un colector en tiempo real, únicamente desde una ubicación permitida y tras una aprobación expresa del operador. La propuesta deberá aplicar todas las mitigaciones de la sección 2.4, además de documentar región, egress, continuidad, rate limits, aislamiento, credenciales estrictamente necesarias para almacenamiento y controles de acceso.

**Esta Fase B no está autorizada todavía.** Este PR no crea runner propio, no configura un entorno privado, no realiza llamadas a endpoints bloqueados, no crea storage, no inicia captura continua y no intenta sortear restricciones regionales.

### 2.4 Riesgos y mitigaciones de un runner propio en un repositorio público

El repositorio actual es **público**. GitHub advierte que los runners self-hosted no tienen garantía de ejecutarse en máquinas efímeras y limpias y que un pull request de un fork puede ejecutar código no confiable en el runner; por ello recomienda casi nunca usar self-hosted runners con repositorios públicos. Fuentes: https://docs.github.com/en/actions/reference/security/secure-use y https://docs.github.com/en/actions/how-tos/manage-runners/self-hosted-runners/add-runners

Mitigaciones mínimas si el operador aprueba evaluar esa infraestructura después del diagnóstico:

1. **No conectar un runner persistente al repositorio público.** Preferir un repositorio privado separado para la infraestructura de captura; alternativamente, usar una VM/runner ephemeral de un solo job y destruir VM, discos temporales y registro del runner al terminar.
2. Usar runner ephemeral/JIT con un solo job y limpieza verificable; nunca ejecutar workflows de pull_request/forks en un runner que tenga acceso a datos, almacenamiento o red privada.
3. Separar usuario/VM, filesystem, red y credenciales del equipo personal. Sin home compartido, SSH agent, sockets Docker privilegiados, credenciales cloud del host ni acceso al metadata service.
4. Restringir egress a hosts oficiales estrictamente necesarios y acceso entrante de administración; no montar carpetas o volúmenes de otras aplicaciones.
5. Aplicar permisos mínimos a GITHUB_TOKEN, no exponer secretos a workflows de PR y usar environments con aprobación para cualquier futuro secreto de almacenamiento. El runner de diagnóstico actual no contiene ni necesita secretos.
6. Fijar las actions a SHA revisado, mantener sistema y runner actualizados, registrar audit logs externamente y rotar/revocar credenciales ante cualquier incidente.
7. Restringir quién puede lanzar manualmente el workflow de captura y quién puede modificar su rama privada; revisar código antes de cualquier ejecución con secretos.

**Decisión actual:** no se crea runner propio ni repositorio privado espejo ahora. Solo queda autorizada la ejecución del workflow manual en GitHub-hosted. La evaluación de runner propio requiere diagnóstico completo, ubicación permitida y aprobación posterior.


## 3. Cobertura de datos y límites de historial

La tabla resume las rutas oficiales documentadas. Cuando Binance no declara una ventana máxima, se indica y se exige probar el backfill antes de prometer cobertura.

| Dataset | Endpoint USDⓈ-M | Historial/limitación documentada | Tratamiento propuesto |
|---|---|---|---|
| Klines de contrato | GET /fapi/v1/klines | Identificación por open time; máximo 1.500 barras por petición. La documentación no declara aquí una ventana máxima de retención. | Histórico por símbolo e intervalos 1h, 4h y 1d; paginar por tiempo y reconciliar con archivo oficial. Preservar quote volume, trade count y taker-buy volumes. |
| Mark price klines | GET /fapi/v1/markPriceKlines | Máximo 1.500 barras; no se declara aquí una ventana máxima. | Dataset separado del precio de contrato; alinear por intervalo y open time sin sustituirlo por close del contrato. |
| Index price klines | GET /fapi/v1/indexPriceKlines | Endpoint histórico documentado; comprobar parámetros/cobertura por símbolo durante el diagnóstico. | Dataset separado y con la clave pair/symbol entregada por Binance. |
| Premium-index klines | GET /fapi/v1/premiumIndexKlines | Serie histórica documentada; comprobar disponibilidad en el archivo público. | Serie propia; no inferirla restando dos series de otra frecuencia. |
| Mark/index/funding actuales | GET /fapi/v1/premiumIndex | Snapshot actual: mark price, index price, último funding rate y próximo funding time. No es una serie histórica. | Captura puntual con retrieved_at_utc; no confundir el último rate mostrado con un registro de funding liquidado. |
| Funding ejecutado | GET /fapi/v1/fundingRate | Máximo 1.000 registros por petición. La documentación consultada no fija una ventana máxima de retención. | Iniciar captura incremental y probar paginación histórica. No prometer cobertura completa hasta confirmar el primer timestamp recuperable por símbolo. |
| Parámetros de funding | GET /fapi/v1/fundingInfo | Informa símbolos con cambios de cap/floor o intervalo de funding; comparte límite IP con fundingRate. | Guardar cambios de cap, floor e intervalo como eventos versionados. |
| Open interest actual | GET /fapi/v1/openInterest | Observación actual por símbolo; no reconstruye por sí sola una serie histórica. | Guardar snapshots con hora de captura y valor bruto. |
| Estadísticas históricas de OI | GET /futures/data/openInterestHist | **Solo el último mes**; máximo 500 registros; períodos discretos. Si no hay trades, un período puede no aparecer y no se devuelve una fila artificial de cero. | Comenzar a recolectar cuanto antes. Mantener timestamps faltantes como ausentes y documentar gaps. |
| Basis | GET /futures/data/basis | **Solo los últimos 30 días**; máximo 500 registros; requiere pair, contractType y period. | Captura continua. Registrar basis y basisRate devueltos por Binance; no recalcularlos con precios de cierre no sincronizados. |
| Global long/short account ratio | GET /futures/data/globalLongShortAccountRatio | **Solo los últimos 30 días**; máximo 500 registros; endpoint público documentado. | Capturar incrementalmente para símbolos del universo acordado. |
| Taker buy/sell ratio/volumen | GET /futures/data/takerlongshortRatio | **Solo los últimos 30 días**; máximo 500 registros. Devuelve buy/sell volume y ratio. | Capturar incrementalmente y guardar ambos volúmenes y el ratio. |
| Top-trader long/short account/position | /futures/data/topLongShortAccountRatio y /topLongShortPositionRatio | Marcados como MARKET_DATA; requieren header X-MBX-APIKEY; ventana documentada de 30 días. | **Fuera del alcance inicial** por la regla de no usar API keys. No solicitar claves ni hacerlos dependencia obligatoria. |
| Spread y profundidad | GET /fapi/v1/ticker/bookTicker y GET /fapi/v1/depth | Snapshots actuales; no proporcionan por sí mismos historial de libro. bookTicker excluye órdenes RPI. | Capturar snapshots solo para la shortlist reducida. No simular profundidad histórica sin archivo real. |
| ADL risk | GET /fapi/v1/symbolAdlRisk | Rating por símbolo low/medium/high; actualización documental cada 30 minutos. | Capturar rating y updateTime; etiqueta temporal, no señal. |

### 3.1 Qué se puede reconstruir del archivo oficial

La evidencia formal del repositorio binance/binance-public-data confirma publicación diaria/mensual general y documenta USD-M klines. Los helpers oficiales declaran descarga de USD-M indexPriceKlines, markPriceKlines y premiumIndexKlines en períodos diarios y mensuales. La matriz de la sección 2.3 separa esa documentación formal de las métricas y fundingRate conocidos por issues de usuarios del mismo repositorio.

Para el dataset de metrics, la muestra de #211 presenta ocho columnas. Las columnas de top-trader quedan excluidas del consumo de este proyecto, pero pueden aparecer en el CSV; el inventario debe conservarlas como campos crudos sin incorporarlas a análisis. El reporte #558 observa alrededor de 289 filas en un día completo, compatible con una cadencia nominal de cinco minutos, pero esto no garantiza continuidad ni significado temporal estable. El reporte #491 identifica un cambio de convención de create_time en 2026; cada archivo debe validarse por separado y el manifiesto debe registrar la resolución observada y anomalías de etiquetas temporales.

Para fundingRate, #495 contiene una ruta mensual observada y checksums comprobados por el autor del issue. No se ha podido confirmar desde el README o helper oficial una ruta diaria ni una especificación formal de columnas. El inventario debe determinar lo observable en las muestras y dejar los campos no documentados como UNCONFIRMED.

La especificación del REST USD-M publica estructuras de 12 posiciones para klines, mark-price, index-price y premium-index klines. La interpretación de columnas del archivo se contrastará con los esquemas REST oficiales, y el artefacto debe indicar si el archivo CSV contiene cabecera o si los nombres son mapeos posicionales documentados. En caso de mismatch entre cantidad de campos, cabecera y esquema, marcar SCHEMA_MISMATCH y no inventar un mapeo.

### 3.2 Inventario manual por comprobación directa de objetos (no es un colector)

El workflow `.github/workflows/inventory-usdm-public-data.yml` queda autorizado como trabajo de solo lectura y exclusivamente manual (`workflow_dispatch`). Usa únicamente Python estándar y peticiones GET directas a `data.binance.vision`. No usa Playwright, Chromium, un navegador, listados de directorio ni la interfaz web.

El universo de muestra conserva cinco símbolos:
- BTCUSDT y ETHUSDT como activos principales;
- SOLUSDT como altcoin líquida;
- DAMDUSDT como contrato reciente (anunciado para 2026-12-08);
- LITUSDT como ticker reutilizado; no se debe considerar identificador inmutable del contrato histórico.

Por símbolo comprueba los sidecars `.CHECKSUM` de:
- klines, markPriceKlines, indexPriceKlines y premiumIndexKlines en 1h, 4h y 1d;
- metrics diario;
- fundingRate mensual.

Las rutas y nombres de archivo se construyen con el patrón de los helpers oficiales del README: `data/futures/um/{daily|monthly}/{dataset}/{SYMBOL}/{INTERVAL?}/{filename}.zip.CHECKSUM`. Para cada serie se registran las fechas ancla consultadas, las fechas faltantes y todos los HTTP 404. Sobre las fechas disponibles se aplica búsqueda binaria para estimar la primera y última fecha dentro del alcance del archivo; si el presupuesto o el tiempo impiden cerrar un extremo, el estado se marca incompleto y no se publica una fecha exacta. La búsqueda parte de 2020-01-01, que es la ventana declarada por los helpers oficiales; no demuestra inexistencia de archivos anteriores. Unas fechas ancla y los puntos intermedios comprobados ayudan a señalar gaps, pero no equivalen a certificar continuidad completa.

El script descarga como máximo un ZIP por familia lógica (seis en total): metrics, fundingRate y las cuatro familias de klines, usando 1h para estas últimas. El ZIP debe tener un sidecar válido, no exceder 20 MiB y superar SHA-256. Se documentan cabecera, columnas observadas o mapeo posicional respaldado por README, resolución temporal derivada de timestamps y hasta tres filas de muestra. La descarga se limita a esas seis muestras; no hay backfill histórico.

Límites globales: máximo 400 solicitudes HTTP incluyendo redirecciones; pausa mínima de 1 segundo entre solicitudes; timeout de 10 segundos por solicitud y 10 minutos de tiempo total; User-Agent identificado; solo HTTPS y host exacto `data.binance.vision` para redirecciones. El archivo JSON registra solicitudes usadas, errores, 404, límites de búsqueda incompletos y resultados de checksum. El workflow conserva el artefacto `diagnostics/usdm-public-data-inventory.json` por 30 días. **No se ejecuta desde el PR; el operador decidirá cuándo lanzarlo manualmente.**

Este inventario no obtiene el universo completo de contratos. El universo vigente y sus metadatos se obtendrán más adelante mediante un colector desde una ubicación permitida, como decisión de la Fase B. Esa fase requiere una propuesta y aprobación expresa separadas; no se crea ni se ejecuta ningún colector en este PR.

## 4. Universo del scanner y sesgo de supervivencia

### 4.1 Construcción del universo vigente

En una eventual Fase B, y solo tras aprobación expresa, obtener el inventario vigente mediante un colector que opere desde una ubicación permitida (la fuente y el método se decidirán entonces). Mantener **todo el universo de contratos perpetuos USDT activos** como universo base de observación. Este paso no forma parte del inventario batch ni de este PR:

- contractType == PERPETUAL
- quoteAsset == USDT y marginAsset == USDT
- status == TRADING
- preservar symbol, pair, baseAsset, quoteAsset, marginAsset, onboardDate, deliveryDate, pricePrecision, quantityPrecision y todos los filtros del contrato.

No usar el símbolo por sí solo como clave histórica: registrar identidad del contrato, par, fechas y cambios de metadatos. Archivar diariamente el exchangeInfo completo con SHA-256. El endpoint devuelve reglas actuales, no un histórico de estados pasados.

Para el universo completo se recogerán datos base relativamente baratos: metadatos de contrato, ticker 24h (quoteVolume, priceChangePercent y número de operaciones) y klines 1h/4h/1d. La cobertura profunda se limitará a una shortlist dinámica de **25–50 contratos**, ordenada inicialmente por quote volume de 24h en USDT. Este ranking prioriza la captura; no es filtro de elegibilidad de trading ni regla de estrategia.

Preservar tickSize, stepSize, minQty, límites de precio/cantidad y notional cuando estén presentes. Estos campos describen restricciones del instrumento; guardarlos no modifica el dimensionamiento de riesgo ni autoriza órdenes.

### 4.2 Métricas de liquidez observadas

Para todo el universo vigente obtener los datos ligeros de mercado:
- Volumen y quote volume de 24h, cambio porcentual y número de operaciones mediante GET /fapi/v1/ticker/24hr.
- Klines de contrato 1h/4h/1d.

Para la shortlist profunda de 25–50 símbolos, y no para todos por defecto, obtener:
- Mejor bid/ask y cantidades mediante GET /fapi/v1/ticker/bookTicker.
- Snapshot de profundidad mediante GET /fapi/v1/depth.
- Open interest y estadísticas históricas de OI, funding, basis, global long/short y taker ratio.
- Mark/index/premium y rating ADL cuando se definan frecuencia y pesos de endpoint.

Los filtros de quote volume, spread, profundidad y edad se decidirán solo después de medir distribuciones; no se fija umbral de inclusión en esta especificación.

Calcular y guardar, sin descartar el dato bruto:

- spread_bps = 10.000 × (ask - bid) / ((ask + bid) / 2).
- Notional visible acumulado de bids y asks dentro de ±0,5% y ±1% del mid, por lado.
- Quote volume 24h en USDT y edad de la última observación.
- Profundidad insuficiente, spread anómalo y ausencia de book como etiquetas explícitas.

El libro público no representa necesariamente toda la liquidez ejecutable: Binance documenta que órdenes RPI no aparecen en bookTicker. Un snapshot REST es una instantánea, no una reconstrucción de cola ni una garantía de fill.

### 4.3 Edad, riesgo y etiquetado

Derivar contract_age_days desde onboardDate y la hora de referencia del snapshot. Guardar la edad como variable. La antigüedad y las etiquetas de riesgo se medirán para todo el universo; los mínimos de edad se decidirán después de observar distribuciones, sin fijar ahora un umbral, incluidos 90 días.

Etiquetas recomendadas, sin alterar selección de estrategias:

- NEW_CONTRACT: contrato con historial corto desde onboardDate.
- ADL_HIGH, ADL_MEDIUM, ADL_LOW: rating de symbolAdlRisk.
- LOW_24H_QUOTE_VOLUME, WIDE_SPREAD, SHALLOW_BOOK: etiquetas calculadas con distribuciones observadas; los umbrales quedan pendientes.
- FUNDING_CAP_CHANGED, FUNDING_INTERVAL_CHANGED: cambio comunicado por fundingInfo.
- DELIST_ANNOUNCED, SUSPENDED, SETTLING, NOT_TRADING: estado/evento del contrato.
- OI_GAP, METRIC_STALE, DATA_DEGRADED: problemas de observación, no condiciones de mercado.

El rating ADL oficial se actualiza cada 30 minutos y considera concentración, profundidad, volatilidad, apalancamiento medio y utilización de margen. Almacenar el rating con su timestamp; un rating viejo no es actual.

### 4.4 Evitar sesgo de supervivencia

El conjunto de backtest no puede construirse consultando solo la lista vigente de exchangeInfo. Mantener una tabla append-only de eventos de universo:

symbol, pair, contract_type, event_type, effective_at_utc, observed_at_utc, source, source_url, raw_status, notes.

Eventos mínimos: LISTED, TRADING, SUSPENDED, SETTLING, DELIST_ANNOUNCED, DELISTED y UNKNOWN_STATUS.

Fuentes de reconstrucción: snapshots históricos de exchangeInfo desde el inicio de esta captura; directorios de Binance Public Data que conserven ficheros de símbolos retirados; anuncios oficiales de listado/deslistado y cambios de contrato. exchangeInfo por sí solo es el estado actual y no basta para reconstruir una lista histórica completa. Si las fechas no se pueden verificar, etiquetar HISTORY_INCOMPLETE y no inventar fecha de salida.

Para cada timestamp de backtest, la elegibilidad debe basarse en el estado efectivo en ese momento. Incluir contratos deslistados si existe histórico utilizable y conservar motivo/momento en que dejaron el universo.

## 5. Esquema de datasets y manifiesto

### 5.1 Estructura de almacenamiento propuesta

    data/
      futures_um/
        universe/
          exchange_info/
          universe_events.csv
          ticker_24hr/
          klines/<SYMBOL>/{1h,4h,1d}.csv
        deep_metrics/
          selected_symbols.json
          mark_price_klines/<SYMBOL>/<INTERVAL>.csv
          index_price_klines/<SYMBOL>/<INTERVAL>.csv
          premium_index_klines/<SYMBOL>/<INTERVAL>.csv
          funding_rate/<SYMBOL>.csv
          funding_info/
          open_interest_hist/<SYMBOL>.csv
          open_interest_snapshots/<SYMBOL>.csv
          basis/<SYMBOL>.csv
          global_long_short/<SYMBOL>.csv
          taker_long_short/<SYMBOL>.csv
          book_ticker/<SYMBOL>.csv
          depth_snapshots/<SYMBOL>/
      futures_manifest.json
      futures_data_status.md

La estructura es lógica; no obliga a guardar todos los ficheros en Git. Los nombres exactos y particionado temporal se congelarán después de medir volumen y probar el archivo público.

### 5.2 Campos normalizados mínimos

Toda observación debe incluir symbol, pair cuando proceda, contract_type, event_time_ms, event_time_utc, retrieved_at_utc, source_endpoint, source (solo BINANCE_REST o BINANCE_PUBLIC_DATA), schema_version y campos de calidad.

- **Klines de contrato:** open/close time, OHLC, volume original, quote asset volume, number of trades, taker-buy base volume y taker-buy quote volume. Preservar orden y semántica de campos Binance.
- **Mark/index/premium klines:** OHLC y timestamps de la serie correspondiente; no insertar volumen de contrato si el endpoint no lo devuelve.
- **Funding:** fundingTime, fundingRate, markPrice asociado, rateType si existe, intervalo efectivo de funding y timestamps de captura.
- **Open interest:** separar snapshot instantáneo (openInterest) de estadísticas por período (sumOpenInterest, sumOpenInterestValue). No mezclar contratos/base/quote units sin conservar el campo y unidad originales.
- **Basis:** futuresPrice, indexPrice, basis, basisRate, annualizedBasisRate, contractType, pair, timestamp y period.
- **Long/short global:** longShortRatio, longAccount, shortAccount, timestamp y period.
- **Taker:** buySellRatio, buyVol, sellVol, timestamp y period.
- **Libro:** lastUpdateId/timestamps, mid, best bid/ask, niveles bid/ask y límite de profundidad solicitado; separar snapshots de diffs WebSocket si se añade esa capacidad.
- **Universo/riesgo:** raw exchangeInfo, ticker 24h, bookTicker, métricas derivadas de depth, fechas onboard/delivery, filtros, estado y ADL rating con hora de observación.

Los ratios top-trader quedan excluidos explícitamente: no se usarán endpoints que requieran API key. No se incorporan velas 1m ni aggTrades. Las liquidaciones tampoco son requisito de Fase 1.

Los números monetarios/cantidades se conservarán sin truncamiento (string decimal de origen o conversión decimal exacta); no usar float binario como almacenamiento canónico. Los datos crudos y CSV/Parquet normalizado deben poder vincularse al mismo lote de ingestión.

### 5.3 Manifiesto

futures_manifest.json debe contener:

- schema_version, collector_version, commit SHA, generated_at_utc, binance_server_time_utc, checked_at_utc y market = "Binance USD-M Futures".
- api_key_used = false, trading_access_used = false, orders_sent = false.
- Configuración de endpoints/periodos/universo y hash SHA-256 del snapshot exchangeInfo.
- Por dataset/partición: path, símbolo, intervalo/periodo, primer/último timestamp, filas, bytes, SHA-256, source, retrieved_at, estado de calidad y huecos.
- Resumen de frescura por familia, estado HEALTHY/DEGRADED/STALE/BLOCKED, errores/reintentos y motivos de exclusión.
- Identificador del lote y hash de archivos originales; guardar checksum público del ZIP cuando Binance lo publique y registrar el resultado de su verificación.

No publicar manifiesto de éxito si faltan datasets obligatorios para el alcance declarado. Puede publicarse snapshot parcial, pero debe etiquetarse DEGRADED y enumerar exactamente símbolos/series ausentes.

### 5.4 Data gate y frescura propuesta

El gate de derivados debe validar hashes, esquema, campos, unidades, timezone, duplicados, monotonicidad, consistencia de claves, alineación por período, timestamps futuros, cobertura del universo y estado del contrato. Comparar la hora del runner con /fapi/v1/time cuando REST haya superado el diagnóstico.

Umbrales de partida **propuestos para probar**, no umbrales operativos ya aprobados:

| Familia | Frescura propuesta | Razón |
|---|---:|---|
| Última vela de contrato 1h | ≤75 min | Reutiliza el control existente como referencia de datos; no cambia estrategia alguna. |
| Mark/index/premium 1h | ≤75 min y cierre alineado con kline de contrato | Evita comparar barras de horas distintas. |
| Métricas 15m (OI hist, basis, global L/S, taker) | ≤30 min para dos períodos | Detecta que el endpoint de ventana corta dejó de actualizarse. |
| Snapshot mark/index/funding actual y bookTicker | ≤60 s al capturarse | Son datos puntuales; no se deben reutilizar como realtime. |
| Depth de la shortlist | ≤60 s para etiquetar liquidez actual | El libro cambia rápidamente; no sirve como liquidez histórica fuera del timestamp. |
| exchangeInfo/universe | ≤24 h | Estados, filtros y contratos pueden cambiar. |
| ADL risk | ≤60 min | Se actualiza cada 30 min; duplicar ese intervalo deja margen de retraso. |

Para 4h/1d, comprobar que la última barra usada está cerrada según hora del servidor y corresponde al último cierre esperado; no bloquear por exigir que una vela diaria se actualice cada hora. Confirmar los límites definitivos con datos reales y calendario efectivo antes de congelarlos.

Un override de datos obsoletos, si en el futuro se habilita en una herramienta puramente histórica, debe ser opt-in, estar ausente de workflows automáticos por defecto y registrar requested, used, motivos y edades por dataset. No puede relajar hash, calidad, alineación, timezone ni rechazo de timestamps futuros.

### 5.5 Estimación de tamaño y almacenamiento

La estimación previa por 25/100/250 símbolos se debe recalcular con el universo real y la nueva separación de cobertura. Como orden de magnitud, 7 años de klines 1h/4h/1d generan ~79.000 barras por símbolo y familia. La captura base para todo el universo incluye OHLCV 1h/4h/1d y snapshots ligeros (exchangeInfo/ticker 24h); mark/index/premium y métricas profundas se limitan inicialmente a la shortlist de 25–50 contratos.

**No se ha medido todavía el volumen de archivos reales.** Antes de aprobar un bucket se medirá, con al menos 3 muestras (contrato líquido, contrato de menor liquidez y contrato deslistado), tamaño CSV/Parquet, tamaño gzip/zstd, bytes por día/mes, cantidad de objetos, crecimiento de retención y coste de recuperar un año de datos. Proyectar:
- Base: número real de perpetuos USDT × klines 1h/4h/1d + snapshots de universo.
- Profundo: 25–50 símbolos × frecuencia aprobada de OI/basis/funding/ratios/taker/book.
- Crecimiento de nuevos contratos, retención y copias/versiones.

**Propuesta barata/gratuita a evaluar, sin elegir proveedor todavía:**

| Opción | Cuota gratuita/precio oficial consultado 16/12/2026 | Ventajas | Secretos/variables que exigiría el futuro uploader |
|---|---|---|---|
| **Cloudflare R2 Standard (preferida para prueba)** | 10 GB-month, 1 millón de operaciones Class A y 10 millones Class B por mes; egress gratuito. Sobre cuota, el precio estándar pasa a USD 0,0185/GB-month para altas nuevas desde 01/01/2027; suscripciones existentes conservan USD 0,015 hasta 15/03/2027. | API S3 compatible, sin egress, cuota gratuita suficiente para medir una muestra inicial. | Secretos: R2_ACCESS_KEY_ID y R2_SECRET_ACCESS_KEY. Variables no secretas: R2_ACCOUNT_ID, R2_BUCKET, R2_ENDPOINT y R2_REGION=auto. Crear credencial Object Read & Write limitada a un bucket/prefijo, no una clave global de cuenta. |
| **Backblaze B2 Standard (alternativa)** | Primeros 10 GB gratuitos; tarifa publicada desde USD 6,95/TB/mes; egress gratuito hasta 3× el almacenamiento mensual promedio y luego USD 0,01/GB según la página de precios vigente. | S3-compatible y coste de almacenamiento bajo; útil como comparación real de coste. | Secretos: B2_APPLICATION_KEY_ID y B2_APPLICATION_KEY. Variables: bucket, endpoint y región. Clave limitada al bucket y permisos mínimos. |

R2 documenta la API compatible con S3 y la generación de Access Key ID/Secret Access Key limitadas a buckets específicos; B2 requiere Application Key ID/Application Key. Las credenciales no se crearán ahora. Si en el futuro se aprueba R2/B2, se guardarán en GitHub Actions Secrets/Environment protegidos, nunca en el repositorio, logs ni artifacts; variables como account ID, bucket y endpoint se guardarán como configuración no secreta. El workflow de diagnóstico actual no requiere ninguno de estos secretos.

Política de repositorio:
- GitHub main: código, tests y documentación.
- GitHub market-data: manifiesto pequeño, informes de salud, snapshots pequeños y metadatos del universo. No subir datasets grandes ni históricos acumulativos.
- Almacenamiento de objetos externo con versionado/lifecycle para CSV/Parquet/ZIP; en Git guardar solo índice lógico, tamaño, ETag/checksum y SHA-256.
- No usar Git LFS ni commits diarios de varios GB como archivo principal. Medir antes de elegir y aprobar un presupuesto/tope de gasto y política de retención.


## 6. Frecuencia, límites y recuperación de errores

Frecuencias de diseño para una futura etapa de captura, pendientes de aprobación posterior al diagnóstico:

| Trabajo | Cobertura | Cadencia de diseño | Observaciones |
|---|---|---|---|
| exchangeInfo y eventos del universo | Todos los perpetuos USDT | Diario y al detectar cambios | Snapshot completo append-only para identificar altas, suspensiones y deslistados. |
| ticker/24hr | Todos los perpetuos USDT | Cada 15–60 min a evaluar | Solicitar conjunto completo en una petición si el endpoint lo admite; conservar quoteVolume, priceChangePercent y trade count. |
| Klines contrato 1h/4h/1d | Todos los perpetuos USDT | Después de cada cierre del intervalo | Sin 1m ni aggTrades. Verificar peso/coste antes de congelar la cadencia. |
| Mark/index/premium klines | Shortlist de 25–50 | 1h/4h/1d al cierre, si se confirma su valor/coste | No ampliar a todo el universo sin medir pesos y storage. |
| OI hist, basis, global L/S y taker | Shortlist de 25–50 | Cada 15 min, período 15m, sujeto a límite y continuidad | Captura prioritaria por retención REST de solo 30 días. |
| openInterest, premiumIndex y funding | Shortlist de 25–50 | 15–60 min o según actualización real | Snapshot/último funding; no fingir histórico continuo donde el endpoint no lo entrega. |
| bookTicker y depth | Shortlist de 25–50 | bookTicker 1–5 min; depth 5–15 min para muestra reducida | Los datos son snapshots, no archivo de order-book completo. |
| Captura bajo demanda | Cualquier símbolo que dispare un evento | Tras el evento, consultar historial disponible y comenzar observación adicional | Ejemplo: variación porcentual grande en 24h o aumento atípico de volumen. Los umbrales se decidirán tras medir distribuciones; no quedan fijados aquí. Cuando se dispare el evento, consultar retrospectivamente la ventana rodante de hasta 30 días que documentan los endpoints OI hist, basis, global long/short y taker ratio; paginar por timestamp respetando el máximo de 500 registros por respuesta y guardar el backfill con su hora de captura. Si el evento se detecta fuera de la retención o la paginación deja huecos, marcar HISTORY_INCOMPLETE y no inventar registros. |
| Backfill de archivo oficial | Todos los símbolos/intervalos con objeto disponible | Diario para archivos diarios; reconciliación mensual | Verificar existencia y checksum antes de confirmar cobertura. |

La shortlist profunda se recalcula de forma reproducible usando quoteVolume 24h en USDT como ranking inicial y se registra en selected_symbols.json; el tamaño operativo queda entre 25 y 50 símbolos. Es un ranking para priorizar recolección, no filtro de trading. Un evento de alerta puede añadir temporalmente un símbolo fuera de la shortlist; registrar motivo, hora de entrada y salida de la lista.

El scheduler de GitHub Actions no es un reloj de mercado. Sus horarios pueden retrasarse; una cadencia configurada a 15 min no garantiza captura cada 15 min. Si no se demuestra continuidad para métricas de ventana corta, reducir el alcance o, tras aprobación, evaluar un colector persistente en región permitida. No declarar completa una serie con huecos.

Gestión de límites:

- Leer rateLimits de exchangeInfo y vigilar X-MBX-USED-WEIGHT-*; respetar pesos específicos.
- Para fundingRate, la documentación actual especifica límite compartido de 500 peticiones/5 min/IP con fundingInfo cuando limit ≤200, y 100/5 min cuando limit >200; limit máximo 1.000.
- Para OI hist, basis, ratios y taker, la documentación muestra peso IP 0, límite específico por endpoint y máximos de filas; peso cero no permite concurrencia ilimitada.
- HTTP 429: parar y respetar Retry-After, aplicar backoff y reducir concurrencia. HTTP 418: suspender peticiones hasta fin del ban indicado; no reintentar en bucle. Incumplimientos repetidos pueden extender el bloqueo.
- HTTP 403/451 o fallo DNS/TLS: clasificar como bloqueo de red/región/WAF a investigar; no rotar IPs para eludirlo.
- 5xx/timeouts: reintentos limitados con backoff exponencial y jitter para GET idempotente; registrar request, respuesta y recuperación. No convertir 5xx en ceros.
- Respuestas vacías: distinguir “sin observación” de “cero real”; en OI hist, Binance advierte que períodos sin trades pueden no incluir fila.
- Persistir checkpoint por endpoint/símbolo/periodo y reanudar desde último timestamp confirmado; escribir temporalmente y publicar solo cuando hash y validación del lote estén completos.
- Alertar en métricas de ventana corta si último punto excede frescura. Una respuesta parcial no debe sobrescribir dato válido.

## 7. Límites de GitHub Actions y datos en tiempo real

GitHub-hosted jobs tienen un límite documentado de ejecución de 6 horas. Un job que permanezca conectado a WebSocket termina al alcanzar el límite; Actions funciona por ejecuciones programadas/eventos, no como garantía 24/7. Es apropiado para backfill batch, validación, descarga de archivos y recolecciones periódicas con tolerancia a retrasos; no es la base apropiada para capturar eventos continuamente.

El stream público USDⓈ-M !forceOrder@arr es un **snapshot parcial**: como máximo emite la orden de liquidación más grande por símbolo dentro de cada ventana de 1.000 ms y no emite evento cuando no hay orden en esa ventana. No representa todas las liquidaciones. **Las liquidaciones no son requisito de Fase 1** y no se añadirá stream, endpoint ni infraestructura para ellas en esta etapa. La captura realtime de liquidaciones queda fuera del alcance explícitamente aprobado.

Si en otra fase se solicitara captura continua de otros streams públicos, se requeriría un proceso WebSocket persistente y autorizado, separado de workflows batch, con reconexión, control de secuencias, persistencia append-only, heartbeat independiente y gestión de backpressure. No se implementa ni se evalúa ahora.

## 8. Plan de pruebas

1. **Conectividad:** workflow manual en runner real; DNS, TLS, REST time, status y duración; archivo público por separado. Capturar fallo sin reintentos persistentes.
2. **Contratos API:** fixtures congeladas de exchangeInfo, klines, mark/index/premium, funding, OI, basis, ratios, taker, ticker, depth y ADL; validar tipos/campos.
3. **Historial:** paginación sin solapamiento perdido/duplicado; primer/último timestamp; endpoint con solo 30 días; cobertura ausente sin filas inventadas.
4. **Archivo público:** verificar ZIP/checksum; columnas, timestamps y comparación REST vs archive en muestra.
5. **Integridad:** SHA-256, manifiesto, tamaño/filas, orden temporal, claves únicas, decimales, unidades y UTC.
6. **Data gate:** stale, futuro, skew, duplicados, gaps, símbolos no alineados, contrato no vigente, metadata caducada y snapshot parcial; no producir salida HEALTHY.
7. **Rate limit/error handling:** simulaciones 429 con Retry-After, 418, 403/451, 5xx, timeout, JSON inválido, vacío y reintento idempotente.
8. **Universo:** contrato reciente, activo, suspendido y deslistado; backtest histórico no limitado a contratos vigentes.
9. **Storage:** restaurar lote desde objeto externo usando manifest/hash; verificar que Git no recibe grandes archivos.
10. **No-trading:** revisión estática asegura que colector solo tiene GET público aprobado, sin órdenes, secretos ni llamadas de cuenta.

## 9. Criterios de aceptación propuestos para Fase 1

- Diagnóstico manual ejecutado desde el runner objetivo y evidencia JSON archivada. Acceso REST aprobado o Plan B documentado; no asumir conectividad.
- Para cada endpoint requerido, contrato de respuesta y límite/retención verificados por petición real. No habilitar polling global sobre endpoints no probados.
- Universo completo de perpetuos USDT con snapshots de exchangeInfo/ticker 24h y klines 1h/4h/1d; backfill oficial probado, checksums y cobertura por símbolo/intervalo reportada.
- Cobertura profunda continua de 25–50 contratos priorizados inicialmente por quoteVolume 24h; mark/index/premium, OI, funding, basis, global L/S, taker y datos de libro según cadencias aprobadas.
- Captura bajo demanda de símbolos fuera de la shortlist cuando disparen un evento de observación aprobado; los huecos deben quedar identificados y no se rellenan con cero.
- Recolección prospectiva de OI hist, basis, global L/S y taker durante al menos 30 días para cada símbolo incluido en la shortlist profunda continua. Los huecos se cuantifican; no se rellenan.
- Snapshots diarios del universo y eventos de listado/deslistado; fixtures de contrato deslistado cubiertas por tests; fechas sin evidencia etiquetadas como incompletas.
- Manifiesto con schema/version, timestamps, hashes, frescura, calidad y origen por dataset; data gate bloquea datos obsoletos, corruptos, futuros o desalineados.
- Tests unitarios y de integración pasan en CI. Logs e informe reproducible resumen endpoints, requests, límites, filas, tamaños, cobertura y errores.
- Siete días consecutivos de workflows batch programados exitosos para datasets con cadencia diaria/horaria y monitor operativo. Para métricas limitadas a 30 días, la cobertura prospectiva debe acumularse antes de declararlas completas.
- Sin modificaciones a reglas, estrategias, costes, parámetros de riesgo ni workflows Spot existentes; sin claves Binance y sin órdenes.
- Dataset completo con política de almacenamiento/restauración aprobada; no publicar datasets grandes ni históricos acumulativos en Git.
- Sin 1m, aggTrades, top-trader ratios ni liquidaciones en esta fase.

## 10. Decisiones que permanecen abiertas

Las siguientes decisiones del operador ya están resueltas:

- Fuente: solo Binance REST y Binance Public Data oficial; no se utilizarán proveedores de datos externos.
- Conectividad: diagnóstico de GitHub-hosted mostró HTTP 451; fapi.binance.com queda **NO UTILIZABLE DESDE GITHUB-HOSTED**. No se intenta evadir la restricción.
- Plan B fase A: inventario y backfill batch de archivos oficiales efectivamente listados y verificados.
- Plan B fase B: colector vivo en ubicación permitida solo se podrá evaluar después de revisar el inventario y con aprobación expresa posterior.
- Universo, métricas profundas, top-trader ratios, intervalos 1h/4h/1d, almacenamiento y exclusión de liquidaciones continúan conforme a las decisiones previas. No se cambian reglas, estrategias, costes ni riesgo.

Después del inventario, las decisiones todavía abiertas serán:

1. Cuáles de los prefijos y archivos realmente existen por símbolo/intervalo; cobertura histórica first/last, huecos, tamaños y checksum.
2. Si las columnas y resolución observadas de metrics y fundingRate tienen semántica suficientemente fiable para su uso; en especial, el comportamiento temporal de create_time y la presencia de republicaciones.
3. Si fundingRate diario existe; la evidencia documental actual solo permite confirmar una observación de archivo mensual reportada en #495.
4. Qué backfill batch concreto tiene suficiente calidad/cobertura para el uso de investigación; no declarar completo lo que no se haya enumerado y verificado.
5. Solo después, si tiene sentido presentar una propuesta aparte de colector en vivo en ubicación permitida. Requiere aprobación expresa y todas las mitigaciones de la sección 2.4.
6. La elección de almacenamiento externo, cadencias y filtros permanece pendiente de medir volumen/cobertura; este PR no configura storage ni cambia dichos parámetros.

## 11. Fuentes oficiales consultadas (18/12/2026 UTC)

1. [Binance USDⓈ-M Futures — General API Information](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info) — host REST fapi.binance.com, timestamps y códigos HTTP.
2. [Binance USDⓈ-M Futures — Market Data REST API](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api) — endpoint de hora, exchangeInfo, klines, mark/index/premium, funding, OI, basis, ratios, ticker, depth, ADL risk y límites específicos.
3. [Binance Public Data — README](https://github.com/binance/binance-public-data) — organización de datos diarios/mensuales, checksums, klines/trades y cadencia de publicación.
4. [Binance Public Data — Python helpers](https://github.com/binance/binance-public-data/blob/master/python/README.md) — herramientas de descarga USD-M indexPriceKlines, markPriceKlines y premiumPriceKlines desde 2020-01-01.
5. [Binance USDⓈ-M Futures — Change Log](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/change-log) — cambios WebSocket y streams de liquidación.
6. [Binance — How Binance Fights to Keep People in Blocked Jurisdictions Off Our Platform](https://www.binance.com/en/blog/leadership/1942426221780409327) — Binance describe controles por jurisdicción y uso de IP para restringir acceso a Binance.com; no prueba por sí solo el bloqueo del endpoint público fapi.
7. [GitHub Actions — Secure use reference](https://docs.github.com/en/actions/reference/security/secure-use) y [Adding self-hosted runners](https://docs.github.com/en/actions/how-tos/manage-runners/self-hosted-runners/add-runners) — riesgos de runners persistentes en repositorios públicos y recomendación de repositorios privados.
8. [Cloudflare R2 — Pricing](https://developers.cloudflare.com/r2/pricing/) — cuota gratuita, operaciones, egress y precios consultados el 16/12/2026.
9. [Cloudflare R2 — S3 API credentials](https://developers.cloudflare.com/r2/get-started/s3/) — scope de permisos por bucket, Access Key ID, Secret Access Key y endpoint.
10. [Backblaze B2 — Pricing](https://www.backblaze.com/cloud-storage/pricing) — primeros 10 GB gratuitos, precio publicado y egress incluido.
11. [GitHub Actions — Usage limits](https://docs.github.com/en/actions/reference/limits) — límites de ejecución de jobs GitHub-hosted y self-hosted.


12. [Binance Public Data — README oficial](https://github.com/binance/binance-public-data) — estructura diaria/mensual, USD-M klines y CHECKSUM.
13. [Binance Public Data — Python README](https://github.com/binance/binance-public-data/blob/master/python/README.md) — helpers oficiales USD-M para klines, indexPriceKlines, markPriceKlines y premiumPriceKlines.
14. [Binance Public Data — Issue #211](https://github.com/binance/binance-public-data/issues/211) — muestra de prefijo daily/metrics y columnas publicadas por el usuario; no sustituye a un contrato formal de esquema.
15. [Binance Public Data — Issue #558](https://github.com/binance/binance-public-data/issues/558) y [Issue #491](https://github.com/binance/binance-public-data/issues/491) — reportes de usuarios sobre republicaciones de metrics y cambios de convención de create_time; obligan a validar timestamps por archivo.
16. [Binance Public Data — Issue #495](https://github.com/binance/binance-public-data/issues/495) — observación de rutas mensuales fundingRate y comprobación de sidecars CHECKSUM por el autor; no confirma publicación diaria ni un schema formal.
17. [Binance Public Data — Issue #511](https://github.com/binance/binance-public-data/issues/511) — respuesta de un colaborador: el hostname S3 regional no es un endpoint soportado; se debe utilizar data.binance.vision y seguir los términos de automatización.
18. [Binance — anuncio de perpetuos USDⓈ-M de diciembre 2026](https://www.binance.com/en/support/announcement/detail/13229760a8d2412eb063f6005c3229f8) — lanzamiento de DAMDUSDT el 2026-12-08, utilizado como ejemplo de contrato reciente.
19. [Binance USDⓈ-M Futures — Market Data REST API](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data) — estructuras posicionales de 12 campos para klines, mark-price, index-price y premium-index klines. La documentación REST describe la respuesta API; el archivo se verificará de forma independiente.
20. [Diagnóstico de conectividad USD-M, run #1](https://github.com/AegisTensor/btc-sol-quant-data/actions/runs/49943288083) — evidencia runtime observada el 2026-12-17 UTC desde runner GitHub-hosted us-west-2; HTTP 451 para fapi y HTTP 200 en data.binance.vision.


Las rutas y límites son una lectura de la documentación vigente en la fecha indicada; Binance puede cambiarlos. La implementación debe volver a comprobar el catálogo oficial y registrar resultados efectivos antes de consumir un endpoint.
