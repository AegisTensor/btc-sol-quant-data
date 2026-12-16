# Quant Engine v0.1 — especificación

## Propósito y límites

El motor convierte los CSV de Binance Spot y el manifiesto de calidad en un informe JSON reproducible para BTCUSDT, ETHUSDT, SOLUSDT y XRPUSDT. El objetivo es evaluar configuraciones potenciales, no predecir precios ni ejecutar operaciones.

No utiliza claves API, permisos de cuenta ni endpoints privados. No envía órdenes.

## Datos requeridos

Se necesitan los doce CSV (cuatro activos por tres temporalidades) y `data/manifest.json`, generados por el pipeline en la rama `market-data`.

El motor verifica:
- Esquema y orden de columnas.
- Símbolo y temporalidad declarados.
- Timestamps alineados, estrictamente crecientes y sin duplicados.
- OHLC válidos y volúmenes no negativos.
- Hash SHA-256 y cantidad de filas contra el manifiesto.
- Calidad `HEALTHY` o `KNOWN_MARKET_HALT`.
- Etiqueta de frescura `CURRENT` calculada por el pipeline al descargar.
- Frescura recalculada en el momento de análisis: `generated_at_utc`, `binance_server_time_utc` y cierre de la última vela 1H deben ser timestamps ISO-8601 con zona horaria.
- Antigüedad máxima de 75 minutos para el manifiesto y para la última vela 1H cerrada de cada activo; tolerancia de reloj futuro de 120 segundos.
- Las cuatro últimas velas 1H deben cerrar en el mismo timestamp.

Un dataset `DEGRADED`, `STALE`, con hash distinto, incompleto, desalineado o con más de 75 minutos bloquea el análisis completo. La salida schema v2 incorpora `data_freshness`, `data_age_minutes`, edades por activo y `checked_at_utc`. El motor no sustituye ni repara datos.

### Tratamiento de huecos

Cuando falta una vela esperada, el motor divide la serie en segmentos y reinicia EMA, RSI y ATR al comienzo del siguiente segmento. No crea velas artificiales ni hace forward-fill. Se exige un mínimo de 50 velas contiguas para cada temporalidad.

## Temporalidades e indicadores

- 1H: temporalidad principal para evaluar el setup.
- 4H: confirmación de tendencia intermedia.
- 1D: contexto direccional.
- EMA 7, 25 y 50: EMA sembrada con la media simple del primer período.
- RSI 14: suavizado de Wilder.
- ATR 14: suavizado de Wilder sobre True Range.
- Soporte y resistencia: mínimo de lows y máximo de highs de las 20 velas anteriores; excluye la vela actual.
- Swing low: mínimo de low de las 10 velas anteriores.
- Relative volume: volumen de la vela actual dividido por la media de las 20 velas anteriores.
- Relative strength: ranking del retorno de 24 velas 1H entre los cuatro activos.

Tendencia:
- `BULLISH`: cierre por encima de EMA25 y EMA7 > EMA25 > EMA50.
- `BEARISH`: cierre por debajo de EMA25 y EMA7 < EMA25 < EMA50.
- `NEUTRAL`: cualquier otra combinación con historial suficiente.

## Reglas preliminares de estrategias

Las reglas son heurísticas v0.1, no tienen una tasa de acierto validada. Un candidato aparece solamente en el lado LONG, coherente con el alcance Spot actual.

**Momentum**
- Tendencia 1H `BULLISH`.
- RSI 14 entre 52 y 70.
- Cierre por encima de EMA7.
- Retorno de las últimas seis velas 1H positivo.
- Tendencias 4H y 1D no `BEARISH`.

**Breakout**
- Cierre 1H por encima de la resistencia previa de 20 velas por al menos 0,1%.
- Relative volume 20 al menos 1,2.
- RSI 14 entre 55 y 75.
- Tendencias 4H y 1D `BULLISH`.

**Mean reversion**
- RSI 14 igual o inferior a 32.
- Cierre no más de 1% por encima del soporte previo de 20 velas.
- Vela actual alcista y cierre superior al cierre anterior.
- Tendencias 4H y 1D no `BEARISH`.

**Relative strength**
- Mayor retorno positivo de 24 velas 1H dentro del universo.
- Tendencias 1H, 4H y 1D `BULLISH`.
- RSI 14 entre 50 y 70.

Las reglas pueden activarse simultáneamente. `LONG_CANDIDATE` significa que una o más condiciones se cumplieron; no es una orden, probabilidad de beneficio ni recomendación. `NO_LONG_SETUP` significa que no se activó ninguna regla en la última vela cerrada.

## Gestión de riesgo ilustrativa

Para cada candidato:
- Precio de referencia: cierre de la última vela 1H cerrada.
- Distancia de riesgo: máximo entre 1,5 × ATR14 y la distancia desde el precio de referencia hasta el swing low de 10 velas.
- Stop: precio de referencia menos la distancia de riesgo.
- Objetivo: precio de referencia más 2 × la distancia de riesgo (2R).
- Riesgo monetario opcional: capital indicado por el operador × porcentaje de riesgo (por defecto 1%).
- Cantidad: presupuesto de riesgo dividido por distancia de riesgo.
- Tope de notional: 100% del capital indicado, para no exceder el capital Spot disponible.

La cantidad es ilustrativa por activo. v0.1 no coordina la exposición total si varios activos generan candidatos al mismo tiempo. No incluye comisiones, spread, slippage, impacto de mercado, liquidez ni reglas de mínimos de Binance. No debe utilizarse como orden lista para ejecutar.

## Ejecución local

Desde la rama principal, descargar los datos desde la rama `market-data` sin mezclar sus commits con el historial de código:

~~~bash
git clone https://github.com/AegisTensor/btc-sol-quant-data.git
cd btc-sol-quant-data
git fetch origin market-data
mkdir -p /tmp/btc-sol-market-data
git archive origin/market-data data | tar -x -C /tmp/btc-sol-market-data
python3 scripts/quant_engine.py \
  --history-dir /tmp/btc-sol-market-data/data/history \
  --manifest /tmp/btc-sol-market-data/data/manifest.json
~~~

Para obtener dimensionamiento ilustrativo, se puede añadir capital en USDT:

~~~bash
python3 scripts/quant_engine.py \
  --history-dir /tmp/btc-sol-market-data/data/history \
  --manifest /tmp/btc-sol-market-data/data/manifest.json \
  --account-equity-usdt 12 \
  --risk-per-trade-pct 1
~~~

El ejemplo usa 12 USDT solo como entrada de cálculo, no como recomendación de capital o tamaño de cuenta.

El informe se escribe por defecto en `reports/quant_analysis.json`. Para cambiar el destino, usar `--output`.

También se puede generar sin instalar dependencias localmente desde **Actions → Generate Quant Research Report → Run workflow**. El workflow toma el snapshot actual de `market-data`, ejecuta las mismas validaciones y publica el JSON en `reports/quant_analysis.json` de esa rama. No recibe ni guarda el capital de la cuenta; el dimensionamiento con capital solo se calcula en una ejecución local que proporcione ese valor.

## Próximas fases antes de cualquier uso operativo

1. Revisar reglas y supuestos con ejemplos históricos.
2. Implementar backtesting sin look-ahead, con ejecución en la vela siguiente y costes realistas.
3. Separar entrenamiento, validación y test temporal (walk-forward); no optimizar con el conjunto de test.
4. Medir expectativa neta, profit factor, drawdown, exposición, rotación, sensibilidad a parámetros y resultados por activo/régimen.
5. Evaluar controles de riesgo a nivel de cartera y límites de pérdidas.
6. Crear la integración de solo lectura con la cuenta exclusiva de ChatGPT.

No se debe presentar v0.1 como un sistema rentable hasta que supere pruebas fuera de muestra y análisis de robustez.
