# BTC/ETH/SOL/XRP Quant Data Pipeline

Pipeline de solo lectura para recopilar y validar datos históricos de **Binance Spot** de `BTCUSDT`, `ETHUSDT`, `SOLUSDT` y `XRPUSDT` en temporalidades `1h`, `4h` y `1d`.

## Estructura de ramas

- **`main`**: código fuente, documentación, pruebas y workflows. Se protege con Pull Requests y el check `unit-tests`.
- **`market-data`**: CSV históricos, `latest.json`, `manifest.json` e informes. GitHub Actions actualiza esta rama automáticamente, sin hacer push a `main`.

Para consultar datos, selecciona la rama **market-data** y abre `data/`.

## Qué hace

- Actualización programada cada hora (minuto 17 UTC) y ejecución manual.
- Descarga BTCUSDT, ETHUSDT, SOLUSDT y XRPUSDT en 1h, 4h y 1d.
- Utiliza endpoints públicos de Binance; no requiere API Key ni acceso a una cuenta.
- No opera, no envía órdenes ni utiliza credenciales de trading.
- Excluye velas abiertas usando la hora del servidor de Binance.
- Detecta huecos históricos y vuelve a consultar solamente los rangos que no coinciden con interrupciones documentadas; nunca inventa velas.
- Clasifica por separado huecos y cierres abreviados causados por interrupciones verificadas del exchange.
- Valida OHLCV, timestamps, duplicados, anomalías y frescura.

## Interrupciones de mercado conocidas

El proyecto mantiene un registro versionado en `config/known_market_events.json`. Incluye la suspensión de trading Spot de Binance del **24 de marzo de 2023** por un error del motor de emparejamiento. Binance comunicó que el trading se reanudaría a las **14:00 UTC**; el equipo de Binance Public Data confirmó que el intervalo ausente y el cierre abreviado de la vela sin operaciones son esperados.

Para ese evento:

- Los intervalos cubiertos se clasifican como `KNOWN_MARKET_HALT`, no como fallos de descarga.
- La recuperación automática no vuelve a consultar huecos que el registro explique completamente.
- No se fabrican velas ni se hace forward-fill de precios.
- Los huecos y anomalías fuera de eventos confirmados siguen clasificándose como `DEGRADED`.
- Los consumidores de datos deben respetar el intervalo sin mercado y la discontinuidad de la reanudación al calcular indicadores y backtests.

El registro contiene las fuentes oficiales y la confirmación del mantenedor de Binance Public Data. No se debe añadir un evento sin evidencia verificable.

## Primer despliegue

Tras publicar el repositorio, abre **Actions** y ejecuta manualmente `Update Binance Spot Market Data`. El backfill inicial comienza en `2023-01-01` por defecto. Las siguientes ejecuciones recuperan datos nuevos y huecos detectados.

En la rama `market-data`, comprueba `reports/data_status.md` y revisa las marcas de tiempo antes de utilizar los datos en backtests.

## Seguridad

- No agregues claves API, tokens, contraseñas, claves privadas, frases semilla ni credenciales de exchange.
- No se utilizan secretos para consultar los endpoints públicos de Binance.
- El workflow publica datos solamente en la rama `market-data`.
- `main` requiere Pull Requests y el check de pruebas `unit-tests`.

## Limitaciones

Los datos OHLCV son históricos y no constituyen señales ni recomendaciones de inversión. Los cron de GitHub Actions pueden retrasarse; consulta siempre los timestamps y el estado de calidad.

No se incluye una licencia de reutilización. La publicación del código no concede por sí sola permisos adicionales de uso o redistribución.


## Motor cuantitativo de investigación (v0.1)

El repositorio incluye un motor reproducible de análisis para los cuatro activos y las tres temporalidades. Consulta la especificación completa en [docs/quant-engine-v0.1.md](docs/quant-engine-v0.1.md). Para configurar la cuenta exclusiva de ChatGPT, usa [docs/chatgpt-quant-analyst-instructions.md](docs/chatgpt-quant-analyst-instructions.md) como instrucciones del Proyecto.

- 1H como temporalidad principal; 4H y 1D como confirmaciones.
- EMA 7/25/50, RSI 14, ATR 14, soporte/resistencia y relative volume.
- Reglas heurísticas preliminares: momentum, breakout, mean reversion y relative strength.
- Data gate que exige hashes correctos, manifiesto consistente y datasets actuales.
- Reinicio de indicadores después de huecos; sin velas sintéticas.
- Stop/objetivo de referencia 1:2 y dimensionamiento ilustrativo opcional.

Ejecución: descargar los archivos de la rama `market-data` y correr `python3 scripts/quant_engine.py`. El resultado JSON se guarda en `reports/quant_analysis.json`. También se puede generar desde **Actions → Generate Quant Research Report → Run workflow**. Ese workflow toma el snapshot actual de `market-data`, ejecuta el data gate y publica `reports/quant_analysis.json` en esa rama. No recibe ni guarda el capital de la cuenta.

**Estado:** herramienta de investigación v0.1. Las reglas todavía no están validadas mediante backtesting fuera de muestra. No incorpora comisiones, spread ni slippage, no coordina riesgo de cartera y no ejecuta órdenes.


## Backtesting histórico (v0.1)

Se agregó un backtester LONG Spot para evaluar las cuatro reglas del motor con ejecución en la siguiente apertura 1H, confirmaciones 4H/1D solo cuando ya están cerradas, y supuestos separados de comisión, half-spread y slippage. Incluye tratamiento conservador de gaps y velas que tocan stop y objetivo en el mismo período.

Consulta docs/quant-backtest-v0.1.md. La ejecución desde **Actions → Generate Quant Backtest → Run workflow** publica reports/backtest_summary.json y reports/backtest_trades.csv en market-data.

**Importante:** cada activo/estrategia se simula con capital independiente. Los retornos no representan una cartera combinada ni demuestran rentabilidad futura. Las hipótesis de costes son ajustables y no equivalen a las condiciones exactas de una cuenta Binance.


## Diagnóstico cronológico y sensibilidad a costes

El workflow manual **Generate Quant Robustness Validation** compara 2023–2024 con el período histórico posterior desde 2025 y repite el segundo período bajo costes más elevados. Publica reports/backtest_validation.json y reports/backtest_validation_trades.csv en market-data.

Consulta docs/quant-validation-v0.1.md. Estos cortes son diagnósticos retrospectivos, **no un holdout limpio**: el informe de período completo ya había sido inspeccionado antes de definirlos. Para validar fuera de muestra será necesario congelar las reglas y observar señales futuras en paper trading.
