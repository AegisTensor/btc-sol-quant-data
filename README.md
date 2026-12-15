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
