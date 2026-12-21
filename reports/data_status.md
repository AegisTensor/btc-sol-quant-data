# Estado de datos BTC/ETH/SOL/XRP

- Generado UTC: 2026-12-21T15:58:22.591902+00:00
- Hora Binance UTC: 2026-12-21T15:58:22.519000+00:00
- Fuente: https://data-api.binance.vision
- Mercado: Binance Spot
- API Key: no utilizada
- Permisos de trading: no utilizados

| Dataset | Velas | Último cierre UTC | Frescura | Huecos | Huecos por halt | Huecos sin explicar | Recuperadas | OHLC inválidas | Cierres acortados por halt | Cierres anómalos sin explicar | Estado |
|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| BTCUSDT_1h | 34814 | 2026-12-21T14:59:59.999000+00:00 | CURRENT | 1 | 1 | 0 | 0 | 0 | 1 | 0 | KNOWN_MARKET_HALT |
| BTCUSDT_4h | 8703 | 2026-12-21T11:59:59.999000+00:00 | CURRENT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | HEALTHY |
| BTCUSDT_1d | 1450 | 2026-12-20T23:59:59.999000+00:00 | CURRENT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | HEALTHY |
| ETHUSDT_1h | 34814 | 2026-12-21T14:59:59.999000+00:00 | CURRENT | 1 | 1 | 0 | 0 | 0 | 1 | 0 | KNOWN_MARKET_HALT |
| ETHUSDT_4h | 8703 | 2026-12-21T11:59:59.999000+00:00 | CURRENT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | HEALTHY |
| ETHUSDT_1d | 1450 | 2026-12-20T23:59:59.999000+00:00 | CURRENT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | HEALTHY |
| SOLUSDT_1h | 34814 | 2026-12-21T14:59:59.999000+00:00 | CURRENT | 1 | 1 | 0 | 0 | 0 | 1 | 0 | KNOWN_MARKET_HALT |
| SOLUSDT_4h | 8703 | 2026-12-21T11:59:59.999000+00:00 | CURRENT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | HEALTHY |
| SOLUSDT_1d | 1450 | 2026-12-20T23:59:59.999000+00:00 | CURRENT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | HEALTHY |
| XRPUSDT_1h | 34814 | 2026-12-21T14:59:59.999000+00:00 | CURRENT | 1 | 1 | 0 | 0 | 0 | 1 | 0 | KNOWN_MARKET_HALT |
| XRPUSDT_4h | 8703 | 2026-12-21T11:59:59.999000+00:00 | CURRENT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | HEALTHY |
| XRPUSDT_1d | 1450 | 2026-12-20T23:59:59.999000+00:00 | CURRENT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | HEALTHY |

## Interrupciones de mercado conocidas
- binance-spot-trading-halt-2023-03-24: Binance Spot, desde 2023-03-24T11:28:00Z hasta 2023-03-24T14:00:00Z. Spot trading was suspended after a matching-engine bug involving trailing-stop orders; trading resumed at 14:00 UTC.
  - Fuente: [Binance official incident explanation](https://www.binance.com/en/blog/from-our-ceo/6789340645608890113)
  - Fuente: [Binance official maintenance-complete announcement](https://www.binance.com/en/support/announcement/detail/813a31506e9f478ea8c1058b425df87a)
  - Fuente: [Binance Public Data maintainer confirmation](https://github.com/binance/binance-public-data/issues/501)
  - Fuente: [Binance Public Data maintainer confirmation of truncated kline close_time](https://github.com/binance/binance-public-data/issues/505)

## Advertencias
- Los huecos que coinciden íntegramente con una interrupción documentada se clasifican como KNOWN_MARKET_HALT y no se reintentan.
- Nunca se crean velas sintéticas ni se arrastran precios a través de una interrupción.
- Los huecos y cierres anómalos que no estén cubiertos por un evento conocido permanecen DEGRADED.
- Para indicadores y backtests temporales, respetar los huecos y la discontinuidad en la reanudación del mercado.
- La frescura se compara con la última vela que debería estar cerrada según la hora del servidor Binance.
- Revisar manifest.json, las fuentes de los eventos y los hashes SHA-256 antes de backtesting.
