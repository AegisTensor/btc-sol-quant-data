# Quant Backtest v0.1 — especificación

## Objetivo

Medir cómo se habrían comportado históricamente las cuatro reglas LONG de quant_engine.py v0.1 sobre Binance Spot, sin usar información futura y descontando supuestos explícitos de ejecución. Es una simulación de investigación; no envía órdenes ni utiliza credenciales.

## Protocolo temporal y prevención de look-ahead

1. Cada señal se decide al cierre confirmado de una vela 1H.
2. La entrada se simula en la apertura de la siguiente vela 1H contigua. Nunca se utiliza el cierre de la vela que generó la señal como precio de ejecución.
3. En cada señal, 4H y 1D usan exclusivamente la última vela cuyo close_time_ms sea menor o igual al cierre de la vela 1H de decisión. Una vela superior todavía abierta no se puede consultar.
4. EMA, RSI y ATR se calculan hacia delante en orden cronológico y se reinician después de cada hueco. Se requieren 50 velas contiguas en cada temporalidad (1H, 4H y 1D) para habilitar las condiciones que dependen de ella.
5. Soporte y resistencia usan las 20 velas anteriores, excluyendo la vela de señal; el swing low usa las 10 velas anteriores.
6. Relative strength compara el retorno de 24 velas 1H de los cuatro activos sincronizados en el mismo timestamp.
7. Las señales de una vela anterior a un hueco no se ejecutan a través de ese hueco. Una posición ya abierta puede permanecer durante una interrupción; al reanudarse el mercado, un stop atravesado se ejecuta al precio de apertura disponible, con costes adversos.

## Ejecución simulada

- **Compra:** siguiente apertura 1H contigua, incrementada por half-spread y slippage adverso.
- **Comisión:** se aplica por separado a cada lado de la operación.
- **Stop:** distancia max(1.5 × ATR14 de la vela de señal, precio real de entrada menos swing low previo de 10 velas).
- **Objetivo:** 2R desde el precio de entrada.
- **Venta:** precio de stop/objetivo, reducido por half-spread y slippage; si el mercado abre por debajo del stop, se utiliza esa apertura (peor ejecución). Un gap por encima del objetivo se limita conservadoramente al precio objetivo.
- **Ambigüedad OHLC:** si la misma vela toca stop y objetivo y no hay forma de saber qué ocurrió primero, se contabiliza el stop.
- **Tamaño:** cada simulación comienza con 10.000 USDT (capital virtual del test, no saldo del usuario). El riesgo objetivo es 1% del equity de esa simulación y el notional no puede superar el efectivo disponible incluyendo comisión de entrada.
- Si una posición no se cerró al final del histórico, se marca a mercado como posición abierta y no se incluye en las estadísticas de operaciones cerradas.

### Costes predeterminados

| Supuesto | Valor por lado |
|---|---:|
| Comisión | 10 puntos básicos (0,10%) |
| Half-spread | 2 puntos básicos (0,02%) |
| Slippage adverso | 3 puntos básicos (0,03%) |

Son hipótesis configurables para el estudio, no una afirmación sobre la comisión real de la cuenta, el nivel VIP, descuentos BNB o spread observado. El half-spread y el slippage se aplican al precio; la comisión se calcula sobre el notional ejecutado.

## Diseño de las simulaciones y métricas

Se ejecuta un flujo independiente para cada combinación de activo y estrategia (4 activos × 4 estrategias). Una estrategia no comparte capital ni bloquea operaciones de otra estrategia, incluso sobre el mismo activo. Por tanto:

- Los retornos de las 16 simulaciones **no se pueden sumar** para afirmar el retorno de una cartera.
- Los totales por estrategia son métricas ponderadas por operación, no una curva de equity combinada.
- El drawdown se calcula sobre la equity después de cada operación cerrada, no sobre excursiones intrabar.

El informe incluye, cuando hay operaciones cerradas: cantidad de operaciones, porcentaje ganador, profit factor neto, expectativa neta en R, ganancia/pérdida promedio en R, duración media, racha máxima de pérdidas, retorno de la equity virtual, drawdown máximo y desglose por año de entrada. El CSV contiene el registro de operaciones para auditoría.

## Costes y limitaciones no modelados

No se simulan latencia, profundidad del libro, impacto de mercado más allá del slippage supuesto, fills parciales, órdenes rechazadas, filtros de cantidad/notional mínimos de Binance, precisión de tick/lot, conectividad ni diferencias reales de ejecución. No se optimizan parámetros ni se declara una validación fuera de muestra. Los resultados históricos pueden variar materialmente con las hipótesis de costes y no garantizan resultados futuros.

## Ejecución local

Desde la raíz del repositorio, con los datos extraídos de la rama market-data:

~~~
python3 scripts/quant_backtest.py \
  --history-dir /ruta/a/market-data/data/history \
  --manifest /ruta/a/market-data/data/manifest.json \
  --summary-output reports/backtest_summary.json \
  --trades-output reports/backtest_trades.csv \
  --initial-equity-usdt 10000 \
  --risk-per-trade-pct 1 \
  --fee-bps-per-side 10 \
  --half-spread-bps 2 \
  --slippage-bps-per-side 3
~~~

La ejecución reproduce el mismo data gate del motor principal: exige los 12 CSV, hashes SHA-256 coincidentes, manifiesto actual, estados HEALTHY/KNOWN_MARKET_HALT, y alineación de timestamps de todos los activos en cada temporalidad.

## Ejecución desde GitHub Actions

Abre **Actions → Generate Quant Backtest → Run workflow**. El workflow descarga un snapshot de market-data, ejecuta el backtest y publica:

- reports/backtest_summary.json
- reports/backtest_trades.csv

en la rama market-data.

La salida debe leerse junto con reports/data_status.md y data/manifest.json. Antes de considerar cualquier regla, comparar resultados por activo, estrategia y año, examinar las operaciones del CSV y repetir el estudio bajo costes más elevados. Un resultado positivo aislado no valida una ventaja estadística ni una meta diaria de rentabilidad.
