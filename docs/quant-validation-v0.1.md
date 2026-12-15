# Diagnósticos cronológicos y de costes — v0.1

## Qué ejecuta

scripts/quant_validation.py ejecuta tres simulaciones independientes de las reglas congeladas de quant_engine v0.1:

1. **Desarrollo retrospectivo:** señales con fecha 2023-01-01 a 2024-12-31 UTC, costes base.
2. **Período histórico posterior:** señales desde 2025-01-01 UTC hasta la última vela 1H cerrada disponible, costes base.
3. **Estrés de costes:** mismo período desde 2025-01-01, comisión base y supuestos adversos más altos (half-spread mínimo 5 bps por lado y slippage mínimo 10 bps por lado).

Los indicadores se calculan con el histórico disponible anterior a cada señal, pero no se permite abrir operaciones antes del inicio de cada ventana. Cada activo/estrategia empieza de nuevo con equity virtual independiente.

## Advertencia esencial sobre la interpretación

Este informe está etiquetado como RETROSPECTIVE_DIAGNOSTIC_NOT_CLEAN_OOS. El backtest del período completo 2023–2026 ya se había inspeccionado antes de crear estos cortes; por tanto, el período 2025+ **no es un holdout intacto** ni una prueba prospectiva. Sirve para desglosar regímenes temporales y sensibilidad a costes, no para declarar ventaja estadística fuera de muestra.

Para obtener un test prospectivo válido se debe congelar el código, parámetros, reglas de entrada/salida, costes y criterios de evaluación, y luego registrar señales futuras en paper trading antes de revisar sus resultados.

## No es walk-forward con optimización

No se seleccionan parámetros en 2023–2024 ni se reoptimizan periódicamente. No se usa el futuro para calcular indicadores en el pasado, pero la comparación de ventanas sigue siendo retrospectiva. La etiqueta "desarrollo" no implica que exista un proceso formal de selección y validación de hiperparámetros.

## Costes

El escenario base usa los valores del backtest inicial (configurables): comisión 10 bps por lado, half-spread 2 bps por lado y slippage adverso 3 bps por lado.

El estrés usa la comisión configurada y al menos 5 bps de half-spread y 10 bps de slippage por lado. No representa una estimación de la cuenta real del operador. Las comisiones, spread y ejecución efectiva deben medirse con datos propios o de mercado antes de estimar una expectativa operativa.

## Resultados

El JSON contiene los resultados por activo y estrategia, métricas anuales, supuestos de ejecución, hashes y calidad de las fuentes. El CSV registra las operaciones identificadas por ventana y escenario de coste.

No se suman los retornos de las simulaciones independientes como si fueran una cartera. La evaluación de cartera exige un motor separado que gestione efectivo compartido, posiciones simultáneas, correlación y exposición agregada.

## Ejecución

Desde GitHub: **Actions → Generate Quant Robustness Validation → Run workflow**.

Se publican en la rama market-data:

- reports/backtest_validation.json
- reports/backtest_validation_trades.csv

El workflow es manual y usa únicamente datos públicos de Binance Spot. No utiliza API keys, permisos privados ni ejecuta órdenes.
