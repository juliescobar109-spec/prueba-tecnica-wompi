# Reto práctico: resumen de transacciones aprobadas por BIN y día

Script en Python que lee el archivo `transactions_50k.jsonl`, procesa las transacciones con tarjeta y genera una vista agregada en formato **Parquet** con la cantidad y el monto total de transacciones **aprobadas** por **BIN** y **día**.

## Estructura

```
├── data/raw/transactions_50k.zip                # Archivo de entrada (jsonl comprimido)
├── output/approved_summary_by_bin_day.parquet   # Vista generada
├── src/transactions_summary.py                  # Script principal
├── tests/test_transactions_summary.py           # Pruebas unitarias
├── requirements.txt
└── README.md
```

## Cómo ejecutarlo

Requiere Python 3.10 o superior.

```bash
python3 -m venv .venv
source .venv/bin/activate          # En Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Con las rutas por defecto (lee data/raw/transactions_50k.zip y escribe en output/)
python src/transactions_summary.py

# O indicando rutas explícitas (acepta .jsonl o .zip)
python src/transactions_summary.py \
  --input data/raw/transactions_50k.zip \
  --output output/approved_summary_by_bin_day.parquet
```

Pruebas:

```bash
pytest -q
```

Para revisar la salida:

```python
import pandas as pd
pd.read_parquet("output/approved_summary_by_bin_day.parquet").head()
```

## Esquema de salida

| Columna | Tipo | Descripción |
|---|---|---|
| `bin` | string | BIN de la tarjeta (`payment_method_type.extra.bin`). Se guarda como texto para no perder ceros a la izquierda. |
| `transaction_date` | date | Día de la transacción, tomado de `created_at`. |
| `approved_tx_count` | int64 | Cantidad de transacciones aprobadas. |
| `approved_amount_in_cents` | int64 | Monto total aprobado en centavos (valor exacto, misma unidad del origen). |
| `approved_amount` | decimal(20,2) | Monto total aprobado en unidades de moneda (`centavos / 100`), sin errores de punto flotante. |

Ejemplo:

| bin | transaction_date | approved_tx_count | approved_amount_in_cents | approved_amount |
|---|---|---|---|---|
| 231030 | 2024-04-01 | 1 | 28352749 | 283527.49 |
| 231030 | 2024-04-02 | 3 | 13007751 | 130077.51 |
| 231030 | 2024-04-03 | 3 | 26865765 | 268657.65 |

## Resultado con el archivo entregado

| Métrica | Valor |
|---|---|
| Registros leídos | 50.000 |
| Registros rechazados por calidad | 0 |
| Duplicados por `id` | 0 |
| Estados | APPROVED 42.427 · DECLINED 7.031 · ERROR 542 |
| Filas de la vista (BIN × día) | 21.529 |
| BINs distintos | 150 |
| Días | 181 (2024-04-01 a 2024-09-28) |
| Transacciones aprobadas | 42.427 |
| Monto total aprobado | 19.655.795.249,55 (1.965.579.524.955 centavos) |

## Cómo funciona

1. **Lectura**: recorre el archivo línea a línea (JSON Lines). Acepta el `.jsonl` directamente o el `.zip` que lo contiene.
2. **Validación y normalización** de cada registro. Un registro se descarta, y se cuenta en el log por motivo, si:
   - la línea no es JSON válido o está vacía;
   - falta `id` o `status`;
   - el BIN no tiene 6 a 8 dígitos numéricos;
   - `created_at` no tiene el formato `YYYY-MM-DD HH:MM:SS`;
   - `amount_in_cents` no es un entero mayor o igual a 0.

   El `status` se normaliza a mayúsculas y sin espacios.
3. **Deduplicación** por `id`: si una transacción aparece más de una vez, se conserva la versión con `updated_at` más reciente (su último estado).
4. **Agregación**: se filtran las transacciones `APPROVED` y se agrupan por `bin` y fecha de `created_at`.
5. **Escritura**: Parquet con esquema explícito y compresión Snappy.

## Idempotencia

Ejecutar el script dos veces con la misma entrada produce **exactamente el mismo archivo** (mismo hash SHA-256):

- La salida se **sobrescribe** completa, nunca se agrega a lo existente, así que no se duplican filas.
- El orden de las filas es determinístico (`bin`, `transaction_date`).
- El esquema es fijo y no se escribe metadata variable (sin fecha de ejecución ni índice de pandas).
- La escritura es **atómica**: se escribe en un archivo temporal y luego se reemplaza con `os.replace`, de modo que una falla a mitad de camino no deja un Parquet corrupto.
- La deduplicación por `id` hace que reprocesar registros repetidos tampoco cambie el resultado.

Hay una prueba (`test_idempotent_output`) que lo verifica.

## Supuestos

1. **Transacción aprobada** = `status == "APPROVED"`. `DECLINED` y `ERROR` no se suman.
2. **Día de la transacción** = fecha de `created_at` (momento en que se origina el pago), no `updated_at`.
3. **Zona horaria**: las fechas vienen sin zona horaria. Se asume que ya están en hora local del negocio (Colombia, UTC−5) y se usan tal cual, sin conversión.
4. **Montos**: `amount_in_cents` está en centavos de la moneda local (se asume COP; el archivo no trae moneda). Se suma en enteros para no perder precisión y se expone también en unidades con tipo decimal.
5. **BIN**: se toma de `payment_method_type.extra.bin` y se trata como texto. Se aceptan BINs de 6 a 8 dígitos; todos los del archivo son de 6.
6. **Duplicados**: el `id` identifica una transacción de forma única. Si se repite, gana la versión con `updated_at` más reciente. En el archivo entregado no hay `id` repetidos.
7. **Registros inválidos** se excluyen y se reportan en el log en vez de detener el proceso. En el archivo entregado no hubo ninguno.
8. Solo se agregan combinaciones BIN × día que tienen al menos una transacción aprobada (no se generan filas con 0).
