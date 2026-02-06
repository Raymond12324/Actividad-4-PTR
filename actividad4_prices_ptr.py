import csv
import time
import queue
import threading
import random
from dataclasses import dataclass
from typing import Optional

# =========================
# PARÁMETROS STR
# =========================
DEADLINE = 1.5            # segundos máximos permitidos para procesar un evento
TICK_INTERVAL = 0.1       # cada cuánto "liberamos" eventos del CSV (simula tiempo real)
CSV_PATH = "prices.csv"   # ponga aquí la ruta si está en otra carpeta

event_buffer = queue.Queue()
stop_flag = threading.Event()

stats = {
    "rows_read": 0,
    "events_generated": 0,
    "events_processed": 0,
    "on_time": 0,
    "missed_deadline": 0,
    "bad_rows": 0
}

@dataclass
class PriceEvent:
    asset: str
    price_usd: float
    arrival_time: float
    csv_timestamp: str

def parse_row(row: dict) -> Optional[PriceEvent]:
    """
    Convierte una fila del CSV a un evento válido.
    Si la fila está mala, retorna None (detección de errores).
    """
    try:
        csv_ts = (row.get("timestamp") or "").strip()
        asset = (row.get("asset") or "").strip().lower()
        price_str = (row.get("price_usd") or "").strip()

        if not csv_ts or not asset or not price_str:
            return None

        price = float(price_str)
        return PriceEvent(asset=asset, price_usd=price, arrival_time=time.time(), csv_timestamp=csv_ts)
    except Exception:
        return None

# =========================
# GENERADOR DE EVENTOS (desde CSV)
# =========================
def event_generator_from_csv():
    try:
        with open(CSV_PATH, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)

            for row in reader:
                if stop_flag.is_set():
                    break

                stats["rows_read"] += 1
                event = parse_row(row)

                if event is None:
                    stats["bad_rows"] += 1
                    print(f"[GENERADOR] Fila inválida (saltada): {row}")
                    continue

                event_buffer.put(event)
                stats["events_generated"] += 1
                print(f"[GENERADOR] Evento {event.asset.upper()} generado (${event.price_usd}) | ts={event.csv_timestamp}")

                # Simula llegada periódica de ticks (tiempo real)
                time.sleep(TICK_INTERVAL)

    except FileNotFoundError:
        print(f"[ERROR] No se encontró el archivo CSV: {CSV_PATH}")
    except Exception as e:
        print(f"[ERROR] Problema leyendo el CSV: {e}")
    finally:
        # Sentinel para cerrar el procesador
        event_buffer.put(None)

# =========================
# PROCESADOR STR
# =========================
def real_time_processor():
    while True:
        event = event_buffer.get()
        if event is None:
            event_buffer.task_done()
            break

        start = time.time()

        # Simulación de carga de procesamiento (para que existan misses)
        # Ajuste el rango si quiere más/menos "FUERA DE TIEMPO"
        time.sleep(random.uniform(0.10, 0.55))

        finish = time.time()
        response_time = finish - event.arrival_time
        stats["events_processed"] += 1

        if response_time <= DEADLINE:
            stats["on_time"] += 1
            status = "A TIEMPO"
        else:
            stats["missed_deadline"] += 1
            status = "FUERA DE TIEMPO"

        print(f"[STR] {event.asset.upper()} ${event.price_usd} -> {status} ({response_time:.3f}s) | csv_ts={event.csv_timestamp}")
        event_buffer.task_done()

# =========================
# MAIN
# =========================
if __name__ == "__main__":
    print("Iniciando STR con datos desde CSV (sin API)\n")
    print(f"CSV: {CSV_PATH} | DEADLINE={DEADLINE}s | TICK_INTERVAL={TICK_INTERVAL}s\n")

    t_gen = threading.Thread(target=event_generator_from_csv, name="CSVGenerator")
    t_proc = threading.Thread(target=real_time_processor, name="RTProcessor")

    t_gen.start()
    t_proc.start()

    t_gen.join()
    event_buffer.join()
    t_proc.join()

    print("\nSistema finalizado.\n")
    print("===== RESUMEN =====")
    print(f"Filas leídas:         {stats['rows_read']}")
    print(f"Eventos generados:    {stats['events_generated']}")
    print(f"Eventos procesados:   {stats['events_processed']}")
    print(f"A tiempo:            {stats['on_time']}")
    print(f"Fuera de tiempo:     {stats['missed_deadline']}")
    print(f"Filas inválidas:      {stats['bad_rows']}")
