import csv
import time
import queue
import threading
import random
from dataclasses import dataclass
from typing import Optional

# =========================
# COLORES
# =========================
class Colors:
    RED = '\033[91m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    BLUE = '\033[94m'
    CYAN = '\033[96m'
    RESET = '\033[0m'

# =========================
# PARÁMETROS STR
# =========================
DEADLINE = 1.5            # segundos máximos permitidos para procesar un evento
TICK_INTERVAL = 0.1       # cada cuanto se libera un evento del CSV
CSV_PATH = "prices.csv"   # ruta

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
    Retorna None si la fila es invalida.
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
# GENERADOR DE EVENTOS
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
                    print(f"{Colors.RED}[GENERADOR] Fila inválida (saltada): {row}{Colors.RESET}")
                    continue

                event_buffer.put(event)
                stats["events_generated"] += 1
                print(f"{Colors.CYAN}[GENERADOR] Evento {event.asset.upper()} generado (${event.price_usd}) | ts={event.csv_timestamp}{Colors.RESET}")

                # Simula llegada periódica de ticks (tiempo real)
                time.sleep(TICK_INTERVAL)

    except FileNotFoundError:
        print(f"{Colors.RED}[ERROR] No se encontró el archivo CSV: {CSV_PATH}{Colors.RESET}")
    except Exception as e:
        print(f"{Colors.RED}[ERROR] Problema leyendo el CSV: {e}{Colors.RESET}")
    finally:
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

        # Simulación de carga de procesamiento
        time.sleep(random.uniform(0.10, 0.55))

        finish = time.time()
        response_time = finish - event.arrival_time
        stats["events_processed"] += 1

        if response_time <= DEADLINE:
            stats["on_time"] += 1
            status = "A TIEMPO"
            print(f"{Colors.GREEN}[STR] {event.asset.upper()} ${event.price_usd} -> {status} ({response_time:.3f}s) | csv_ts={event.csv_timestamp}{Colors.RESET}")
        else:
            stats["missed_deadline"] += 1
            status = "FUERA DE TIEMPO"
            print(f"{Colors.RED}[STR] {event.asset.upper()} ${event.price_usd} -> {status} ({response_time:.3f}s) | csv_ts={event.csv_timestamp}{Colors.RESET}")

        event_buffer.task_done()

# =========================
# MAIN
# =========================
if __name__ == "__main__":
    print(f"{Colors.YELLOW}Iniciando STR con datos desde CSV\n{Colors.RESET}")
    print(f"{Colors.BLUE}CSV: {CSV_PATH} | DEADLINE={DEADLINE}s | TICK_INTERVAL={TICK_INTERVAL}s\n{Colors.RESET}")

    t_gen = threading.Thread(target=event_generator_from_csv, name="CSVGenerator")
    t_proc = threading.Thread(target=real_time_processor, name="RTProcessor")

    t_gen.start()
    t_proc.start()

    t_gen.join()
    event_buffer.join()
    t_proc.join()

    print(f"\n{Colors.YELLOW}===== RESUMEN ====={Colors.RESET}")
    print(f"Filas leídas:         {stats['rows_read']}")
    print(f"Eventos generados:    {stats['events_generated']}")
    print(f"Eventos procesados:   {stats['events_processed']}")
    print(f"{Colors.GREEN}A tiempo:            {stats['on_time']}{Colors.RESET}")
    print(f"{Colors.RED}Fuera de tiempo:     {stats['missed_deadline']}{Colors.RESET}")
    print(f"{Colors.RED}Filas inválidas:      {stats['bad_rows']}{Colors.RESET}")