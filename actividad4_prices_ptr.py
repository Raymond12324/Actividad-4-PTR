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
    MAGENTA = '\033[95m'
    RESET = '\033[0m'

# =========================
# PARÁMETROS STR
# =========================
DEADLINE = 0.5                      # segundos máximos permitidos para procesar un evento
TICK_INTERVAL = 0.05                # cada cuanto se libera un evento del CSV
CSV_PATH = "prices.csv"             # ruta
MAX_CONCURRENT_PROCESSORS = 3       # NUEVO: máximo de workers procesando simultáneamente

# =========================
# SEMÁFOROS Y SINCRONIZACIÓN
# =========================
event_buffer = queue.Queue()
stop_flag = threading.Event()

# NUEVO: Semáforo contador para controlar concurrencia
processing_semaphore = threading.Semaphore(MAX_CONCURRENT_PROCESSORS)

# NUEVO: Lock (mutex) para proteger estadísticas
stats_lock = threading.Lock()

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
# NUEVO: FUNCIÓN PARA ACTUALIZAR ESTADÍSTICAS (REGIÓN CRÍTICA)
# =========================
def update_stats(key: str, increment: int = 1):
    """
    Actualiza estadísticas de forma thread-safe usando Lock.
    Protege la región crítica contra race conditions.
    """
    with stats_lock:
        stats[key] += increment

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

                update_stats("rows_read")  # MODIFICADO: usar función thread-safe
                event = parse_row(row)

                if event is None:
                    update_stats("bad_rows")  # MODIFICADO: usar función thread-safe
                    print(f"{Colors.RED}[GENERADOR] Fila inválida (saltada): {row}{Colors.RESET}")
                    continue

                event_buffer.put(event)
                update_stats("events_generated")  # MODIFICADO: usar función thread-safe
                print(f"{Colors.CYAN}[GENERADOR] Evento {event.asset.upper()} generado (${event.price_usd}) | ts={event.csv_timestamp}{Colors.RESET}")

                # Simula llegada periódica de ticks (tiempo real)
                time.sleep(TICK_INTERVAL)

    except FileNotFoundError:
        print(f"{Colors.RED}[ERROR] No se encontró el archivo CSV: {CSV_PATH}{Colors.RESET}")
    except Exception as e:
        print(f"{Colors.RED}[ERROR] Problema leyendo el CSV: {e}{Colors.RESET}")
    finally:
        # MODIFICADO: Enviar señal de stop para cada worker
        for _ in range(MAX_CONCURRENT_PROCESSORS):
            event_buffer.put(None)

# =========================
# PROCESADOR STR CON SEMÁFOROS
# =========================
def real_time_processor(worker_id: int):
    """
    Procesador que consume eventos con control de concurrencia mediante semáforos.
    
    Args:
        worker_id: Identificador único del worker para logging
    """
    while True:
        event = event_buffer.get()
        
        if event is None:
            event_buffer.task_done()
            print(f"{Colors.BLUE}[WORKER-{worker_id}] Finalizando...{Colors.RESET}")
            break

        # NUEVO: Adquirir semáforo antes de procesar
        processing_semaphore.acquire()
        print(f"{Colors.MAGENTA}[SEMÁFORO] Worker-{worker_id} adquirió permiso para {event.asset.upper()}{Colors.RESET}")
        
        try:
            start = time.time()

            # Simulación de carga de procesamiento
            time.sleep(random.uniform(0.10, 0.55))

            finish = time.time()
            
            # Calcular tiempos
            processing_time = finish - start
            wait_time = start - event.arrival_time
            
            update_stats("events_processed")  # MODIFICADO: usar función thread-safe

            # Evaluar contra processing_time
            if processing_time <= DEADLINE:
                update_stats("on_time")  # MODIFICADO: usar función thread-safe
                status = "A TIEMPO"
                print(f"{Colors.GREEN}[WORKER-{worker_id}] {event.asset.upper()} ${event.price_usd} -> {status} (proc: {processing_time:.3f}s){Colors.RESET}")
            else:
                update_stats("missed_deadline")  # MODIFICADO: usar función thread-safe
                status = "FUERA DE TIEMPO"
                print(f"{Colors.RED}[WORKER-{worker_id}] {event.asset.upper()} ${event.price_usd} -> {status} (proc: {processing_time:.3f}s){Colors.RESET}")

        finally:
            # NUEVO: Liberar semáforo después de procesar
            processing_semaphore.release()
            print(f"{Colors.MAGENTA}[SEMÁFORO] Worker-{worker_id} liberó permiso{Colors.RESET}")
            event_buffer.task_done()

# =========================
# MAIN
# =========================
if __name__ == "__main__":
    print(f"{Colors.YELLOW}{'='*70}{Colors.RESET}")
    print(f"{Colors.YELLOW}SISTEMA DE TIEMPO REAL CON SEMÁFOROS{Colors.RESET}")
    print(f"{Colors.YELLOW}{'='*70}{Colors.RESET}")
    print(f"{Colors.BLUE}CSV: {CSV_PATH} | DEADLINE: {DEADLINE}s | TICK: {TICK_INTERVAL}s{Colors.RESET}")
    print(f"{Colors.BLUE}WORKERS CONCURRENTES: {MAX_CONCURRENT_PROCESSORS}{Colors.RESET}")
    print(f"{Colors.YELLOW}{'='*70}{Colors.RESET}\n")

    try:
        # Crear generador
        t_gen = threading.Thread(target=event_generator_from_csv, name="Generator")
        
        # NUEVO: Crear múltiples workers
        processors = []
        for i in range(MAX_CONCURRENT_PROCESSORS):
            t_proc = threading.Thread(
                target=real_time_processor, 
                args=(i+1,),  # Pasar worker_id
                name=f"Processor-{i+1}"
            )
            processors.append(t_proc)

        # Iniciar todos los hilos
        t_gen.start()
        for proc in processors:
            proc.start()

        # Esperar finalización
        t_gen.join()
        event_buffer.join()
        
        for proc in processors:
            proc.join()

    except KeyboardInterrupt:
        print(f"\n{Colors.YELLOW}[INFO] Interrumpido por usuario{Colors.RESET}")
        stop_flag.set()
    
    finally:
        print(f"\n{Colors.YELLOW}{'='*70}{Colors.RESET}")
        print(f"{Colors.YELLOW}RESUMEN FINAL{Colors.RESET}")
        print(f"{Colors.YELLOW}{'='*70}{Colors.RESET}")
        print(f"Filas leídas:           {stats['rows_read']}")
        print(f"Eventos generados:      {stats['events_generated']}")
        print(f"Eventos procesados:     {stats['events_processed']}")
        print(f"{Colors.GREEN}A tiempo:               {stats['on_time']}{Colors.RESET}")
        print(f"{Colors.RED}Fuera de tiempo:        {stats['missed_deadline']}{Colors.RESET}")
        print(f"{Colors.RED}Filas inválidas:        {stats['bad_rows']}{Colors.RESET}")
        
        if stats['events_processed'] > 0:
            success_rate = (stats['on_time'] / stats['events_processed']) * 100
            color = Colors.GREEN if success_rate >= 70 else Colors.YELLOW if success_rate >= 50 else Colors.RED
            print(f"{color}Tasa de éxito:          {success_rate:.1f}%{Colors.RESET}")
        
        print(f"{Colors.YELLOW}{'='*70}{Colors.RESET}")