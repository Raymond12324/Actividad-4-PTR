import csv
import random
from datetime import datetime, timedelta

# Configuración
NUM_ROWS = 50 
START_DATE = datetime(2024, 2, 6, 9, 0, 0)

assets = {
    "BTC": 45000.00,
    "ETH": 2450.00,
    "SOL": 98.50,
    "ADA": 0.52,
    "BNB": 315.00,
    "XRP": 0.48,
    "DOT": 7.20,
    "AVAX": 35.80,
    "MATIC": 0.85,
    "LINK": 14.50
}

# Generar CSV
with open("prices.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    
    # Header
    writer.writerow(["timestamp", "asset", "price_usd"])
    
    current_time = START_DATE
    
    for i in range(NUM_ROWS):
        # Seleccionar asset aleatorio
        asset = random.choice(list(assets.keys()))
        
        # Simular movimiento de precio (±0.5% cambio)
        price_change = random.uniform(-0.005, 0.005)
        assets[asset] *= (1 + price_change)
        
        # Formatear timestamp
        timestamp = current_time.strftime("%Y-%m-%d %H:%M:%S")
        
        # Escribir fila
        writer.writerow([timestamp, asset, f"{assets[asset]:.2f}"])
        
        # Avanzar tiempo (50-100ms aleatorio para simular variabilidad)
        current_time += timedelta(milliseconds=random.randint(50, 100))

print(f"✅ CSV generado con {NUM_ROWS} filas en 'prices.csv'")
print(f"📊 Activos: {', '.join(assets.keys())}")
print(f"⏱️  Rango temporal: ~{(NUM_ROWS * 75) / 1000:.1f} segundos de datos")