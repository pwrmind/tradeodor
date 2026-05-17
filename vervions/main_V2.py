import json
import time
import os
import duckdb
from websocket import create_connection

# Отключаем прокси
os.environ['http_proxy'] = ''
os.environ['https_proxy'] = ''

TICKER = "btcusdt"
WS_URL = f"wss://stream.binance.me:9443/ws/{TICKER}@trade"
LOG_FILE = "radar_errors.log"
DB_FILE = "radar_history.duckdb"

# Цветовая палитра ANSI
C_RESET   = "\033[0m"
C_TIME    = "\033[90m"      
C_PRICE   = "\033[36m"      
C_BG      = "\033[34m"      # Пустота
C_FISH    = "\033[32m"      # Рыбаки
C_BOAT    = "\033[33m"      # Средние
C_SHIP    = "\033[31m"      # Крупные
C_TITAN   = "\033[1;91;41m" # ЛИНКОРЫ
C_UP      = "\033[1;32m"    
C_DOWN    = "\033[1;31m"    
C_STAY    = "\033[90m"      
C_CLEAR_LINE = "\033[K"     

def write_to_log(message):
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(f"[{timestamp}] {message}\n")
    except:
        pass

def init_database():
    """Создает колоночную таблицу в DuckDB, если её ещё нет."""
    conn = duckdb.connect(DB_FILE)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ticks (
            timestamp TIMESTAMP,
            price DOUBLE,
            volume DOUBLE,
            drift DOUBLE,
            trades_count INTEGER
        )
    """)
    conn.close()

def save_tick_to_db(timestamp_str, price, volume, drift, trades_count):
    """Скрытно и быстро записывает секундный срез в DuckDB."""
    try:
        conn = duckdb.connect(DB_FILE)
        # Превращаем текущую дату и время в формат TIMESTAMP
        full_time = f"{time.strftime('%Y-%m-%d')} {timestamp_str}"
        conn.execute("""
            INSERT INTO ticks VALUES (?, ?, ?, ?, ?)
        """, (full_time, price, volume, drift, trades_count))
        conn.close()
    except Exception as e:
        write_to_log(f"Ошибка записи в БД: {e}")

def run_color_sdr_waterfall():
    init_database()
    print(f"=== ЗАПУСК SDR-ВОДОПАДА С НАКОПИТЕЛЬНЫМ ЭФФЕКТОМ: {TICKER.upper()} ===")
    print(f"Цвета: {C_BG}■ Пусто{C_RESET} | {C_FISH}■ Мелкие{C_RESET} | {C_BOAT}■ Средние{C_RESET} | {C_SHIP}■ Крупные{C_RESET} | {C_TITAN} ■ ЛИНКОР {C_RESET}")
    print(f"Аналитическая база данных: {DB_FILE} | Лог: {LOG_FILE}")
    print("-" * 135)

    PRICE_STEP = 1.0  
    GRID_SIZE = 60    

    ws = None
    buffer_start = time.time()
    aggregated_row = {}
    center_price = None
    previous_price = None
    sys_msg_active = False
    
    # Счётчик количества сырых сделок за секунду
    trades_in_second = 0

    while True:
        if ws is None:
            try:
                if sys_msg_active:
                    print(f"\r{C_STAY}[СИСТЕМА] Переподключение к эфиру...{C_CLEAR_LINE}{C_RESET}", end="", flush=True)
                else:
                    print(f"\r{C_STAY}[СИСТЕМА] Подключение к эфиру...{C_CLEAR_LINE}{C_RESET}", end="", flush=True)
                
                ws = create_connection(WS_URL, ping_interval=10, ping_timeout=5)
                print(f"\r{C_CLEAR_LINE}", end="", flush=True)
                sys_msg_active = False
                
                buffer_start = time.time()
                aggregated_row = {}
                trades_in_second = 0
            except Exception as e:
                write_to_log(f"Ошибка подключения: {e}")
                print(f"\r{C_SHIP}[ПОМЕХИ] Ошибка связи. Повтор через 3 сек...{C_CLEAR_LINE}{C_RESET}", end="", flush=True)
                sys_msg_active = True
                time.sleep(3)
                continue

        try:
            ws.settimeout(5.0)
            result = ws.recv()
            trade = json.loads(result)
            
            price = float(trade['p'])
            qty = float(trade['q'])
            trades_in_second += 1
            
            if center_price is None:
                center_price = price
                previous_price = price
                
            if price not in aggregated_row:
                aggregated_row[price] = 0.0
            aggregated_row[price] += qty

            if time.time() - buffer_start >= 1.0:
                trade_time = time.strftime("%H:%M:%S")
                min_price = center_price - (GRID_SIZE // 2) * PRICE_STEP
                grid_row = [0.0] * GRID_SIZE
                
                total_volume_second = 0.0
                for p_level, total_qty in aggregated_row.items():
                    total_volume_second += total_qty
                    idx = int((p_level - min_price) // PRICE_STEP)
                    if 0 <= idx < GRID_SIZE:
                        grid_row[idx] += total_qty
                
                visual_row = ""
                for val in grid_row:
                    if val == 0.0:
                        visual_row += f"{C_BG}.{C_RESET}"
                    elif val < 0.2:
                        visual_row += f"{C_FISH}░{C_RESET}"
                    elif val < 1.0:
                        visual_row += f"{C_BOAT}▒{C_RESET}"
                    elif val < 3.0:
                        visual_row += f"{C_SHIP}▓{C_RESET}"
                    else:
                        visual_row += f"{C_TITAN}█{C_RESET}"
                
                drift = center_price - previous_price
                
                if drift > 0:
                    drift_marker = f"{C_UP}▲ +${drift:<4.1f}{C_RESET}"
                elif drift < 0:
                    drift_marker = f"{C_DOWN}▼ -${abs(drift):<4.1f}{C_RESET}"
                else:
                    drift_marker = f"{C_STAY}►  ${drift:<4.1f}{C_RESET}"
                
                base_output = f"{C_TIME}[{trade_time}]{C_RESET} {C_PRICE}|${min_price:<6.0f}|{C_RESET} {visual_row} {C_PRICE}|${min_price + GRID_SIZE*PRICE_STEP:<6.0f}|{C_RESET}"
                extended_panel = f"  ЦЕНА: {C_PRICE}${center_price:<8.1f}{C_RESET} ВЕКТОР: {drift_marker}"
                
                print(f"\r{base_output}{extended_panel}{C_CLEAR_LINE}")
                
                # [НАКОПИТЕЛЬНЫЙ ЭФФЕКТ]: Пишем данные тика в DuckDB
                save_tick_to_db(trade_time, center_price, total_volume_second, drift, trades_in_second)
                
                previous_price = center_price
                buffer_start = time.time()
                aggregated_row = {}
                center_price = price 
                trades_in_second = 0
                sys_msg_active = False
                
        except Exception as e:
            write_to_log(f"Сбой сессии: {e}")
            print(f"\r{C_SHIP}[СБОЙ СВЯЗИ] Потеря сигнала, перезапуск приёмника...{C_CLEAR_LINE}{C_RESET}", end="", flush=True)
            sys_msg_active = True
            try:
                ws.close()
            except:
                pass
            ws = None
            time.sleep(1)

try:
    run_color_sdr_waterfall()
except KeyboardInterrupt:
    print(f"\n{C_RESET}Приемник выключен. Водопад остановлен. База сохранена.")
