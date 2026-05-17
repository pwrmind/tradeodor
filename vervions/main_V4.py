import json
import time
import os
import duckdb
import requests
from websocket import create_connection

# Полностью очищаем системные прокси во избежание локальных затыков Windows
os.environ['http_proxy'] = ''
os.environ['https_proxy'] = ''

TICKER_UPPER = "BTCUSDT"
TICKER_LOWER = "btcusdt"

# Перевод всей системы на стабильное зеркало .me
WS_URL = f"wss://stream.binance.me:9443/ws/{TICKER_LOWER}@trade"
API_URL = f"https://binance.me{TICKER_UPPER}"
OI_URL = f"https://binance.me{TICKER_UPPER}"

LOG_FILE = "radar_errors.log"
DB_FILE = "radar_history.duckdb"

# Цветовая палитра ANSI
C_RESET   = "\033[0m"
C_TIME    = "\033[90m"      
C_PRICE   = "\033[36m"      
C_BG      = "\033[34m"      # Пустота (Синий)
C_FISH    = "\033[32m"      # Рыбаки (Зеленый)
C_BOAT    = "\033[33m"      # Средние (Желтый)
C_SHIP    = "\033[31m"      # Крупные (Красный)
C_TITAN   = "\033[1;91;41m" # ЛИНКОРЫ (Мерцающий взрыв)
C_UP      = "\033[1;32m"    
C_DOWN    = "\033[1;31m"    
C_STAY    = "\033[90m"      
C_ALERT   = "\033[1;33m"    # Тревога (Оранжевый)
C_CLEAR_LINE = "\033[K"     

def write_to_log(message):
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(f"[{timestamp}] {message}\n")
    except:
        pass

def init_database():
    """Создает высокоэффективную колоночную таблицу в DuckDB."""
    conn = duckdb.connect(DB_FILE)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ticks (
            timestamp TIMESTAMP,
            price DOUBLE,
            volume DOUBLE,
            drift DOUBLE,
            oi DOUBLE,
            funding DOUBLE
        )
    """)
    conn.close()

def save_tick_to_db(timestamp_str, price, volume, drift, oi, funding):
    try:
        conn = duckdb.connect(DB_FILE)
        full_time = f"{time.strftime('%Y-%m-%d')} {timestamp_str}"
        conn.execute("INSERT INTO ticks VALUES (?, ?, ?, ?, ?, ?)", 
                     (full_time, price, volume, drift, oi, funding))
        conn.close()
    except Exception as e:
        write_to_log(f"Ошибка записи в БД: {e}")

def fetch_oi_and_funding():
    """Запрашивает живые данные OI и Фундинга через зеркало .me."""
    try:
        # 1. Запрашиваем ставку финансирования
        response = requests.get(API_URL, timeout=2)
        funding = 0.0
        if response.status_code == 200:
            res_data = response.json()
            funding = float(res_data.get('lastFundingRate', 0.0)) * 100 # перевод в %
            
        # 2. Запрашиваем Открытый Интерес (количество запертых монет BTC)
        oi_response = requests.get(OI_URL, timeout=2)
        oi = 0.0
        if oi_response.status_code == 200:
            oi_data = oi_response.json()
            oi = float(oi_data.get('openInterest', 0.0))
            
        return oi, funding
    except Exception as e:
        write_to_log(f"Ошибка получения OI/Funding по REST API: {e}")
    return 0.0, 0.0

def run_color_sdr_waterfall():
    init_database()
    print(f"=== ЗАПУСК АДМИРАЛЬСКОГО КОМАНДНОГО ЦЕНТРА ПАРТИЗАНА: {TICKER_UPPER} ===")
    print(f"Цвета: {C_BG}■ Пусто{C_RESET} | {C_FISH}■ Мелкие{C_RESET} | {C_BOAT}■ Средние{C_RESET} | {C_SHIP}■ Крупные{C_RESET} | {C_TITAN} ■ ЛИНКОР {C_RESET}")
    print(f"База данных: {DB_FILE} | Таблица решений полностью интегрирована в ядро.")
    print("-" * 165)

    PRICE_STEP = 1.0  
    GRID_SIZE = 45    # Фиксированная ширина водопада

    ws = None
    buffer_start = time.time()
    aggregated_row = {}
    center_price = None
    previous_price = None
    sys_msg_active = False
    
    # Первичный опрос фьючерсных метрик
    cached_oi, cached_funding = fetch_oi_and_funding()
    last_api_fetch = time.time()

    while True:
        if ws is None:
            try:
                print(f"\r{C_STAY}[СИСТЕМА] Подключение к эфиру деривативов через зеркало...{C_CLEAR_LINE}{C_RESET}", end="", flush=True)
                ws = create_connection(WS_URL, ping_interval=10, ping_timeout=5)
                print(f"\r{C_CLEAR_LINE}", end="", flush=True)
                sys_msg_active = False
                buffer_start = time.time()
                aggregated_row = {}
            except Exception as e:
                write_to_log(f"Ошибка WS-подключения: {e}")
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
            
            if center_price is None:
                center_price = price
                previous_price = price
                
            if price not in aggregated_row:
                aggregated_row[price] = 0.0
            aggregated_row[price] += qty

            # Обновляем тяжелые данные OI и Фундинга каждые 2 секунды, чтобы не спамить биржу
            if time.time() - last_api_fetch >= 2.0:
                new_oi, new_funding = fetch_oi_and_funding()
                # Страховка на случай мимолётного сбоя: обновляем кэш только если пришли не нули
                if new_oi > 0.0:
                    cached_oi = new_oi
                if new_funding != 0.0:
                    cached_funding = new_funding
                last_api_fetch = time.time()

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
                
                # 1. Индикатор дрейфа (Светофор)
                if drift > 0:
                    drift_marker = f"{C_UP}▲ +${drift:<4.1f}{C_RESET}"
                elif drift < 0:
                    drift_marker = f"{C_DOWN}▼ -${abs(drift):<4.1f}{C_RESET}"
                else:
                    drift_marker = f"{C_STAY}►  ${drift:<4.1f}{C_RESET}"
                
                # 2. Индикатор Жертвы по нашей супер-таблице (Фундинг)
                # Базовый фундинг 0.01%, значения выше 0.015% указывают на перегруз лонгов
                if cached_funding > 0.015:
                    target_marker = f"{C_DOWN}[🟢 МИШЕНЬ: ЛОНГИСТЫ]{C_RESET}"
                elif cached_funding < -0.005:
                    target_marker = f"{C_UP}[🔴 МИШЕНЬ: ШОРТИСТЫ]{C_RESET}"
                else:
                    target_marker = f"{C_STAY}[⚖️ БАЛАНС СИЛ]{C_RESET}"

                # 3. Индикатор Пружины Капкана (Перевод объема контрактов в миллиарды $)
                oi_in_billions = (cached_oi * center_price) / 1_000_000_000
                if oi_in_billions > 28.0 or oi_in_billions == 0.0: 
                    # Порог аномальной мобилизации. Если пришел 0 (сбой API), страхуем серым цветом
                    spring_marker = f"{C_ALERT}ПРУЖИНА {oi_in_billions:.1f}B{C_RESET}"
                else:
                    spring_marker = f"{C_STAY}ПРУЖИНА {oi_in_billions:.1f}B{C_RESET}"

                # 4. Аналитический Вывод тактики партизана на основе трех метрик
                if abs(drift) > 15.0 and total_volume_second > 5.0:
                    tactics = f"{C_SHIP}ПЛОТИНУ ПРОРВАЛО! НЕ ЛЕЗТЬ ПРОТИВ ЛАВИНЫ{C_RESET}"
                elif cached_funding > 0.02 and oi_in_billions > 7.5:
                    tactics = f"{C_ALERT}ПЕРЕГРУЗ ЖАДНОСТИ. КИТЫ ГОТОВЯТ СКВИЗ ВНИЗ{C_RESET}"
                elif cached_funding < -0.005 and oi_in_billions > 7.5:
                    tactics = f"{C_UP}ПЕРЕГРУЗ ПАНИКИ. КИТЫ ГОТОВЯТ СКВИЗ ВВЕРХ{C_RESET}"
                else:
                    tactics = f"{C_FISH}ШТИЛЬ. ТОРГОВЛЯ ОТ СТЕН В КАНЬОНЕ{C_RESET}"

                # Сборка и вывод мега-панели
                base_output = f"{C_TIME}[{trade_time}]{C_RESET} {C_PRICE}|${min_price:<6.0f}|{C_RESET} {visual_row} {C_PRICE}|${min_price + GRID_SIZE*PRICE_STEP:<6.0f}|{C_RESET}"
                extended_panel = f"  ЦЕНА: {C_PRICE}${center_price:<8.1f}{C_RESET} {drift_marker} | {spring_marker} | {target_marker} | ТАКТИКА: {tactics}"
                
                print(f"\r{base_output}{extended_panel}{C_CLEAR_LINE}")
                
                # Запись среза секунды в аналитическую базу DuckDB
                save_tick_to_db(trade_time, center_price, total_volume_second, drift, cached_oi, cached_funding)
                
                previous_price = center_price
                buffer_start = time.time()
                aggregated_row = {}
                center_price = price 
                sys_msg_active = False
                
        except Exception as e:
            write_to_log(f"Сбой сессии внутри цикла: {e}")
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
    print(f"\n{C_RESET}Приемник выключен. Водопад остановлен. Аналитическая база DuckDB сохранена.")
