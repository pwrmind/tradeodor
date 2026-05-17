import json
import time
import os
from websocket import create_connection

os.environ['http_proxy'] = ''
os.environ['https_proxy'] = ''

TICKER = "btcusdt"
# Переключились на американскую магистраль для стабильности без таймаутов
WS_URL = f"wss://stream.binance.me:9443/ws/{TICKER}@trade"

# Цветовая палитра ANSI
C_RESET = "\033[0m"
C_TIME  = "\033[90m"      
C_PRICE = "\033[36m"      
C_BG    = "\033[34m"      # Синий (пустота)
C_FISH  = "\033[32m"      # Зеленый (рыбаки)
C_BOAT  = "\033[33m"      # Желтый (средние)
C_SHIP  = "\033[31m"      # Красный (крупные)
C_TITAN = "\033[1;91;41m" # Взрыв (ЛИНКОРЫ)

# Цвета для индикатора дрейфа
C_UP    = "\033[1;32m"    # Ярко-зеленый
C_DOWN  = "\033[1;31m"    # Ярко-красный
C_STAY  = "\033[90m"      # Серый

def run_color_sdr_waterfall():
    print(f"=== ЗАПУСК ЦВЕТНОГО SDR-ВОДОПАДА С ИНДИКАТОРОМ ДРЕЙФА: {TICKER.upper()} ===")
    print(f"Цвета: {C_BG}■ Пусто{C_RESET} | {C_FISH}■ Мелкие{C_RESET} | {C_BOAT}■ Средние{C_RESET} | {C_SHIP}■ Крупные{C_RESET} | {C_TITAN} ■ ЛИНКОР {C_RESET}")
    print("-" * 130)

    PRICE_STEP = 1.0  
    GRID_SIZE = 60    

    ws = None
    buffer_start = time.time()
    aggregated_row = {}
    center_price = None
    
    # Переменная для хранения цены предыдущей секунды
    previous_price = None

    while True:
        if ws is None:
            try:
                ws = create_connection(WS_URL, ping_interval=10, ping_timeout=5)
                print(f"{C_TIME}[СИСТЕМА] Соединен с американским шлюзом.{C_RESET}")
                buffer_start = time.time()
                aggregated_row = {}
            except Exception as e:
                print(f"{C_SHIP}[ПОМЕХИ] Ошибка подключения: {e}. Переподключение...{C_RESET}")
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

            # Отрисовка строки раз в секунду
            if time.time() - buffer_start >= 1.0:
                trade_time = time.strftime("%H:%M:%S")
                min_price = center_price - (GRID_SIZE // 2) * PRICE_STEP
                grid_row = [0.0] * GRID_SIZE
                
                for p_level, total_qty in aggregated_row.items():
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
                
                # Математика расчета дрейфа русла
                drift = center_price - previous_price
                
                # Формируем стрелку и цвет индикатора
                if drift > 0:
                    drift_marker = f"{C_UP}▲ +${drift:<4.1f}{C_RESET}"
                elif drift < 0:
                    drift_marker = f"{C_DOWN}▼ -${abs(drift):<4.1f}{C_RESET}"
                else:
                    drift_marker = f"{C_STAY}►  ${drift:<4.1f}{C_RESET}"
                
                # Собираем финальную строку: Время | Левая цена | Водопад | Правая цена | ИНДИКАТОР ДРЕЙФА
                base_output = f"{C_TIME}[{trade_time}]{C_RESET} {C_PRICE}|${min_price:<6.0f}|{C_RESET} {visual_row} {C_PRICE}|${min_price + GRID_SIZE*PRICE_STEP:<6.0f}|{C_RESET}"
                extended_panel = f"  ЦЕНА: {C_PRICE}${center_price:<8.1f}{C_RESET} ВЕКТОР: {drift_marker}"
                
                print(base_output + extended_panel)
                
                # Фиксируем параметры для следующего тика времени
                previous_price = center_price
                buffer_start = time.time()
                aggregated_row = {}
                center_price = price 
                
        except Exception as e:
            print(f"\n{C_SHIP}[СБОЙ СВЯЗИ] Перезапуск ({e})...{C_RESET}")
            try:
                ws.close()
            except:
                pass
            ws = None
            time.sleep(2)

try:
    run_color_sdr_waterfall()
except KeyboardInterrupt:
    print(f"\n{C_RESET}Приемник выключен. Водопад остановлен.")
