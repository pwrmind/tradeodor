import json
import time
import os
import threading
import ssl
import certifi
import duckdb
import requests
from websocket import create_connection, WebSocketConnectionClosedException
from collections import deque
from datetime import datetime, timedelta

# ------------------ КОНФИГУРАЦИЯ ------------------
TICKER_UPPER = "BTCUSDT"
TICKER_LOWER = "btcusdt"

# Используем официальные домены Binance; зеркала могут вызывать проблемы с SSL
BASE_WS = "wss://stream.binance.com:9443/ws"
BASE_API = "https://fapi.binance.com"

WS_TRADES_URL = f"{BASE_WS}/{TICKER_LOWER}@trade"
WS_LIQUIDATIONS_URL = f"{BASE_WS}/{TICKER_LOWER}@forceOrder"
REST_FUNDING_URL = f"{BASE_API}/fapi/v1/premiumIndex?symbol={TICKER_UPPER}"
REST_OI_URL = f"{BASE_API}/fapi/v1/openInterest?symbol={TICKER_UPPER}"

LOG_FILE = "radar_errors.log"
DB_FILE = "radar_history.duckdb"

# Цветовая ANSI-палитра
C_RESET   = "\033[0m"
C_TIME    = "\033[90m"
C_PRICE   = "\033[36m"
C_BG      = "\033[34m"
C_FISH    = "\033[32m"
C_BOAT    = "\033[33m"
C_SHIP    = "\033[31m"
C_TITAN   = "\033[1;91;41m"
C_UP      = "\033[1;32m"
C_DOWN    = "\033[1;31m"
C_STAY    = "\033[90m"
C_ALERT   = "\033[1;33m"
C_CLEAR_LINE = "\033[K"

# Глобальные метрики (потокобезопасные)
class SharedMetrics:
    def __init__(self):
        self.oi = 0.0
        self.funding = 0.0
        self.lock = threading.Lock()

    def update(self, oi, funding):
        with self.lock:
            self.oi = oi
            self.funding = funding

    def get(self):
        with self.lock:
            return self.oi, self.funding

shared = SharedMetrics()

# Кольцевой буфер ликвидаций за 24 часа
liquidation_window = deque()  # (timestamp, volume)
LIQ_WINDOW_SECONDS = 24 * 3600

# SSL-контекст для requests, используем свежий пакет сертификатов
# Это решит ошибку CERTIFICATE_VERIFY_FAILED
ssl_context = ssl.create_default_context(cafile=certifi.where())

def write_to_log(message):
    try:
        timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(f"[{timestamp}] {message}\n")
    except:
        pass

def init_database():
    conn = duckdb.connect(DB_FILE)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ticks (
            timestamp TIMESTAMP,
            price DOUBLE,
            volume DOUBLE,
            drift DOUBLE,
            oi DOUBLE,
            funding DOUBLE,
            liquidations_24h DOUBLE
        )
    """)
    conn.close()

def save_tick_to_db(timestamp_str, price, volume, drift, oi, funding, liq_24h):
    try:
        conn = duckdb.connect(DB_FILE)
        full_time = f"{time.strftime('%Y-%m-%d')} {timestamp_str}"
        conn.execute("INSERT INTO ticks VALUES (?, ?, ?, ?, ?, ?, ?)",
                     (full_time, price, volume, drift, oi, funding, liq_24h))
        conn.close()
    except Exception as e:
        write_to_log(f"Ошибка записи в БД: {e}")

def fetch_metrics():
    """Поток: обновляет OI и Funding каждые 2 секунды."""
    while True:
        try:
            # Funding Rate
            resp = requests.get(REST_FUNDING_URL, timeout=3, verify=certifi.where())
            funding = 0.0
            if resp.status_code == 200:
                data = resp.json()
                funding = float(data.get('lastFundingRate', 0.0)) * 100

            # Open Interest
            resp_oi = requests.get(REST_OI_URL, timeout=3, verify=certifi.where())
            oi = 0.0
            if resp_oi.status_code == 200:
                oi_data = resp_oi.json()
                oi = float(oi_data.get('openInterest', 0.0))

            shared.update(oi, funding)
        except Exception as e:
            write_to_log(f"Ошибка потока метрик: {e}")
        time.sleep(2.0)

def ws_connect(url):
    """Подключение к WebSocket с экспоненциальным backoff."""
    backoff = 1
    while True:
        try:
            ws = create_connection(url, ping_interval=10, ping_timeout=5)
            return ws
        except Exception as e:
            write_to_log(f"WS connect error ({url}): {e}. Retry in {backoff}s")
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)

def run_waterfall():
    init_database()
    print(f"=== АДМИРАЛЬСКИЙ КОМАНДНЫЙ ЦЕНТР ПАРТИЗАНА: {TICKER_UPPER} ===")
    print(f"Цвета: {C_BG}. Пусто{C_RESET} | {C_FISH}░ Рыбаки{C_RESET} | {C_BOAT}▒ Средние{C_RESET} | {C_SHIP}▓ Крупные{C_RESET} | {C_TITAN}█ ЛИНКОР{C_RESET}")
    print(f"База: {DB_FILE} | Таблица решений интегрирована.")
    print("-" * 165)

    PRICE_STEP = 1.0
    GRID_SIZE = 45

    # Запуск потока метрик
    threading.Thread(target=fetch_metrics, daemon=True).start()

    # Подключаемся к стриму ликвидаций
    ws_liq = ws_connect(WS_LIQUIDATIONS_URL)
    ws_liq.settimeout(0.1)

    # Основной стрим сделок
    ws_trades = ws_connect(WS_TRADES_URL)
    ws_trades.settimeout(5.0)

    buffer_start = time.time()
    aggregated_row = {}
    center_price = None
    previous_price = None

    while True:
        # --- Неблокирующий сбор ликвидаций ---
        try:
            data = ws_liq.recv()
            if data:
                msg = json.loads(data)
                if msg.get('e') == 'forceOrder':
                    order = msg.get('o', {})
                    liq_volume = float(order.get('q', 0.0))
                    now = time.time()
                    liquidation_window.append((now, liq_volume))
                    while liquidation_window and now - liquidation_window[0][0] > LIQ_WINDOW_SECONDS:
                        liquidation_window.popleft()
        except Exception:
            # Игнорируем ошибки таймаута/соединения, но если сокет закрылся, переподключимся
            try:
                ws_liq.close()
            except:
                pass
            ws_liq = ws_connect(WS_LIQUIDATIONS_URL)
            ws_liq.settimeout(0.1)

        # --- Сбор сделок ---
        try:
            result = ws_trades.recv()
            trade = json.loads(result)
            price = float(trade['p'])
            qty = float(trade['q'])

            if center_price is None:
                center_price = price
                previous_price = price

            aggregated_row[price] = aggregated_row.get(price, 0.0) + qty

            # Каждую секунду формируем строку панели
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
                drift_marker = f"{C_UP}▲ +${drift:+.1f}{C_RESET}" if drift > 0 else \
                               f"{C_DOWN}▼ -${abs(drift):.1f}{C_RESET}" if drift < 0 else \
                               f"{C_STAY}►  ${drift:+.1f}{C_RESET}"

                oi, funding = shared.get()

                # Мишень по Funding
                if funding > 0.015:
                    target_marker = f"{C_DOWN}[🟢 МИШЕНЬ: ЛОНГИСТЫ]{C_RESET}"
                elif funding < -0.005:
                    target_marker = f"{C_UP}[🔴 МИШЕНЬ: ШОРТИСТЫ]{C_RESET}"
                else:
                    target_marker = f"{C_STAY}[⚖️ БАЛАНС СИЛ]{C_RESET}"

                # Пружина OI
                oi_in_billions = (oi * center_price) / 1_000_000_000 if oi > 0 else 0.0
                spring_marker = f"{C_ALERT}ПРУЖИНА {oi_in_billions:.1f}B{C_RESET}" if oi_in_billions > 28.0 else \
                                f"{C_STAY}ПРУЖИНА {oi_in_billions:.1f}B{C_RESET}"

                # Ликвидации 24ч
                liq_24h_volume = sum(v for _, v in liquidation_window)
                liq_display = f"{C_ALERT}ЛИКВИДАЦИИ {liq_24h_volume/1e6:.0f}M{C_RESET}" if liq_24h_volume > 50_000_000 else \
                              f"{C_STAY}ЛИКВИДАЦИИ {liq_24h_volume/1e6:.0f}M{C_RESET}"

                # Тактический вывод
                if abs(drift) > 15.0 and total_volume_second > 5.0 and liq_24h_volume > 100_000_000:
                    tactics = f"{C_SHIP}ПЛОТИНУ ПРОРВАЛО! НЕ ЛЕЗТЬ ПРОТИВ ЛАВИНЫ{C_RESET}"
                elif funding > 0.02 and oi_in_billions > 7.5:
                    tactics = f"{C_ALERT}ПЕРЕГРУЗ ЖАДНОСТИ. КИТЫ ГОТОВЯТ СКВИЗ ВНИЗ{C_RESET}"
                elif funding < -0.005 and oi_in_billions > 7.5:
                    tactics = f"{C_UP}ПЕРЕГРУЗ ПАНИКИ. КИТЫ ГОТОВЯТ СКВИЗ ВВЕРХ{C_RESET}"
                else:
                    tactics = f"{C_FISH}ШТИЛЬ. ТОРГОВЛЯ ОТ СТЕН В КАНЬОНЕ{C_RESET}"

                # Сборка строки
                line = f"{C_TIME}[{trade_time}]{C_RESET} {C_PRICE}|${min_price:<6.0f}|{C_RESET} " + \
                       visual_row + \
                       f" {C_PRICE}|${min_price + GRID_SIZE*PRICE_STEP:<6.0f}|{C_RESET}" + \
                       f"  ЦЕНА: {C_PRICE}${center_price:<8.1f}{C_RESET} {drift_marker} | " + \
                       f"{spring_marker} | {target_marker} | {liq_display} | " + \
                       f"ТАКТИКА: {tactics}"
                print(f"\r{line}{C_CLEAR_LINE}")

                save_tick_to_db(trade_time, center_price, total_volume_second, drift, oi, funding, liq_24h_volume)

                previous_price = center_price
                buffer_start = time.time()
                aggregated_row.clear()
                center_price = price

        except (WebSocketConnectionClosedException, ConnectionResetError,
                ConnectionAbortedError, BrokenPipeError, OSError):
            # Соединение разорвано — переподключаемся
            write_to_log("Обрыв WebSocket сделок. Переподключение...")
            try:
                ws_trades.close()
            except:
                pass
            ws_trades = ws_connect(WS_TRADES_URL)
            ws_trades.settimeout(5.0)
            time.sleep(1)
        except Exception as e:
            write_to_log(f"Неизвестная ошибка в цикле сделок: {e}")
            time.sleep(0.5)

if __name__ == "__main__":
    try:
        run_waterfall()
    except KeyboardInterrupt:
        print(f"\n{C_RESET}Приемник выключен. Аналитическая база сохранена.")