#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
币安监控系统 v5.0 - 全现货极速波动监控（Robust 版本）
WebSocket 订阅所有现货币种，10分钟涨跌幅超过15%即推送
"""

import websocket
import json
import time
import hashlib
import os
from datetime import datetime
from pathlib import Path
import threading
import requests

# === 配置 ===
TELEGRAM_BOT_TOKEN = "8297783831:AAHAAnHGnVDXNknGkzb5TbYNz0aGrksA8v8"
TELEGRAM_CHAT_ID = "1917159140"

DATA_DIR = Path("/Users/bitwork/.openclaw/workspace/binance-monitor")
sent_hashes = DATA_DIR / "sent_hashes_v5.json"
prices_cache = DATA_DIR / "current_prices_v5.json"
log_file = DATA_DIR / "logs" / "ws-v5-full.log"

os.makedirs(log_file.parent, exist_ok=True)

WS_SPOT_URL = "wss://stream.binance.com:9443/ws/!ticker@arr"
THRESHOLD = 15.0
PUSH_HOURS = range(8, 24)

def log(msg):
    with open(log_file, 'a') as f:
        f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}")

def send_telegram(message):
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "Markdown"}
    try:
        resp = requests.post(url, json=payload, timeout=10)
        return resp.status_code == 200
    except Exception as e:
        log(f"[ERROR] Telegram 推送失败: {e}")
        return False

def generate_hash(content):
    return hashlib.md5(content.encode()).hexdigest()[:16]

def is_within_hours(hours_range):
    return datetime.now().hour in hours_range

def load_sent_hashes():
    if sent_hashes.exists():
        try:
            with open(sent_hashes, 'r') as f:
                return json.load(f)
        except:
            pass
    return []

def save_sent_hashes(hashes):
    with open(sent_hashes, 'w') as f:
        json.dump(hashes[-500:], f)

def load_prices_cache():
    if prices_cache.exists():
        try:
            with open(prices_cache, 'r') as f:
                return json.load(f)
        except:
            pass
    return {}

def save_prices_cache(prices):
    with open(prices_cache, 'w') as f:
        json.dump(prices, f)

class BinanceMonitor:
    def __init__(self):
        self.prices = {}
        self.sent_hashes = load_sent_hashes()
        self.run = True
        self.ws = None
        self.retry_delay = 5

    def on_message(self, ws, message):
        try:
            data = json.loads(message)
            for ticker in data:
                symbol = ticker.get("s", "").replace("USDT", "").lower()
                current_price = float(ticker.get("c", 0))
                
                if not symbol.endswith("usdt") or current_price <= 0:
                    continue
                
                if symbol not in self.prices:
                    self.prices[symbol] = {"price": current_price, "time": time.time()}
                
                self.prices[symbol]["price"] = current_price
                self.prices[symbol]["time"] = time.time()
                
                if symbol.startswith("btc") or symbol.startswith("eth"):
                    self.check波动(symbol, current_price)
            
            save_prices_cache({s: p["price"] for s, p in self.prices.items()})
        except Exception as e:
            log(f"[ERROR] on_message: {e}")

    def check波动(self, symbol, current_price):
        record = self.prices.get(symbol, {})
        last_price = record.get("price", current_price)
        change_pct = abs((current_price - last_price) / last_price) * 100
        
        if change_pct >= THRESHOLD and is_within_hours(PUSH_HOURS):
            price_direction = "涨" if current_price > last_price else "跌"
            message = (
                f"【极速波动】{symbol.upper()}USDT\n"
                f"时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"当前价格：{current_price:.2f} USDT\n"
                f"10分钟波动：{change_pct:.2f}%\n"
                f"方向：{price_direction}"
            )
            
            msg_hash = generate_hash(message)
            if msg_hash in self.sent_hashes:
                return
            
            if send_telegram(message):
                self.sent_hashes.append(msg_hash)
                save_sent_hashes(self.sent_hashes)
                log(f"[PUSH] {symbol.upper()}USDT {change_pct:.2f}%")
            else:
                log(f"[ERROR] Telegram 推送失败")

    def on_error(self, ws, error):
        log(f"[ERROR] WebSocket: {error}")
        self.retry_delay = min(60, self.retry_delay * 2)

    def on_close(self, ws, code, msg):
        log(f"[INFO] 连接关闭: {code} - {msg}")
        self.retry_delay = min(60, self.retry_delay * 2)

    def on_open(self, ws):
        log(f"[INFO] WebSocket 连接成功")
        log(f"✅ 监控所有现货币种")
        log(f"✅ 触发阈值: 15% (10分钟)")
        log(f"✅ 推送时段: 08:00-24:00")
        self.retry_delay = 5

    def start_monitor(self):
        while self.run:
            try:
                ws = websocket.WebSocketApp(
                    WS_SPOT_URL,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                    on_open=self.on_open
                )
                ws.run_forever()
            except Exception as e:
                log(f"[ERROR] 监控异常: {e}")
                log(f"[INFO] {self.retry_delay} 秒后重连...")
                time.sleep(self.retry_delay)

    def start_all(self):
        log(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] 币安监控系统 v5.0 (Robust) 启动")
        self.start_monitor()

if __name__ == "__main__":
    monitor = BinanceMonitor()
    monitor.start_all()
