"""
Theo dõi giá coin Binance realtime + Bollinger Bands (20, 2) trên khung 1h / 4h / 1d.
Có bảng giá và biểu đồ nến kèm dải Bollinger cho cặp đang chọn.

Cài đặt:   pip install websocket-client
Chạy:      python binance_bollinger.py
"""
import json
import math
import queue
import re
import threading
import time
import tkinter as tk
import urllib.parse
import urllib.request
from tkinter import ttk, messagebox

import websocket  # pip install websocket-client

# ---------------- Cấu hình ----------------
DEFAULT_PAIRS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT"]
INTERVALS = ["1h", "4h", "1d"]   # các khung thời gian
BB_PERIOD = 20                   # chu kỳ SMA
BB_K = 2.0                       # số độ lệch chuẩn
HISTORY_LIMIT = 120              # số nến tải về ban đầu
MAX_CANDLES = 300                # số nến tối đa giữ trong bộ nhớ
SHOW_CANDLES = 60                # số nến vẽ trên biểu đồ
WS_URL = "wss://stream.binance.com:9443/ws"
REST_URL = "https://api.binance.com/api/v3/klines"


# ---------------- Tính toán ----------------
def bollinger(closes, period=BB_PERIOD, k=BB_K):
    """Trả về (trên, giữa, dưới) của `period` giá đóng cửa cuối, hoặc None nếu thiếu dữ liệu."""
    if len(closes) < period:
        return None
    w = closes[-period:]
    mid = sum(w) / period
    sd = math.sqrt(sum((x - mid) ** 2 for x in w) / period)  # độ lệch chuẩn tổng thể
    return mid + k * sd, mid, mid - k * sd


def bollinger_series(closes, period=BB_PERIOD, k=BB_K):
    return [bollinger(closes[: i + 1], period, k) for i in range(len(closes))]


def merge_candle(candles, c):
    """Cập nhật nến đang chạy hoặc thêm nến mới. c = [t, o, h, l, c]."""
    if candles and candles[-1][0] == c[0]:
        candles[-1] = c
    elif not candles or c[0] > candles[-1][0]:
        candles.append(c)
        if len(candles) > MAX_CANDLES:
            del candles[0]


def fetch_klines(pair, interval):
    qs = urllib.parse.urlencode({"symbol": pair, "interval": interval, "limit": HISTORY_LIMIT})
    with urllib.request.urlopen(f"{REST_URL}?{qs}", timeout=10) as r:
        rows = json.loads(r.read().decode())
    return [[int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4])] for x in rows]


def fmt_price(x):
    return f"{float(x):,.8f}".rstrip("0").rstrip(".")


# ---------------- WebSocket ----------------
class BinanceStream(threading.Thread):
    def __init__(self, pairs, out_q):
        super().__init__(daemon=True)
        self.pairs = {p.lower() for p in pairs}
        self.q = out_q
        self.ws = None
        self.running = True
        self._id = 0

    @staticmethod
    def _streams(pairs):
        out = []
        for p in pairs:
            out.append(f"{p}@ticker")
            out += [f"{p}@kline_{iv}" for iv in INTERVALS]
        return out

    def _send(self, method, pairs):
        if not pairs:
            return
        self._id += 1
        try:
            self.ws.send(json.dumps({"method": method, "params": self._streams(pairs), "id": self._id}))
        except Exception:
            pass  # chưa kết nối: sẽ tự subscribe ở on_open

    def subscribe(self, pair):
        pair = pair.lower()
        self.pairs.add(pair)
        self._send("SUBSCRIBE", [pair])

    def unsubscribe(self, pair):
        pair = pair.lower()
        self.pairs.discard(pair)
        self._send("UNSUBSCRIBE", [pair])

    def on_open(self, ws):
        self.q.put(("status", "🟢 Đã kết nối Binance"))
        self._send("SUBSCRIBE", list(self.pairs))
        self.q.put(("resync", None))  # tải lại nến lịch sử (cả khi vừa kết nối lại)

    def on_message(self, ws, message):
        try:
            d = json.loads(message)
        except ValueError:
            return
        e = d.get("e")
        if e == "24hrTicker":
            self.q.put(("tick", d))
        elif e == "kline":
            self.q.put(("kline", d))

    def on_error(self, ws, error):
        self.q.put(("status", f"🔴 Lỗi: {error}"))

    def on_close(self, ws, code, msg):
        self.q.put(("status", "🟠 Mất kết nối, đang thử lại..."))

    def run(self):
        while self.running:
            self.ws = websocket.WebSocketApp(
                WS_URL, on_open=self.on_open, on_message=self.on_message,
                on_error=self.on_error, on_close=self.on_close)
            self.ws.run_forever(ping_interval=20, ping_timeout=10)
            if self.running:
                time.sleep(3)

    def stop(self):
        self.running = False
        if self.ws:
            self.ws.close()


# ---------------- Giao diện ----------------
class App(tk.Tk):
    COLUMNS = ("pair", "price", "change", "upper", "mid", "lower", "pctb")

    def __init__(self):
        super().__init__()
        self.title("Binance - Giá realtime + Bollinger Bands")
        self.geometry("940x720")

        self.q = queue.Queue()
        self.candles = {}      # (PAIR, interval) -> list nến
        self.ticker = {}       # PAIR -> dữ liệu ticker mới nhất
        self.last_price = {}
        self.sel_pair = None
        self.dirty = False

        # Thanh điều khiển
        top = ttk.Frame(self, padding=8)
        top.pack(fill="x")
        ttk.Label(top, text="Thêm cặp:").pack(side="left")
        self.entry = ttk.Entry(top, width=14)
        self.entry.pack(side="left", padx=4)
        self.entry.bind("<Return>", lambda e: self.add_pair())
        ttk.Button(top, text="Thêm", command=self.add_pair).pack(side="left")
        ttk.Button(top, text="Xóa cặp đã chọn", command=self.remove_pair).pack(side="left", padx=8)
        ttk.Label(top, text="Khung Bollinger:").pack(side="left", padx=(16, 4))
        self.tf = tk.StringVar(value=INTERVALS[0])
        cb = ttk.Combobox(top, textvariable=self.tf, values=INTERVALS, width=5, state="readonly")
        cb.pack(side="left")
        cb.bind("<<ComboboxSelected>>", lambda e: self.on_tf_change())

        # Bảng giá
        self.tree = ttk.Treeview(self, columns=self.COLUMNS, show="headings", height=7, selectmode="browse")
        self.tree.pack(fill="x", padx=8)
        self.tree.tag_configure("up", foreground="#0ecb81")
        self.tree.tag_configure("down", foreground="#f6465d")
        self.tree.bind("<<TreeviewSelect>>", lambda e: self.on_select())
        self.set_headings()

        # Biểu đồ
        self.canvas = tk.Canvas(self, bg="#161a1e", highlightthickness=0)
        self.canvas.pack(fill="both", expand=True, padx=8, pady=8)
        self.canvas.bind("<Configure>", lambda e: self.draw_chart())

        self.status = tk.StringVar(value="Đang kết nối...")
        ttk.Label(self, textvariable=self.status, padding=6).pack(fill="x")

        for p in DEFAULT_PAIRS:
            self._ensure_row(p)
        self.tree.selection_set(DEFAULT_PAIRS[0])

        self.stream = BinanceStream(DEFAULT_PAIRS, self.q)
        self.stream.start()
        self.after(100, self.poll_queue)
        self.protocol("WM_DELETE_WINDOW", self.on_close)

    # ----- bảng -----
    def set_headings(self):
        tf = self.tf.get()
        heads = ["Cặp", "Giá", "24h %", f"Dải trên ({tf})", f"Giữa ({tf})", f"Dải dưới ({tf})", f"%B ({tf})"]
        for col, h in zip(self.COLUMNS, heads):
            self.tree.heading(col, text=h)
            self.tree.column(col, anchor="w" if col == "pair" else "e", width=110)

    def _ensure_row(self, pair):
        if not self.tree.exists(pair):
            self.tree.insert("", "end", iid=pair, values=(pair, "...", "", "", "", "", ""))

    def refresh_row(self, pair):
        if not self.tree.exists(pair):
            return
        t = self.ticker.get(pair)
        candles = self.candles.get((pair, self.tf.get()))
        price = float(t["c"]) if t else (candles[-1][4] if candles else None)
        pct = f"{float(t['P']):+.2f}%" if t else ""
        up = mid = lo = pb = ""
        if candles:
            bb = bollinger([c[4] for c in candles])
            if bb:
                up, mid, lo = (fmt_price(round(v, 8)) for v in bb)
                if price is not None and bb[0] != bb[2]:
                    pb = f"{(price - bb[2]) / (bb[0] - bb[2]) * 100:.0f}%"
        self.tree.item(pair, values=(pair, fmt_price(price) if price is not None else "...", pct, up, mid, lo, pb))

    def refresh_all(self):
        for pair in self.tree.get_children():
            self.refresh_row(pair)

    # ----- sự kiện -----
    def on_tf_change(self):
        self.set_headings()
        self.refresh_all()
        self.dirty = True

    def on_select(self):
        sel = self.tree.selection()
        if sel:
            self.sel_pair = sel[0]
            self.dirty = True

    def add_pair(self):
        pair = self.entry.get().strip().upper()
        self.entry.delete(0, "end")
        if not pair:
            return
        if not re.fullmatch(r"[A-Z0-9]{5,20}", pair):
            messagebox.showwarning("Sai định dạng", "Tên cặp không hợp lệ, ví dụ: BTCUSDT")
            return
        if self.tree.exists(pair):
            messagebox.showinfo("Thông báo", f"{pair} đã có trong danh sách.")
            return
        self._ensure_row(pair)
        self.stream.subscribe(pair)
        self.load_history_async([pair])

    def remove_pair(self):
        for iid in self.tree.selection():
            self.stream.unsubscribe(iid)
            self.tree.delete(iid)
            self.ticker.pop(iid, None)
            self.last_price.pop(iid, None)
            for iv in INTERVALS:
                self.candles.pop((iid, iv), None)
        children = self.tree.get_children()
        if children:
            self.tree.selection_set(children[0])
        else:
            self.sel_pair = None
            self.dirty = True

    def load_history_async(self, pairs):
        def worker():
            for p in pairs:
                for iv in INTERVALS:
                    try:
                        self.q.put(("history", (p, iv, fetch_klines(p, iv))))
                    except Exception as e:
                        self.q.put(("status", f"⚠️ Không tải được nến {p} {iv}: {e}"))
        threading.Thread(target=worker, daemon=True).start()

    # ----- xử lý dữ liệu từ WebSocket -----
    def poll_queue(self):
        try:
            while True:
                kind, data = self.q.get_nowait()
                if kind == "status":
                    self.status.set(data)
                elif kind == "resync":
                    self.load_history_async(list(self.tree.get_children()))
                elif kind == "history":
                    pair, iv, rows = data
                    if self.tree.exists(pair):
                        self.candles[(pair, iv)] = rows
                        if iv == self.tf.get():
                            self.refresh_row(pair)
                        if pair == self.sel_pair and iv == self.tf.get():
                            self.dirty = True
                elif kind == "tick":
                    self.on_tick(data)
                elif kind == "kline":
                    self.on_kline(data)
        except queue.Empty:
            pass
        if self.dirty:
            self.dirty = False
            self.draw_chart()
        self.after(100, self.poll_queue)

    def on_tick(self, d):
        pair = d["s"]
        if not self.tree.exists(pair):
            return
        self.ticker[pair] = d
        price = float(d["c"])
        prev = self.last_price.get(pair)
        self.last_price[pair] = price
        if prev is not None and price != prev:
            self.tree.item(pair, tags=("up",) if price > prev else ("down",))
        self.refresh_row(pair)

    def on_kline(self, d):
        pair, k = d["s"], d["k"]
        key = (pair, k["i"])
        lst = self.candles.get(key)
        if lst is None:  # chưa tải xong lịch sử
            return
        merge_candle(lst, [int(k["t"]), float(k["o"]), float(k["h"]), float(k["l"]), float(k["c"])])
        if k["i"] == self.tf.get():
            if pair == self.sel_pair:
                self.dirty = True

    # ----- biểu đồ -----
    def draw_chart(self):
        c = self.canvas
        c.delete("all")
        w, h = c.winfo_width(), c.winfo_height()
        if w < 100 or h < 100:
            return
        pair, tf = self.sel_pair, self.tf.get()
        candles = self.candles.get((pair, tf)) if pair else None
        if not candles:
            c.create_text(w / 2, h / 2, fill="#848e9c", text="Chọn một cặp trong bảng / đang tải nến...")
            return

        bands = bollinger_series([x[4] for x in candles])
        n = min(SHOW_CANDLES, len(candles))
        view, vb = candles[-n:], bands[-n:]
        lows = [x[3] for x in view] + [b[2] for b in vb if b]
        highs = [x[2] for x in view] + [b[0] for b in vb if b]
        lo, hi = min(lows), max(highs)
        if hi == lo:
            hi, lo = hi * 1.01, lo * 0.99
        span = hi - lo
        hi, lo = hi + span * 0.03, lo - span * 0.03

        left, right, top, bottom = 10, 85, 30, 12
        pw, ph = w - left - right, h - top - bottom
        step = pw / n

        def y(p):
            return top + (hi - p) / (hi - lo) * ph

        # lưới + nhãn giá
        for i in range(5):
            p = lo + (hi - lo) * i / 4
            c.create_line(left, y(p), left + pw, y(p), fill="#2b3139")
            c.create_text(left + pw + 6, y(p), anchor="w", fill="#848e9c", font=("Arial", 9), text=fmt_price(round(p, 6)))

        # nến
        bw = max(1.0, step * 0.6)
        for i, (_, o, hh, ll, cl) in enumerate(view):
            x = left + (i + 0.5) * step
            col = "#0ecb81" if cl >= o else "#f6465d"
            c.create_line(x, y(hh), x, y(ll), fill=col)
            y1, y2 = y(max(o, cl)), y(min(o, cl))
            c.create_rectangle(x - bw / 2, y1, x + bw / 2, max(y2, y1 + 1), fill=col, outline=col)

        # dải Bollinger
        for idx, color in ((0, "#4c8dff"), (1, "#f0b90b"), (2, "#4c8dff")):
            pts = []
            for i, b in enumerate(vb):
                if b:
                    pts += [left + (i + 0.5) * step, y(b[idx])]
            if len(pts) >= 4:
                c.create_line(*pts, fill=color, width=1.5)

        # tiêu đề + chú thích
        c.create_text(left, 14, anchor="w", fill="#eaecef", font=("Arial", 11, "bold"),
                      text=f"{pair}  {tf}  BB({BB_PERIOD}, {BB_K:g})")
        x0 = left + 230
        for label, color in (("Trên/Dưới", "#4c8dff"), ("Giữa (SMA)", "#f0b90b")):
            c.create_line(x0, 14, x0 + 18, 14, fill=color, width=2)
            c.create_text(x0 + 24, 14, anchor="w", fill="#848e9c", font=("Arial", 9), text=label)
            x0 += 110

    def on_close(self):
        self.stream.stop()
        self.destroy()


if __name__ == "__main__":
    App().mainloop()