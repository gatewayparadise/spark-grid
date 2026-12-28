import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st

st.set_page_config(page_title="0-1 DTE Spark-Chart Grid", layout="wide")

st.markdown("""<style>
.stApp { background-color: #000000; color: #FFFFFF; }
.coil-badge { background-color: #003B14; color: #00C805; padding: 2px 8px; border-radius: 4px; font-size: 12px; font-weight: 600; display: inline-block; margin-right: 4px; }
.mirror-badge { background-color: #002B36; color: #00E5FF; padding: 2px 8px; border-radius: 4px; font-size: 12px; font-weight: 600; display: inline-block; }
</style>""", unsafe_allow_html=True)

class RateLimiter:
    def __init__(self, max_per_minute: int = 110):
        self.min_interval = 60.0 / max_per_minute
        self.lock = threading.Lock()
        self.last_call = 0.0

    def wait(self):
        with self.lock:
            now = time.monotonic()
            elapsed = now - self.last_call
            if elapsed < self.min_interval:
                time.sleep(self.min_interval - elapsed)
            self.last_call = time.monotonic()

def parse_occ_symbol(occ: str):
    clean = occ.strip().upper().replace("O:", "")
    m = re.match(r"^([A-Z\.]+)(\d{6})([CP])(\d{8})$", clean)
    if not m:
        return None
    ticker, exp_raw, opt_type, strike_raw = m.groups()
    exp_date = datetime.strptime(exp_raw, "%y%m%d").strftime("%b %d, %Y")
    strike = int(strike_raw) / 1000.0
    side = "Call" if opt_type == "C" else "Put"
    return {"occ": clean, "ticker": ticker, "exp_date": exp_date, "side": side, "strike": strike, "label": f"{ticker} ${strike:g} {side}"}

def tradier_get(endpoint: str, params: dict, token: str, base_url: str, limiter: RateLimiter):
    limiter.wait()
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    for attempt in range(3):
        try:
            r = requests.get(f"{base_url}{endpoint}", headers=headers, params=params, timeout=12)
            if r.status_code == 429:
                time.sleep(5 * (attempt + 1))
                continue
            return r.json()
        except Exception:
            time.sleep(1)
    return {}

def fetch_all_throttled(parsed_list: list, token: str, base_url: str, progress_bar, status_text):
    limiter = RateLimiter(max_per_minute=110)
    now = datetime.now()
    status_text.text("Fetching batch quotes...")
    all_occs = ",".join([p["occ"] for p in parsed_list])
    q_json = tradier_get("/markets/quotes", {"symbols": all_occs, "greeks": "false"}, token, base_url, limiter)
    q_raw = q_json.get("quotes", {}).get("quote", []) if q_json.get("quotes") else []
    if isinstance(q_raw, dict):
        q_raw = [q_raw]
    quote_map = {q["symbol"]: q for q in q_raw if "symbol" in q}

    unique_tickers = sorted(list({p["ticker"] for p in parsed_list}))
    eq_map = {}

    def get_eq(ticker):
        eq_json = tradier_get("/markets/timesales", {"symbol": ticker, "interval": "15min", "start": (now - timedelta(days=5)).strftime("%Y-%m-%d %H:%M"), "session_filter": "open"}, token, base_url, limiter)
        series = eq_json.get("series", {}).get("data", []) if eq_json.get("series") else []
        if isinstance(series, dict):
            series = [series]
        df = pd.DataFrame(series)
        if not df.empty:
            df["dt"] = pd.to_datetime(df["time"])
            for col in ["open", "high", "low", "close"]:
                df[col[0]] = pd.to_numeric(df[col], errors="coerce")
            df = df.tail(50)
        return ticker, df

    with ThreadPoolExecutor(max_workers=4) as ex:
        for t, df in ex.map(get_eq, unique_tickers):
            eq_map[t] = df

    def get_opt_bars(parsed):
        occ = parsed["occ"]
        d_json = tradier_get("/markets/history", {"symbol": occ, "interval": "daily", "start": (now - timedelta(days=120)).strftime("%Y-%m-%d"), "end": now.strftime("%Y-%m-%d")}, token, base_url, limiter)
        d_list = d_json.get("history", {}).get("day", []) if d_json.get("history") else []
        if isinstance(d_list, dict):
            d_list = [d_list]
        opt_daily = pd.DataFrame(d_list)
        if not opt_daily.empty:
            opt_daily["dt"] = pd.to_datetime(opt_daily["date"])
            for col in ["open", "high", "low", "close"]:
                opt_daily[col[0]] = pd.to_numeric(opt_daily[col], errors="coerce")

        i_json = tradier_get("/markets/timesales", {"symbol": occ, "interval": "15min", "start": (now - timedelta(days=10)).strftime("%Y-%m-%d %H:%M"), "session_filter": "open"}, token, base_url, limiter)
        i_list = i_json.get("series", {}).get("data", []) if i_json.get("series") else []
        if isinstance(i_list, dict):
            i_list = [i_list]
        opt_hourly = pd.DataFrame(i_list)
        if not opt_hourly.empty:
            opt_hourly["dt"] = pd.to_datetime(opt_hourly["time"])
            for col in ["open", "high", "low", "close"]:
                opt_hourly[col[0]] = pd.to_numeric(opt_hourly[col], errors="coerce")
            opt_hourly = opt_hourly.set_index("dt").resample("1h").agg({"o": "first", "h": "max", "l": "min", "c": "last"}).dropna().reset_index()

        q = quote_map.get(occ, {})
        last_price = float(q.get("last") or 0.0)
        pct_change = float(q.get("change_percentage") or 0.0)
        coil_ratio = 999.0
        recent_d = opt_daily.tail(15).copy()
        if len(recent_d) >= 5:
            recent_d["range"] = recent_d["h"] - recent_d["l"]
            avg_prior = recent_d.iloc[:-1]["range"].mean()
            if avg_prior > 0:
                coil_ratio = float(recent_d.iloc[-1]["range"] / avg_prior)

        return {"parsed": parsed, "eq_df": eq_map.get(parsed["ticker"], pd.DataFrame()), "opt_daily_full": opt_daily, "opt_hourly_full": opt_hourly, "coil_ratio": coil_ratio, "last_price": last_price, "pct_change": pct_change}

    results = []
    total = len(parsed_list)
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(get_opt_bars, p) for p in parsed_list]
        for idx, f in enumerate(as_completed(futures), start=1):
            results.append(f.result())
            progress_bar.progress(idx / total)
            status_text.text(f"Loaded {idx}/{total} contracts...")
    return results
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st

st.set_page_config(page_title="0-1 DTE Spark-Chart Grid", layout="wide")

st.markdown("""<style>
.stApp { background-color: #000000; color: #FFFFFF; }
.coil-badge { background-color: #003B14; color: #00C805; padding: 2px 8px; border-radius: 4px; font-size: 12px; font-weight: 600; display: inline-block; margin-right: 4px; }
.mirror-badge { background-color: #002B36; color: #00E5FF; padding: 2px 8px; border-radius: 4px; font-size: 12px; font-weight: 600; display: inline-block; }
</style>""", unsafe_allow_html=True)

class RateLimiter:
    def __init__(self, max_per_minute: int = 110):
        self.min_interval = 60.0 / max_per_minute
        self.lock = threading.Lock()
        self.last_call = 0.0

    def wait(self):
        with self.lock:
            now = time.monotonic()
            elapsed = now - self.last_call
            if elapsed < self.min_interval:
                time.sleep(self.min_interval - elapsed)
            self.last_call = time.monotonic()

def parse_occ_symbol(occ: str):
    clean = occ.strip().upper().replace("O:", "")
    m = re.match(r"^([A-Z\.]+)(\d{6})([CP])(\d{8})$", clean)
    if not m:
        return None
    ticker, exp_raw, opt_type, strike_raw = m.groups()
    exp_date = datetime.strptime(exp_raw, "%y%m%d").strftime("%b %d, %Y")
    strike = int(strike_raw) / 1000.0
    side = "Call" if opt_type == "C" else "Put"
    return {"occ": clean, "ticker": ticker, "exp_date": exp_date, "side": side, "strike": strike, "label": f"{ticker} ${strike:g} {side}"}

def tradier_get(endpoint: str, params: dict, token: str, base_url: str, limiter: RateLimiter):
    limiter.wait()
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    for attempt in range(3):
        try:
            r = requests.get(f"{base_url}{endpoint}", headers=headers, params=params, timeout=12)
            if r.status_code == 429:
                time.sleep(5 * (attempt + 1))
                continue
            return r.json()
        except Exception:
            time.sleep(1)
    return {}

def fetch_all_throttled(parsed_list: list, token: str, base_url: str, progress_bar, status_text):
    limiter = RateLimiter(max_per_minute=110)
    now = datetime.now()
    status_text.text("Fetching batch quotes...")
    all_occs = ",".join([p["occ"] for p in parsed_list])
    q_json = tradier_get("/markets/quotes", {"symbols": all_occs, "greeks": "false"}, token, base_url, limiter)
    q_raw = q_json.get("quotes", {}).get("quote", []) if q_json.get("quotes") else []
    if isinstance(q_raw, dict):
        q_raw = [q_raw]
    quote_map = {q["symbol"]: q for q in q_raw if "symbol" in q}

    unique_tickers = sorted(list({p["ticker"] for p in parsed_list}))
    eq_map = {}

    def get_eq(ticker):
        eq_json = tradier_get("/markets/timesales", {"symbol": ticker, "interval": "15min", "start": (now - timedelta(days=5)).strftime("%Y-%m-%d %H:%M"), "session_filter": "open"}, token, base_url, limiter)
        series = eq_json.get("series", {}).get("data", []) if eq_json.get("series") else []
        if isinstance(series, dict):
            series = [series]
        df = pd.DataFrame(series)
        if not df.empty:
            df["dt"] = pd.to_datetime(df["time"])
            for col in ["open", "high", "low", "close"]:
                df[col[0]] = pd.to_numeric(df[col], errors="coerce")
            df = df.tail(50)
        return ticker, df

    with ThreadPoolExecutor(max_workers=4) as ex:
        for t, df in ex.map(get_eq, unique_tickers):
            eq_map[t] = df

    def get_opt_bars(parsed):
        occ = parsed["occ"]
        d_json = tradier_get("/markets/history", {"symbol": occ, "interval": "daily", "start": (now - timedelta(days=120)).strftime("%Y-%m-%d"), "end": now.strftime("%Y-%m-%d")}, token, base_url, limiter)
        d_list = d_json.get("history", {}).get("day", []) if d_json.get("history") else []
        if isinstance(d_list, dict):
            d_list = [d_list]
        opt_daily = pd.DataFrame(d_list)
        if not opt_daily.empty:
            opt_daily["dt"] = pd.to_datetime(opt_daily["date"])
            for col in ["open", "high", "low", "close"]:
                opt_daily[col[0]] = pd.to_numeric(opt_daily[col], errors="coerce")

        i_json = tradier_get("/markets/timesales", {"symbol": occ, "interval": "15min", "start": (now - timedelta(days=10)).strftime("%Y-%m-%d %H:%M"), "session_filter": "open"}, token, base_url, limiter)
        i_list = i_json.get("series", {}).get("data", []) if i_json.get("series") else []
        if isinstance(i_list, dict):
            i_list = [i_list]
        opt_hourly = pd.DataFrame(i_list)
        if not opt_hourly.empty:
            opt_hourly["dt"] = pd.to_datetime(opt_hourly["time"])
            for col in ["open", "high", "low", "close"]:
                opt_hourly[col[0]] = pd.to_numeric(opt_hourly[col], errors="coerce")
            opt_hourly = opt_hourly.set_index("dt").resample("1h").agg({"o": "first", "h": "max", "l": "min", "c": "last"}).dropna().reset_index()

        q = quote_map.get(occ, {})
        last_price = float(q.get("last") or 0.0)
        pct_change = float(q.get("change_percentage") or 0.0)
        coil_ratio = 999.0
        recent_d = opt_daily.tail(15).copy()
        if len(recent_d) >= 5:
            recent_d["range"] = recent_d["h"] - recent_d["l"]
            avg_prior = recent_d.iloc[:-1]["range"].mean()
            if avg_prior > 0:
                coil_ratio = float(recent_d.iloc[-1]["range"] / avg_prior)

        return {"parsed": parsed, "eq_df": eq_map.get(parsed["ticker"], pd.DataFrame()), "opt_daily_full": opt_daily, "opt_hourly_full": opt_hourly, "coil_ratio": coil_ratio, "last_price": last_price, "pct_change": pct_change}

    results = []
    total = len(parsed_list)
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(get_opt_bars, p) for p in parsed_list]
        for idx, f in enumerate(as_completed(futures), start=1):
            results.append(f.result())
            progress_bar.progress(idx / total)
            status_text.text(f"Loaded {idx}/{total} contracts...")
    return results

def apply_ma(df: pd.DataFrame, ma_type: str, ma_len: int, bars: int):
    if df.empty:
        return pd.DataFrame()
    work = df.copy()
    work["ma"] = work["c"].ewm(span=ma_len, adjust=False).mean() if ma_type == "EMA" else work["c"].rolling(window=ma_len, min_periods=1).mean()
    return work.tail(bars).reset_index(drop=True)

def make_line_chart(df: pd.DataFrame):
    fig = go.Figure()
    if not df.empty:
        color = "#00C805" if df["c"].iloc[-1] >= df["c"].iloc[0] else "#FF5000"
        fig.add_trace(go.Scatter(x=list(range(len(df))), y=df["c"], mode="lines", line=dict(color=color, width=2), hovertemplate="$%{y:.2f}<extra></extra>"))
    fig.update_layout(height=100, margin=dict(l=2, r=2, t=2, b=2), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", xaxis=dict(visible=False), yaxis=dict(visible=False), showlegend=False)
    return fig

def make_candle_chart(df: pd.DataFrame, show_ma: bool, ma_label: str):
    fig = go.Figure()
    if not df.empty:
        x_idx = list(range(len(df)))
        hover_text = [f"{r['dt'].strftime('%m/%d %H:%M')}<br>O:${r['o']:.2f} H:${r['h']:.2f}<br>L:${r['l']:.2f} C:${r['c']:.2f}" + (f"<br>{ma_label}:${r['ma']:.2f}" if show_ma and "ma" in df.columns else "") for _, r in df.iterrows()]
        fig.add_trace(go.Candlestick(x=x_idx, open=df["o"], high=df["h"], low=df["l"], close=df["c"], increasing=dict(line=dict(color="#00C805", width=1.2), fillcolor="#00C805"), decreasing=dict(line=dict(color="#FF5000", width=1.2), fillcolor="#FF5000"), text=hover_text, hoverinfo="text"))
        if show_ma and "ma" in df.columns and len(df) >= 2:
            ma_color = "#00E5FF" if df["ma"].iloc[-1] >= df["ma"].iloc[-2] else "#FF9100"
            fig.add_trace(go.Scatter(x=x_idx, y=df["ma"], mode="lines", line=dict(color=ma_color, width=1.6), hoverinfo="skip"))
    fig.update_layout(height=100, margin=dict(l=2, r=2, t=2, b=2), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", xaxis=dict(visible=False, rangeslider=dict(visible=False)), yaxis=dict(visible=False), showlegend=False)
    return fig

with st.sidebar:
    st.title("0-1 DTE Real-Time Grid")
    tradier_token = st.text_input("Tradier Access Token", type="password")
    env_mode = st.radio("Environment", ["Production (Real-Time)", "Sandbox (Testing)"], index=0)
    base_url = "https://tradier.com" if "Production" in env_mode else "https://tradier.com"
    st.markdown("### Candle Zoom Sliders")
    daily_zoom = st.slider("Daily Candles Visible", 4, 20, 12, 1)
    hourly_zoom = st.slider("Hourly Candles Visible", 4, 30, 16, 1)
    st.markdown("### MA Perspective Line")
    show_ma = st.checkbox("Overlay Moving Average", value=True)
    c_ma1, c_ma2 = st.columns(2)
    ma_length = c_ma1.number_input("MA Length", 2, 100, 9, 1)
    ma_type = c_ma2.selectbox("MA Type", ["EMA", "SMA"], index=0)
    ma_label = f"{int(ma_length)} {ma_type}"
    st.markdown("### Layout & Grouping")
    group_mirror = st.checkbox("Group Call/Put Mirror Pairs", value=True)
    sort_by_coil = st.checkbox("Sort by Tightest Coil", value=True)
    st.markdown("### Watchlist Symbols (Up to 100)")
    raw_symbols = st.text_area("Paste OCC Symbols (1 per line)", value="GLD261228P00330000\nGLD261228C00335000\nSPY261228C00595000\nSPY261228P00590000", height=160)
    refresh_btn = st.button("Refresh Real-Time Charts", use_container_width=True)

st.subheader("0-1 DTE Real-Time Panoramic Spark-Chart Grid")
if show_ma:

    def apply_ma(df: pd.DataFrame, ma_type: str, ma_len: int, bars: int):
    if df.empty:
        return pd.DataFrame()
    work = df.copy()
    work["ma"] = work["c"].ewm(span=ma_len, adjust=False).mean() if ma_type == "EMA" else work["c"].rolling(window=ma_len, min_periods=1).mean()
    return work.tail(bars).reset_index(drop=True)

def make_line_chart(df: pd.DataFrame):
    fig = go.Figure()
    if not df.empty:
        color = "#00C805" if df["c"].iloc[-1] >= df["c"].iloc[0] else "#FF5000"
        fig.add_trace(go.Scatter(x=list(range(len(df))), y=df["c"], mode="lines", line=dict(color=color, width=2), hovertemplate="$%{y:.2f}<extra></extra>"))
    fig.update_layout(height=100, margin=dict(l=2, r=2, t=2, b=2), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", xaxis=dict(visible=False), yaxis=dict(visible=False), showlegend=False)
    return fig

def make_candle_chart(df: pd.DataFrame, show_ma: bool, ma_label: str):
    fig = go.Figure()
    if not df.empty:
        x_idx = list(range(len(df)))
        hover_text = [f"{r['dt'].strftime('%m/%d %H:%M')}<br>O:${r['o']:.2f} H:${r['h']:.2f}<br>L:${r['l']:.2f} C:${r['c']:.2f}" + (f"<br>{ma_label}:${r['ma']:.2f}" if show_ma and "ma" in df.columns else "") for _, r in df.iterrows()]
        fig.add_trace(go.Candlestick(x=x_idx, open=df["o"], high=df["h"], low=df["l"], close=df["c"], increasing=dict(line=dict(color="#00C805", width=1.2), fillcolor="#00C805"), decreasing=dict(line=dict(color="#FF5000", width=1.2), fillcolor="#FF5000"), text=hover_text, hoverinfo="text"))
        if show_ma and "ma" in df.columns and len(df) >= 2:
            ma_color = "#00E5FF" if df["ma"].iloc[-1] >= df["ma"].iloc[-2] else "#FF9100"
            fig.add_trace(go.Scatter(x=x_idx, y=df["ma"], mode="lines", line=dict(color=ma_color, width=1.6), hoverinfo="skip"))
    fig.update_layout(height=100, margin=dict(l=2, r=2, t=2, b=2), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", xaxis=dict(visible=False, rangeslider=dict(visible=False)), yaxis=dict(visible=False), showlegend=False)
    return fig

with st.sidebar:
    st.title("0-1 DTE Real-Time Grid")
    tradier_token = st.text_input("Tradier Access Token", type="password")
    env_mode = st.radio("Environment", ["Production (Real-Time)", "Sandbox (Testing)"], index=0)
    base_url = "https://tradier.com" if "Production" in env_mode else "https://tradier.com"
    st.markdown("### Candle Zoom Sliders")
    daily_zoom = st.slider("Daily Candles Visible", 4, 20, 12, 1)
    hourly_zoom = st.slider("Hourly Candles Visible", 4, 30, 16, 1)
    st.markdown("### MA Perspective Line")
    show_ma = st.checkbox("Overlay Moving Average", value=True)
    c_ma1, c_ma2 = st.columns([1, 1])
    ma_length = c_ma1.number_input("MA Length", 2, 100, 9, 1)
    ma_type = c_ma2.selectbox("MA Type", ["EMA", "SMA"], index=0)
    ma_label = f"{int(ma_length)} {ma_type}"
    st.markdown("### Layout & Grouping")
    group_mirror = st.checkbox("Group Call/Put Mirror Pairs", value=True)
    sort_by_coil = st.checkbox("Sort by Tightest Coil", value=True)
    st.markdown("### Watchlist Symbols (Up to 100)")
    raw_symbols = st.text_area("Paste OCC Symbols (1 per line)", value="GLD261228P00330000\nGLD261228C00335000\nSPY261228C00595000\nSPY261228P00590000", height=160)
    refresh_btn = st.button("Refresh Real-Time Charts", use_container_width=True)

st.subheader("0-1 DTE Real-Time Panoramic Spark-Chart Grid")
if show_ma:
    st.caption(f"Zoom: Last **{daily_zoom}** Daily / **{hourly_zoom}** Hourly Bars | Perspective: **{ma_label}** (Cyan = Up | Amber = Down)")

if not tradier_token:
    st.info("Enter your Tradier Brokerage Access Token in the sidebar to load real-time option sparkcharts.")
    st.stop()

symbols = list(dict.fromkeys([line.strip() for line in raw_symbols.splitlines() if line.strip()]))
parsed_list = [p for s in symbols if (p := parse_occ_symbol(s)) is not None][:100]
if not parsed_list:
    st.warning("No valid OCC symbols detected. Example: GLD261228P00330000")
    st.stop()

if "grid_data" not in st.session_state or refresh_btn:
    p_bar = st.progress(0.0)
    s_txt = st.empty()
    st.session_state["grid_data"] = fetch_all_throttled(parsed_list, tradier_token, base_url, p_bar, s_txt)
    p_bar.empty()
    s_txt.empty()

grid_data = st.session_state["grid_data"]
ticker_sides = {}
for item in grid_data:
    ticker_sides.setdefault(item["parsed"]["ticker"], set()).add(item["parsed"]["side"])

if group_mirror:
    best_coil = {}
    for item in grid_data:
        t = item["parsed"]["ticker"]
        best_coil[t] = min(best_coil.get(t, 999.0), item["coil_ratio"])
    grid_data = sorted(grid_data, key=lambda x: (best_coil[x["parsed"]["ticker"]], x["parsed"]["ticker"], x["parsed"]["side"]) if sort_by_coil else (x["parsed"]["ticker"], x["parsed"]["side"]))
elif sort_by_coil:
    grid_data = sorted(grid_data, key=lambda x: x["coil_ratio"])

h1, h2, h3, h4 = st.columns([1.4, 1.5, 1.8, 1.8])
h1.markdown("**Contract & Live Quote**")
h2.markdown("**Underlying Equity**")
h3.markdown(f"**Option Daily (Last {daily_zoom})**")
h4.markdown(f"**Option Hourly (Last {hourly_zoom})**")
st.divider()

last_ticker = None
for idx, item in enumerate(grid_data):
    p = item["parsed"]
    occ = p["occ"]
    is_mirror = len(ticker_sides.get(p["ticker"], set())) > 1
    if group_mirror and last_ticker is not None and p["ticker"] != last_ticker:
        st.markdown("<hr style='margin:10px 0;border-color:#2C3035;'>", unsafe_allow_html=True)
    last_ticker = p["ticker"]

    c1, c2, c3, c4 = st.columns([1.4, 1.5, 1.8, 1.8])
    with c1:
        price_str = f"${item['last_price']:.2f}" if item["last_price"] > 0 else "N/A"
        pct_color = "#00C805" if item["pct_change"] >= 0 else "#FF5000"
        st.markdown(f"**{p['label']}**")
        st.caption(f"Exp: {p['exp_date']}")
        st.markdown(f"<span style='font-size:18px;font-weight:700;'>{price_str}</span> <span style='color:{pct_color};font-size:13px;'>({item['pct_change']:+.1f}%)</span>", unsafe_allow_html=True)
        badges = (f"<span class='coil-badge'>Coil {item['coil_ratio']:.2f}x</span>" if item["coil_ratio"] < 0.45 else "") + ("<span class='mirror-badge'>Mirror Pair</span>" if is_mirror else "")
        if badges:
            st.markdown(badges, unsafe_allow_html=True)
    with c2:
        st.plotly_chart(make_line_chart(item["eq_df"]), use_container_width=True, key=f"eq_{occ}_{idx}", config={"displayModeBar": False})
    with c3:
        st.plotly_chart(make_candle_chart(apply_ma(item["opt_daily_full"], ma_type, int(ma_length), daily_zoom), show_ma, ma_label), use_container_width=True, key=f"day_{occ}_{idx}", config={"displayModeBar": False})
    with c4:
        st.plotly_chart(make_candle_chart(apply_ma(item["opt_hourly_full"], ma_type, int(ma_length), hourly_zoom), show_ma, ma_label), use_container_width=True, key=f"hr_{occ}_{idx}", config={"displayModeBar": False})
    st.markdown("<hr style='margin:4px 0;border-color:#1E2124;'>", unsafe_allow_html=True)

