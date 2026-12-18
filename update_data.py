import io, os, re, json, math, time, ssl, requests, urllib3
import pandas as pd
import yfinance as yf
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from html.parser import HTMLParser
from requests.adapters import HTTPAdapter
from urllib3.util.ssl_ import create_urllib3_context

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

class TLSAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        ctx = create_urllib3_context()
        ctx.set_ciphers("DEFAULT@SECLEVEL=1")
        ctx.options |= getattr(ssl, "OP_LEGACY_SERVER_CONNECT", 0x4)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)

def get_session():
    s = requests.Session()
    s.mount("https://", TLSAdapter())
    s.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "application/json, text/csv, text/html, */*"
    })
    return s

SESSION = get_session()

class SimpleTableParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_td = False
        self.rows = []
        self.curr_row = []
        self.curr_cell = []

    def handle_starttag(self, tag, attrs):
        if tag in ("td", "th"):
            self.in_td = True
            self.curr_cell = []
        elif tag == "tr":
            self.curr_row = []

    def handle_endtag(self, tag):
        if tag in ("td", "th"):
            self.in_td = False
            self.curr_row.append("".join(self.curr_cell).strip())
        elif tag == "tr":
            if self.curr_row:
                self.rows.append(self.curr_row)

    def handle_data(self, data):
        if self.in_td:
            self.curr_cell.append(data)

SECTOR_CODE_MAP = {
    "01": "水泥工業", "02": "食品工業", "03": "塑膠工業", "04": "紡織纖維",
    "05": "電機機械", "06": "電器電纜", "08": "玻璃陶瓷", "09": "造紙工業",
    "10": "鋼鐵工業", "11": "橡膠工業", "12": "汽車工業", "14": "建材營造",
    "15": "航運業", "16": "觀光餐旅", "17": "金融保險", "18": "貿易百貨",
    "20": "其他業", "21": "化學工業", "22": "生技醫療業", "23": "油電燃氣業",
    "24": "半導體業", "25": "電腦及週邊設備業", "26": "光電業", "27": "通信網路業",
    "28": "電子零組件業", "29": "電子通路業", "30": "資訊服務業", "31": "其他電子業",
    "32": "文化創意業", "33": "農業科技業", "34": "電子商務", "35": "綠能環保",
    "36": "數位雲端", "37": "運動休閒", "38": "居家生活"
}

def safe_num(val, nd=2, default=0.0):
    try:
        v = float(val)
        if math.isnan(v) or math.isinf(v):
            return default
        return round(v, nd)
    except Exception:
        return default

def fetch_open_json(url):
    try:
        r = SESSION.get(url, timeout=25, verify=False)
        data = r.json()
        return data if isinstance(data, list) else []
    except Exception as e:
        print(f"OpenAPI 抓取失敗 ({url}): {e}")
        return []

def find_col(row, keywords):
    for k in row.keys():
        if all(kw in k for kw in keywords):
            return k
    return None

def find_col_any(row, keyword_groups):
    for kws in keyword_groups:
        col = find_col(row, kws)
        if col:
            return col
    return None

def find_field_idx(fields, include_kws, exclude_kws=None):
    exclude_kws = exclude_kws or []
    for idx, f in enumerate(fields):
        name = str(f)
        if all(k in name for k in include_kws) and not any(k in name for k in exclude_kws):
            return idx
    return -1

def to_float(val):
    if val is None:
        return 0.0
    s = str(val).replace(",", "").replace("%", "").strip()
    if s in ["", "-", "N/A", "不適用", "None", "nan"]:
        return 0.0
    try:
        v = float(s)
        return 0.0 if (math.isnan(v) or math.isinf(v)) else v
    except ValueError:
        return 0.0

def get_expected_fin_quarter(now_tw):
    """依台股財報公告期限（3/31、5/15、8/14、11/14）推算最新已公告季別"""
    y, md = now_tw.year, now_tw.month * 100 + now_tw.day
    if md < 331:
        return f"{y - 1} Q3"
    elif md < 515:
        return f"{y - 1} Q4"
    elif md < 814:
        return f"{y} Q1"
    elif md < 1114:
        return f"{y} Q2"
    else:
        return f"{y} Q3"

def get_intraday_vol_factor(now_tw):
    """盤中時間預估量係數：週一至週五 09:05~13:29 自動換算全日預估量"""
    if now_tw.weekday() >= 5:
        return 1.0
    mins_now = now_tw.hour * 60 + now_tw.minute
    open_m, close_m = 9 * 60, 13 * 60 + 30  # 270 分鐘
    if mins_now < open_m + 5 or mins_now >= close_m:
        return 1.0
    elapsed = mins_now - open_m
    ratio = max(0.10, min(1.0, elapsed / 270.0))
    return round(min(10.0, 1.0 / ratio), 2)

def load_prev_state():
    if not os.path.exists("data.json"):
        return {}, {}
    try:
        with open("data.json", "r", encoding="utf-8") as f:
            old = json.load(f)
        prev_tdcc_meta = {
            "tdccDate": old.get("tdccDate", ""),
            "prevMap": old.get("tdccPrevMap", {}),
            "currMap": {s["code"]: s.get("major400Pct", 0.0) for s in old.get("stocks", []) if s.get("major400Pct", 0) > 0},
            "diffMap": {s["code"]: s.get("major400Diff", 0.0) for s in old.get("stocks", [])}
        }
        prev_fund_cache = old.get("fundCache", {})
        if not isinstance(prev_fund_cache, dict):
            prev_fund_cache = {}
        return prev_fund_cache, prev_tdcc_meta
    except Exception:
        return {}, {}

def get_all_tw_stocks():
    url = "https://api.finmindtrade.com/api/v4/data"
    try:
        r = SESSION.get(url, params={"dataset": "TaiwanStockInfo"}, timeout=20).json()
        df = pd.DataFrame(r.get("data", []))
        if not df.empty:
            df = df[df["stock_id"].str.match(r"^[1-9]\d{3}$")]
            exclude = ["ETF", "ETN", "受益證券", "存託憑證", "指數投資證券", "其他", ""]
            df = df[~df["industry_category"].isin(exclude)]
            df = df[df["type"].isin(["twse", "tpex"])]
            return df.drop_duplicates(subset=["stock_id"])[["stock_id", "stock_name", "industry_category", "type"]]
    except Exception as e:
        print(f"FinMind 清單讀取異常: {e}")
    return pd.DataFrame()

def fetch_valuation_map():
    """抓取證交所與櫃買中心每日個股 PE / PB / 殖利率"""
    twse_v = fetch_open_json("https://openapi.twse.com.tw/v1/exchangeReport/BWIBBU_ALL")
    tpex_v = fetch_open_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_peratio_analysis")
    val_map = {}
    for row in (twse_v + tpex_v):
        c_code = find_col_any(row, [["Code"], ["SecuritiesCompanyCode"], ["代號"]])
        if not c_code:
            continue
        code = str(row.get(c_code, "")).strip()
        if len(code) != 4 or not code.isdigit() or code.startswith("0"):
            continue
        pe = to_float(row.get(find_col_any(row, [["PEratio"], ["PriceEarningRatio"], ["本益比"]])))
        pb = to_float(row.get(find_col_any(row, [["PBratio"], ["PriceBookRatio"], ["淨值比"]])))
        dy = to_float(row.get(find_col_any(row, [["DividendYield"], ["YieldRatio"], ["殖利率"]])))
        val_map[code] = {
            "pe": round(pe, 2) if pe > 0 else 0.0,
            "pb": round(pb, 2) if pb > 0 else 0.0,
            "dy": round(dy, 2) if dy > 0 else 0.0
        }
    print(f"PE/PB 估值資料取得 {len(val_map)} 檔。")
    return val_map

def fetch_latest_fin_openapi():
    """抓取證交所與櫃買中心最新季報彙總（累積 EPS、毛利率、營益率）"""
    twse_f = fetch_open_json("https://openapi.twse.com.tw/v1/opendata/t187ap14_L")
    tpex_f = fetch_open_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap14_O")
    fin_map = {}
    latest_q_str = ""
    for row in (twse_f + tpex_f):
        c_code = find_col_any(row, [["公司代號"], ["代號"]])
        if not c_code:
            continue
        code = str(row.get(c_code, "")).strip()
        if len(code) != 4 or not code.isdigit() or code.startswith("0"):
            continue
        yr_raw = int(to_float(row.get(find_col_any(row, [["年度"]]))))
        q_raw = int(to_float(row.get(find_col_any(row, [["季別"]]))))
        ad_yr = yr_raw + 1911 if 0 < yr_raw < 300 else yr_raw
        q_label = f"{ad_yr} Q{q_raw}" if (ad_yr >= 2020 and 1 <= q_raw <= 4) else ""
        if q_label and (not latest_q_str or q_label > latest_q_str):
            latest_q_str = q_label

        rev = to_float(row.get(find_col_any(row, [["營業收入"]])))
        gp_col = find_col_any(row, [["營業毛利"]])
        gp = to_float(row.get(gp_col)) if gp_col else None
        op_col = find_col_any(row, [["營業利益"]])
        op = to_float(row.get(op_col)) if op_col else None
        eps_col = find_col_any(row, [["基本每股盈餘"], ["每股盈餘"]])
        eps = to_float(row.get(eps_col)) if eps_col else 0.0

        gm = round((gp / rev) * 100.0, 1) if (rev > 0 and gp is not None and gp != 0) else None
        om = round((op / rev) * 100.0, 1) if (rev > 0 and op is not None) else None
        fin_map[code]
