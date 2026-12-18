import io, os, re, sys, json, math, time, ssl, random, requests, urllib3
import pandas as pd
import yfinance as yf
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from requests.adapters import HTTPAdapter
from urllib3.util.ssl_ import create_urllib3_context

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

SCHEMA_VERSION = "6.2"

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

def now_tw():
    return datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=8)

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

EXCLUDE_SECTORS = {"ETF", "ETN", "受益證券", "存託憑證", "指數投資證券", "其他", "其他業", ""}

def safe_num(val, nd=2, default=0.0):
    try:
        v = float(val)
        if math.isnan(v) or math.isinf(v):
            return default
        return round(v, nd)
    except Exception:
        return default

def sanitize_json(obj):
    if isinstance(obj, float):
        return 0.0 if (math.isnan(obj) or math.isinf(obj)) else obj
    if isinstance(obj, dict):
        return {k: sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [sanitize_json(x) for x in obj]
    return obj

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

def to_float_or_none(val):
    if val is None:
        return None
    s = str(val).replace(",", "").replace("%", "").strip()
    if s in ["", "-", "--", "N/A", "不適用", "None", "nan", "NaN"]:
        return None
    try:
        v = float(s)
        return None if (math.isnan(v) or math.isinf(v)) else v
    except ValueError:
        return None

def to_float(val):
    v = to_float_or_none(val)
    return 0.0 if v is None else v

def get_expected_fin_quarter(dt_tw):
    """依台股財報公告期限（3/31、5/15、8/14、11/14）推算最新已公告季別"""
    y, md = dt_tw.year, dt_tw.month * 100 + dt_tw.day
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

def get_intraday_vol_factor(dt_tw):
    if dt_tw.weekday() >= 5:
        return 1.0
    mins_now = dt_tw.hour * 60 + dt_tw.minute
    open_m, close_m = 9 * 60, 13 * 60 + 30
    if mins_now < open_m + 5 or mins_now >= close_m:
        return 1.0
    elapsed = mins_now - open_m
    ratio = max(0.10, min(1.0, elapsed / 270.0))
    return round(min(10.0, 1.0 / ratio), 2)

def load_prev_state():
    if not os.path.exists("data.json"):
        return {}, {}, {}
    try:
        with open("data.json", "r", encoding="utf-8") as f:
            old = json.load(f)
        prev_stocks = {str(s["code"]): s for s in old.get("stocks", []) if isinstance(s, dict) and s.get("code")}
        prev_tdcc_meta = {
            "tdccDate": old.get("tdccDate", ""),
            "prevMap": old.get("tdccPrevMap", {}),
            "currMap": {code: s.get("major400Pct", 0.0) for code, s in prev_stocks.items() if s.get("major400Pct", 0) > 0},
            "diffMap": {code: s.get("major400Diff", 0.0) for code, s in prev_stocks.items()}
        }
        return old, prev_stocks, prev_tdcc_meta
    except Exception as e:
        print(f"讀取舊版 data.json 失敗（將重建）: {e}")
        return {}, {}, {}

def parse_openapi_stock_list(rows, mkt_type):
    items = []
    for row in rows:
        c_code = find_col_any(row, [["公司代號"], ["代號"]])
        c_name = find_col_any(row, [["公司簡稱"], ["公司名稱"], ["名稱"]])
        c_sec = find_col_any(row, [["產業別"]])
        if not c_code:
            continue
        code = str(row.get(c_code, "")).strip()
        if not re.match(r"^[1-9]\d{3}$", code):
            continue
        name = str(row.get(c_name, code)).strip() if c_name else code
        raw_sec = str(row.get(c_sec, "")).strip() if c_sec else ""
        sec = SECTOR_CODE_MAP.get(raw_sec, raw_sec)
        if sec in EXCLUDE_SECTORS:
            continue
        items.append({"stock_id": code, "stock_name": name, "industry_category": sec, "type": mkt_type})
    return items

def get_all_tw_stocks(twse_rev_cache=None, tpex_rev_cache=None):
    try:
        r = SESSION.get("https://api.finmindtrade.com/api/v4/data", params={"dataset": "TaiwanStockInfo"}, timeout=20).json()
        df = pd.DataFrame(r.get("data", []))
        if not df.empty and {"stock_id", "stock_name", "industry_category", "type"}.issubset(df.columns):
            df["stock_id"] = df["stock_id"].astype(str).str.strip()
            df = df[df["stock_id"].str.match(r"^[1-9]\d{3}$")]
            df = df[~df["industry_category"].isin(list(EXCLUDE_SECTORS))]
            df = df[df["type"].isin(["twse", "tpex"])]
            df = df.drop_duplicates(subset=["stock_id"])[["stock_id", "stock_name", "industry_category", "type"]]
            if len(df) >= 500:
                print(f"[來源1 FinMind] 成功取得 {len(df)} 檔上市櫃股票。")
                return df
    except Exception as e:
        print(f"FinMind 清單讀取異常: {e}")

    print("啟動備援 2：證交所/櫃買公司基本資料 OpenAPI...")
    twse_basic = fetch_open_json("https://openapi.twse.com.tw/v1/opendata/t187ap03_L")
    tpex_basic = fetch_open_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O")
    items = parse_openapi_stock_list(twse_basic, "twse") + parse_openapi_stock_list(tpex_basic, "tpex")
    if len(items) >= 500:
        df = pd.DataFrame(items).drop_duplicates(subset=["stock_id"])
        print(f"[來源2 OpenAPI t187ap03] 成功取得 {len(df)} 檔上市櫃股票。")
        return df

    print("啟動備援 3：從月營收 OpenAPI 提取清單...")
    twse_rev = twse_rev_cache if twse_rev_cache is not None else fetch_open_json("https://openapi.twse.com.tw/v1/opendata/t187ap05_L")
    tpex_rev = tpex_rev_cache if tpex_rev_cache is not None else fetch_open_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O")
    items = parse_openapi_stock_list(twse_rev, "twse") + parse_openapi_stock_list(tpex_rev, "tpex")
    if len(items) >= 300:
        df = pd.DataFrame(items).drop_duplicates(subset=["stock_id"])
        print(f"[來源3 OpenAPI t187ap05] 成功取得 {len(df)} 檔上市櫃股票。")
        return df

    return pd.DataFrame()

def fetch_valuation_map(prev_stocks):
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
    src = "live"
    if len(val_map) < 100 and prev_stocks:
        for code, ps in prev_stocks.items():
            if ps.get("pe") or ps.get("pb"):
                val_map[code] = {
                    "pe": to_float(ps.get("pe")),
                    "pb": to_float(ps.get("pb")),
                    "dy": to_float(ps.get("dy"))
                }
        src = "prev_cache"
    print(f"PE/PB 估值資料取得 {len(val_map)} 檔（來源：{src}）。")
    return val_map, src

def fetch_latest_fin_openapi(prev_fin_q):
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

        rev = to_float_or_none(row.get(find_col_any(row, [["營業收入"]])))
        gp_col = find_col_any(row, [["營業毛利"]])
        gp = to_float_or_none(row.get(gp_col)) if gp_col else None
        op_col = find_col_any(row, [["營業利益"]])
        op = to_float_or_none(row.get(op_col)) if op_col else None
        eps_col = find_col_any(row, [["基本每股盈餘"], ["每股盈餘"]])
        # 關鍵修復：找不到欄位時保持 None，絕不硬填 0.0 誤觸 PB 模式
        cum_eps = to_float_or_none(row.get(eps_col)) if eps_col else None

        gm = round((gp / rev) * 100.0, 1) if (rev and rev > 0 and gp is not None) else None
        om = round((op / rev) * 100.0, 1) if (rev and rev > 0 and op is not None) else None
        fin_map[code] = {
            "qLabel": q_label,
            "quarter": q_raw if 1 <= q_raw <= 4 else 0,
            "cumEps": round(cum_eps, 2) if cum_eps is not None else None,
            "gm": gm,
            "om": om
        }
    src = "live" if len(fin_map) >= 100 else ("prev_cache" if prev_fin_q else "empty")
    print(f"財報彙總 OpenAPI 取得 {len(fin_map)} 檔（最新季別：{latest_q_str or prev_fin_q or '未知'}，來源：{src}）。")
    return fin_map, latest_q_str, src

def calc_sector_val_stats(val_map, stock_sector_map):
    pe_by_sec, pb_by_sec = {}, {}
    all_pe, all_pb = [], []
    for code, v in val_map.items():
        sec = stock_sector_map.get(code, "")
        if 0 < v["pe"] < 100:
            all_pe.append(v["pe"])
            if sec:
                pe_by_sec.setdefault(sec, []).append(v["pe"])
        if 0 < v["pb"] < 15:
            all_pb.append(v["pb"])
            if sec:
                pb_by_sec.setdefault(sec, []).append(v["pb"])

    def pcts(arr, default):
        if len(arr) < 5:
            return default
        s = pd.Series(arr)
        return [round(float(s.quantile(0.25)), 2), round(float(s.quantile(0.50)), 2), round(float(s.quantile(0.75)), 2)]

    mkt_pe = pcts(all_pe, [10.0, 15.0, 22.0])
    mkt_pb = pcts(all_pb, [1.0, 1.8, 2.8])
    return (
        {sec: pcts(vals, mkt_pe) for sec, vals in pe_by_sec.items()},
        {sec: pcts(vals, mkt_pb) for sec, vals in pb_by_sec.items()},
        mkt_pe,
        mkt_pb
    )

def get_row_val(df, candidates):
    if df is None or df.empty:
        return None
    for name in candidates:
        if name in df.index:
            return df.loc[name]
    return None

def latest_valid_margin(series_list):
    """取最新一筆非 None 的毛利率/營益率，避免最新季缺欄時把前幾季一起丟掉"""
    idx = -1
    for i in range(len(series_list) - 1, -1, -1):
        if series_list[i] is not None:
            idx = i
            break
    if idx < 0:
        return None, None, None
    val = series_list[idx]
    qoq = round(val - series_list[idx - 1], 1) if (idx >= 1 and series_list[idx - 1] is not None) else None
    yoy = round(val - series_list[idx - 4], 1) if (idx >= 4 and series_list[idx - 4] is not None) else None
    return val, qoq, yoy

def fetch_one_stock_fund(tk, code, target_q, today_str):
    time.sleep(random.uniform(0.08, 0.22))
    res = {
        "q": target_q, "triedQ": target_q, "triedOn": today_str,
        "epsQ": [], "epsTtm": None, "qRevYoY": None,
        "gm": None, "gmQoQ": None, "gmYoY": None,
        "om": None, "omQoQ": None, "omYoY": None,
        "peBand": None, "pbBand": None, "bvps": None
    }
    try:
        t = yf.Ticker(tk)
        qis = t.quarterly_income_stmt
        if qis is not None and not qis.empty:
            cols = sorted(list(qis.columns))
            s_eps = get_row_val(qis, ["Diluted EPS", "Basic EPS"])
            s_rev = get_row_val(qis, ["Total Revenue", "Operating Revenue"])
            s_gp = get_row_val(qis, ["Gross Profit"])
            s_op = get_row_val(qis, ["Operating Income", "EBIT"])

            eps_list, gm_list, om_list, rev_list = [], [], [], []
            for c in cols:
                lbl = f"{str(c.year)[2:]}Q{(c.month - 1) // 3 + 1}"
                if s_eps is not None and pd.notna(s_eps.get(c)):
                    eps_list.append([lbl, safe_num(s_eps[c], 2)])
                rev_v = float(s_rev[c]) if (s_rev is not None and pd.notna(s_rev.get(c))) else 0.0
                rev_list.append(rev_v)
                gm_list.append(round((float(s_gp[c]) / rev_v) * 100.0, 1) if (rev_v > 0 and s_gp is not None and pd.notna(s_gp.get(c))) else None)
                om_list.append(round((float(s_op[c]) / rev_v) * 100.0, 1) if (rev_v > 0 and s_op is not None and pd.notna(s_op.get(c))) else None)

            if eps_list:
                last4 = eps_list[-4:]
                res["epsQ"] = last4
                res["epsTtm"] = round(sum(x[1] for x in last4) * (4.0 / len(last4)), 2)

            if len(rev_list) >= 5 and rev_list[-5] > 0 and rev_list[-1] > 0:
                res["qRevYoY"] = round(((rev_list[-1] - rev_list[-5]) / rev_list[-5]) * 100.0, 1)

            res["gm"], res["gmQoQ"], res["gmYoY"] = latest_valid_margin(gm_list)
            res["om"], res["omQoQ"], res["omYoY"] = latest_valid_margin(om_list)

        hist_m = t.history(period="3y", interval="1mo", auto_adjust=True)
        ais = t.income_stmt
        if hist_m is not None and len(hist_m) >= 12 and ais is not None and not ais.empty:
            a_eps = get_row_val(ais, ["Diluted EPS", "Basic EPS"])
            if a_eps is not None:
                eps_by_yr = {col.year: float(a_eps[col]) for col in ais.columns if pd.notna(a_eps.get(col))}
                sorted_yrs = sorted(eps_by_yr.keys())
                pe_series = []
                for dt, row_m in hist_m.iterrows():
                    match_yrs = [y for y in sorted_yrs if y <= dt.year]
                    if not match_yrs:
                        continue
                    e_m = eps_by_yr[match_yrs[-1]]
                    p_m = float(row_m["Close"])
                    if e_m > 0.1 and p_m > 0:
                        pe_v = p_m / e_m
                        if 1.0 < pe_v < 100.0:
                            pe_series.append(pe_v)
                if len(pe_series) >= 12:
                    s_pe = pd.Series(pe_series)
                    res["peBand"] = [round(float(s_pe.quantile(0.25)), 1), round(float(s_pe.quantile(0.50)), 1), round(float(s_pe.quantile(0.75)), 1)]

        bs = t.balance_sheet
        if hist_m is not None and len(hist_m) >= 12 and bs is not None and not bs.empty:
            eq_row = get_row_val(bs, ["Stockholders Equity", "Common Stock Equity", "Total Equity Gross Minority Interest"])
            sh_row = get_row_val(bs, ["Ordinary Shares Number", "Share Issued"])
            if eq_row is not None and sh_row is not None:
                bvps_by_yr = {
                    col.year: float(eq_row[col]) / float(sh_row[col])
                    for col in bs.columns
                    if pd.notna(eq_row.get(col)) and pd.notna(sh_row.get(col)) and float(sh_row[col]) > 0
                }
                if bvps_by_yr:
                    res["bvps"] = round(bvps_by_yr[max(bvps_by_yr.keys())], 2)
                    sorted_yrs = sorted(bvps_by_yr.keys())
                    pb_series = []
                    for dt, row_m in hist_m.iterrows():
                        match_yrs = [y for y in sorted_yrs if y <= dt.year]
                        if not match_yrs:
                            continue
                        b_m = bvps_by_yr[match_yrs[-1]]
                        p_m = float(row_m["Close"])
                        if b_m > 0 and p_m > 0:
                            pb_v = p_m / b_m
                            if 0.2 < pb_v < 20.0:
                                pb_series.append(pb_v)
                    if len(pb_series) >= 12:
                        s_pb = pd.Series(pb_series)
                        res["pbBand"] = [round(float(s_pb.quantile(0.25)), 2), round(float(s_pb.quantile(0.50)), 2), round(float(s_pb.quantile(0.75)), 2)]
    except Exception:
        pass
    ok = bool(res["epsQ"] or res["peBand"] or res["pbBand"] or res["gm"] is not None)
    return code, res, ok

def merge_fund_entry(old, new_res):
    """關鍵修復：保留舊快取的有效欄位，避免單次 Yahoo 限流把原本資料洗掉"""
    if not isinstance(old, dict):
        return new_res
    merged = dict(old)
    merged["triedQ"] = new_res["triedQ"]
    merged["triedOn"] = new_res["triedOn"]
    if new_res.get("epsQ"):
        merged["q"] = new_res["q"]
    for k in ("epsQ", "epsTtm", "qRevYoY", "gm", "gmQoQ", "gmYoY", "om", "omQoQ", "omYoY", "peBand", "pbBand", "bvps"):
        v = new_res.get(k)
        if v is not None and v != []:
            merged[k] = v
    return merged

def enrich_fund_cache(prev_cache, candidate_list, target_q, today_str, max_fetch=200):
    cache = dict(prev_cache) if isinstance(prev_cache, dict) else {}
    to_fetch = []
    for item in candidate_list:
        code, tk = item["code"], item["tk"]
        old = cache.get(code)
        if not old:
            # 最優先：從未抓過的新股
            to_fetch.append((2000 + item["priority"], code, tk))
        elif old.get("q") != target_q and old.get("triedOn") != today_str:
            # 次優先：跨季需要更新（今日還沒試過）
            to_fetch.append((1000 + item["priority"], code, tk))
        elif not old.get("epsQ") and old.get("triedOn") != today_str:
            # 最後才補重試先前抓不到 EPS 的標的，避免佔滿配額
            to_fetch.append((item["priority"], code, tk))

    to_fetch.sort(key=lambda x: x[0], reverse=True)
    batch = to_fetch[:max_fetch]
    if not batch:
        print("財報與 3 年估值快取已無待補項目。")
        return cache

    print(f"5. 補抓個股近 4 季財報與 3 年估值（本輪 {len(batch)} / 待補 {len(to_fetch)} 檔）...")
    ok_cnt, fail_cnt = 0, 0
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(fetch_one_stock_fund, tk, code, target_q, today_str) for _, code, tk in batch]
        for idx, fut in enumerate(as_completed(futs), 1):
            try:
                code, res, ok = fut.result()
                cache[code] = merge_fund_entry(cache.get(code), res)
                if ok:
                    ok_cnt += 1
                else:
                    fail_cnt += 1
            except Exception:
                fail_cnt += 1
            if idx % 50 == 0 or idx == len(batch):
                print(f"   進度 {idx}/{len(batch)}（成功 {ok_cnt}、無資料/限流 {fail_cnt}）")
    return cache

def fetch_tdcc_major_holders(old_data, prev_stocks, prev_tdcc_meta):
    url = "https://opendata.tdcc.com.tw/getOD.ashx?id=1-5"
    tdcc_date = ""
    major_map = {}
    try:
        r = SESSION.get(url, timeout=30, verify=False)
        df = pd.read_csv(io.BytesIO(r.content), dtype=str)
        c_date = next((c for c in df.columns if "日期" in c), None)
        c_code = next((c for c in df.columns if "代號" in c), None)
        c_lvl = next((c for c in df.columns if "分級" in c), None)
        c_pct = next((c for c in df.columns if "比例" in c), None)
        if not (c_code and c_lvl and c_pct):
            raise ValueError("TDCC 欄位缺失")

        if c_date and not df[c_date].dropna().empty:
            raw_d = str(df[c_date].dropna().iloc[0]).strip()
            tdcc_date = f"{raw_d[:4]}/{raw_d[4:6]}/{raw_d[6:8]}" if len(raw_d) == 8 else raw_d

        df[c_code] = df[c_code].str.strip()
        df = df[df[c_code].str.match(r"^[1-9]\d{3}$", na=False)]
        df["lvl"] = pd.to_numeric(df[c_lvl], errors="coerce")
        df["pct"] = pd.to_numeric(df[c_pct], errors="coerce").fillna(0.0)

        g400 = df[df["lvl"].isin([12, 13, 14, 15])].groupby(c_code)["pct"].sum()
        g1000 = df[df["lvl"] == 15].groupby(c_code)["pct"].sum()

        old_date = prev_tdcc_meta.get("tdccDate", "")
        old_curr_map = prev_tdcc_meta.get("currMap", {})
        old_prev_map = prev_tdcc_meta.get("prevMap", {})
        old_diff_map = prev_tdcc_meta.get("diffMap", {})

        is_new_week = bool(tdcc_date and old_date and tdcc_date != old_date and len(old_curr_map) > 100)
        new_prev_map = old_curr_map if is_new_week else old_prev_map

        for code, pct400 in g400.items():
            p400 = round(float(pct400), 2)
            p1000 = round(float(g1000.get(code, 0.0)), 2)
            if is_new_week and code in old_curr_map:
                diff = round(p400 - old_curr_map[code], 2)
            elif not is_new_week and code in old_diff_map:
                diff = round(float(old_diff_map[code]), 2)
            elif code in new_prev_map:
                diff = round(p400 - new_prev_map[code], 2)
            else:
                diff = 0.0
            major_map[code] = {"p400": p400, "p1000": p1000, "diff": diff}

        if len(major_map) >= 100:
            print(f"集保大戶日期: {tdcc_date}，共 {len(major_map)} 檔（來源：live）。")
            return tdcc_date, major_map, new_prev_map, "live"
    except Exception as e:
        print(f"TDCC 集保大戶讀取失敗: {e}")

    # 失敗時沿用舊版 data.json，避免週變歸零
    if prev_stocks:
        for code, ps in prev_stocks.items():
            if ps.get("major400Pct", 0) > 0:
                major_map[code] = {
                    "p400": to_float(ps.get("major400Pct")),
                    "p1000": to_float(ps.get("major1000Pct")),
                    "diff": to_float(ps.get("major400Diff"))
                }
        return old_data.get("tdccDate", ""), major_map, prev_tdcc_meta.get("prevMap", {}), "prev_cache"
    return "", {}, {}, "empty"

def fetch_margin_short(prev_stocks):
    twse_rows = fetch_open_json("https://openapi.twse.com.tw/v1/exchangeReport/MI_MARGN")
    tpex_rows = fetch_open_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_margin_balance")
    margin_map = {}

    for row in (twse_rows + tpex_rows):
        c_code = find_col_any(row, [["代號"], ["Code"]])
        if not c_code:
            continue
        code = str(row.get(c_code, "")).strip()
        if len(code) != 4 or not code.isdigit() or code.startswith("0"):
            continue
        m_prev = to_float(row.get(find_col_any(row, [["融資", "前日餘額"], ["MarginPurchasePreviousBalance"]])))
        m_today = to_float(row.get(find_col_any(row, [["融資", "今日餘額"], ["MarginPurchaseTodayBalance"]])))
        m_limit = to_float(row.get(find_col_any(row, [["融資", "限額"], ["MarginPurchaseQuota"]])))
        s_today = to_float(row.get(find_col_any(row, [["融券", "今日餘額"], ["ShortSaleTodayBalance"]])))
        margin_map[code] = {
            "marginUse": round((m_today / m_limit) * 100.0, 1) if m_limit > 0 else 0.0,
            "shortRatio": round((s_today / m_today) * 100.0, 1) if m_today > 0 else 0.0,
            "marginChg": int(round(m_today - m_prev))
        }
    src = "live"
    if len(margin_map) < 100 and prev_stocks:
        for code, ps in prev_stocks.items():
            margin_map[code] = {
                "marginUse": to_float(ps.get("marginUse")),
                "shortRatio": to_float(ps.get("shortRatio")),
                "marginChg": int(to_float(ps.get("marginChg")))
            }
        src = "prev_cache"
    print(f"融資融券資料取得 {len(margin_map)} 檔（來源：{src}）。")
    return margin_map, src

def parse_punish_end_active(period_str, today_dt):
    if not period_str:
        return True, ""
    matches = re.findall(r"(\d{2,3})[./-](\d{1,2})[./-](\d{1,2})", str(period_str))
    if len(matches) >= 2:
        try:
            ey, em, ed = int(matches[-1][0]) + 1911, int(matches[-1][1]), int(matches[-1][2])
            if datetime(ey, em, ed).date() < today_dt.date():
                return False, ""
            return True, f"至 {em:02d}/{ed:02d}"
        except Exception:
            pass
    return True, str(period_str)[:18]

def fetch_punish_stocks():
    twse_p = fetch_open_json("https://openapi.twse.com.tw/v1/announcement/punish")
    tpex_p = fetch_open_json("https://www.tpex.org.tw/openapi/v1/tpex_disposal_information")
    today_dt = now_tw()
    punish_map = {}
    for row in (twse_p + tpex_p):
        c_code = find_col_any(row, [["代號"], ["Code"]])
        if not c_code:
            continue
        code = str(row.get(c_code, "")).strip()
        if len(code) != 4 or not code.isdigit():
            continue
        c_period = find_col_any(row, [["處置起訖"], ["起訖"], ["Period"]])
        c_detail = find_col_any(row, [["處置措施"], ["處置內容"], ["Condition"]])
        period_str = str(row.get(c_period, "")).strip() if c_period else ""
        detail_str = str(row.get(c_detail, "")).strip() if c_detail else ""
        is_active, end_label = parse_punish_end_active(period_str, today_dt)
        if not is_active:
            continue
        freq = "20分盤" if ("20" in detail_str or "二十分" in detail_str) else ("5分盤" if ("5" in detail_str or "五分" in detail_str) else "分盤交易")
        punish_map[code] = f"{freq} ({end_label})" if end_label else freq
    print(f"目前處置股 {len(punish_map)} 檔。")
    return punish_map

def fetch_mops_fallback(stock_sector_map):
    now = now_tw()
    months_back = 1 if now.day >= 11 else 2
    candidates = []
    for offset in [months_back, months_back + 1]:
        y, m = now.year, now.month - offset
        while m <= 0:
            m += 12
            y -= 1
        candidates.append((y - 1911, m))

    for roc_y, m in candidates:
        records = []
        urls = [
            f"https://mopsov.twse.com.tw/nas/t21/sii/t21sc03_{roc_y}_{m}_0.html",
            f"https://mopsov.twse.com.tw/nas/t21/sii/t21sc03_{roc_y}_{m}_1.html",
            f"https://mopsov.twse.com.tw/nas/t21/otc/t21sc03_{roc_y}_{m}_0.html",
            f"https://mopsov.twse.com.tw/nas/t21/otc/t21sc03_{roc_y}_{m}_1.html",
        ]
        for u in urls:
            try:
                r = SESSION.get(u, timeout=20, verify=False)
                if r.status_code != 200:
                    continue
                parser = SimpleTableParser()
                parser.feed(r.content.decode("big5", errors="ignore"))
                for row in parser.rows:
                    if len(row) >= 10:
                        code = row[0].strip()
                        if len(code) == 4 and code.isdigit() and not code.startswith("0"):
                            sec = stock_sector_map.get(code, "")
                            if not sec or sec in ["其他", "其他業"]:
                                continue
                            records.append({
                                "code": code, "sector": sec,
                                "curr": to_float(row[2]), "prev_mo": to_float(row[3]),
                                "last_yr": to_float(row[4]), "mom": to_float(row[5]),
                                "yoy": to_float(row[6]), "ytd_curr": to_float(row[7]),
                                "ytd_last_yr": to_float(row[8]),
                            })
            except Exception:
                pass
        if len(records) >= 300:
            return f"{roc_y}/{m:02d}", records
    return "", []

def fetch_monthly_revenue_bigdata(stock_sector_map, old_data, prev_stocks, twse_rev_cache=None, tpex_rev_cache=None):
    twse_rev = twse_rev_cache if twse_rev_cache is not None else fetch_open_json("https://openapi.twse.com.tw/v1/opendata/t187ap05_L")
    tpex_rev = tpex_rev_cache if tpex_rev_cache is not None else fetch_open_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O")
    rev_month, records = "", []

    for row in (twse_rev + tpex_rev):
        c_code = find_col(row, ["公司代號"])
        if not c_code:
            continue
        code = str(row.get(c_code, "")).strip()
        if len(code) != 4 or not code.isdigit() or code.startswith("0"):
            continue
        if not rev_month:
            c_ym = find_col(row, ["資料年月"])
            if c_ym and row.get(c_ym):
                ym = str(row[c_ym]).strip()
                rev_month = f"{ym[:-2]}/{ym[-2:]}" if len(ym) >= 4 else ym
        sector = stock_sector_map.get(code, "")
        if not sector:
            c_sec = find_col(row, ["產業別"])
            raw_sec = str(row.get(c_sec, "")).strip() if c_sec else ""
            sector = SECTOR_CODE_MAP.get(raw_sec, raw_sec)
        if not sector or sector in EXCLUDE_SECTORS:
            continue
        records.append({
            "code": code, "sector": sector,
            "curr": to_float(row.get(find_col(row, ["當月營收"]))),
            "prev_mo": to_float(row.get(find_col(row, ["上月營收"]))),
            "last_yr": to_float(row.get(find_col(row, ["去年當月營收"]))),
            "ytd_curr": to_float(row.get(find_col(row, ["當月累計營收"]))),
            "ytd_last_yr": to_float(row.get(find_col(row, ["去年累計營收"]))),
            "yoy": to_float(row.get(find_col(row, ["去年同月增減"]))),
            "mom": to_float(row.get(find_col(row, ["上月比較增減"]))),
        })

    if len(records) < 300:
        rev_month, records = fetch_mops_fallback(stock_sector_map)

    if len(records) < 300 and old_data.get("sectors"):
        stock_rev_map = {
            code: {
                "yoy": to_float(ps.get("revYoY")),
                "mom": to_float(ps.get("revMom")),
                "dualGrowth": bool(ps.get("dualGrowth"))
            }
            for code, ps in prev_stocks.items()
        }
        sector_list = old_data.get("sectors", [])
        sector_stage_map = {s["sector"]: s.get("stage", "未分類") for s in sector_list if s.get("sector")}
        return old_data.get("revMonth", ""), int(old_data.get("revCount", len(stock_rev_map))), sector_list, sector_stage_map, stock_rev_map, "prev_cache"

    stock_rev_map, sector_agg = {}, {}
    for rec in records:
        if rec["curr"] <= 0 or rec["last_yr"] <= 0:
            continue
        code, sec = rec["code"], rec["sector"]
        is_dual = (rec["yoy"] > 0 and rec["mom"] > 0)
        stock_rev_map[code] = {"yoy": round(rec["yoy"], 1), "mom": round(rec["mom"], 1), "dualGrowth": is_dual}
        agg = sector_agg.setdefault(sec, {"count": 0, "dual_count": 0, "curr": 0.0, "last_yr": 0.0, "prev_mo": 0.0, "ytd_curr": 0.0, "ytd_last_yr": 0.0})
        agg["count"] += 1
        if is_dual:
            agg["dual_count"] += 1
        agg["curr"] += rec["curr"]
        agg["last_yr"] += rec["last_yr"]
        agg["prev_mo"] += rec["prev_mo"]
        agg["ytd_curr"] += rec["ytd_curr"]
        agg["ytd_last_yr"] += rec["ytd_last_yr"]

    sector_list, sector_stage_map = [], {}
    YOY_THRESHOLD = 10.0
    for sec, d in sector_agg.items():
        if d["last_yr"] <= 0:
            continue
        rev_yoy = ((d["curr"] - d["last_yr"]) / d["last_yr"]) * 100.0
        ytd_yoy = ((d["ytd_curr"] - d["ytd_last_yr"]) / d["ytd_last_yr"]) * 100.0 if d["ytd_last_yr"] > 0 else rev_yoy
        momentum = rev_yoy - ytd_yoy
        if abs(momentum) < 0.05 and d["prev_mo"] > 0:
            momentum = ((d["curr"] - d["prev_mo"]) / d["prev_mo"]) * 100.0

        if rev_yoy >= YOY_THRESHOLD and momentum >= 0:
            stage = "擴張期"
        elif rev_yoy < YOY_THRESHOLD and momentum >= 0:
            stage = "復甦期"
        elif rev_yoy >= YOY_THRESHOLD and momentum < 0:
            stage = "趨緩期"
        else:
            stage = "衰退期"

        sector_stage_map[sec] = stage
        sector_list.append({
            "sector": sec, "stockCount": d["count"],
            "dualGrowthPct": round((d["dual_count"] / d["count"]) * 100.0, 1) if d["count"] > 0 else 0.0,
            "revYoY": round(rev_yoy, 1), "ytdYoY": round(ytd_yoy, 1),
            "momentum": round(momentum, 1), "stage": stage
        })
    print(f"月營收基準: {rev_month or '無'}，納入 {len(stock_rev_map)} 家 / {len(sector_list)} 個產業（來源：live）。")
    return rev_month, len(stock_rev_map), sector_list, sector_stage_map, stock_rev_map, "live"

def fetch_inst_5d(dates):
    inst_map = {}
    twse_ok, tpex_ok = 0, 0
    for d in dates:
        d_str = d.replace("-", "")
        url_twse = f"https://www.twse.com.tw/rwd/zh/fund/T86?response=json&date={d_str}&selectType=ALLBUT0999"
        try:
            r = SESSION.get(url_twse, timeout=15, verify=False).json()
            if r.get("stat") == "OK" and "data" in r and len(r["data"]) > 50:
                twse_ok += 1
                fields = r.get("fields", [])
                f_idx = find_field_idx(fields, ["外", "買賣超"], ["自營商"])
                t_idx = find_field_idx(fields, ["投信", "買賣超"])
                if f_idx < 0: f_idx = 4
                if t_idx < 0: t_idx = 10
                for row in r["data"]:
                    if len(row) <= max(f_idx, t_idx):
                        continue
                    code = str(row[0]).strip()
                    if len(code) != 4:
                        continue
                    f_lots = to_float(row[f_idx]) / 1000.0
                    t_lots = to_float(row[t_idx]) / 1000.0
                    rec = inst_map.setdefault(code, {"trust_hist": [], "foreign_hist": [], "trust_5d": 0.0, "foreign_5d": 0.0, "inst_5d": 0.0})
                    rec["trust_hist"].append(t_lots)
                    rec["foreign_hist"].append(f_lots)
                    rec["trust_5d"] += t_lots
                    rec["foreign_5d"] += f_lots
                    rec["inst_5d"] += (f_lots + t_lots)
        except Exception:
            pass

        parts = d.split("-")
        roc_date = f"{int(parts[0]) - 1911}/{parts[1]}/{parts[2]}"
        url_tpex = f"https://www.tpex.org.tw/web/stock/3insti/daily_trade/3itrade_hedge_result.php?l=zh-tw&o=json&se=EW&t=D&d={roc_date}"
        try:
            r2 = SESSION.get(url_tpex, timeout=15, verify=False).json()
            tables = r2.get("tables", [])
            fields = r2.get("fields") or (tables[0].get("fields", []) if tables else [])
            rows = r2.get("aaData") or (tables[0].get("data", []) if tables else [])
            if len(rows) > 50:
                tpex_ok += 1
                f_idx = find_field_idx(fields, ["外", "買賣超"], ["自營商"])
                t_idx = find_field_idx(fields, ["投信", "買賣超"])
                if f_idx < 0: f_idx = 10
                if t_idx < 0: t_idx = 13
                for row in rows:
                    if len(row) <= max(f_idx, t_idx):
                        continue
                    code = str(row[0]).strip()
                    if len(code) != 4:
                        continue
                    f_lots = to_float(row[f_idx]) / 1000.0
                    t_lots = to_float(row[t_idx]) / 1000.0
                    rec = inst_map.setdefault(code, {"trust_hist": [], "foreign_hist": [], "trust_5d": 0.0, "foreign_5d": 0.0, "inst_5d": 0.0})
                    rec["trust_hist"].append(t_lots)
                    rec["foreign_hist"].append(f_lots)
                    rec["trust_5d"] += t_lots
                    rec["foreign_5d"] += f_lots
                    rec["inst_5d"] += (f_lots + t_lots)
        except Exception:
            pass
        time.sleep(0.8)
    print(f"三大法人抓取完成：上市 {twse_ok}/5 日、上櫃 {tpex_ok}/5 日（共 {len(inst_map)} 檔）。")
    return inst_map, twse_ok, tpex_ok

def calc_streak(hist_list):
    days = 0
    for v in hist_list:
        if v > 0:
            days += 1
        else:
            break
    return days

def detect_macd_divergence(df, dif_s, dea_s, osc_s, vol_lots):
    n = len(df)
    dif_now_val = float(dif_s.iloc[-1])
    dea_now_val = float(dea_s.iloc[-1])
    osc_now_val = float(osc_s.iloc[-1])
    osc_prev_val = float(osc_s.iloc[-2]) if n >= 2 else 0.0
    dif_prev_val = float(dif_s.iloc[-2]) if n >= 2 else 0.0

    cross = ""
    if dif_now_val > dea_now_val and dif_prev_val <= float(dea_s.iloc[-2]):
        cross = "金叉"
    elif dif_now_val < dea_now_val and dif_prev_val >= float(dea_s.iloc[-2]):
        cross = "死叉"

    div_type, div_line = "無背離", None
    offset35 = max(0, n - 35)
    if n >= 40:
        high_arr = df["High"].to_numpy()
        low_arr = df["Low"].to_numpy()
        dif_arr = dif_s.to_numpy()
        osc_arr = osc_s.to_numpy()
        vol_arr = vol_lots.to_numpy()

        p_now_idx = n - 10 + int(high_arr[n-10:n].argmax())
        p_prev_idx = n - 35 + int(high_arr[n-35:n-10].argmax())
        p_gap = p_now_idx - p_prev_idx
        dif_div_top = dif_arr[p_now_idx] < dif_arr[p_prev_idx] * 0.92
        osc_div_top = osc_arr[p_now_idx] < osc_arr[p_prev_idx] * 0.80
        if (5 <= p_gap <= 25 and
            high_arr[p_now_idx] > high_arr[p_prev_idx] * 1.005 and
            dif_arr[p_prev_idx] > 0 and
            (dif_div_top or osc_div_top) and
            osc_now_val <= osc_arr[p_now_idx]):
            v_now = vol_arr[max(0, p_now_idx-2):p_now_idx+1].mean()
            v_prev = vol_arr[max(0, p_prev_idx-2):p_prev_idx+1].mean()
            div_type = "頂背離(量價)" if (v_prev > 0 and v_now < v_prev * 0.85) else "頂背離"
            div_line = {
                "type": "top",
                "metric": "osc" if (osc_div_top and not dif_div_top) else "dif",
                "i1": int(p_prev_idx - offset35), "p1": safe_num(high_arr[p_prev_idx]),
                "o1": safe_num(osc_arr[p_prev_idx]), "d1": safe_num(dif_arr[p_prev_idx]),
                "i2": int(p_now_idx - offset35), "p2": safe_num(high_arr[p_now_idx]),
                "o2": safe_num(osc_arr[p_now_idx]), "d2": safe_num(dif_arr[p_now_idx]),
                "gap": int(p_gap)
            }
        else:
            l_now_idx = n - 10 + int(low_arr[n-10:n].argmin())
            l_prev_idx = n - 35 + int(low_arr[n-35:n-10].argmin())
            l_gap = l_now_idx - l_prev_idx
            if (5 <= l_gap <= 25 and
                low_arr[l_now_idx] < low_arr[l_prev_idx] * 0.995 and
                dif_arr[l_prev_idx] < 0 and
                dif_arr[l_now_idx] > dif_arr[l_prev_idx] + abs(dif_arr[l_prev_idx]) * 0.08 and
                osc_now_val > osc_prev_val):
                div_type = "底背離"
                div_line = {
                    "type": "bottom", "metric": "dif",
                    "i1": int(l_prev_idx - offset35), "p1": safe_num(low_arr[l_prev_idx]),
                    "o1": safe_num(osc_arr[l_prev_idx]), "d1": safe_num(dif_arr[l_prev_idx]),
                    "i2": int(l_now_idx - offset35), "p2": safe_num(low_arr[l_now_idx]),
                    "o2": safe_num(osc_arr[l_now_idx]), "d2": safe_num(dif_arr[l_now_idx]),
                    "gap": int(l_gap)
                }

    base_state = "零軸上多方" if dif_now_val > 0 else "零軸下空方"
    label = div_type if div_type != "無背離" else (f"{base_state}({cross})" if cross else base_state)
    return {
        "dif": safe_num(dif_now_val), "dea": safe_num(dea_now_val), "osc": safe_num(osc_now_val),
        "cross": cross, "divType": div_type, "label": label, "divLine": div_line
    }

def calc_retest_prices(price, ma5, ma10, ma20, ma60, prev_high20, swing_high_20, swing_low_20, high60, atr14, breakout_low, defense):
    s_range = max(swing_high_20 - swing_low_20, 0.01)
    candidates = [
        (ma5, "5MA"), (ma10, "10MA"), (ma20, "月線20MA"), (ma60, "季線60MA"),
        (prev_high20, "前波頸線"), (swing_high_20 - s_range * 0.382, "黃金分割0.382"),
        (swing_high_20 - s_range * 0.500, "黃金分割0.5"), (swing_high_20 - s_range * 0.618, "黃金分割0.618"),
        (max(price - atr14 * 1.0, 0.01), "1倍ATR支撐"), (swing_low_20, "20日低點")
    ]
    if breakout_low > 0:
        candidates.append((breakout_low, "突破日低點"))

    below1 = sorted([c for c in candidates if 0 < c[0] < price * 0.995], key=lambda x: x[0], reverse=True)
    r1_val, r1_lbl = (round(below1[0][0], 2), below1[0][1]) if below1 else (round(max(price - atr14 * 0.8, 0.01), 2), "短線ATR")

    below2 = sorted([c for c in candidates if 0 < c[0] < r1_val * 0.97], key=lambda x: x[0], reverse=True)
    r2_val, r2_lbl = (round(below2[0][0], 2), below2[0][1]) if below2 else (round(max(min(price - atr14 * 1.8, r1_val * 0.95), 0.01), 2), "波段ATR")

    up_cands = [
        (high60, "60日前高"), (swing_high_20 + s_range * 0.382, "等幅0.382"),
        (swing_high_20 + s_range * 0.618, "等幅0.618"), (price + atr14 * 2.5, "2.5倍ATR")
    ]
    above = sorted([c for c in up_cands if c[0] > price * 1.03], key=lambda x: x[0])
    tgt_val, tgt_lbl = (round(above[0][0], 2), above[0][1]) if above else (round(price + atr14 * 2.5, 2), "2.5倍ATR")

    stop_ref = defense if (0 < defense < r1_val) else r2_val
    risk = max(r1_val - stop_ref, 0.01)
    return {
        "retest1": r1_val, "retest1Label": r1_lbl,
        "retest2": r2_val, "retest2Label": r2_lbl,
        "targetPrice": tgt_val, "targetLabel": tgt_lbl,
        "riskReward": round(max(0.0, (tgt_val - r1_val) / risk), 2)
    }

def build_valuation_block(s, val_info, fin_info, cached_f, sec_pe, sec_pb, mkt_pe, mkt_pb):
    price, sec = s["price"], s["sector"]
    pe, pb, dy = val_info.get("pe", 0.0), val_info.get("pb", 0.0), val_info.get("dy", 0.0)

    eps_q = cached_f.get("epsQ", []) if cached_f else []
    eps_ttm = cached_f.get("epsTtm") if cached_f else None
    eps_src = "近4季財報" if eps_ttm is not None else ""

    eps_ann_a = None
    if fin_info and fin_info.get("quarter", 0) > 0 and fin_info.get("cumEps") is not None:
        eps_ann_a = round(fin_info["cumEps"] * (4.0 / fin_info["quarter"]), 2)
    if eps_ttm is None and eps_ann_a is not None:
        eps_ttm, eps_src = eps_ann_a, "季報年化"
    # 若證交所已有有效 PE，則反推隱含 EPS，避免獲利股誤跳進 PB 模式
    if eps_ttm is None and pe > 0 and price > 0:
        eps_ttm, eps_src = round(price / pe, 2), "由PE反推"

    gm = cached_f.get("gm") if (cached_f and cached_f.get("gm") is not None) else (fin_info.get("gm") if fin_info else None)
    gm_qoq = cached_f.get("gmQoQ") if cached_f else None
    gm_yoy = cached_f.get("gmYoY") if cached_f else None
    om = cached_f.get("om") if (cached_f and cached_f.get("om") is not None) else (fin_info.get("om") if fin_info else None)
    om_qoq = cached_f.get("omQoQ") if cached_f else None
    om_yoy = cached_f.get("omYoY") if cached_f else None

    gm_up = (gm_yoy is not None and gm_yoy > 0) or (gm_yoy is None and gm_qoq is not None and gm_qoq > 0)
    om_up = (om_yoy is not None and om_yoy > 0) or (om_yoy is None and om_qoq is not None and om_qoq > 0)
    tri_up = bool(s["revYoY"] > 0 and gm_up and om_up)

    pe_band, pe_src = (cached_f["peBand"], "個股3年") if (cached_f and cached_f.get("peBand")) else (sec_pe.get(sec, mkt_pe), "同業區間")
    pb_band, pb_src = (cached_f["pbBand"], "個股3年") if (cached_f and cached_f.get("pbBand")) else (sec_pb.get(sec, mkt_pb), "同業區間")
    bvps = cached_f.get("bvps") if (cached_f and cached_f.get("bvps")) else (round(price / pb, 2) if pb > 0 else None)

    q_rev_yoy = cached_f.get("qRevYoY") if (cached_f and cached_f.get("qRevYoY") is not None) else s["revYoY"]
    growth_weight = max(-0.30, min(0.50, (q_rev_yoy / 100.0) * 0.5))

    val_mode, band_src = "PE", pe_src
    band_low, band_mid, band_high = pe_band
    curr_mult, est_eps, fair_target, opt_target = pe, None, None, None
    val_zone, val_pos = "資料不足", 50.0

    if eps_ttm is not None and eps_ttm > 0.05 and band_mid > 0:
        est_eps = round(eps_ttm * (1.0 + growth_weight), 2)
        fair_target = round(max(0.1, est_eps * band_mid), 2)
        opt_target = round(max(fair_target, est_eps * band_high), 2)
        curr_mult = round(pe if pe > 0 else (price / eps_ttm), 2)
        lo_edge, hi_edge = band_low * 0.85, band_high * 1.15
        val_pos = round(max(0.0, min(100.0, ((curr_mult - lo_edge) / max(0.1, hi_edge - lo_edge)) * 100.0)), 1)
        val_zone = "低估" if curr_mult <= band_low else ("合理" if curr_mult <= band_mid * 1.15 else "昂貴")
    elif bvps and bvps > 0 and pb_band[1] > 0:
        val_mode, band_src = "PB", pb_src
        band_low, band_mid, band_high = pb_band
        curr_mult = round(pb if pb > 0 else (price / bvps), 2)
        fair_target = round(max(0.1, bvps * band_mid), 2)
        opt_target = round(max(fair_target, bvps * band_high), 2)
        lo_edge, hi_edge = band_low * 0.85, band_high * 1.15
        val_pos = round(max(0.0, min(100.0, ((curr_mult - lo_edge) / max(0.1, hi_edge - lo_edge)) * 100.0)), 1)
        val_zone = "低估" if curr_mult <= band_low else ("合理" if curr_mult <= band_mid * 1.15 else "昂貴")

    return {
        "pe": pe, "pb": pb, "dy": dy,
        "epsQ": eps_q, "epsTtm": eps_ttm, "epsSrc": eps_src,
        "epsAnnA": eps_ann_a, "epsEstB": est_eps, "bvps": bvps,
        "gm": gm, "gmQoQ": gm_qoq, "gmYoY": gm_yoy,
        "om": om, "omQoQ": om_qoq, "omYoY": om_yoy, "triUp": tri_up,
        "valMode": val_mode, "bandLow": band_low, "bandMid": band_mid, "bandHigh": band_high, "bandSrc": band_src,
        "currMult": curr_mult, "valZone": val_zone, "valPos": val_pos,
        "fairTarget": fair_target, "optTarget": opt_target,
        "fairUpside": round(((fair_target - price) / price) * 100.0, 1) if (fair_target and price > 0) else None,
        "optUpside": round(((opt_target - price) / price) * 100.0, 1) if (opt_target and price > 0) else None,
        "finQ": (fin_info.get("qLabel") if (fin_info and fin_info.get("qLabel")) else (cached_f.get("q") if cached_f else ""))
    }

def main():
    dt_tw = now_tw()
    today_str = dt_tw.strftime("%Y-%m-%d")
    vol_factor_cfg = get_intraday_vol_factor(dt_tw)
    target_fin_q = get_expected_fin_quarter(dt_tw)
    old_data, prev_stocks, prev_tdcc_meta = load_prev_state()
    prev_fund_cache = old_data.get("fundCache", {}) if isinstance(old_data.get("fundCache"), dict) else {}

    twse_rev_raw = fetch_open_json("https://openapi.twse.com.tw/v1/opendata/t187ap05_L")
    tpex_rev_raw = fetch_open_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O")

    print("1. 取得全台股上市櫃官方產業清單（含三重備援）...")
    info_df = get_all_tw_stocks(twse_rev_raw, tpex_rev_raw)
    if info_df.empty:
        print("錯誤：所有股票清單來源皆失敗，保留舊版 data.json 並中斷。")
        sys.exit(1)

    stock_sector_map = dict(zip(info_df["stock_id"], info_df["industry_category"]))

    print("2. 抓取月營收大數據、PE/PB估值、季報彙總、集保大戶、資券與處置名單...")
    rev_month, rev_count, sector_list, sector_stage_map, stock_rev_map, rev_src = fetch_monthly_revenue_bigdata(
        stock_sector_map, old_data, prev_stocks, twse_rev_raw, tpex_rev_raw
    )
    val_map, val_src = fetch_valuation_map(prev_stocks)
    fin_map, latest_oa_q, fin_src = fetch_latest_fin_openapi(old_data.get("finQuarter", ""))
    fin_quarter = latest_oa_q or old_data.get("finQuarter") or target_fin_q
    sec_pe, sec_pb, mkt_pe, mkt_pb = calc_sector_val_stats(val_map, stock_sector_map)
    tdcc_date, major_map, new_prev_tdcc_map, tdcc_src = fetch_tdcc_major_holders(old_data, prev_stocks, prev_tdcc_meta)
    margin_map, margin_src = fetch_margin_short(prev_stocks)
    punish_map = fetch_punish_stocks()

    info_df["ticker"] = info_df.apply(lambda r: f"{r['stock_id']}.TW" if r["type"] == "twse" else f"{r['stock_id']}.TWO", axis=1)
    meta = info_df.set_index("ticker").to_dict("index")
    tickers = list(meta.keys())

    bench_name = "加權指數"
    ref = yf.Ticker("^TWII").history(period="6mo", auto_adjust=True)
    if ref is None or len(ref) < 25:
        bench_name = "台灣50(0050)"
        ref = yf.Ticker("0050.TW").history(period="6mo", auto_adjust=True)
    if ref is None or len(ref) < 25:
        print("錯誤：無法取得大盤基準資料，保留舊版 data.json 並中斷。")
        sys.exit(1)

    ref = ref[~ref.index.duplicated(keep="last")].sort_index()
    recent_5_dates = [d.strftime("%Y-%m-%d") for d in ref.index[-5:]]
    recent_5_dates.reverse()

    bench_price = safe_num(ref["Close"].iloc[-1], 1)
    bench_prev = float(ref["Close"].iloc[-2]) if len(ref) >= 2 else bench_price
    bench_chg = safe_num(((bench_price - bench_prev) / bench_prev) * 100.0, 2) if bench_prev > 0 else 0.0
    bench_ma20 = safe_num(ref["Close"].rolling(20).mean().iloc[-1], 1)
    bench_above_ma20 = bool(bench_price > bench_ma20)
    bench_ret_20 = ((bench_price - float(ref["Close"].iloc[-21])) / float(ref["Close"].iloc[-21])) * 100.0 if len(ref) >= 21 else 0.0
    print(f"大盤基準 ({bench_name}): 收盤 {bench_price} ({bench_chg:+.2f}%) | 月線 {bench_ma20} | 站上月線: {bench_above_ma20}")

    print("3. 抓取近 5 交易日上市櫃外資與投信籌碼...")
    inst_map, twse_ok, tpex_ok = fetch_inst_5d(recent_5_dates)

    results, fund_candidates = [], []
    applied_vol_scale = 1.0
    batch_size = 150
    for i in range(0, len(tickers), batch_size):
        batch = tickers[i:i+batch_size]
        print(f"4. 批次下載還原日線並計算 v{SCHEMA_VERSION} 指標 [{i+1} ~ {min(i+batch_size, len(tickers))}/{len(tickers)}]...")
        try:
            data = yf.download(batch, period="6mo", group_by="ticker", threads=True, progress=False, auto_adjust=True)
        except Exception as e:
            print(f"批次下載失敗: {e}")
            continue
        if data is None or data.empty:
            continue
        top_cols = set(data.columns.get_level_values(0)) if isinstance(data.columns, pd.MultiIndex) else set()

        for tk in batch:
            try:
                if isinstance(data.columns, pd.MultiIndex):
                    if tk not in top_cols:
                        continue
                    df = data[tk]
                else:
                    df = data
                df = df.dropna(subset=["Open", "High", "Low", "Close", "Volume"])
                df = df[~df.index.duplicated(keep="last")].sort_index()
                n = len(df)
                if n < 60:
                    continue

                code = meta[tk]["stock_id"]
                is_punish = code in punish_map
                vol_lots = df["Volume"].astype(float).copy() / 1000.0
                last_dt = df.index[-1]
                bar_date = last_dt.date() if hasattr(last_dt, "date") else None
                if vol_factor_cfg > 1.0 and bar_date == dt_tw.date():
                    vol_lots.iloc[-1] = vol_lots.iloc[-1] * vol_factor_cfg
                    applied_vol_scale = vol_factor_cfg

                avg_vol5 = float(vol_lots.rolling(5).mean().iloc[-1])
                avg_vol20 = float(vol_lots.rolling(20).mean().iloc[-1])
                prev_avg_vol5 = float(vol_lots.iloc[-6:-1].mean()) if n >= 6 else avg_vol5

                close = df["Close"].astype(float)
                price = float(close.iloc[-1])
                open_price, high_price, low_price = float(df["Open"].iloc[-1]), float(df["High"].iloc[-1]), float(df["Low"].iloc[-1])
                prev_price = float(close.iloc[-2])
                turnover_yi = safe_num((price * float(vol_lots.iloc[-1]) * 1000.0) / 1e8, 2)

                liq_strict = bool(avg_vol5 >= 1000 or turnover_yi >= 1.0)
                if math.isnan(avg_vol20) or (avg_vol20 < 500 and not liq_strict and not is_punish):
                    continue

                ma5_s, ma10_s = close.rolling(5).mean(), close.rolling(10).mean()
                ma20_s, ma60_s = close.rolling(20).mean(), close.rolling(60).mean()
                ma5, ma10, ma20, ma60 = float(ma5_s.iloc[-1]), float(ma10_s.iloc[-1]), float(ma20_s.iloc[-1]), float(ma60_s.iloc[-1])
                prev_ma60 = float(ma60_s.iloc[-2])

                chg_pct = safe_num(((price - prev_price) / prev_price) * 100.0, 2) if prev_price > 0 else 0.0
                vol_ratio = safe_num(vol_lots.iloc[-1] / avg_vol20, 2) if avg_vol20 > 0 else 1.0
                vol_ratio5 = safe_num(vol_lots.iloc[-1] / prev_avg_vol5, 2) if prev_avg_vol5 > 0 else 1.0
                bias5 = safe_num(((price - ma5) / ma5) * 100.0, 1) if ma5 > 0 else 0.0
                bias60 = safe_num(((price - ma60) / ma60) * 100.0, 1) if ma60 > 0 else 0.0

                mas4 = [ma5, ma10, ma20, ma60]
                ma_squeeze = safe_num(((max(mas4) - min(mas4)) / min(mas4)) * 100.0, 1) if min(mas4) > 0 else 99.0

                ma3_df = pd.concat([ma5_s, ma10_s, ma20_s], axis=1)
                ma3_min = ma3_df.min(axis=1)
                ma3_sq_s = pd.to_numeric(((ma3_df.max(axis=1) - ma3_min) / ma3_min.replace(0, float("nan"))) * 100.0, errors="coerce")
                prior_sq10 = ma3_sq_s.iloc[-11:-1].dropna()
                pre_sq_min = safe_num(prior_sq10.min(), 1) if not prior_sq10.empty else 99.0
                pre_sq_days = int((prior_sq10 < 3.0).sum()) if not prior_sq10.empty else 0

                prev_high20 = float(df["High"].iloc[-21:-1].max())
                swing_high_20 = float(df["High"].tail(20).max())
                swing_low_20 = float(df["Low"].tail(20).min())
                high60 = float(df["High"].tail(60).max())
                tr_s = pd.concat([
                    df["High"] - df["Low"],
                    (df["High"] - close.shift(1)).abs(),
                    (df["Low"] - close.shift(1)).abs()
                ], axis=1).max(axis=1)
                atr14 = float(tr_s.rolling(14).mean().iloc[-1])
                if math.isnan(atr14) or atr14 <= 0:
                    atr14 = max(price * 0.03, 0.1)

                candle_range = high_price - low_price
                body = price - open_price
                body_abs = abs(body)
                if candle_range <= 0:
                    body_ratio = 1.0 if chg_pct > 0 else 0.0
                    upper_shadow = 0.0
                    cond1_candle = bool(chg_pct >= 9.0)
                else:
                    body_ratio = safe_num(body / candle_range, 2)
                    upper_shadow = high_price - max(open_price, price)
                    cond1_candle = bool((body_ratio > 0.55) or (body > 0 and upper_shadow < body / 3.0))

                vol_max20 = float(vol_lots.tail(20).max())
                is_vol_high20 = bool(vol_lots.iloc[-1] >= vol_max20 * 0.999 and avg_vol20 > 0)
                is_blowoff_div = bool(is_vol_high20 and (price < open_price or body_ratio < 0.35 or upper_shadow > body_abs))

                retest_confirmed, breakout_low, breakout_days_ago = False, 0.0, 0
                for k in [1, 2, 3]:
                    pos = n - 1 - k
                    if pos < 25:
                        continue
                    p_h20 = float(df["High"].iloc[pos-20:pos].max())
                    b_c, b_l, b_v = float(close.iloc[pos]), float(df["Low"].iloc[pos]), float(vol_lots.iloc[pos])
                    b_v5, b_pc = float(vol_lots.iloc[pos-5:pos].mean()), float(close.iloc[pos-1])
                    b_chg = (b_c / b_pc - 1.0) * 100.0 if b_pc > 0 else 0.0
                    b_ma60, b_pma60 = float(ma60_s.iloc[pos]), float(ma60_s.iloc[pos-1])
                    if ((b_c > p_h20) or (b_c > b_ma60 and b_pc <= b_pma60)) and b_v5 > 0 and b_v >= b_v5 * 1.4 and b_chg >= 2.5:
                        if all(float(df["Low"].iloc[j]) >= b_l for j in range(pos + 1, n)) and float(vol_lots.iloc[-1]) <= b_v * 0.85:
                            retest_confirmed, breakout_low, breakout_days_ago = True, safe_num(b_l, 2), k
                            break

                is_breakout_today = bool((price > prev_high20 or (price > ma60 and prev_price <= prev_ma60)) and vol_ratio5 >= 1.5)
                cond2_bias = bool(chg_pct > 3.0 and bias5 < 6.0)
                cond3_squeeze = bool(pre_sq_min < 3.0 and price > max(ma5, ma10, ma20, ma60))
                cond4_market = bool(chg_pct > bench_chg and bench_above_ma20)
                anti_fake_score = int(cond1_candle) + int(cond2_bias) + int(cond3_squeeze) + int(cond4_market)

                ema12 = close.ewm(span=12, adjust=False).mean()
                ema26 = close.ewm(span=26, adjust=False).mean()
                dif_s = ema12 - ema26
                dea_s = dif_s.ewm(span=9, adjust=False).mean()
                osc_s = dif_s - dea_s
                macd_info = detect_macd_divergence(df, dif_s, dea_s, osc_s, vol_lots)

                stock_ret_20 = ((price - float(close.iloc[-21])) / float(close.iloc[-21])) * 100.0 if n >= 21 else 0.0
                rs20 = safe_num(stock_ret_20 - bench_ret_20, 1)

                if price > ma60 and prev_price <= prev_ma60:
                    ma_pattern = "突破季線翻揚"
                elif price < ma60 and prev_price >= prev_ma60:
                    ma_pattern = "跌破季線轉弱"
                elif ma_squeeze <= 5.0 and price >= ma60:
                    ma_pattern = "四線糾結待變"
                elif price > ma5 > ma20 > ma60:
                    ma_pattern = "標準多頭排列"
                elif ma20 > ma60 and abs(price - ma20) / ma20 <= 0.03:
                    ma_pattern = "回測月線支撐"
                else:
                    ma_pattern = "區間整理/偏弱"

                sec = meta[tk]["industry_category"]
                is_twse = (meta[tk]["type"] == "twse")
                mkt_inst_ok = (twse_ok > 0) if is_twse else (tpex_ok > 0)
                if mkt_inst_ok and code in inst_map:
                    inst_info = inst_map[code]
                    trust_days, foreign_days = calc_streak(inst_info["trust_hist"]), calc_streak(inst_info["foreign_hist"])
                    trust_5d, foreign_5d = int(round(inst_info["trust_5d"])), int(round(inst_info["foreign_5d"]))
                    dual_inst = bool(foreign_5d > 0 and trust_5d > 0)
                    vol_5d = float(vol_lots.tail(5).sum())
                    inst_ratio = safe_num((inst_info["inst_5d"] / vol_5d) * 100.0, 1) if vol_5d > 0 else 0.0
                elif not mkt_inst_ok and code in prev_stocks:
                    ps = prev_stocks[code]
                    trust_days, foreign_days = int(ps.get("trustDays", 0)), int(ps.get("foreignDays", 0))
                    trust_5d, foreign_5d = int(ps.get("trust5d", 0)), int(ps.get("foreign5d", 0))
                    dual_inst, inst_ratio = bool(ps.get("dualInst", False)), safe_num(ps.get("instRatio", 0.0), 1)
                else:
                    trust_days = foreign_days = trust_5d = foreign_5d = 0
                    dual_inst, inst_ratio = False, 0.0

                rev_info = stock_rev_map.get(code, {"yoy": 0.0, "mom": 0.0, "dualGrowth": False})
                maj_info = major_map.get(code, {"p400": 0.0, "p1000": 0.0, "diff": 0.0})
                mrg_info = margin_map.get(code, {"marginUse": 0.0, "shortRatio": 0.0, "marginChg": 0})

                signal, defense = "觀察中", safe_num(ma60, 2)
                if is_blowoff_div:
                    signal, defense = "🚫 爆量不漲警示", safe_num(ma20, 2)
                elif retest_confirmed:
                    signal, defense = "💎 量縮回測確認", breakout_low
                elif is_breakout_today and anti_fake_score == 4:
                    signal, defense = "🟢 4關真突破買點", safe_num(max(ma20, low_price), 2)
                elif price > ma60 and prev_price <= prev_ma60 and vol_ratio5 >= 1.5 and cond1_candle:
                    signal, defense = "🟢 帶量破季線買點", safe_num(ma60, 2)
                elif is_breakout_today and not cond1_candle:
                    signal, defense = "⚠️ 上影/收黑假突破", safe_num(ma20, 2)
                elif is_breakout_today and bias5 >= 6.0:
                    signal, defense = "🟠 突破過熱勿追", safe_num(ma20, 2)
                elif macd_info["divType"] == "頂背離(量價)":
                    signal, defense = "🔴 MACD量價頂背離", safe_num(ma20, 2)
                elif macd_info["divType"] == "底背離":
                    signal, defense = "🟣 MACD底背離轉折", safe_num(swing_low_20, 2)
                elif ma_squeeze <= 5.0 and price > ma20 and vol_ratio5 >= 1.5 and cond1_candle:
                    signal, defense = "🔥 均線糾結起漲", safe_num(ma20, 2)
                elif ma5 > ma20 > ma60 and abs(price - ma20) / ma20 <= 0.03 and vol_ratio < 0.9:
                    signal, defense = "🟡 量縮回測月線", safe_num(ma20, 2)
                elif bias60 > 20 and vol_ratio >= 2.2 and price < open_price:
                    signal, defense = "🔴 高檔爆量警戒", safe_num(ma20, 2)
                elif price < ma60 and prev_price >= prev_ma60:
                    signal, defense = "⚠️ 破季線退場", safe_num(ma60, 2)

                retest_info = calc_retest_prices(
                    price, ma5, ma10, ma20, ma60,
                    prev_high20, swing_high_20, swing_low_20, high60,
                    atr14, breakout_low, defense
                )

                sub = df.tail(35)
                hist35 = []
                for idx_dt, o_p, h_p, l_p, c_p, m5_v, m10_v, m20_v, m60_v, v_v, o_v, d_v in zip(
                    sub.index, sub["Open"], sub["High"], sub["Low"], sub["Close"],
                    ma5_s.tail(35), ma10_s.tail(35), ma20_s.tail(35), ma60_s.tail(35),
                    vol_lots.tail(35), osc_s.tail(35), dif_s.tail(35)
                ):
                    cv = safe_num(c_p, 2)
                    hist35.append([
                        idx_dt.strftime("%m/%d"),
                        safe_num(o_p, 2, cv), safe_num(h_p, 2, cv), safe_num(l_p, 2, cv), cv,
                        safe_num(m5_v, 2, cv), safe_num(m10_v, 2, cv), safe_num(m20_v, 2, cv), safe_num(m60_v, 2, cv),
                        int(round(max(0.0, float(v_v)))), safe_num(o_v, 2, 0.0), safe_num(d_v, 2, 0.0)
                    ])

                breakout_idx35 = 34 if is_breakout_today else (34 - breakout_days_ago if retest_confirmed else -1)
                bk_low_plot = safe_num(low_price, 2) if is_breakout_today else breakout_low

                results.append({
                    "code": code, "name": meta[tk]["stock_name"], "sector": sec,
                    "sectorStage": sector_stage_map.get(sec, "未分類"),
                    "isPunish": is_punish, "punishInfo": punish_map.get(code, ""),
                    "price": safe_num(price, 2), "chgPct": chg_pct,
                    "ma5": safe_num(ma5, 2), "ma10": safe_num(ma10, 2),
                    "ma20": safe_num(ma20, 2), "ma60": safe_num(ma60, 2),
                    "maPattern": ma_pattern, "maSqueeze": ma_squeeze,
                    "preSqMin": pre_sq_min, "preSqDays": pre_sq_days,
                    "bias5": bias5, "bias60": bias60, "rs20": rs20,
                    "avgVol5": int(round(avg_vol5)), "avgVol20": int(round(avg_vol20)),
                    "turnoverYi": turnover_yi, "liqStrict": liq_strict,
                    "volRatio": vol_ratio, "volRatio5": vol_ratio5,
                    "bodyRatio": body_ratio, "isBlowoffDiv": is_blowoff_div,
                    "retestConfirmed": retest_confirmed,
                    "breakoutLow": bk_low_plot, "breakoutDaysAgo": breakout_days_ago,
                    "breakoutIdx35": breakout_idx35,
                    "cond1": cond1_candle, "cond2": cond2_bias,
                    "cond3": cond3_squeeze, "cond4": cond4_market,
                    "antiFakeScore": anti_fake_score,
                    "macdDif": macd_info["dif"], "macdDea": macd_info["dea"],
                    "macdOsc": macd_info["osc"], "macdDiv": macd_info["divType"],
                    "macdLabel": macd_info["label"], "divLine": macd_info["divLine"],
                    "retest1": retest_info["retest1"], "retest1Label": retest_info["retest1Label"],
                    "retest2": retest_info["retest2"], "retest2Label": retest_info["retest2Label"],
                    "targetPrice": retest_info["targetPrice"], "targetLabel": retest_info["targetLabel"],
                    "riskReward": retest_info["riskReward"],
                    "foreignDays": foreign_days, "foreign5d": foreign_5d,
                    "trustDays": trust_days, "trust5d": trust_5d,
                    "dualInst": dual_inst, "instRatio": inst_ratio,
                    "major400Pct": maj_info["p400"], "major1000Pct": maj_info["p1000"],
                    "major400Diff": maj_info["diff"],
                    "marginUse": mrg_info["marginUse"], "shortRatio": mrg_info["shortRatio"],
                    "marginChg": mrg_info["marginChg"],
                    "revYoY": rev_info["yoy"], "revMom": rev_info["mom"],
                    "dualGrowth": rev_info["dualGrowth"],
                    "signal": signal, "defensePrice": defense,
                    "above60": bool(price > ma60), "hist35": hist35
                })
                prio = (100 if signal != "觀察中" else 0) + anti_fake_score * 10 + min(20, turnover_yi)
                fund_candidates.append({"code": code, "tk": tk, "priority": prio})
            except Exception:
                continue

    if len(results) < 50:
        print(f"錯誤：僅取得 {len(results)} 檔有效個股，保留舊版 data.json 並中斷。")
        sys.exit(1)

    new_fund_cache = enrich_fund_cache(prev_fund_cache, fund_candidates, fin_quarter, today_str, max_fetch=200)

    eps_ready_cnt = 0
    for rec in results:
        code = rec["code"]
        vb = build_valuation_block(
            rec, val_map.get(code, {}), fin_map.get(code), new_fund_cache.get(code),
            sec_pe, sec_pb, mkt_pe, mkt_pb
        )
        if vb.get("epsTtm") is not None:
            eps_ready_cnt += 1
        rec.update(vb)

    active_codes = {r["code"] for r in results}
    slim_cache = {k: v for k, v in new_fund_cache.items() if k in active_codes}

    output = sanitize_json({
        "schemaVersion": SCHEMA_VERSION,
        "updatedAt": dt_tw.strftime("%Y-%m-%d %H:%M"),
        "revMonth": rev_month,
        "revCount": rev_count,
        "finQuarter": fin_quarter,
        "tdccDate": tdcc_date,
        "tdccPrevMap": new_prev_tdcc_map,
        "volScaleFactor": applied_vol_scale,
        "benchName": bench_name,
        "benchPrice": bench_price,
        "benchChg": bench_chg,
        "benchMa20": bench_ma20,
        "benchAbove20": bench_above_ma20,
        "benchRet20": safe_num(bench_ret_20, 1),
        "dataHealth": {
            "stocks": len(results),
            "rev": rev_src,
            "val": f"{val_src} ({len(val_map)})",
            "fin": fin_src,
            "tdcc": f"{tdcc_src} ({len(major_map)})",
            "margin": f"{margin_src} ({len(margin_map)})",
            "instDays": f"上市{twse_ok}/上櫃{tpex_ok}",
            "epsReady": f"{eps_ready_cnt}/{len(results)}",
            "fundCache": f"{len(slim_cache)}/{len(results)}"
        },
        "sectors": sector_list,
        "stocks": results,
        "fundCache": slim_cache
    })
    with open("data.json", "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    print(f"完成 v{SCHEMA_VERSION}！健康狀態：{output['dataHealth']}")

if __name__ == "__main__":
    main()
