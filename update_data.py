import io, os, re, json, time, ssl, requests, urllib3
import pandas as pd
import yfinance as yf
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
        return float(s)
    except ValueError:
        return 0.0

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
        return old, prev_tdcc_meta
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

def fetch_tdcc_major_holders(prev_tdcc_meta):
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
            return "", {}, {}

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

        print(f"集保大戶資料日期: {tdcc_date}，共處理 {len(major_map)} 檔。")
        return tdcc_date, major_map, new_prev_map
    except Exception as e:
        print(f"TDCC 集保大戶讀取失敗: {e}")
        return "", {}, {}

def fetch_margin_short():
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

        c_m_prev = find_col_any(row, [["融資", "前日餘額"], ["MarginPurchasePreviousBalance"]])
        c_m_today = find_col_any(row, [["融資", "今日餘額"], ["MarginPurchaseTodayBalance"]])
        c_m_limit = find_col_any(row, [["融資", "限額"], ["MarginPurchaseQuota"]])
        c_s_today = find_col_any(row, [["融券", "今日餘額"], ["ShortSaleTodayBalance"]])

        m_prev = to_float(row.get(c_m_prev))
        m_today = to_float(row.get(c_m_today))
        m_limit = to_float(row.get(c_m_limit))
        s_today = to_float(row.get(c_s_today))

        m_chg = int(round(m_today - m_prev))
        m_use = round((m_today / m_limit) * 100.0, 1) if m_limit > 0 else 0.0
        s_ratio = round((s_today / m_today) * 100.0, 1) if m_today > 0 else 0.0

        margin_map[code] = {
            "marginUse": m_use,
            "shortRatio": s_ratio,
            "marginChg": m_chg,
            "marginBal": int(round(m_today)),
            "shortBal": int(round(s_today))
        }
    return margin_map

def parse_punish_end_active(period_str, today_dt):
    if not period_str:
        return True, ""
    matches = re.findall(r"(\d{2,3})[./-](\d{1,2})[./-](\d{1,2})", str(period_str))
    if len(matches) >= 2:
        try:
            ey, em, ed = int(matches[-1][0]) + 1911, int(matches[-1][1]), int(matches[-1][2])
            end_dt = datetime(ey, em, ed)
            if end_dt.date() < today_dt.date():
                return False, ""
            return True, f"至 {em:02d}/{ed:02d}"
        except Exception:
            pass
    return True, str(period_str)[:18]

def fetch_punish_stocks():
    twse_p = fetch_open_json("https://openapi.twse.com.tw/v1/announcement/punish")
    tpex_p = fetch_open_json("https://www.tpex.org.tw/openapi/v1/tpex_disposal_information")
    today_dt = datetime.utcnow() + timedelta(hours=8)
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

        freq = "20分盤" if "20" in detail_str or "二十分" in detail_str else ("5分盤" if "5" in detail_str or "五分" in detail_str else "分盤交易")
        punish_map[code] = f"{freq} ({end_label})" if end_label else freq
    return punish_map

def fetch_mops_fallback(stock_sector_map):
    now = datetime.utcnow() + timedelta(hours=8)
    months_back = 1 if now.day >= 11 else 2
    candidates = []
    for offset in [months_back, months_back + 1]:
        y = now.year
        m = now.month - offset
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
                html_text = r.content.decode("big5", errors="ignore")
                parser = SimpleTableParser()
                parser.feed(html_text)
                for row in parser.rows:
                    if len(row) >= 10:
                        code = row[0].strip()
                        if len(code) == 4 and code.isdigit() and not code.startswith("0"):
                            sec = stock_sector_map.get(code, "")
                            if not sec or sec in ["其他", "其他業"]:
                                continue
                            records.append({
                                "code": code,
                                "sector": sec,
                                "curr": to_float(row[2]),
                                "prev_mo": to_float(row[3]),
                                "last_yr": to_float(row[4]),
                                "mom": to_float(row[5]),
                                "yoy": to_float(row[6]),
                                "ytd_curr": to_float(row[7]),
                                "ytd_last_yr": to_float(row[8]),
                            })
            except Exception:
                pass
        if len(records) >= 300:
            return f"{roc_y}/{m:02d}", records
    return "", []

def fetch_monthly_revenue_bigdata(stock_sector_map):
    twse_rev = fetch_open_json("https://openapi.twse.com.tw/v1/opendata/t187ap05_L")
    tpex_rev = fetch_open_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O")

    rev_month = ""
    records = []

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
        if not sector or sector in ["其他", "其他業", "ETF", "存託憑證"]:
            continue

        records.append({
            "code": code,
            "sector": sector,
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

    stock_rev_map = {}
    sector_agg = {}

    for rec in records:
        if rec["curr"] <= 0 or rec["last_yr"] <= 0:
            continue
        code = rec["code"]
        sec = rec["sector"]
        is_dual_growth = (rec["yoy"] > 0 and rec["mom"] > 0)
        stock_rev_map[code] = {
            "yoy": round(rec["yoy"], 1),
            "mom": round(rec["mom"], 1),
            "dualGrowth": is_dual_growth
        }

        if sec not in sector_agg:
            sector_agg[sec] = {
                "count": 0, "dual_count": 0,
                "curr": 0.0, "last_yr": 0.0, "prev_mo": 0.0,
                "ytd_curr": 0.0, "ytd_last_yr": 0.0
            }
        sector_agg[sec]["count"] += 1
        if is_dual_growth:
            sector_agg[sec]["dual_count"] += 1
        sector_agg[sec]["curr"] += rec["curr"]
        sector_agg[sec]["last_yr"] += rec["last_yr"]
        sector_agg[sec]["prev_mo"] += rec["prev_mo"]
        sector_agg[sec]["ytd_curr"] += rec["ytd_curr"]
        sector_agg[sec]["ytd_last_yr"] += rec["ytd_last_yr"]

    sector_list = []
    sector_stage_map = {}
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

        dual_pct = round((d["dual_count"] / d["count"]) * 100.0, 1) if d["count"] > 0 else 0.0
        sector_stage_map[sec] = stage
        sector_list.append({
            "sector": sec,
            "stockCount": d["count"],
            "dualGrowthPct": dual_pct,
            "revYoY": round(rev_yoy, 1),
            "ytdYoY": round(ytd_yoy, 1),
            "momentum": round(momentum, 1),
            "stage": stage
        })

    return rev_month, len(stock_rev_map), sector_list, sector_stage_map, stock_rev_map

def fetch_inst_5d(dates):
    inst_map = {}
    for d in dates:
        d_str = d.replace("-", "")
        url_twse = f"https://www.twse.com.tw/rwd/zh/fund/T86?response=json&date={d_str}&selectType=ALLBUT0999"
        try:
            r = SESSION.get(url_twse, timeout=15, verify=False).json()
            if r.get("stat") == "OK" and "data" in r:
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
                    foreign_lots = to_float(row[f_idx]) / 1000.0
                    trust_lots = to_float(row[t_idx]) / 1000.0
                    if code not in inst_map:
                        inst_map[code] = {"trust_hist": [], "foreign_hist": [], "trust_5d": 0.0, "foreign_5d": 0.0, "inst_5d": 0.0}
                    inst_map[code]["trust_hist"].append(trust_lots)
                    inst_map[code]["foreign_hist"].append(foreign_lots)
                    inst_map[code]["trust_5d"] += trust_lots
                    inst_map[code]["foreign_5d"] += foreign_lots
                    inst_map[code]["inst_5d"] += (foreign_lots + trust_lots)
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
                foreign_lots = to_float(row[f_idx]) / 1000.0
                trust_lots = to_float(row[t_idx]) / 1000.0
                if code not in inst_map:
                    inst_map[code] = {"trust_hist": [], "foreign_hist": [], "trust_5d": 0.0, "foreign_5d": 0.0, "inst_5d": 0.0}
                inst_map[code]["trust_hist"].append(trust_lots)
                inst_map[code]["foreign_hist"].append(foreign_lots)
                inst_map[code]["trust_5d"] += trust_lots
                inst_map[code]["foreign_5d"] += foreign_lots
                inst_map[code]["inst_5d"] += (foreign_lots + trust_lots)
        except Exception:
            pass
        time.sleep(1.0)
    return inst_map

def calc_streak(hist_list):
    days = 0
    for v in hist_list:
        if v > 0:
            days += 1
        else:
            break
    return days

def detect_macd_divergence(df, dif_s, dea_s, osc_s, vol_lots):
    """計算標準 MACD(12,26,9) 狀態與頂/底/量價背離"""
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

    div_type = "無背離"
    if n >= 40:
        high_arr = df["High"].to_numpy()
        low_arr = df["Low"].to_numpy()
        dif_arr = dif_s.to_numpy()
        osc_arr = osc_s.to_numpy()
        vol_arr = vol_lots.to_numpy()

        # 頂背離：比較近 10 日高點 vs 前 25 日(第 -35 ~ -10 日)高點
        p_now_idx = n - 10 + int(high_arr[n-10:n].argmax())
        p_prev_idx = n - 35 + int(high_arr[n-35:n-10].argmax())
        if (high_arr[p_now_idx] > high_arr[p_prev_idx] * 1.005 and
            dif_arr[p_prev_idx] > 0 and
            (dif_arr[p_now_idx] < dif_arr[p_prev_idx] * 0.92 or osc_arr[p_now_idx] < osc_arr[p_prev_idx] * 0.80) and
            osc_now_val <= osc_arr[p_now_idx]):
            v_now = vol_arr[max(0, p_now_idx-2):p_now_idx+1].mean()
            v_prev = vol_arr[max(0, p_prev_idx-2):p_prev_idx+1].mean()
            div_type = "頂背離(量價)" if (v_prev > 0 and v_now < v_prev * 0.85) else "頂背離"
        else:
            # 底背離：比較近 10 日低點 vs 前 25 日低點
            l_now_idx = n - 10 + int(low_arr[n-10:n].argmin())
            l_prev_idx = n - 35 + int(low_arr[n-35:n-10].argmin())
            if (low_arr[l_now_idx] < low_arr[l_prev_idx] * 0.995 and
                dif_arr[l_prev_idx] < 0 and
                dif_arr[l_now_idx] > dif_arr[l_prev_idx] + abs(dif_arr[l_prev_idx]) * 0.08 and
                osc_now_val > osc_prev_val):
                div_type = "底背離"

    base_state = "零軸上多方" if dif_now_val > 0 else "零軸下空方"
    if div_type != "無背離":
        label = div_type
    elif cross:
        label = f"{base_state}({cross})"
    else:
        label = base_state

    return {
        "dif": round(dif_now_val, 2),
        "dea": round(dea_now_val, 2),
        "osc": round(osc_now_val, 2),
        "cross": cross,
        "divType": div_type,
        "label": label
    }

def calc_retest_prices(price, ma5, ma10, ma20, ma60, prev_high20, swing_high_20, swing_low_20, high60, atr14, breakout_low, defense):
    """結合均線、突破日低點、前波頸線、黃金分割 0.382/0.5/0.618 與 ATR 計算客觀回測支撐與壓力區間"""
    s_range = max(swing_high_20 - swing_low_20, 0.01)
    fib382 = swing_high_20 - s_range * 0.382
    fib500 = swing_high_20 - s_range * 0.500
    fib618 = swing_high_20 - s_range * 0.618
    atr_sup1 = max(price - atr14 * 1.0, 0.01)
    atr_sup2 = max(price - atr14 * 1.8, 0.01)

    candidates = [
        (ma5, "5MA"),
        (ma10, "10MA"),
        (ma20, "月線20MA"),
        (ma60, "季線60MA"),
        (prev_high20, "前波頸線"),
        (fib382, "黃金分割0.382"),
        (fib500, "黃金分割0.5"),
        (fib618, "黃金分割0.618"),
        (atr_sup1, "1倍ATR支撐"),
        (swing_low_20, "20日低點")
    ]
    if breakout_low > 0:
        candidates.append((breakout_low, "突破日低點"))

    # 第一強勢回測價：低於現價 0.5% 以上之最近支撐
    below1 = sorted([c for c in candidates if 0 < c[0] < price * 0.995], key=lambda x: x[0], reverse=True)
    if below1:
        r1_val, r1_lbl = round(below1[0][0], 2), below1[0][1]
    else:
        r1_val, r1_lbl = round(max(price - atr14 * 0.8, 0.01), 2), "短線ATR"

    # 第二波段回測價：至少比 r1 再低 3% 之關鍵支撐
    below2 = sorted([c for c in candidates if 0 < c[0] < r1_val * 0.97], key=lambda x: x[0], reverse=True)
    if below2:
        r2_val, r2_lbl = round(below2[0][0], 2), below2[0][1]
    else:
        r2_val, r2_lbl = round(max(min(atr_sup2, r1_val * 0.95), 0.01), 2), "波段ATR"

    # 上方壓力／目標推算
    up_cands = [
        (high60, "60日前高"),
        (swing_high_20 + s_range * 0.382, "等幅0.382"),
        (swing_high_20 + s_range * 0.618, "等幅0.618"),
        (price + atr14 * 2.5, "2.5倍ATR")
    ]
    above = sorted([c for c in up_cands if c[0] > price * 1.03], key=lambda x: x[0])
    if above:
        tgt_val, tgt_lbl = round(above[0][0], 2), above[0][1]
    else:
        tgt_val, tgt_lbl = round(price + atr14 * 2.5, 2), "2.5倍ATR"

    # 以「第一回測價買進」推算參考風報比
    stop_ref = defense if (0 < defense < r1_val) else r2_val
    risk = max(r1_val - stop_ref, 0.01)
    rr = round(max(0.0, (tgt_val - r1_val) / risk), 2)

    return {
        "retest1": r1_val, "retest1Label": r1_lbl,
        "retest2": r2_val, "retest2Label": r2_lbl,
        "targetPrice": tgt_val, "targetLabel": tgt_lbl,
        "riskReward": rr
    }

def main():
    _, prev_tdcc_meta = load_prev_state()

    print("1. 取得全台股上市櫃官方產業清單...")
    info_df = get_all_tw_stocks()
    if info_df.empty:
        print("無法取得股票清單，結束執行。")
        return

    stock_sector_map = dict(zip(info_df["stock_id"], info_df["industry_category"]))

    print("2. 抓取月營收大數據、集保大戶、融資融券與處置名單...")
    rev_month, rev_count, sector_list, sector_stage_map, stock_rev_map = fetch_monthly_revenue_bigdata(stock_sector_map)
    tdcc_date, major_map, new_prev_tdcc_map = fetch_tdcc_major_holders(prev_tdcc_meta)
    margin_map = fetch_margin_short()
    punish_map = fetch_punish_stocks()

    info_df["ticker"] = info_df.apply(
        lambda r: f"{r['stock_id']}.TW" if r["type"] == "twse" else f"{r['stock_id']}.TWO", axis=1
    )
    meta = info_df.set_index("ticker").to_dict("index")
    tickers = list(meta.keys())

    # 大盤位階：優先抓取台股加權指數 ^TWII，失敗則自動備援 0050.TW
    bench_name = "加權指數"
    ref = yf.Ticker("^TWII").history(period="6mo")
    if ref.empty or len(ref) < 25:
        bench_name = "台灣50(0050)"
        ref = yf.Ticker("0050.TW").history(period="6mo")

    recent_5_dates = [d.strftime("%Y-%m-%d") for d in ref.index[-5:]]
    recent_5_dates.reverse()

    bench_price = round(float(ref["Close"].iloc[-1]), 1)
    bench_prev = float(ref["Close"].iloc[-2]) if len(ref) >= 2 else bench_price
    bench_chg = round(((bench_price - bench_prev) / bench_prev) * 100.0, 2) if bench_prev > 0 else 0.0
    bench_ma20 = round(float(ref["Close"].rolling(20).mean().iloc[-1]), 1)
    bench_above_ma20 = bool(bench_price > bench_ma20)
    bench_ret_20 = ((bench_price - float(ref["Close"].iloc[-21])) / float(ref["Close"].iloc[-21])) * 100.0 if len(ref) >= 21 else 0.0

    print(f"大盤基準 ({bench_name}): 收盤 {bench_price} ({bench_chg:+.2f}%) | 月線 {bench_ma20} | 站上月線: {bench_above_ma20}")

    print("3. 抓取近 5 交易日上市櫃外資與投信籌碼...")
    inst_map = fetch_inst_5d(recent_5_dates)

    results = []
    batch_size = 150
    for i in range(0, len(tickers), batch_size):
        batch = tickers[i:i+batch_size]
        print(f"4. 批次下載價量與計算 v5.0 指標 [{i+1} ~ {min(i+batch_size, len(tickers))}/{len(tickers)}]...")
        try:
            data = yf.download(batch, period="6mo", group_by="ticker", threads=True, progress=False)
        except Exception as e:
            print(f"批次下載失敗: {e}")
            continue

        for tk in batch:
            try:
                df = data[tk].dropna(subset=["Open", "High", "Low", "Close", "Volume"]) if len(batch) > 1 else data.dropna(subset=["Open", "High", "Low", "Close", "Volume"])
                n = len(df)
                if n < 60:
                    continue

                code = meta[tk]["stock_id"]
                is_punish = code in punish_map
                vol_lots = df["Volume"] / 1000.0
                avg_vol5 = float(vol_lots.rolling(5).mean().iloc[-1])
                avg_vol20 = float(vol_lots.rolling(20).mean().iloc[-1])
                prev_avg_vol5 = float(vol_lots.iloc[-6:-1].mean()) if n >= 6 else avg_vol5

                close = df["Close"]
                price = float(close.iloc[-1])
                open_price = float(df["Open"].iloc[-1])
                high_price = float(df["High"].iloc[-1])
                low_price = float(df["Low"].iloc[-1])
                prev_price = float(close.iloc[-2])
                turnover_yi = round((price * float(df["Volume"].iloc[-1])) / 1e8, 2)

                # 基本留存門檻：20日均量>=500張 或 符合嚴格門檻 或 處置股
                liq_strict = bool(avg_vol5 >= 1000 or turnover_yi >= 1.0)
                if pd.isna(avg_vol20) or (avg_vol20 < 500 and not liq_strict and not is_punish):
                    continue

                ma5_s = close.rolling(5).mean()
                ma10_s = close.rolling(10).mean()
                ma20_s = close.rolling(20).mean()
                ma60_s = close.rolling(60).mean()

                ma5 = float(ma5_s.iloc[-1])
                ma10 = float(ma10_s.iloc[-1])
                ma20 = float(ma20_s.iloc[-1])
                ma60 = float(ma60_s.iloc[-1])
                prev_ma60 = float(ma60_s.iloc[-2])

                chg_pct = round(((price - prev_price) / prev_price) * 100.0, 2) if prev_price > 0 else 0.0
                vol_ratio = round(float(vol_lots.iloc[-1] / avg_vol20), 2) if avg_vol20 > 0 else 1.0
                vol_ratio5 = round(float(vol_lots.iloc[-1] / prev_avg_vol5), 2) if prev_avg_vol5 > 0 else 1.0
                bias5 = round(((price - ma5) / ma5) * 100.0, 1) if ma5 > 0 else 0.0
                bias60 = round(((price - ma60) / ma60) * 100.0, 1) if ma60 > 0 else 0.0

                # 四線現況糾結度
                mas4 = [ma5, ma10, ma20, ma60]
                ma_squeeze = round(((max(mas4) - min(mas4)) / min(mas4)) * 100.0, 1) if min(mas4) > 0 else 99.0

                # 突破前 5~10 日 5/10/20MA 糾結度 (< 3%)
                ma3_df = pd.concat([ma5_s, ma10_s, ma20_s], axis=1)
                ma3_min = ma3_df.min(axis=1)
                ma3_sq_s = ((ma3_df.max(axis=1) - ma3_min) / ma3_min.replace(0, pd.NA)) * 100.0
                prior_sq10 = ma3_sq_s.iloc[-11:-1].dropna()
                pre_sq_min = round(float(prior_sq10.min()), 1) if not prior_sq10.empty else 99.0
                pre_sq_days = int((prior_sq10 < 3.0).sum()) if not prior_sq10.empty else 0

                # 20日 / 60日波段高低點與 ATR(14)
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
                if pd.isna(atr14) or atr14 <= 0:
                    atr14 = max(price * 0.03, 0.1)

                # --- v5.0 條件 1：量價背離（爆量不漲）---
                candle_range = high_price - low_price
                body = price - open_price
                body_abs = abs(body)
                if candle_range <= 0:
                    body_ratio = 1.0 if chg_pct > 0 else 0.0
                    upper_shadow = 0.0
                    cond1_candle = bool(chg_pct >= 9.0)
                else:
                    body_ratio = round(body / candle_range, 2)
                    upper_shadow = high_price - max(open_price, price)
                    cond1_candle = bool((body_ratio > 0.6) or (body > 0 and upper_shadow < body / 3.0))

                vol_max20 = float(vol_lots.tail(20).max())
                is_vol_high20 = bool(vol_lots.iloc[-1] >= vol_max20 * 0.999 and avg_vol20 > 0)
                is_blowoff_div = bool(is_vol_high20 and (price < open_price or body_ratio < 0.35 or upper_shadow > body_abs))

                # --- v5.0 條件 1-3：量縮回測確認（突破後 1~3 天量縮不跌破突破日低點）---
                retest_confirmed = False
                breakout_low = 0.0
                breakout_days_ago = 0
                for k in [1, 2, 3]:
                    pos = n - 1 - k
                    if pos < 25:
                        continue
                    p_h20 = float(df["High"].iloc[pos-20:pos].max())
                    b_c = float(close.iloc[pos])
                    b_l = float(df["Low"].iloc[pos])
                    b_v = float(vol_lots.iloc[pos])
                    b_v5 = float(vol_lots.iloc[pos-5:pos].mean())
                    b_pc = float(close.iloc[pos-1])
                    b_chg = (b_c / b_pc - 1.0) * 100.0 if b_pc > 0 else 0.0
                    b_ma60 = float(ma60_s.iloc[pos])
                    b_pma60 = float(ma60_s.iloc[pos-1])
                    if ((b_c > p_h20) or (b_c > b_ma60 and b_pc <= b_pma60)) and b_v5 > 0 and b_v >= b_v5 * 1.4 and b_chg >= 2.5:
                        held = all(float(df["Low"].iloc[j]) >= b_l for j in range(pos + 1, n))
                        vol_shrunk = float(vol_lots.iloc[-1]) <= b_v * 0.85
                        if held and vol_shrunk:
                            retest_confirmed = True
                            breakout_low = round(b_l, 2)
                            breakout_days_ago = k
                            break

                # --- v5.0 條件 2：過濾假突破四大實戰條件 ---
                is_breakout_today = bool((price > prev_high20 or (price > ma60 and prev_price <= prev_ma60)) and vol_ratio5 >= 1.5)
                cond2_bias = bool(chg_pct > 3.0 and bias5 < 6.0)
                cond3_squeeze = bool(pre_sq_min < 3.0 and price > max(ma5, ma10, ma20, ma60))
                cond4_market = bool(chg_pct > bench_chg and bench_above_ma20)
                anti_fake_score = int(cond1_candle) + int(cond2_bias) + int(cond3_squeeze) + int(cond4_market)

                # --- v5.0 條件 3：MACD(12,26,9) 量價背離 ---
                ema12 = close.ewm(span=12, adjust=False).mean()
                ema26 = close.ewm(span=26, adjust=False).mean()
                dif_s = ema12 - ema26
                dea_s = dif_s.ewm(span=9, adjust=False).mean()
                osc_s = dif_s - dea_s
                macd_info = detect_macd_divergence(df, dif_s, dea_s, osc_s, vol_lots)

                stock_ret_20 = ((price - float(close.iloc[-21])) / float(close.iloc[-21])) * 100.0 if n >= 21 else 0.0
                rs20 = round(stock_ret_20 - bench_ret_20, 1)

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
                inst_info = inst_map.get(code, {"trust_hist": [], "foreign_hist": [], "trust_5d": 0.0, "foreign_5d": 0.0, "inst_5d": 0.0})
                trust_days = calc_streak(inst_info["trust_hist"])
                foreign_days = calc_streak(inst_info["foreign_hist"])
                trust_5d = int(round(inst_info["trust_5d"]))
                foreign_5d = int(round(inst_info["foreign_5d"]))
                dual_inst = bool(foreign_5d > 0 and trust_5d > 0)

                vol_5d = float(vol_lots.tail(5).sum())
                inst_ratio = round((inst_info["inst_5d"] / vol_5d) * 100.0, 1) if vol_5d > 0 else 0.0

                rev_info = stock_rev_map.get(code, {"yoy": 0.0, "mom": 0.0, "dualGrowth": False})
                maj_info = major_map.get(code, {"p400": 0.0, "p1000": 0.0, "diff": 0.0})
                mrg_info = margin_map.get(code, {"marginUse": 0.0, "shortRatio": 0.0, "marginChg": 0, "marginBal": 0, "shortBal": 0})

                # 買賣點訊號與防守價優先序
                signal, defense = "觀察中", round(ma60, 2)
                if is_blowoff_div:
                    signal, defense = "🚫 爆量不漲警示", round(ma20, 2)
                elif retest_confirmed:
                    signal, defense = "💎 量縮回測確認", breakout_low
                elif is_breakout_today and anti_fake_score == 4:
                    signal, defense = "🟢 4關真突破買點", round(max(ma20, low_price), 2)
                elif price > ma60 and prev_price <= prev_ma60 and vol_ratio5 >= 1.5 and cond1_candle:
                    signal, defense = "🟢 帶量破季線買點", round(ma60, 2)
                elif is_breakout_today and (not cond1_candle or bias5 >= 6.0):
                    signal, defense = "⚠️ 假突破警戒", round(ma20, 2)
                elif macd_info["divType"] == "頂背離(量價)":
                    signal, defense = "🔴 MACD量價頂背離", round(ma20, 2)
                elif macd_info["divType"] == "底背離":
                    signal, defense = "🟣 MACD底背離轉折", round(swing_low_20, 2)
                elif ma_squeeze <= 5.0 and price > ma20 and vol_ratio5 >= 1.5 and cond1_candle:
                    signal, defense = "🔥 均線糾結起漲", round(ma20, 2)
                elif ma5 > ma20 > ma60 and abs(price - ma20) / ma20 <= 0.03 and vol_ratio < 0.9:
                    signal, defense = "🟡 量縮回測月線", round(ma20, 2)
                elif bias60 > 20 and vol_ratio >= 2.2 and price < open_price:
                    signal, defense = "🔴 高檔爆量警戒", round(ma20, 2)
                elif price < ma60 and prev_price >= prev_ma60:
                    signal, defense = "⚠️ 破季線退場", round(ma60, 2)

                # --- v5.0 條件 4：預測回測價格區間 ---
                retest_info = calc_retest_prices(
                    price, ma5, ma10, ma20, ma60,
                    prev_high20, swing_high_20, swing_low_20, high60,
                    atr14, breakout_low, defense
                )

                # 近 35 日走勢：[日期, 收盤, 20MA, 60MA, 成交量張, MACD柱]
                sub = df.tail(35)
                sub_ma20 = ma20_s.tail(35)
                sub_ma60 = ma60_s.tail(35)
                sub_vol = vol_lots.tail(35)
                sub_osc = osc_s.tail(35)
                hist35 = []
                for idx_dt, c_val, m20_v, m60_v, v_v, o_v in zip(sub.index, sub["Close"], sub_ma20, sub_ma60, sub_vol, sub_osc):
                    hist35.append([
                        idx_dt.strftime("%m/%d"),
                        round(float(c_val), 2),
                        round(float(m20_v), 2) if not pd.isna(m20_v) else round(float(c_val), 2),
                        round(float(m60_v), 2) if not pd.isna(m60_v) else round(float(c_val), 2),
                        int(round(float(v_v))),
                        round(float(o_v), 2) if not pd.isna(o_v) else 0.0
                    ])

                results.append({
                    "code": code,
                    "name": meta[tk]["stock_name"],
                    "sector": sec,
                    "sectorStage": sector_stage_map.get(sec, "未分類"),
                    "isPunish": is_punish,
                    "punishInfo": punish_map.get(code, ""),
                    "price": round(price, 2),
                    "chgPct": chg_pct,
                    "ma5": round(ma5, 2), "ma10": round(ma10, 2), "ma20": round(ma20, 2), "ma60": round(ma60, 2),
                    "maPattern": ma_pattern,
                    "maSqueeze": ma_squeeze,
                    "preSqMin": pre_sq_min,
                    "preSqDays": pre_sq_days,
                    "bias5": bias5,
                    "bias60": bias60,
                    "rs20": rs20,
                    "avgVol5": int(round(avg_vol5)),
                    "avgVol20": int(round(avg_vol20)),
                    "turnoverYi": turnover_yi,
                    "liqStrict": liq_strict,
                    "volRatio": vol_ratio,
                    "volRatio5": vol_ratio5,
                    "bodyRatio": body_ratio,
                    "isBlowoffDiv": is_blowoff_div,
                    "retestConfirmed": retest_confirmed,
                    "breakoutLow": breakout_low,
                    "breakoutDaysAgo": breakout_days_ago,
                    "cond1": cond1_candle,
                    "cond2": cond2_bias,
                    "cond3": cond3_squeeze,
                    "cond4": cond4_market,
                    "antiFakeScore": anti_fake_score,
                    "macdDif": macd_info["dif"],
                    "macdDea": macd_info["dea"],
                    "macdOsc": macd_info["osc"],
                    "macdDiv": macd_info["divType"],
                    "macdLabel": macd_info["label"],
                    "retest1": retest_info["retest1"],
                    "retest1Label": retest_info["retest1Label"],
                    "retest2": retest_info["retest2"],
                    "retest2Label": retest_info["retest2Label"],
                    "targetPrice": retest_info["targetPrice"],
                    "targetLabel": retest_info["targetLabel"],
                    "riskReward": retest_info["riskReward"],
                    "foreignDays": foreign_days,
                    "foreign5d": foreign_5d,
                    "trustDays": trust_days,
                    "trust5d": trust_5d,
                    "dualInst": dual_inst,
                    "instRatio": inst_ratio,
                    "major400Pct": maj_info["p400"],
                    "major1000Pct": maj_info["p1000"],
                    "major400Diff": maj_info["diff"],
                    "marginUse": mrg_info["marginUse"],
                    "shortRatio": mrg_info["shortRatio"],
                    "marginChg": mrg_info["marginChg"],
                    "revYoY": rev_info["yoy"],
                    "revMom": rev_info["mom"],
                    "dualGrowth": rev_info["dualGrowth"],
                    "signal": signal,
                    "defensePrice": defense,
                    "above60": bool(price > ma60),
                    "hist35": hist35
                })
            except Exception:
                continue

    now_str = (datetime.utcnow() + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M")
    output = {
        "updatedAt": now_str,
        "revMonth": rev_month,
        "revCount": rev_count,
        "tdccDate": tdcc_date,
        "tdccPrevMap": new_prev_tdcc_map,
        "benchName": bench_name,
        "benchPrice": bench_price,
        "benchChg": bench_chg,
        "benchMa20": bench_ma20,
        "benchAbove20": bench_above_ma20,
        "benchRet20": round(bench_ret_20, 1),
        "sectors": sector_list,
        "stocks": results
    }
    with open("data.json", "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, separators=(",", ":"))
    print(f"完成！收錄 {len(sector_list)} 個實體產業與 {len(results)} 檔活躍/處置股。")

if __name__ == "__main__":
    main()
