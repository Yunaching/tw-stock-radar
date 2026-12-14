import json, time, ssl, requests, urllib3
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
        "Accept": "application/json, text/html, */*"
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
            except Exception as e:
                print(f"MOPS 靜態表讀取失敗 ({u}): {e}")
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
    # 採用 +10% 作為強勢擴張基準線，提升族群鑑別度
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
    """抓取近 5 交易日上市(TWSE)與上櫃(TPEX)三大法人買賣超"""
    inst_map = {}
    for d in dates:
        d_str = d.replace("-", "")
        # 1. 上市 TWSE
        url_twse = f"https://www.twse.com.tw/rwd/zh/fund/T86?response=json&date={d_str}&selectType=ALLBUT0999"
        try:
            r = SESSION.get(url_twse, timeout=15, verify=False).json()
            if r.get("stat") == "OK" and "data" in r:
                for row in r["data"]:
                    code = row[0].strip()
                    if len(code) != 4:
                        continue
                    foreign_lots = to_float(row[4]) / 1000.0
                    trust_lots = to_float(row[10]) / 1000.0
                    if code not in inst_map:
                        inst_map[code] = {"trust_hist": [], "inst_5d": 0.0}
                    inst_map[code]["trust_hist"].append(trust_lots)
                    inst_map[code]["inst_5d"] += (foreign_lots + trust_lots)
        except Exception as e:
            print(f"略過上市 {d_str} 法人資料: {e}")

        # 2. 上櫃 TPEX
        parts = d.split("-")
        roc_date = f"{int(parts[0]) - 1911}/{parts[1]}/{parts[2]}"
        url_tpex = f"https://www.tpex.org.tw/web/stock/3insti/daily_trade/3itrade_hedge_result.php?l=zh-tw&o=json&se=EW&t=D&d={roc_date}"
        try:
            r2 = SESSION.get(url_tpex, timeout=15, verify=False).json()
            rows = r2.get("aaData") or (r2.get("tables", [{}])[0].get("data") if r2.get("tables") else [])
            for row in rows:
                if len(row) >= 14:
                    code = str(row[0]).strip()
                    if len(code) != 4:
                        continue
                    foreign_lots = to_float(row[10]) / 1000.0
                    trust_lots = to_float(row[13]) / 1000.0
                    if code not in inst_map:
                        inst_map[code] = {"trust_hist": [], "inst_5d": 0.0}
                    inst_map[code]["trust_hist"].append(trust_lots)
                    inst_map[code]["inst_5d"] += (foreign_lots + trust_lots)
        except Exception:
            pass
        time.sleep(1.0)
    return inst_map

def main():
    print("1. 取得全台股上市櫃官方產業清單...")
    info_df = get_all_tw_stocks()
    if info_df.empty:
        print("無法取得股票清單，結束執行。")
        return

    stock_sector_map = dict(zip(info_df["stock_id"], info_df["industry_category"]))

    print("2. 抓取全台股真實月營收大數據...")
    rev_month, rev_count, sector_list, sector_stage_map, stock_rev_map = fetch_monthly_revenue_bigdata(stock_sector_map)

    info_df["ticker"] = info_df.apply(
        lambda r: f"{r['stock_id']}.TW" if r["type"] == "twse" else f"{r['stock_id']}.TWO", axis=1
    )
    meta = info_df.set_index("ticker").to_dict("index")
    tickers = list(meta.keys())

    # 取得大盤 0050 近半年資料作為相對強弱度 (RS) 基準
    ref = yf.Ticker("0050.TW").history(period="6mo")
    if ref.empty:
        ref = yf.Ticker("2330.TW").history(period="6mo")
    recent_5_dates = [d.strftime("%Y-%m-%d") for d in ref.index[-5:]]
    recent_5_dates.reverse()
    bench_ret_20 = 0.0
    if len(ref) >= 21:
        bench_ret_20 = ((float(ref["Close"].iloc[-1]) - float(ref["Close"].iloc[-21])) / float(ref["Close"].iloc[-21])) * 100.0

    print("3. 抓取近 5 交易日上市櫃三大法人籌碼...")
    inst_map = fetch_inst_5d(recent_5_dates)

    results = []
    batch_size = 150
    for i in range(0, len(tickers), batch_size):
        batch = tickers[i:i+batch_size]
        print(f"4. 批次下載價量與計算技術指標 [{i+1} ~ {min(i+batch_size, len(tickers))}/{len(tickers)}]...")
        try:
            data = yf.download(batch, period="6mo", group_by="ticker", threads=True, progress=False)
        except Exception as e:
            print(f"批次下載失敗: {e}")
            continue

        for tk in batch:
            try:
                df = data[tk].dropna(subset=["Close", "Volume"]) if len(batch) > 1 else data.dropna(subset=["Close", "Volume"])
                if len(df) < 60:
                    continue

                vol_lots = df["Volume"] / 1000.0
                avg_vol20 = vol_lots.rolling(20).mean().iloc[-1]
                if pd.isna(avg_vol20) or avg_vol20 < 500:
                    continue

                close = df["Close"]
                ma5_s = close.rolling(5).mean()
                ma10_s = close.rolling(10).mean()
                ma20_s = close.rolling(20).mean()
                ma60_s = close.rolling(60).mean()

                ma5 = float(ma5_s.iloc[-1])
                ma10 = float(ma10_s.iloc[-1])
                ma20 = float(ma20_s.iloc[-1])
                ma60 = float(ma60_s.iloc[-1])
                prev_ma60 = float(ma60_s.iloc[-2])

                price = float(close.iloc[-1])
                prev_price = float(close.iloc[-2])
                open_price = float(df["Open"].iloc[-1])
                chg_pct = round(((price - prev_price) / prev_price) * 100.0, 2) if prev_price > 0 else 0.0
                vol_ratio = round(float(vol_lots.iloc[-1] / avg_vol20), 2)
                bias60 = round(((price - ma60) / ma60) * 100.0, 1)

                # 四線糾結度 (%)
                mas = [ma5, ma10, ma20, ma60]
                ma_squeeze = round(((max(mas) - min(mas)) / min(mas)) * 100.0, 1) if min(mas) > 0 else 99.0

                # 相對大盤 20 日強度 RS (%)
                stock_ret_20 = ((price - float(close.iloc[-21])) / float(close.iloc[-21])) * 100.0 if len(close) >= 21 else 0.0
                rs20 = round(stock_ret_20 - bench_ret_20, 1)

                # 均線型態判讀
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

                code = meta[tk]["stock_id"]
                sec = meta[tk]["industry_category"]
                inst_info = inst_map.get(code, {"trust_hist": [], "inst_5d": 0.0})
                trust_days = 0
                for v in inst_info["trust_hist"]:
                    if v > 0:
                        trust_days += 1
                    else:
                        break
                vol_5d = float(vol_lots.tail(5).sum())
                inst_ratio = round((inst_info["inst_5d"] / vol_5d) * 100.0, 1) if vol_5d > 0 else 0.0

                rev_info = stock_rev_map.get(code, {"yoy": 0.0, "mom": 0.0, "dualGrowth": False})

                # 買賣點訊號與防守價
                signal, defense = "觀察中", round(ma60, 2)
                if price > ma60 and prev_price <= prev_ma60 and vol_ratio >= 1.8:
                    signal, defense = "🟢 帶量破季線買點", round(ma60, 2)
                elif ma_squeeze <= 5.0 and price > ma20 and vol_ratio >= 1.5:
                    signal, defense = "🔥 均線糾結起漲", round(ma20, 2)
                elif ma5 > ma20 > ma60 and abs(price - ma20) / ma20 <= 0.03 and vol_ratio < 0.9:
                    signal, defense = "🟡 量縮回測月線", round(ma20, 2)
                elif bias60 > 20 and vol_ratio >= 2.2 and price < open_price:
                    signal, defense = "🔴 高檔爆量警戒", round(ma20, 2)
                elif price < ma60 and prev_price >= prev_ma60:
                    signal, defense = "⚠️ 破季線退場", round(ma60, 2)

                # 近 35 個交易日走勢（供網頁診斷彈窗畫圖）
                sub = df.tail(35)
                sub_ma20 = ma20_s.tail(35)
                sub_ma60 = ma60_s.tail(35)
                hist35 = []
                for idx_dt, c_val, m20_v, m60_v in zip(sub.index, sub["Close"], sub_ma20, sub_ma60):
                    hist35.append([
                        idx_dt.strftime("%m/%d"),
                        round(float(c_val), 2),
                        round(float(m20_v), 2) if not pd.isna(m20_v) else round(float(c_val), 2),
                        round(float(m60_v), 2) if not pd.isna(m60_v) else round(float(c_val), 2)
                    ])

                results.append({
                    "code": code,
                    "name": meta[tk]["stock_name"],
                    "sector": sec,
                    "sectorStage": sector_stage_map.get(sec, "未分類"),
                    "price": round(price, 2),
                    "chgPct": chg_pct,
                    "ma5": round(ma5, 2), "ma20": round(ma20, 2), "ma60": round(ma60, 2),
                    "maPattern": ma_pattern,
                    "maSqueeze": ma_squeeze,
                    "bias60": bias60,
                    "rs20": rs20,
                    "avgVol20": int(round(avg_vol20)),
                    "volRatio": vol_ratio,
                    "trustDays": trust_days,
                    "instRatio": inst_ratio,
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
        "benchRet20": round(bench_ret_20, 1),
        "sectors": sector_list,
        "stocks": results
    }
    with open("data.json", "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, separators=(",", ":"))
    print(f"完成！收錄 {len(sector_list)} 個實體產業與 {len(results)} 檔活躍股。")

if __name__ == "__main__":
    main()
