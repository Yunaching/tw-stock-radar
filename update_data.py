import json, time, requests
import pandas as pd
import yfinance as yf
from datetime import datetime, timedelta

def get_all_tw_stocks():
    """向 FinMind 一次請求取得全台股上市櫃清單與官方產業分類"""
    url = "https://api.finmindtrade.com/api/v4/data"
    r = requests.get(url, params={"dataset": "TaiwanStockInfo"}, timeout=20).json()
    df = pd.DataFrame(r.get("data", []))
    if df.empty:
        return pd.DataFrame()
    # 僅保留 4 碼普通股，排除 ETF、權證、存託憑證與其他非產業類別
    df = df[df["stock_id"].str.match(r"^[1-9]\d{3}$")]
    exclude = ["ETF", "ETN", "受益證券", "存託憑證", "指數投資證券", "其他", ""]
    df = df[~df["industry_category"].isin(exclude)]
    df = df[df["type"].isin(["twse", "tpex"])]
    return df.drop_duplicates(subset=["stock_id"])[["stock_id", "stock_name", "industry_category", "type"]]

def fetch_twse_inst_5d(dates):
    """批次抓取近 5 個交易日證交所全市場三大法人買賣超（僅需 5 次請求）"""
    inst_map = {} # {code: [day1_trust, day2_trust, ...], inst_5d_sum}
    for d in dates:
        d_str = d.replace("-", "")
        url = f"https://www.twse.com.tw/rwd/zh/fund/T86?response=json&date={d_str}&selectType=ALLBUT0999"
        try:
            r = requests.get(url, timeout=15).json()
            if r.get("stat") == "OK" and "data" in r:
                for row in r["data"]:
                    code = row[0].strip()
                    if len(code) != 4: continue
                    # 欄位: [4]外資買賣超股數, [10]投信買賣超股數
                    foreign_lots = float(row[4].replace(",", "")) / 1000.0
                    trust_lots = float(row[10].replace(",", "")) / 1000.0
                    if code not in inst_map:
                        inst_map[code] = {"trust_hist": [], "inst_5d": 0.0}
                    inst_map[code]["trust_hist"].append(trust_lots)
                    inst_map[code]["inst_5d"] += (foreign_lots + trust_lots)
        except Exception as e:
            print(f"略過 {d_str} 法人資料: {e}")
        time.sleep(1.5)
    return inst_map

def main():
    print("1. 取得全台股上市櫃官方產業清單...")
    info_df = get_all_tw_stocks()
    if info_df.empty:
        print("無法取得股票清單，結束執行。")
        return

    info_df["ticker"] = info_df.apply(
        lambda r: f"{r['stock_id']}.TW" if r["type"] == "twse" else f"{r['stock_id']}.TWO", axis=1
    )
    meta = info_df.set_index("ticker").to_dict("index")
    tickers = list(meta.keys())
    print(f"共取得 {len(tickers)} 檔普通股，開始批次下載近半年價量...")

    # 先抓台積電確認近 5 個真實交易日（自動避開假日）
    ref = yf.Ticker("2330.TW").history(period="1mo")
    recent_5_dates = [d.strftime("%Y-%m-%d") for d in ref.index[-5:]]
    recent_5_dates.reverse() # 由新到舊排序，方便算投信連買天數

    print(f"2. 抓取近 5 交易日全市場法人籌碼 ({recent_5_dates[-1]} ~ {recent_5_dates[0]})...")
    inst_map = fetch_twse_inst_5d(recent_5_dates)

    results = []
    batch_size = 150
    for i in range(0, len(tickers), batch_size):
        batch = tickers[i:i+batch_size]
        print(f"3. 批次下載與計算價量 [{i+1} ~ {min(i+batch_size, len(tickers))}/{len(tickers)}]...")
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
                # 流動性濾網：20日均量 < 500 張直接過濾，大幅降低雜訊
                if pd.isna(avg_vol20) or avg_vol20 < 500:
                    continue

                close = df["Close"]
                ma5 = close.rolling(5).mean().iloc[-1]
                ma20 = close.rolling(20).mean().iloc[-1]
                ma60_series = close.rolling(60).mean()
                ma60 = ma60_series.iloc[-1]
                prev_ma60 = ma60_series.iloc[-2]

                price = round(float(close.iloc[-1]), 2)
                prev_price = float(close.iloc[-2])
                open_price = float(df["Open"].iloc[-1])
                ma5, ma20, ma60 = round(float(ma5), 2), round(float(ma20), 2), round(float(ma60), 2)
                vol_ratio = round(float(vol_lots.iloc[-1] / avg_vol20), 2)
                bias60 = round((price - ma60) / ma60 * 100, 1)

                code = meta[tk]["stock_id"]
                inst_info = inst_map.get(code, {"trust_hist": [], "inst_5d": 0.0})
                trust_days = 0
                for v in inst_info["trust_hist"]:
                    if v > 0: trust_days += 1
                    else: break
                vol_5d = float(vol_lots.tail(5).sum())
                inst_ratio = round((inst_info["inst_5d"] / vol_5d) * 100, 1) if vol_5d > 0 else 0.0

                # 買賣點訊號與防守價
                signal, defense = "觀察中", ma60
                if price > ma60 and prev_price <= prev_ma60 and vol_ratio >= 1.8:
                    signal, defense = "🟢 帶量破季線買點", ma60
                elif ma5 > ma20 > ma60 and abs(price - ma20) / ma20 <= 0.03 and vol_ratio < 0.9:
                    signal, defense = "🟡 量縮回測月線", ma20
                elif bias60 > 20 and vol_ratio >= 2.2 and price < open_price:
                    signal, defense = "🔴 高檔爆量警戒", ma20
                elif price < ma60 and prev_price >= prev_ma60:
                    signal, defense = "⚠️ 破季線退場", ma60

                results.append({
                    "code": code,
                    "name": meta[tk]["stock_name"],
                    "sector": meta[tk]["industry_category"],
                    "price": price, "ma5": ma5, "ma20": ma20, "ma60": ma60,
                    "bias60": bias60, "avgVol20": int(round(avg_vol20)), "volRatio": vol_ratio,
                    "trustDays": trust_days, "instRatio": inst_ratio, "revYoY": 0.0,
                    "signal": signal, "defensePrice": defense,
                    "above60": bool(price > ma60)
                })
            except Exception:
                continue

    now_str = (datetime.utcnow() + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M")
    output = {"updatedAt": now_str, "stocks": results}
    with open("data.json", "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)
    print(f"完成！全市場篩選後共收錄 {len(results)} 檔活躍股（20日均量 ≥ 500張）。")

if __name__ == "__main__":
    main()
