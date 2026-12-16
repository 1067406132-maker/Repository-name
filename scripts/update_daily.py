#!/usr/bin/env python3
"""Daily A-Share Market Review & Multi-Strategy Screener
(HPB v2.0 / V4_SA / ETF V6D2.3 / Eastmoney Breakout Pullback K=1)
+ Full-A Stratified Breadth60_MA5 Risk Control.
"""

import io
import json
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

UA = "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
CST = timezone(timedelta(hours=8))

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
CSI_CACHE = DATA_DIR / "000906cons_cache.xls"
FULL_A_CACHE = DATA_DIR / "full_a_sample_cache.json"

CORE_INDICES = [
    ("sh000001", "上证指数"),
    ("sz399001", "深证成指"),
    ("sz399006", "创业板指"),
    ("sh000688", "科创50"),
    ("sh000300", "沪深300"),
    ("sh000016", "上证50"),
    ("bj899050", "北证50"),
]

LEADER_ETFS = [
    ("510300", "沪深300ETF", "宽基"),
    ("510500", "中证500ETF", "宽基"),
    ("510050", "上证50ETF", "宽基"),
    ("159915", "创业板ETF", "宽基"),
    ("588000", "科创50ETF", "宽基"),
    ("512100", "中证1000ETF", "宽基"),
    ("159949", "创业板50ETF", "宽基"),
    ("510880", "红利ETF", "红利"),
    ("513180", "恒生科技ETF", "跨境"),
    ("513100", "纳指ETF", "跨境"),
    ("513500", "标普500ETF", "跨境"),
    ("513050", "中概互联ETF", "跨境"),
    ("513120", "港股创新药ETF", "跨境"),
    ("513330", "恒生互联ETF", "跨境"),
    ("518880", "黄金ETF", "商品"),
    ("159985", "豆粕ETF", "商品"),
    ("159980", "有色期货ETF", "商品"),
    ("512480", "半导体ETF", "科技"),
    ("588200", "科创芯片ETF", "科技"),
    ("159819", "人工智能ETF", "科技"),
    ("562500", "机器人ETF", "科技"),
    ("515880", "通信ETF", "科技"),
    ("159869", "游戏ETF", "科技"),
    ("512980", "传媒ETF", "科技"),
    ("512880", "证券ETF", "金融"),
    ("512800", "银行ETF", "金融"),
    ("512010", "医药ETF", "医药"),
    ("512170", "医疗ETF", "医药"),
    ("512660", "军工ETF", "周期制造"),
    ("515220", "煤炭ETF", "周期制造"),
    ("512400", "有色金属ETF", "周期制造"),
    ("515790", "光伏ETF", "新能源"),
    ("515030", "新能源车ETF", "新能源"),
    ("516160", "新能源ETF", "新能源"),
    ("512690", "酒ETF", "消费"),
    ("159928", "消费ETF", "消费"),
    ("512200", "房地产ETF", "地产"),
    ("512670", "国防ETF", "周期制造"),
    ("515000", "科技ETF", "科技"),
    ("512710", "军工龙头ETF", "周期制造"),
]


def safe_round(val, ndigits=2):
    if val is None or (isinstance(val, float) and (np.isnan(val) or np.isinf(val))):
        return None
    return round(float(val), ndigits)


def fetch_csi800_20cm():
    url = "https://oss-ch.csindex.com.cn/static/html/csindex/public/uploads/file/autofile/cons/000906cons.xls"
    raw_bytes = None
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=20) as r:
            raw_bytes = r.read()
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        CSI_CACHE.write_bytes(raw_bytes)
    except Exception as e:
        print(f"[WARN] CSI download failed ({e}), trying local cache...", file=sys.stderr)
        if CSI_CACHE.exists():
            raw_bytes = CSI_CACHE.read_bytes()
        else:
            raise RuntimeError(f"Failed to fetch CSI 800 constituents and no cache exists: {e}")

    df = pd.read_excel(io.BytesIO(raw_bytes), dtype=str)
    code_col = [c for c in df.columns if "Constituent Code" in c or "成分券代码" in c][0]
    name_col = [c for c in df.columns if "Constituent Name" in c or "成分券名称" in c][0]
    date_col = [c for c in df.columns if "Date" in c or "日期" in c][0]
    snap_date = str(df[date_col].iloc[0]).strip()
    df["code6"] = df[code_col].astype(str).str.strip().str.zfill(6)
    df["name_clean"] = df[name_col].astype(str).str.strip()
    df_20 = df[df["code6"].str.startswith(("300", "301", "688"))].copy()
    return snap_date, list(zip(df_20["code6"], df_20["name_clean"]))


def qq_symbol(code: str) -> str:
    if code.startswith(("sh", "sz", "bj")):
        return code
    if code.startswith(("6", "5", "9")):
        return f"sh{code}"
    if code.startswith(("8", "4")):
        return f"bj{code}"
    return f"sz{code}"


def fetch_kline_qq(sym_or_code: str, name: str, count: int = 360):
    sym = qq_symbol(sym_or_code)
    url = f"https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get?param={sym},day,,,{count},qfq"
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=12) as r:
                raw = json.loads(r.read().decode("utf-8"))
            node = raw.get("data", {}).get(sym, {})
            rows = node.get("qfqday") or node.get("day") or []
            if not rows:
                return sym_or_code, name, None, "empty"
            parsed = []
            for row in rows:
                if len(row) < 6:
                    continue
                amt_rmb = np.nan
                if len(row) >= 9:
                    try:
                        amt_rmb = float(row[8]) * 10000.0
                    except Exception:
                        amt_rmb = np.nan
                parsed.append((
                    str(row[0]),
                    float(row[1]),
                    float(row[2]),
                    float(row[3]),
                    float(row[4]),
                    float(row[5]),
                    amt_rmb,
                ))
            df = pd.DataFrame(parsed, columns=["date", "open", "close", "high", "low", "vol", "amt_rmb"])
            df = df.drop_duplicates("date").sort_values("date").reset_index(drop=True)
            return sym_or_code, name, df, None
        except Exception as e:
            if attempt == 2:
                return sym_or_code, name, None, str(e)
            time.sleep(0.35 * (attempt + 1))


def fetch_indices():
    items = []
    latest_date = None
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(fetch_kline_qq, sym, name, 120) for sym, name in CORE_INDICES]
        res_map = {}
        for fut in as_completed(futs):
            sym, name, df, err = fut.result()
            res_map[sym] = (name, df, err)

    for sym, name in CORE_INDICES:
        _, df, err = res_map[sym]
        if err or df is None or len(df) < 25:
            items.append({"symbol": sym, "name": name, "error": err or "insufficient_data"})
            continue
        c = df["close"].to_numpy(dtype=float)
        v = df["vol"].to_numpy(dtype=float)
        amt = df["amt_rmb"].to_numpy(dtype=float)
        dt = df["date"].iloc[-1]
        if sym == "sh000001":
            latest_date = dt
        ma20 = pd.Series(c).rolling(20).mean().iloc[-1]
        ma60 = pd.Series(c).rolling(60).mean().iloc[-1] if len(c) >= 60 else np.nan
        vma20 = pd.Series(v).rolling(20).mean().shift(1).iloc[-1]
        chg1 = (c[-1] / c[-2] - 1.0) * 100.0 if len(c) >= 2 else np.nan
        chg5 = (c[-1] / c[-6] - 1.0) * 100.0 if len(c) >= 6 else np.nan
        chg20 = (c[-1] / c[-21] - 1.0) * 100.0 if len(c) >= 21 else np.nan
        amt_yi = amt[-1] / 1e8 if not np.isnan(amt[-1]) else None
        vr = v[-1] / vma20 if (not np.isnan(vma20) and vma20 > 0) else None
        items.append({
            "symbol": sym,
            "name": name,
            "date": dt,
            "close": safe_round(c[-1], 2),
            "chg1": safe_round(chg1, 2),
            "chg5": safe_round(chg5, 2),
            "chg20": safe_round(chg20, 2),
            "above_ma20": bool(c[-1] > ma20) if not np.isnan(ma20) else None,
            "above_ma60": bool(c[-1] > ma60) if not np.isnan(ma60) else None,
            "ma20": safe_round(ma20, 2),
            "ma60": safe_round(ma60, 2),
            "amt_yi": safe_round(amt_yi, 1),
            "vr": safe_round(vr, 2),
        })
    return latest_date, items


def eval_stock_both(code6: str, name: str, df: pd.DataFrame, target_date: str):
    df = df[df["date"] <= target_date].reset_index(drop=True)
    n = len(df)
    if n < 65 or df["date"].iloc[-1] != target_date:
        return None

    o = df["open"].to_numpy(dtype=float)
    c = df["close"].to_numpy(dtype=float)
    h = df["high"].to_numpy(dtype=float)
    l = df["low"].to_numpy(dtype=float)
    v = df["vol"].to_numpy(dtype=float)
    amt = df["amt_rmb"].to_numpy(dtype=float)
    if np.isnan(amt).all():
        mult = 1.0 if code6.startswith("688") else 100.0
        amt = ((o + h + l + c) / 4.0) * v * mult

    s_c = pd.Series(c)
    s_h = pd.Series(h)
    s_l = pd.Series(l)
    s_v = pd.Series(v)
    s_amt = pd.Series(amt)

    ma5 = s_c.rolling(5).mean().to_numpy()
    ma20 = s_c.rolling(20).mean().to_numpy()
    ma60 = s_c.rolling(60).mean().to_numpy()
    ma120 = s_c.rolling(120).mean().to_numpy()
    amt20 = s_amt.rolling(20).mean().to_numpy()
    vma20 = s_v.rolling(20).mean().to_numpy()
    vma20_p = s_v.rolling(20).mean().shift(1).to_numpy()
    vr_hpb = np.where((~np.isnan(vma20_p)) & (vma20_p > 0), v / vma20_p, 0.0)
    bias60 = (c / ma60 - 1.0) * 100.0
    ref_c1 = s_c.shift(1).to_numpy()
    ref_c20 = s_c.shift(20).to_numpy()
    ref_c60 = s_c.shift(60).to_numpy()
    rs20 = (c / ref_c20 - 1.0) * 100.0

    pre_hhv20 = s_h.rolling(20).max().shift(1).to_numpy()
    pre_hhv20_2 = s_h.rolling(20).max().shift(2).to_numpy()
    hhv250 = s_h.rolling(250, min_periods=1).max().to_numpy()

    amp = np.where((~np.isnan(ref_c1)) & (ref_c1 > 0), (h - l) / ref_c1, np.nan)
    amp10_p = pd.Series(amp).rolling(10).mean().shift(1).to_numpy()
    amp60_p = pd.Series(amp).rolling(60).mean().shift(1).to_numpy()

    is_20cm = code6.startswith(("300", "301", "688"))
    not_st = not (name.startswith("ST") or name.startswith("*ST") or name.startswith("S"))

    # --- HPB v2.0 ---
    raw_brk = np.zeros(n, dtype=bool)
    ch_exit_hpb = np.zeros(n, dtype=bool)
    for i in range(21, n):
        if np.isnan(pre_hhv20[i]) or np.isnan(pre_hhv20_2[i]) or np.isnan(ma20[i]):
            continue
        raw_brk[i] = (c[i] > pre_hhv20[i]) and (c[i - 1] <= pre_hhv20_2[i])
        ch_exit_hpb[i] = c[i] < ma20[i]

    seg = np.zeros(n, dtype=bool)
    last_brk = -1
    last_exit = -1
    for i in range(n):
        if raw_brk[i]:
            last_brk = i
        if ch_exit_hpb[i]:
            last_exit = i
        if last_brk >= 0 and (last_exit < 0 or last_brk > last_exit):
            seg[i] = True

    wave_first = np.zeros(n, dtype=bool)
    for i in range(1, n):
        wave_first[i] = seg[i] and (not seg[i - 1])

    last = n - 1
    not_zt_hpb = (ref_c1[last] > 0) and ((c[last] / ref_c1[last]) < 1.195)
    pool_ok_hpb = is_20cm and not_st and (n >= 60) and (not np.isnan(amt20[last])) and (amt20[last] >= 50_000_000.0) and not_zt_hpb

    rng = h[last] - l[last]
    clv = (c[last] - l[last]) / rng if rng > 0 else 0.5
    f1 = bool(clv >= 0.70)
    f2 = bool((not np.isnan(ma60[last])) and (not np.isnan(ma120[last])) and (c[last] > ma60[last]) and (ma60[last] > ma120[last]) and (c[last] >= 0.75 * hhv250[last]))
    f3 = bool((not np.isnan(amp10_p[last])) and (not np.isnan(amp60_p[last])) and (amp60_p[last] > 0) and ((amp10_p[last] / amp60_p[last]) < 0.90))
    sc3 = int(f1) + int(f2) + int(f3)

    hpb_xg = bool(pool_ok_hpb and wave_first[last] and (sc3 >= 2) and (not np.isnan(bias60[last])) and (bias60[last] <= 20.0) and (vr_hpb[last] >= 1.5))
    hpb_exit_today = bool((not np.isnan(ma20[last])) and (not np.isnan(ma20[last - 1])) and (c[last] < ma20[last]) and (c[last - 1] >= ma20[last - 1]))

    hpb_reasons = []
    if not pool_ok_hpb:
        hpb_reasons.append("流动性/涨停过滤")
    if sc3 < 2:
        missing = [k for k, ok in [("F1", f1), ("F2", f2), ("F3", f3)] if not ok]
        hpb_reasons.append(f"SC3={sc3}<2 (缺{'/'.join(missing)})")
    if not np.isnan(bias60[last]) and bias60[last] > 20.0:
        hpb_reasons.append(f"BIAS60={bias60[last]:.1f}%>20%")
    if vr_hpb[last] < 1.5:
        hpb_reasons.append(f"量比{vr_hpb[last]:.2f}x<1.5")

    # --- V4_SA v1.3 ---
    tr1 = np.maximum(np.maximum(h - l, np.abs(h - ref_c1)), np.abs(l - ref_c1))
    atr14 = pd.Series(tr1).rolling(14).mean().to_numpy()
    atr_p = atr14 / c * 100.0
    pre_hhv30 = s_h.rolling(30).max().shift(1).to_numpy()
    pre_llv30 = s_l.rolling(30).min().shift(1).to_numpy()
    llv20 = s_l.rolling(20).min().to_numpy()
    llv10 = s_l.rolling(10).min().to_numpy()

    b_v4_raw = np.zeros(n, dtype=bool)
    ch_ex_v4 = np.zeros(n, dtype=bool)
    sc11_arr = np.zeros(n, dtype=int)
    qs_arr = np.zeros(n, dtype=int)
    dr_arr = np.full(n, np.nan)
    b5_arr = np.full(n, np.nan)

    for i in range(60, n):
        if np.isnan(ma60[i]) or np.isnan(pre_hhv30[i]) or np.isnan(llv20[i]) or np.isnan(vma20[i]) or np.isnan(ref_c1[i]) or ref_c1[i] <= 0:
            continue
        ch_ex_v4[i] = c[i] < llv20[i]
        not_zt = (c[i] / ref_c1[i]) < (1.195 if is_20cm else 1.095)
        pool_ok = not_st and (i + 1 >= 60) and is_20cm and (not np.isnan(amt20[i])) and (amt20[i] >= 50_000_000.0)
        tr_ok = (c[i] > ma60[i]) and (not np.isnan(ref_c60[i])) and (c[i] > ref_c60[i])
        bk_ok = c[i] > pre_hhv30[i]
        hl = h[i] - l[i]
        up_ok = (h[i] - max(o[i], c[i])) <= 0.40 * hl + 1e-12
        full_b = (c[i] > o[i]) and ((c[i] - o[i]) >= 0.50 * hl - 1e-12)
        vl_ok = v[i] >= 1.2 * vma20[i]

        vol_g = (v[i] >= 1.8 * vma20[i]) and (v[i] <= 3.5 * vma20[i])
        vcp_t = (pre_llv30[i] > 0) and ((pre_hhv30[i] - pre_llv30[i]) <= 0.20 * pre_llv30[i] + 1e-12)
        low_r = (i + 1 >= 120) and (not np.isnan(ma120[i])) and (c[i] <= ma120[i])
        qs = int(full_b) + int(vol_g) + int(vcp_t) + int(low_r)

        dr_pct = (c[i] / ref_c1[i] - 1.0) * 100.0
        b5_pct = (c[i] / ma5[i] - 1.0) * 100.0 if (not np.isnan(ma5[i]) and ma5[i] > 0) else 999.0

        sq = 6 if qs == 4 else (4 if qs == 3 else (2 if qs == 2 else (1 if qs == 1 else 0)))
        sr = 3 if (4.0 <= dr_pct < 8.0) else (2 if (8.0 <= dr_pct < 15.0) else (1 if dr_pct < 4.0 else 0))
        sb = 2 if b5_pct < 13.0 else 0
        sc11 = sq + sr + sb

        qs_arr[i] = qs
        dr_arr[i] = dr_pct
        b5_arr[i] = b5_pct
        sc11_arr[i] = sc11
        b_v4_raw[i] = pool_ok and not_zt and tr_ok and bk_ok and (not ch_ex_v4[i]) and up_ok and full_b and vl_ok and (qs >= 1)

    b_v4_wave = np.zeros(n, dtype=bool)
    in_wave = False
    for i in range(n):
        if not in_wave:
            if b_v4_raw[i]:
                b_v4_wave[i] = True
                in_wave = True
        else:
            if ch_ex_v4[i]:
                in_wave = False

    b_sa_cand = b_v4_wave & (sc11_arr >= 8)
    b_sig = np.zeros(n, dtype=bool)
    s_sig = np.zeros(n, dtype=bool)
    in_pos = False
    buy_px = 0.0
    max_c = 0.0
    for i in range(n):
        if not in_pos:
            if b_sa_cand[i]:
                b_sig[i] = True
                in_pos = True
                buy_px = c[i]
                max_c = c[i]
        else:
            if c[i] > max_c:
                max_c = c[i]
            cur_trail = llv10[i] if (max_c >= buy_px * 1.30) else llv20[i]
            if (c[i] < buy_px * 0.94) or (not np.isnan(cur_trail) and c[i] < cur_trail):
                s_sig[i] = True
                in_pos = False

    gt60_tail = {}
    for j in range(max(0, n - 30), n):
        if not np.isnan(ma60[j]):
            gt60_tail[df["date"].iloc[j]] = bool(c[j] > ma60[j])

    dr_today = (c[last] / ref_c1[last] - 1.0) * 100.0 if ref_c1[last] > 0 else np.nan
    return {
        "code": code6,
        "name": name,
        "close": safe_round(c[last], 2),
        "chg1": safe_round(dr_today, 2),
        "ma20": safe_round(ma20[last], 2),
        "rs20": safe_round(rs20[last], 2),
        "vr": safe_round(vr_hpb[last], 2),
        "bias60": safe_round(bias60[last], 2),
        "clv": safe_round(clv, 2),
        "amt20_yi": safe_round(amt20[last] / 1e8, 2) if not np.isnan(amt20[last]) else None,
        "hpb": {
            "raw_brk": bool(raw_brk[last]),
            "wave_first": bool(wave_first[last]),
            "xg": hpb_xg,
            "exit_today": hpb_exit_today,
            "sc3": sc3,
            "f1": f1,
            "f2": f2,
            "f3": f3,
            "reason": " / ".join(hpb_reasons) if (wave_first[last] and not hpb_xg) else "",
        },
        "v4": {
            "raw": bool(b_v4_raw[last]),
            "wave": bool(b_v4_wave[last]),
            "xg": bool(b_sig[last]),
            "exit_today": bool(s_sig[last]),
            "sc11": int(sc11_arr[last]),
            "qs": int(qs_arr[last]),
            "tier": "S" if sc11_arr[last] >= 10 else ("A" if sc11_arr[last] >= 8 else "B/C"),
            "atr_p": safe_round(atr_p[last], 2),
            "b5_pct": safe_round(b5_arr[last], 2),
            "vr20": safe_round(v[last] / vma20[last], 2) if vma20[last] > 0 else None,
        },
        "gt60_tail": gt60_tail,
    }


def eval_etf_v6d23(code6: str, name: str, category: str, df: pd.DataFrame, target_date: str):
    df = df[df["date"] <= target_date].reset_index(drop=True)
    n = len(df)
    if n < 65 or df["date"].iloc[-1] != target_date:
        return None

    o = df["open"].to_numpy(dtype=float)
    c = df["close"].to_numpy(dtype=float)
    h = df["high"].to_numpy(dtype=float)
    l = df["low"].to_numpy(dtype=float)
    v = df["vol"].to_numpy(dtype=float)
    amt = df["amt_rmb"].to_numpy(dtype=float)
    if np.isnan(amt).all():
        amt = ((o + h + l + c) / 4.0) * v * 100.0

    s_c = pd.Series(c)
    s_h = pd.Series(h)
    s_l = pd.Series(l)
    s_amt = pd.Series(amt)

    ma60 = s_c.rolling(60).mean().to_numpy()
    amt20 = s_amt.rolling(20).mean().to_numpy()
    pre_hhv20 = s_h.rolling(20).max().shift(1).to_numpy()
    pre_llv12 = s_l.rolling(12).min().shift(1).to_numpy()
    ref_c1 = s_c.shift(1).to_numpy()
    ref_c20 = s_c.shift(20).to_numpy()
    rs20 = (c / ref_c20 - 1.0) * 100.0
    bias60 = (c / ma60 - 1.0) * 100.0
    ret1 = (c / ref_c1 - 1.0) * 100.0

    bp_raw = np.zeros(n, dtype=bool)
    ch_exit = np.zeros(n, dtype=bool)
    for i in range(60, n):
        if np.isnan(ma60[i]) or np.isnan(pre_hhv20[i]) or np.isnan(pre_llv12[i]):
            continue
        hl = h[i] - l[i]
        up_ok = (h[i] - max(o[i], c[i])) <= 0.40 * hl + 1e-12
        bp_raw[i] = (c[i] > ma60[i]) and (c[i] > pre_hhv20[i]) and (c[i] >= pre_llv12[i]) and up_ok
        ch_exit[i] = c[i] < pre_llv12[i]

    wave_first = np.zeros(n, dtype=bool)
    in_wave = False
    for i in range(n):
        if not in_wave:
            if bp_raw[i]:
                wave_first[i] = True
                in_wave = True
        else:
            if ch_exit[i]:
                in_wave = False

    last = n - 1
    liq_ok = (not np.isnan(amt20[last])) and (amt20[last] >= 100_000_000.0)
    bias_ok = (not np.isnan(bias60[last])) and (bias60[last] <= 12.0)
    ret_ok = (not np.isnan(ret1[last])) and (1.0 < ret1[last] <= 5.0)
    xg = bool(liq_ok and wave_first[last] and bias_ok and ret_ok)

    reasons = []
    if not liq_ok:
        reasons.append("20日均额<1亿")
    if not bias_ok:
        reasons.append(f"BIAS60={bias60[last]:.1f}%>12%")
    if not ret_ok:
        reasons.append(f"涨幅{ret1[last]:.2f}%不在(1%,5%]")

    gt60_tail = {}
    for j in range(max(0, n - 10), n):
        if not np.isnan(ma60[j]):
            gt60_tail[df["date"].iloc[j]] = bool(c[j] > ma60[j])

    return {
        "code": code6,
        "name": name,
        "category": category,
        "close": safe_round(c[last], 3),
        "chg1": safe_round(ret1[last], 2),
        "rs20": safe_round(rs20[last], 2),
        "bias60": safe_round(bias60[last], 2),
        "amt20_yi": safe_round(amt20[last] / 1e8, 2) if not np.isnan(amt20[last]) else None,
        "above_ma60": bool(c[last] > ma60[last]) if not np.isnan(ma60[last]) else False,
        "bp_raw": bool(bp_raw[last]),
        "wave_first": bool(wave_first[last]),
        "xg": xg,
        "reason": " / ".join(reasons) if (wave_first[last] and not xg) else "",
        "gt60_tail": gt60_tail,
    }


def scan_full_a_breadth_sample(target_date: str):
    """Stratified systematic full-A sample (~400+ stocks across SH Main/STAR & SZ Main/ChiNext)
    with local cache fallback so Sina rate limits never wipe out full-A Breadth60_MA5.
    """
    sample_syms = []
    for page in [4, 10, 16, 22, 28, 34, 40, 46, 52]:
        url = (
            "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
            f"Market_Center.getHQNodeData?page={page}&num=100&sort=symbol&asc=1&node=hs_a"
        )
        arr = None
        for attempt in range(2):
            try:
                req = urllib.request.Request(
                    url,
                    headers={"User-Agent": UA, "Referer": "https://finance.sina.com.cn/"},
                )
                with urllib.request.urlopen(req, timeout=12) as r:
                    arr = json.loads(r.read().decode("utf-8"))
                break
            except Exception as e:
                if attempt == 1:
                    print(f"[WARN] Full-A sample page {page} failed: {e}", file=sys.stderr)
                time.sleep(0.8 * (attempt + 1))
        time.sleep(0.35)
        if not arr:
            continue
        for idx, x in enumerate(arr):
            if idx % 2 != 0:
                continue
            sym = str(x.get("symbol") or "")
            code = str(x.get("code") or "").zfill(6)
            name = str(x.get("name") or "").strip()
            if sym.startswith("bj") or code.startswith(("8", "4", "92")):
                continue
            if name.startswith(("ST", "*ST", "S")):
                continue
            sample_syms.append([sym, name])

    if len(sample_syms) >= 300:
        try:
            FULL_A_CACHE.write_text(json.dumps(sample_syms, ensure_ascii=False), encoding="utf-8")
        except Exception:
            pass
    elif FULL_A_CACHE.exists():
        print(f"[INFO] Live Sina sample only got {len(sample_syms)}, using cached full-A sample list", file=sys.stderr)
        sample_syms = json.loads(FULL_A_CACHE.read_text(encoding="utf-8"))
    else:
        print(f"[WARN] Full-A breadth sample too small ({len(sample_syms)}) and no cache exists", file=sys.stderr)
        return []

    records = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(fetch_kline_qq, sym, name, 90) for sym, name in sample_syms]
        for fut in as_completed(futs):
            _, _, df, err = fut.result()
            if err or df is None:
                continue
            df = df[df["date"] <= target_date].reset_index(drop=True)
            if len(df) < 65:
                continue
            c = df["close"].to_numpy(dtype=float)
            ma60 = pd.Series(c).rolling(60).mean().to_numpy()
            tail = {}
            for j in range(max(59, len(df) - 30), len(df)):
                if not np.isnan(ma60[j]):
                    tail[df["date"].iloc[j]] = bool(c[j] > ma60[j])
            if tail:
                records.append({"gt60_tail": tail})

    series = compute_breadth_series(records)
    print(f"   Full-A Breadth60 sample: {len(records)}/{len(sample_syms)} stocks | latest={series[-1] if series else None}")
    return series


def fetch_em_breakout_prefilter():
    candidates = []
    pages_scanned = 0
    for page in range(1, 35):
        url = (
            "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
            f"Market_Center.getHQNodeData?page={page}&num=100&sort=turnoverratio&asc=0&node=hs_a"
        )
        arr = None
        for attempt in range(3):
            try:
                req = urllib.request.Request(
                    url,
                    headers={"User-Agent": UA, "Referer": "https://finance.sina.com.cn/"},
                )
                with urllib.request.urlopen(req, timeout=12) as r:
                    arr = json.loads(r.read().decode("utf-8"))
                break
            except Exception:
                if attempt == 2:
                    raise
                time.sleep(0.5 * (attempt + 1))

        pages_scanned += 1
        if not arr:
            break

        min_tr = min(float(x.get("turnoverratio") or 0) for x in arr)
        for x in arr:
            sym = str(x.get("symbol") or "")
            code = str(x.get("code") or "").zfill(6)
            name = str(x.get("name") or "").strip()
            if sym.startswith("bj") or code.startswith(("8", "4", "92")):
                continue
            if name.startswith(("ST", "*ST", "S")):
                continue
            try:
                tr = float(x.get("turnoverratio") or 0)
                chg = float(x.get("changepercent") or 0)
                c = float(x.get("trade") or 0)
                o = float(x.get("open") or 0)
                amt = float(x.get("amount") or 0)
            except Exception:
                continue
            if 5.0 < tr < 8.0 and 1.95 < chg < 3.05 and c > o:
                candidates.append({
                    "code": code,
                    "name": name,
                    "turnover": tr,
                    "sina_chg": chg,
                    "amt_yi": amt / 1e8 if amt > 0 else None,
                })
        if min_tr <= 4.95:
            break
    return pages_scanned, candidates


def eval_em_breakout(cand: dict, df: pd.DataFrame, target_date: str):
    df = df[df["date"] <= target_date].reset_index(drop=True)
    n = len(df)
    if n < 65 or df["date"].iloc[-1] != target_date:
        return None

    o = df["open"].to_numpy(dtype=float)
    c = df["close"].to_numpy(dtype=float)
    h = df["high"].to_numpy(dtype=float)
    l = df["low"].to_numpy(dtype=float)
    v = df["vol"].to_numpy(dtype=float)
    amt = df["amt_rmb"].to_numpy(dtype=float)

    s_c = pd.Series(c)
    s_h = pd.Series(h)
    s_l = pd.Series(l)
    s_v = pd.Series(v)

    ma20 = s_c.rolling(20).mean().to_numpy()
    ma60 = s_c.rolling(60).mean().to_numpy()
    vma5 = s_v.rolling(5).mean().to_numpy()
    vma10 = s_v.rolling(10).mean().to_numpy()
    hhv10 = s_h.rolling(10).max().to_numpy()
    llv10 = s_l.rolling(10).min().to_numpy()

    ref_c1 = s_c.shift(1).to_numpy()
    tr1 = np.maximum(np.maximum(h - l, np.abs(h - ref_c1)), np.abs(l - ref_c1))
    atr14 = pd.Series(tr1).rolling(14).mean().to_numpy()

    i = n - 1
    chg_pct = (c[i] / c[i - 1] - 1.0) * 100.0 if c[i - 1] > 0 else np.nan
    turnover = cand["turnover"]
    amp10 = (hhv10[i] - llv10[i]) / c[i - 10] * 100.0 if c[i - 10] > 0 else np.nan
    brk_pct = (c[i] / h[i - 2] - 1.0) * 100.0 if h[i - 2] > 0 else np.nan
    atr14_pct = (atr14[i] / c[i] * 100.0) if (not np.isnan(atr14[i]) and c[i] > 0) else np.nan

    ma_ok = bool((not np.isnan(ma20[i])) and (not np.isnan(ma60[i])) and (not np.isnan(ma60[i - 1])) and (ma20[i] > ma60[i]) and (ma60[i] > ma60[i - 1]))
    inside_ok = bool((h[i - 1] < h[i - 2]) and (l[i - 1] > l[i - 2]))
    amp_ok = bool((not np.isnan(amp10)) and (10.0 < amp10 < 15.0))
    vol_ok = bool((not np.isnan(vma5[i])) and (not np.isnan(vma10[i])) and (vma5[i] < vma10[i]) and (v[i] > vma5[i]))
    pv_ok = bool((c[i] > o[i]) and (2.0 < chg_pct < 3.0) and (5.0 < turnover < 8.0))
    brk_ok = bool((c[i] > h[i - 2]) and (not np.isnan(brk_pct)) and (brk_pct >= 0.5))

    xg = bool(ma_ok and inside_ok and amp_ok and vol_ok and pv_ok and brk_ok)

    missing = []
    if not ma_ok:
        missing.append("均线多头(MA20>MA60向上)")
    if not inside_ok:
        missing.append("前日内包(H1<H2且L1>L2)")
    if not amp_ok:
        missing.append(f"10日振幅{amp10:.1f}%不在(10,15)")
    if not vol_ok:
        missing.append("量能(V5<V10且V>V5)")
    if not pv_ok:
        missing.append(f"量价(涨{chg_pct:.2f}%/换手{turnover:.2f}%)")
    if not brk_ok:
        missing.append(f"真突破(C/H2-1={brk_pct:.2f}%<0.5%)")

    amt_yi = safe_round(amt[i] / 1e8, 2) if not np.isnan(amt[i]) else safe_round(cand.get("amt_yi"), 2)
    return {
        "code": cand["code"],
        "name": cand["name"],
        "close": safe_round(c[i], 2),
        "chg1": safe_round(chg_pct, 2),
        "turnover": safe_round(turnover, 2),
        "atr14_pct": safe_round(atr14_pct, 2),
        "amp10": safe_round(amp10, 2),
        "brk_pct": safe_round(brk_pct, 2),
        "amt_yi": amt_yi,
        "ma_ok": ma_ok,
        "inside_ok": inside_ok,
        "amp_ok": amp_ok,
        "vol_ok": vol_ok,
        "brk_ok": brk_ok,
        "xg": xg,
        "passed_cnt": int(ma_ok) + int(inside_ok) + int(amp_ok) + int(vol_ok) + int(pv_ok) + int(brk_ok),
        "reason": " / ".join(missing) if not xg else "",
    }


def scan_em_breakout(target_date: str):
    try:
        pages, cands = fetch_em_breakout_prefilter()
    except Exception as e:
        print(f"[WARN] Eastmoney Breakout prefilter failed: {e}", file=sys.stderr)
        return {
            "name": "东财突破回踩 (进攻均衡版 K=1)",
            "pool": "沪深全A (剔除ST/北交所)",
            "slots": "K=1 全仓 | 排序: 换手率降序(ATR14%升序兜底) | 出场: 盘中-9% / 收盘-5% / D+5",
            "status": f"初筛接口暂不可用: {e}",
            "funnel": {"prefilter": 0, "ma_inside": 0, "qualified": 0},
            "signals": [],
            "filtered": [],
        }

    evaluated = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(fetch_kline_qq, c["code"], c["name"], 120): c for c in cands}
        for fut in as_completed(futs):
            cand = futs[fut]
            _, _, df, err = fut.result()
            if err or df is None:
                continue
            res = eval_em_breakout(cand, df, target_date)
            if res is not None:
                evaluated.append(res)

    signals = sorted(
        [r for r in evaluated if r["xg"]],
        key=lambda x: (-(x["turnover"] or 0), (x["atr14_pct"] if x["atr14_pct"] is not None else 999)),
    )
    filtered = sorted(
        [r for r in evaluated if not r["xg"]],
        key=lambda x: (-x["passed_cnt"], -(x["turnover"] or 0)),
    )
    ma_inside = sum(1 for r in evaluated if r["ma_ok"] and r["inside_ok"])
    print(f"   Eastmoney Breakout K=1: pages={pages} | prefilter={len(cands)} | evaluated={len(evaluated)} | qualified={len(signals)}")

    return {
        "name": "东财突破回踩 (进攻均衡版 K=1)",
        "pool": "沪深全A (剔除ST/北交所)",
        "slots": "K=1 全仓 | 排序: 换手率降序(ATR14%升序兜底) | 出场: 盘中-9% / 收盘-5% / D+5",
        "status": "ok",
        "funnel": {
            "prefilter": len(evaluated),
            "ma_inside": ma_inside,
            "qualified": len(signals),
        },
        "signals": signals,
        "filtered": filtered[:15],
    }


def compute_breadth_series(records, key="gt60_tail"):
    counts = {}
    for r in records:
        for dt, ok in r[key].items():
            if dt not in counts:
                counts[dt] = [0, 0]
            counts[dt][0] += int(ok)
            counts[dt][1] += 1
    dates = sorted(counts.keys())
    daily = []
    pcts = []
    for dt in dates:
        num, den = counts[dt]
        pct = num / den * 100.0 if den > 0 else 0.0
        pcts.append(pct)
        ma5 = float(np.mean(pcts[-5:])) if len(pcts) >= 1 else pct
        daily.append({
            "date": dt,
            "above": num,
            "total": den,
            "pct": round(pct, 2),
            "ma5": round(ma5, 2),
        })
    return daily


def regime_label(ma5, open_th=35.0, clear_th=25.0):
    if ma5 is None:
        return {"code": "UNKNOWN", "label": "待核验", "action": "数据不足"}
    if ma5 >= open_th:
        return {"code": "OPEN", "label": "允许开仓", "action": "按信号与排序分正常建仓"}
    if ma5 >= clear_th:
        return {"code": "HOLD", "label": "暂停开新仓", "action": "老仓照常持有，新信号跳过，闲钱停泊 511260"}
    return {"code": "CLEAR", "label": "防御熔断", "action": "老仓次日开盘清仓，全仓停泊 511260 十年国债ETF"}


def etf_regime_label(series):
    """Exact V6D2.3 ETF_B60 hysteresis switch:
    < 30% breaker ON (pause new entries, hold existing positions normally — NO forced clear);
    >= 40% breaker OFF (allow new entries); 30%~40% keeps prior state.
    """
    if not series:
        return {"code": "UNKNOWN", "label": "待核验", "action": "数据不足"}
    breaker_on = False
    for pt in series:
        v = pt.get("ma5")
        if v is None:
            continue
        if v < 30.0:
            breaker_on = True
        elif v >= 40.0:
            breaker_on = False
    if breaker_on:
        return {
            "code": "HOLD",
            "label": "暂停开新仓",
            "action": "ETF_B60<30%熔断：暂停开新仓，老仓照常按原规则持有（不强清），闲钱停泊 511260",
        }
    return {
        "code": "OPEN",
        "label": "允许开仓",
        "action": "ETF_B60正常：按 RS20 降序建仓（T+1开盘跳过低开<-1%）",
    }


def main():
    t0 = time.time()
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    print("1. Fetching 7 core A-share indices...")
    target_date, indices = fetch_indices()
    if not target_date:
        raise RuntimeError("Could not determine latest trading date from sh000001")
    print(f"   Latest trading date: {target_date}")

    print("2. Fetching CSI 800 ∩ 20cm constituents...")
    csi_snap, pairs = fetch_csi800_20cm()
    print(f"   CSI 800 snapshot: {csi_snap} | 20cm count: {len(pairs)}")

    print("3. Scanning CSI 800 ∩ 20cm (HPB v2.0 + V4_SA)...")
    stock_results = []
    skipped_stocks = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = [ex.submit(fetch_kline_qq, code, name, 360) for code, name in pairs]
        for fut in as_completed(futs):
            code, name, df, err = fut.result()
            if err or df is None:
                skipped_stocks.append({"code": code, "name": name, "reason": err or "empty"})
                continue
            res = eval_stock_both(code, name, df, target_date)
            if res is None:
                last_dt = df["date"].iloc[-1] if len(df) else "none"
                skipped_stocks.append({"code": code, "name": name, "reason": f"停牌/数据止于{last_dt}"})
            else:
                stock_results.append(res)
    print(f"   Evaluated stocks: {len(stock_results)}/{len(pairs)} (skipped {len(skipped_stocks)})")

    print("4. Scanning Leader ETFs (V6D2.3)...")
    etf_results = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = [ex.submit(fetch_kline_qq, code, name, 260) for code, name, _ in LEADER_ETFS]
        cat_map = {code: cat for code, _, cat in LEADER_ETFS}
        for fut in as_completed(futs):
            code, name, df, err = fut.result()
            if err or df is None:
                continue
            res = eval_etf_v6d23(code, name, cat_map[code], df, target_date)
            if res is not None:
                etf_results.append(res)
    print(f"   Evaluated ETFs: {len(etf_results)}/{len(LEADER_ETFS)}")

    print("5. Scanning Full-A Eastmoney Breakout Pullback K=1...")
    em_breakout = scan_em_breakout(target_date)

    print("6. Computing Full-A Stratified Breadth60_MA5...")
    full_a_breadth = scan_full_a_breadth_sample(target_date)

    stock_breadth = compute_breadth_series(stock_results)
    etf_breadth = compute_breadth_series(etf_results)
    cur_full_a_b60 = full_a_breadth[-1]["ma5"] if full_a_breadth else None
    cur_stock_b60 = stock_breadth[-1]["ma5"] if stock_breadth else None
    cur_etf_b60 = etf_breadth[-1]["ma5"] if etf_breadth else None

    hpb_signals = sorted(
        [r for r in stock_results if r["hpb"]["xg"]],
        key=lambda x: (x["rs20"] if x["rs20"] is not None else -999),
        reverse=True,
    )
    hpb_filtered = sorted(
        [r for r in stock_results if r["hpb"]["wave_first"] and not r["hpb"]["xg"]],
        key=lambda x: (x["rs20"] if x["rs20"] is not None else -999),
        reverse=True,
    )
    hpb_exits = sorted(
        [r for r in stock_results if r["hpb"]["exit_today"]],
        key=lambda x: (x["chg1"] if x["chg1"] is not None else 0),
    )

    v4_signals = sorted(
        [r for r in stock_results if r["v4"]["xg"]],
        key=lambda x: (0 if x["v4"]["tier"] == "S" else 1, x["v4"]["atr_p"] if x["v4"]["atr_p"] is not None else 999),
    )
    v4_filtered = sorted(
        [r for r in stock_results if (r["v4"]["raw"] or r["v4"]["wave"]) and not r["v4"]["xg"]],
        key=lambda x: (-x["v4"]["sc11"], x["v4"]["atr_p"] if x["v4"]["atr_p"] is not None else 999),
    )

    etf_signals = sorted(
        [r for r in etf_results if r["xg"]],
        key=lambda x: (x["rs20"] if x["rs20"] is not None else -999),
        reverse=True,
    )
    etf_filtered = sorted(
        [r for r in etf_results if r["wave_first"] and not r["xg"]],
        key=lambda x: (x["rs20"] if x["rs20"] is not None else -999),
        reverse=True,
    )
    etf_top_rs = sorted(
        etf_results,
        key=lambda x: (x["rs20"] if x["rs20"] is not None else -999),
        reverse=True,
    )[:10]

    def strip_tail(r):
        return {k: v for k, v in r.items() if k != "gt60_tail"}

    payload = {
        "trade_date": target_date,
        "updated_at": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S CST"),
        "csi800_snapshot": csi_snap,
        "coverage": {
            "stocks_evaluated": len(stock_results),
            "stocks_total": len(pairs),
            "skipped_stocks": skipped_stocks[:10],
            "etfs_evaluated": len(etf_results),
            "etfs_total": len(LEADER_ETFS),
            "full_a_sample_size": full_a_breadth[-1]["total"] if full_a_breadth else 0,
        },
        "indices": indices,
        "breadth": {
            "full_a_sample": {
                "latest": full_a_breadth[-1] if full_a_breadth else None,
                "regime": regime_label(cur_full_a_b60, 35.0, 25.0),
                "series": full_a_breadth[-25:],
                "note": "沪深全A跨板块等距抽样 C>MA60 占比5日均值（HPB v2.0 & V4_SA 主风控口径）",
            },
            "pool_20cm": {
                "latest": stock_breadth[-1] if stock_breadth else None,
                "regime": regime_label(cur_stock_b60, 35.0, 25.0),
                "series": stock_breadth[-25:],
                "note": "中证800∩20cm池内 C>MA60 占比5日均值（对照参考）",
            },
            "etf_leaders": {
                "latest": etf_breadth[-1] if etf_breadth else None,
                "regime": etf_regime_label(etf_breadth),
                "series": etf_breadth[-10:],
            },
        },
        "strategies": {
            "hpb2": {
                "name": "HPB v2.0 高赔率突破",
                "pool": "中证800 ∩ 20cm (官方成分自动更新)",
                "slots": "K=3 等权 (33.3%/槽) | 排序: RS20降序 | 卖出: 收盘<MA20",
                "funnel": {
                    "raw_brk": sum(1 for r in stock_results if r["hpb"]["raw_brk"]),
                    "wave_first": sum(1 for r in stock_results if r["hpb"]["wave_first"]),
                    "qualified": len(hpb_signals),
                    "ma20_exits": len(hpb_exits),
                },
                "signals": [strip_tail(r) for r in hpb_signals],
                "filtered": [strip_tail(r) for r in hpb_filtered],
                "exits": [strip_tail(r) for r in hpb_exits[:15]],
            },
            "v4_sa": {
                "name": "V4_SA 均线多头突破",
                "pool": "中证800 ∩ 20cm (官方成分自动更新)",
                "slots": "K=5 稳健 / K=2 激进 | 排序: S>A, ATR%升序 | 止损: A2(-6%/LLV20)",
                "funnel": {
                    "raw": sum(1 for r in stock_results if r["v4"]["raw"]),
                    "wave": sum(1 for r in stock_results if r["v4"]["wave"]),
                    "qualified": len(v4_signals),
                },
                "signals": [strip_tail(r) for r in v4_signals],
                "filtered": [strip_tail(r) for r in v4_filtered[:12]],
            },
            "etf_v6d23": {
                "name": "ETF V6D2.3 龙头波段",
                "pool": f"核心龙头ETF池 ({len(etf_results)}只)",
                "slots": "K=3 等权 | 排序: RS20降序 | T+1开盘买(跳过低开<-1%)",
                "funnel": {
                    "bp_raw": sum(1 for r in etf_results if r["bp_raw"]),
                    "wave_first": sum(1 for r in etf_results if r["wave_first"]),
                    "qualified": len(etf_signals),
                },
                "signals": [strip_tail(r) for r in etf_signals],
                "filtered": [strip_tail(r) for r in etf_filtered],
                "top_rs": [strip_tail(r) for r in etf_top_rs],
            },
            "em_breakout": em_breakout,
        },
    }

    latest_path = DATA_DIR / "latest.json"
    latest_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    history_path = DATA_DIR / "history.json"
    history = []
    if history_path.exists():
        try:
            history = json.loads(history_path.read_text(encoding="utf-8"))
        except Exception:
            history = []
    history = [h for h in history if h.get("trade_date") != target_date]
    history.insert(0, payload)
    history = sorted(history, key=lambda x: x.get("trade_date", ""), reverse=True)[:30]
    history_path.write_text(json.dumps(history, ensure_ascii=False, indent=2), encoding="utf-8")

    elapsed = time.time() - t0
    print(
        f"Done in {elapsed:.1f}s! Date={target_date} | FullA_B60={cur_full_a_b60}% "
        f"| Pool20_B60={cur_stock_b60}% | HPB2={len(hpb_signals)} | V4_SA={len(v4_signals)} | ETF={len(etf_signals)} | EM_K1={len(em_breakout['signals'])}"
    )


if __name__ == "__main__":
    main()
