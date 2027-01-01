#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股五策略合一每日盘后自动选股引擎 (AkShare 1.20+ 兼容加固版)
策略覆盖：
1. HPB v2.0 (中证800 ∩ 20cm 高赔率突破, 广度 Breadth60_MA5 35%/25% 迟滞带)
2. LSR10-ACM-20cm v1.0 (深跌长下影 × 180日振幅切割动量 Q5, 上证 < MA60)
3. NLR800 v1.0 (中证800 60日新低放量收阳反转, 上证 < MA60, 同申万一级行业限1只)
4. 东方财富突破回踩 (进攻均衡版 K=1, 全天候纯个股闭环)
5. V6T5 ETF 5分K纯日内突破 (池2B 34只ETF清单)
"""

import os
import json
import time
import datetime
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed

import numpy as np
import pandas as pd
import requests
import akshare as ak

warnings.filterwarnings("ignore")

OUTPUT_PATH = os.path.join("data", "daily_signals.json")

V6T5_TIERS = {
    "tier1_20cm": ["158050","159363","159781","159915","159949","159967","588000","588170","588200","588220","589680"],
    "tier2_t0": ["159131","159509","159866","159920","159941","513030","513050","513090","513120","513180","513310","513350","513400","513650"],
    "tier3_10cm": ["159595","510050","510210","510300","510500","512100","515800","563300","563360"]
}


def _normalize_index_df(df: pd.DataFrame) -> pd.DataFrame:
    """兼容中英文列名，统一提取 date 与 close"""
    if df is None or df.empty:
        return pd.DataFrame()
    col_map = {}
    for c in df.columns:
        cs = str(c).strip().lower()
        if cs in ("date", "日期", "trade_date"):
            col_map[c] = "date"
        elif cs in ("close", "收盘", "收盘价"):
            col_map[c] = "close"
    df = df.rename(columns=col_map)
    if "date" not in df.columns or "close" not in df.columns:
        return pd.DataFrame()
    df = df[["date", "close"]].copy()
    df["date"] = df["date"].astype(str).str.slice(0, 10)
    df["close"] = pd.to_numeric(df["close"], errors="coerce")
    df = df.dropna(subset=["close"]).sort_values("date").reset_index(drop=True)
    return df


def _fetch_sh_via_tencent() -> pd.DataFrame:
    """腾讯行情接口兜底获取上证指数日线"""
    url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sh000001,day,,,100,qfq"
    r = requests.get(url, timeout=15)
    r.raise_for_status()
    data = r.json()["data"]["sh000001"]
    rows = data.get("day") or data.get("qfqday") or []
    df = pd.DataFrame([row[:6] for row in rows], columns=["date", "open", "close", "high", "low", "volume"])
    return _normalize_index_df(df)


def get_sh_index_status() -> dict:
    """获取上证指数最新收盘价及 MA60 状态（多接口自动兼容 AkShare 1.20+ 更名）"""
    today = datetime.datetime.now().strftime("%Y%m%d")
    start = (datetime.datetime.now() - datetime.timedelta(days=180)).strftime("%Y%m%d")

    candidates = [
        ("ak.index_zh_daily_em(sh000001)", lambda: ak.index_zh_daily_em(symbol="sh000001")),
        ("ak.index_zh_daily_em(000001)", lambda: ak.index_zh_daily_em(symbol="000001")),
        ("ak.index_zh_a_hist(000001)", lambda: ak.index_zh_a_hist(symbol="000001", period="daily", start_date=start, end_date=today)),
        ("ak.stock_zh_index_daily(sh000001)", lambda: ak.stock_zh_index_daily(symbol="sh000001")),
        ("ak.stock_zh_index_daily_em(sh000001)", lambda: ak.stock_zh_index_daily_em(symbol="sh000001")),
        ("tencent_http(sh000001)", _fetch_sh_via_tencent),
    ]

    df = pd.DataFrame()
    for label, fn in candidates:
        try:
            raw = fn()
            norm = _normalize_index_df(raw)
            if len(norm) >= 60:
                df = norm
                print(f"    上证指数数据源命中: {label} ({len(df)} 行)")
                break
        except Exception as e:
            print(f"    [尝试跳过] {label}: {e}")

    if len(df) < 60:
        raise RuntimeError("所有上证指数日线接口均失败，无法计算 MA60")

    df = df.tail(80).copy()
    df["ma60"] = df["close"].rolling(60).mean()
    last = df.iloc[-1]
    sh_close = float(last["close"])
    sh_ma60 = float(last["ma60"])
    return {
        "trade_date": str(last["date"])[:10],
        "sh_close": round(sh_close, 2),
        "sh_ma60": round(sh_ma60, 2),
        "sh_bear": bool(sh_close < sh_ma60),
    }


def _extract_codes_from_df(df: pd.DataFrame) -> set:
    if df is None or df.empty:
        return set()
    for col in ("成分券代码", "品种代码", "股票代码", "代码", "code"):
        if col in df.columns:
            return set(df[col].astype(str).str.extract(r"(\d{6})")[0].dropna().tolist())
    # 兜底扫描包含6位代码的列
    for col in df.columns:
        extracted = df[col].astype(str).str.extract(r"^(\d{6})$")[0].dropna()
        if len(extracted) >= 50:
            return set(extracted.tolist())
    return set()


def get_csi800_codes() -> set:
    """获取中证800成分股 (沪深300 ∪ 中证500)，带多接口兼容"""
    codes = set()
    for idx_code in ["000300", "000905"]:
        fetched = set()
        for fn_name in ["index_stock_cons_csindex", "index_stock_cons_weight_csindex", "index_stock_cons"]:
            if not hasattr(ak, fn_name):
                continue
            try:
                df = getattr(ak, fn_name)(symbol=idx_code)
                fetched = _extract_codes_from_df(df)
                if len(fetched) >= 200:
                    print(f"    中证成分股 {idx_code} 命中: ak.{fn_name} ({len(fetched)} 只)")
                    break
            except Exception as e:
                print(f"    [尝试跳过] ak.{fn_name}({idx_code}): {e}")
        codes.update(fetched)
    return codes


def get_spot_universe() -> pd.DataFrame:
    """获取全A股快照，剔除北交所与ST"""
    df = None
    for fn_name in ["stock_zh_a_spot_em", "stock_zh_a_spot"]:
        if not hasattr(ak, fn_name):
            continue
        try:
            raw = getattr(ak, fn_name)()
            if raw is not None and not raw.empty:
                df = raw.copy()
                print(f"    全A快照命中: ak.{fn_name} ({len(df)} 行)")
                break
        except Exception as e:
            print(f"    [尝试跳过] ak.{fn_name}: {e}")

    if df is None or df.empty:
        # 兜底只取代码名称表
        df = ak.stock_info_a_code_name().rename(columns={"code": "代码", "name": "名称"})
        df["成交额"] = 1e8

    # 统一字段
    if "代码" not in df.columns and "code" in df.columns:
        df = df.rename(columns={"code": "代码"})
    if "名称" not in df.columns and "name" in df.columns:
        df = df.rename(columns={"name": "名称"})
    if "成交额" not in df.columns:
        df["成交额"] = 1e8

    df["代码"] = df["代码"].astype(str).str.extract(r"(\d{6})")[0]
    df = df.dropna(subset=["代码"]).copy()
    df["成交额"] = pd.to_numeric(df["成交额"], errors="coerce").fillna(0)

    mask_valid = (
        ~df["代码"].str.startswith(("4", "8", "92"))
        & ~df["名称"].astype(str).str.contains("ST|退", case=False, na=False)
        & ~df["名称"].astype(str).str.startswith("S")
    )
    return df[mask_valid].copy()


def _fetch_kline_tencent(code: str) -> pd.DataFrame:
    """腾讯日线兜底"""
    mkt = "sh" if code.startswith(("6", "9")) else "sz"
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={mkt}{code},day,,,210,qfq"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    node = r.json()["data"][f"{mkt}{code}"]
    rows = node.get("qfqday") or node.get("day") or []
    if len(rows) < 60:
        return None
    df = pd.DataFrame([row[:6] for row in rows], columns=["date", "open", "close", "high", "low", "volume"])
    for col in ("open", "close", "high", "low", "volume"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["amount"] = df["close"] * df["volume"] * 100.0
    df["pct_chg"] = (df["close"] / df["close"].shift(1) - 1.0) * 100.0
    df["turnover"] = np.nan
    return df.sort_values("date").reset_index(drop=True)


def fetch_single_kline(code: str, start_date: str, end_date: str) -> tuple:
    """拉取单只股票前复权日线（AkShare 优先 + 腾讯接口兜底）"""
    for _ in range(2):
        try:
            df = ak.stock_zh_a_hist(
                symbol=code,
                period="daily",
                start_date=start_date,
                end_date=end_date,
                adjust="qfq"
            )
            if df is not None and len(df) >= 60:
                df = df.rename(columns={
                    "日期": "date",
                    "开盘": "open",
                    "收盘": "close",
                    "最高": "high",
                    "最低": "low",
                    "成交量": "volume",
                    "成交额": "amount",
                    "换手率": "turnover",
                    "涨跌幅": "pct_chg",
                })
                df = df.sort_values("date").reset_index(drop=True)
                return code, df
        except Exception:
            time.sleep(0.2)

    try:
        df = _fetch_kline_tencent(code)
        if df is not None and len(df) >= 60:
            return code, df
    except Exception:
        pass
    return code, None


def calc_breadth60_ma5(all_dfs: dict) -> float:
    """计算全市场活跃股 C > MA60 占比的 5 日均值 Breadth60_MA5 (%)"""
    above_counts = [0] * 5
    total_counts = [0] * 5
    for df in all_dfs.values():
        if len(df) < 65:
            continue
        ma60 = df["close"].rolling(60).mean()
        tail_c = df["close"].iloc[-5:].values
        tail_m = ma60.iloc[-5:].values
        for i in range(5):
            if not np.isnan(tail_m[i]):
                total_counts[i] += 1
                if tail_c[i] > tail_m[i]:
                    above_counts[i] += 1
    ratios = [
        (above_counts[i] / total_counts[i] * 100.0)
        for i in range(5) if total_counts[i] > 0
    ]
    return round(float(np.mean(ratios)), 1) if ratios else 0.0


def calc_acm_q5_universe(all_dfs: dict) -> set:
    """计算全市场 180 日振幅切割动量 (ACM)，返回排名前 20% (Q5) 股票代码集合"""
    acm_scores = {}
    for code, df in all_dfs.items():
        if len(df) < 136:
            continue
        sub = df.tail(181).copy()
        prev_c = sub["close"].shift(1)
        sub["amp"] = (sub["high"] - sub["low"]) / prev_c
        sub["ret"] = sub["close"] / prev_c - 1.0
        sub = sub.iloc[1:].dropna(subset=["amp", "ret"])
        if len(sub) < 135:
            continue
        n30 = max(1, int(len(sub) * 0.30))
        sub_sorted = sub.sort_values("amp")
        low_cum = (1.0 + sub_sorted.head(n30)["ret"]).prod() - 1.0
        high_cum = (1.0 + sub_sorted.tail(n30)["ret"]).prod() - 1.0
        acm_scores[code] = low_cum - high_cum
    if not acm_scores:
        return set()
    s = pd.Series(acm_scores)
    return set(s[s >= s.quantile(0.80)].index)


def screen_hpb_v2(all_dfs: dict, csi800: set, name_map: dict, breadth_ma5: float) -> list:
    """HPB v2.0 高赔率突破 (中证800 ∩ 20cm)"""
    results = []
    for code in csi800:
        if not code.startswith(("300", "301", "688")):
            continue
        df = all_dfs.get(code)
        if df is None or len(df) < 130:
            continue
        amt20 = df["amount"].tail(20).mean()
        if amt20 < 5e7:
            continue

        c = df["close"]
        h = df["high"]
        l = df["low"]
        v = df["volume"]
        last = df.iloc[-1]
        prev_c = c.iloc[-2]
        if prev_c <= 0:
            continue

        if (last["close"] / prev_c - 1.0) >= 0.195:
            continue

        hhv20_prev = h.iloc[-21:-1].max()
        if last["close"] <= hhv20_prev:
            continue

        hl_range = last["high"] - last["low"]
        clv = (last["close"] - last["low"]) / hl_range if hl_range > 0 else 0.0
        ma60 = c.tail(60).mean()
        ma120 = c.tail(120).mean()
        hhv250 = h.tail(min(250, len(df))).max()
        amp = (h - l) / c.shift(1)
        vcp_ratio = amp.tail(10).mean() / amp.tail(60).mean() if amp.tail(60).mean() > 0 else 1.0

        score = int(clv >= 0.70) + int(last["close"] > ma60 > ma120 and last["close"] >= 0.75 * hhv250) + int(vcp_ratio < 0.90)
        if score < 2:
            continue

        bias60 = (last["close"] / ma60 - 1.0) * 100.0
        vr = last["volume"] / v.iloc[-6:-1].mean() if v.iloc[-6:-1].mean() > 0 else 0.0
        if bias60 > 20.0 or vr < 1.5:
            continue

        rs20 = (last["close"] / c.iloc[-21] - 1.0) * 100.0
        results.append({
            "code": code,
            "name": name_map.get(code, code),
            "close": round(float(last["close"]), 2),
            "rs20": round(float(rs20), 2),
            "score": score,
            "bias60": round(float(bias60), 2),
            "vr": round(float(vr), 2),
            "note": "" if breadth_ma5 >= 35.0 else "广度<35%暂停新仓"
        })

    results.sort(key=lambda x: x["rs20"], reverse=True)
    return results


def screen_lsr10_acm(all_dfs: dict, acm_q5: set, name_map: dict, sh_bear: bool) -> list:
    """LSR10-ACM-20cm v1.0 盘后选股"""
    if not sh_bear:
        return []
    results = []
    for code in acm_q5:
        if not code.startswith(("300", "301", "688")):
            continue
        df = all_dfs.get(code)
        if df is None or len(df) < 135:
            continue
        amt20 = df["amount"].tail(20).mean()
        if amt20 < 5e7:
            continue

        last = df.iloc[-1]
        prev_c = df["close"].iloc[-2]
        c5_ago = df["close"].iloc[-6]
        ma5_v = df["volume"].tail(5).mean()
        if prev_c <= 0 or c5_ago <= 0 or ma5_v <= 0:
            continue

        mom5 = last["close"] / c5_ago - 1.0
        lower_shadow = (min(last["open"], last["close"]) - last["low"]) / prev_c
        vr_incl = last["volume"] / ma5_v
        pos_ok = (last["high"] > last["low"]) and (last["close"] >= (last["high"] + last["low"]) / 2.0)

        if mom5 <= -0.10 and lower_shadow >= 0.03 and vr_incl >= 1.20 and pos_ok:
            results.append({
                "code": code,
                "name": name_map.get(code, code),
                "close": round(float(last["close"]), 2),
                "mom5_pct": round(float(mom5 * 100), 2),
                "shadow_pct": round(float(lower_shadow * 100), 2),
                "vr_incl": round(float(vr_incl), 2),
                "max_open_buy": round(float(last["close"] * 1.03), 2),
                "selected": False
            })

    results.sort(key=lambda x: x["vr_incl"], reverse=True)
    for i, item in enumerate(results):
        item["selected"] = i < 3
    return results


def screen_nlr800(all_dfs: dict, csi800: set, name_map: dict, sh_bear: bool) -> list:
    """NLR800 v1.0 中证800新低反转盘后选股"""
    if not sh_bear:
        return []
    results = []
    for code in csi800:
        df = all_dfs.get(code)
        if df is None or len(df) < 180:
            continue
        amt20 = df["amount"].tail(20).mean()
        if amt20 < 5e7:
            continue

        last = df.iloc[-1]
        c5_ago = df["close"].iloc[-6]
        ref_ma5_v = df["volume"].iloc[-6:-1].mean()
        llv60 = df["close"].tail(60).min()
        if c5_ago <= 0 or ref_ma5_v <= 0:
            continue

        vr = last["volume"] / ref_ma5_v
        if last["close"] <= llv60 + 1e-8 and last["close"] > last["open"] and (1.5 <= vr <= 3.0):
            mom5 = (last["close"] / c5_ago - 1.0) * 100.0
            results.append({
                "code": code,
                "name": name_map.get(code, code),
                "industry": "待核对申万行业",
                "close": round(float(last["close"]), 2),
                "mom5_pct": round(float(mom5), 2),
                "vr": round(float(vr), 2),
                "selected": False,
                "skip_reason": ""
            })

    results.sort(key=lambda x: x["mom5_pct"])
    for i, item in enumerate(results):
        item["selected"] = i < 3
    return results


def screen_dc_k1(all_dfs: dict, name_map: dict) -> list:
    """东方财富突破回踩策略 (进攻均衡版 K=1)"""
    results = []
    for code, df in all_dfs.items():
        if len(df) < 65:
            continue
        c = df["close"]
        h = df["high"]
        l = df["low"]
        v = df["volume"]
        last = df.iloc[-1]

        ma20 = c.tail(20).mean()
        ma60 = c.tail(60).mean()
        ma60_prev = c.iloc[-61:-1].mean()
        if not (ma20 > ma60 and ma60 > ma60_prev):
            continue

        if not (h.iloc[-2] < h.iloc[-3] and l.iloc[-2] > l.iloc[-3]):
            continue

        c10_ago = c.iloc[-11]
        if c10_ago <= 0:
            continue
        amp10 = (h.tail(10).max() - l.tail(10).min()) / c10_ago * 100.0
        if not (10.0 < amp10 < 15.0):
            continue

        v5 = v.tail(5).mean()
        v10 = v.tail(10).mean()
        if not (v5 < v10 and last["volume"] > v5):
            continue

        pct_chg = float(last["pct_chg"]) if pd.notna(last.get("pct_chg")) else ((last["close"] / c.iloc[-2] - 1.0) * 100.0)
        turnover = float(last["turnover"]) if pd.notna(last.get("turnover")) else np.nan
        if np.isnan(turnover):
            continue
        if not (last["close"] > last["open"] and 2.0 < pct_chg < 3.0 and 5.0 < turnover < 8.0):
            continue

        h2 = h.iloc[-3]
        if h2 <= 0:
            continue
        break_pct = (last["close"] / h2 - 1.0) * 100.0
        if not (last["close"] > h2 and break_pct >= 0.5):
            continue

        tr = pd.concat([
            h - l,
            (h - c.shift(1)).abs(),
            (l - c.shift(1)).abs()
        ], axis=1).max(axis=1)
        atr14_pct = tr.tail(14).mean() / last["close"] * 100.0

        results.append({
            "code": code,
            "name": name_map.get(code, code),
            "close": round(float(last["close"]), 2),
            "pct_chg": round(pct_chg, 2),
            "turnover": round(turnover, 2),
            "atr14_pct": round(float(atr14_pct), 2),
            "break_pct": round(float(break_pct), 2),
            "selected": False
        })

    results.sort(key=lambda x: (-x["turnover"], x["atr14_pct"]))
    if results:
        results[0]["selected"] = True
    return results


def main():
    print(">>> [1/5] 获取上证指数与大盘开关状态...")
    sh_info = get_sh_index_status()
    trade_date = sh_info["trade_date"]
    end_dt = trade_date.replace("-", "")
    start_dt = (datetime.datetime.strptime(trade_date, "%Y-%m-%d") - datetime.timedelta(days=320)).strftime("%Y%m%d")

    print(f">>> 交易日: {trade_date} | 上证: {sh_info['sh_close']} vs MA60: {sh_info['sh_ma60']} (sh_bear={sh_info['sh_bear']})")

    print(">>> [2/5] 获取中证800成分股与全A快照...")
    csi800 = get_csi800_codes()
    spot_df = get_spot_universe()
    name_map = dict(zip(spot_df["代码"], spot_df["名称"]))

    active_codes = set(spot_df[spot_df["成交额"] >= 2e7]["代码"].tolist()) | csi800
    print(f">>> [3/5] 并发拉取 {len(active_codes)} 只活跃股近 200 日前复权K线...")

    all_dfs = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = [pool.submit(fetch_single_kline, code, start_dt, end_dt) for code in active_codes]
        for fut in as_completed(futures):
            code, df = fut.result()
            if df is not None:
                all_dfs[code] = df

    print(f">>> 成功拉取 {len(all_dfs)} 只股票历史日线")

    print(">>> [4/5] 计算全市场广度 Breadth60_MA5 与 ACM Q5 横截面...")
    breadth_ma5 = calc_breadth60_ma5(all_dfs)
    acm_q5 = calc_acm_q5_universe(all_dfs)

    if breadth_ma5 >= 35.0:
        hpb_state, hpb_label = "OPEN", f"允许开新仓 ({breadth_ma5}%)"
    elif breadth_ma5 >= 25.0:
        hpb_state, hpb_label = "HOLD", f"停开新仓/老仓持有 ({breadth_ma5}%)"
    else:
        hpb_state, hpb_label = "CLEAR", f"空仓防御态 ({breadth_ma5}% < 25%)"

    print(">>> [5/5] 执行五策略盘后选股...")
    hpb_signals = screen_hpb_v2(all_dfs, csi800, name_map, breadth_ma5)
    lsr10_signals = screen_lsr10_acm(all_dfs, acm_q5, name_map, sh_info["sh_bear"])
    nlr800_signals = screen_nlr800(all_dfs, csi800, name_map, sh_info["sh_bear"])
    dc_k1_signals = screen_dc_k1(all_dfs, name_map)

    payload = {
        "meta": {
            "trade_date": trade_date,
            "updated_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "data_source": "akshare_daily_github_actions"
        },
        "market": {
            "sh_close": sh_info["sh_close"],
            "sh_ma60": sh_info["sh_ma60"],
            "sh_bear": sh_info["sh_bear"],
            "breadth60_ma5": breadth_ma5,
            "hpb_state": hpb_state,
            "hpb_label": hpb_label
        },
        "strategies": {
            "hpb": {
                "enabled": breadth_ma5 >= 35.0,
                "reason": hpb_label,
                "signals": hpb_signals
            },
            "lsr10": {
                "enabled": sh_info["sh_bear"],
                "reason": "上证 < MA60 开启弱势抄底" if sh_info["sh_bear"] else "上证 >= MA60 毒药区间锁定",
                "signals": lsr10_signals
            },
            "nlr800": {
                "enabled": sh_info["sh_bear"],
                "reason": "上证 < MA60 开启弱势抄底" if sh_info["sh_bear"] else "上证 >= MA60 毒药区间锁定",
                "signals": nlr800_signals
            },
            "dc_k1": {
                "enabled": True,
                "reason": "全天候纯个股闭环 (K=1)",
                "signals": dc_k1_signals
            },
            "v6t5": {
                "enabled": True,
                "reason": "盘中 5分K 纯日内策略 (10:05-14:00 通达信盯盘)",
                "pool_count": 34,
                "tiers": V6T5_TIERS,
                "signals": []
            }
        }
    }

    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    print(f">>> 完成！已写入 {OUTPUT_PATH}")
    print(f"    HPB: {len(hpb_signals)} | LSR10: {len(lsr10_signals)} | NLR800: {len(nlr800_signals)} | DC_K1: {len(dc_k1_signals)}")


if __name__ == "__main__":
    main()
