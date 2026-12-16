#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股 52周新低监测看板 —— 数据抓取与构建脚本
================================================
覆盖范围: 沪深A股全市场(深主板/创业板/沪主板/科创板,约5500+只;不含北交所)
数据源:
  1) 东方财富 push2delay  — 全市场快照(名称/行业/总市值/流通市值/PE/PB)
  2) 腾讯日K接口          — 每只股票最近250个交易日K线 → 52周最高/最低价
输出:
  data/a_share_52w_lows.json  原始数据(JSON)
  index.html                  内嵌数据的独立看板(可双击直接打开)
用法:
  python3 fetch_data.py
依赖: 仅 Python 标准库
"""

import json
import os
import random
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
JSON_PATH = os.path.join(DATA_DIR, "a_share_52w_lows.json")
HTML_PATH = os.path.join(BASE_DIR, "index.html")
TEMPLATE_PATH = os.path.join(BASE_DIR, "template.html")

KLINE_DAYS = 760          # 约3年交易日数(3年≈750个交易日,多取10日缓冲)
WEEK52_DAYS = 250         # 52周窗口(从K线尾部切片)
CONCURRENCY = 12          # 并发抓取线程数(降并发防触发接口风控)
RETRY = 2                 # 双源均失败后的整体重试轮数

UA_MOBILE = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36",
}
UA_EM = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36",
    "Referer": "https://quote.eastmoney.com/",
}

# 东财市场代码(沪深A股: 深主板+创业板+沪主板+科创板)
EM_FS = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
EM_FIELDS = "f2,f3,f9,f12,f14,f20,f21,f23,f100"


def get_json(url, headers=None, timeout=15):
    req = urllib.request.Request(url, headers=headers or UA_MOBILE)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    return json.loads(raw)


def fetch_snapshot():
    """东方财富全市场快照 → {code: {...}}"""
    stocks = {}
    pn = 1
    pz = 100              # 接口每页实际最多返回约100条
    total = None
    empty_streak = 0
    while True:
        url = (
            "https://push2delay.eastmoney.com/api/qt/clist/get?"
            + urllib.parse.urlencode(
                {
                    "pn": pn, "pz": pz, "po": 1, "np": 1,
                    "fltt": 2, "invt": 2, "fid": "f12",
                    "fs": EM_FS, "fields": EM_FIELDS,
                }
            )
        )
        data = get_json(url, UA_EM)
        d = (data or {}).get("data") or {}
        diff = d.get("diff") or []
        if not diff:
            empty_streak += 1
            if empty_streak >= 3:
                break
            time.sleep(1.0)
            continue
        empty_streak = 0
        for it in diff:
            code = str(it.get("f12", ""))
            if not code:
                continue
            stocks[code] = {
                "code": code,
                "name": it.get("f14") or "",
                "price_snap": it.get("f2"),      # 东财延迟价(仅备用)
                "chg_snap": it.get("f3"),        # 东财延迟涨跌幅(仅备用)
                "pe": it.get("f9"),
                "mktcap": it.get("f20"),          # 总市值(元)
                "float_cap": it.get("f21"),       # 流通市值(元)
                "pb": it.get("f23"),
                "industry": it.get("f100") or "",
            }
        total = d.get("total") or total
        if total and len(stocks) >= total:
            break
        pn += 1
        if pn > 200:      # 防御性上限
            break
    return stocks


TX_BOARD_URL = "https://proxy.finance.qq.com/cgi/cgi-bin/rank/hs/getBoardRankList"
TX_PAGE = 200            # 该接口单页上限 200


def _to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _load_prev_industry():
    """从上一版 JSON 提取 code -> 行业 映射(腾讯列表接口无行业字段,需回填)"""
    try:
        with open(JSON_PATH, encoding="utf-8") as f:
            prev = json.load(f)
    except Exception:  # noqa: BLE001
        return {}
    return {
        s.get("code"): s.get("industry")
        for s in (prev.get("stocks") or [])
        if s.get("code") and s.get("industry")
    }


def load_sw_l1_map():
    """读取申万官方分类生成的本地映射，避免每日数百次板块请求。"""
    map_path = os.path.join(DATA_DIR, "sw_l1_map.json")
    try:
        with open(map_path, encoding="utf-8") as f:
            payload = json.load(f)
        mapping = payload.get("mapping") or {}
        if len(mapping) < 5000:
            raise RuntimeError(f"申万一级行业映射数量异常: {len(mapping)}")
        return mapping, payload.get("updated_date", "")
    except Exception as exc:  # noqa: BLE001
        print(f"      申万一级行业映射读取失败: {exc}", flush=True)
        return {}, ""


def fetch_snapshot_tencent(prev_industry=None):
    """腾讯沪深A股列表 → {code: {...}}  (东财快照不可用时的备用源)
    字段映射: zsz/ltsz 单位为亿元 → 转元; pe_ttm=市盈率TTM; pn=市净率
    注意: 该源无行业字段,industry 由上一版 JSON 回填(行业极少变动)
    """
    prev_industry = prev_industry or {}
    stocks = {}
    offset = 0
    total = None
    while True:
        url = TX_BOARD_URL + "?" + urllib.parse.urlencode(
            {
                "_appver": "11.17.0",
                "board_code": "aStock",
                "sort_type": "price",
                "direct": "down",
                "offset": offset,
                "count": TX_PAGE,
            }
        )
        data = get_json(url, {"Referer": "https://gu.qq.com/"})
        d = (data or {}).get("data") or {}
        rl = d.get("rank_list") or []
        if not rl:
            break
        total = d.get("total") or total
        for it in rl:
            symbol = str(it.get("code") or "")
            if len(symbol) < 8:
                continue
            prefix, code = symbol[:2], symbol[2:]
            # 仅沪深A股: sh6xx(沪主板/科创)、sz0xx(深主板)、sz3xx(创业板);剔除B股与北交所
            if not (
                (prefix == "sh" and code.startswith("6"))
                or (prefix == "sz" and code.startswith(("0", "3")))
            ):
                continue
            zsz = _to_float(it.get("zsz"))
            ltsz = _to_float(it.get("ltsz"))
            stocks[code] = {
                "code": code,
                "name": it.get("name") or "",
                "price_snap": _to_float(it.get("zxj")),
                "chg_snap": _to_float(it.get("zdf")),
                "pe": _to_float(it.get("pe_ttm")),
                "mktcap": zsz * 1e8 if zsz is not None else None,
                "float_cap": ltsz * 1e8 if ltsz is not None else None,
                "pb": _to_float(it.get("pn")),
                "industry": prev_industry.get(code) or "",
            }
        offset += len(rl)
        if total and offset >= total:
            break
        if offset > 20000:   # 防御性上限
            break
        time.sleep(0.15)
    return stocks


def to_symbol(code):
    """6位代码 → 腾讯symbol(sh/sz前缀)"""
    if code.startswith(("6", "9")):
        return "sh" + code
    return "sz" + code


def fetch_kline(symbol):
    """双源获取近760交易日K线 → 52周与3年两套高低点
    主源: 腾讯 web.ifzq.gtimg.cn; 备源: 新浪日K(不复权)
    bars 为按日期升序的 (date, close, high, low); 52周取尾部 WEEK52_DAYS 根, 3年取全部。
    """
    code = symbol[2:]
    time.sleep(random.uniform(0.05, 0.15))  # 请求抖动,降低风控触发概率
    last_err = None
    for attempt in range(RETRY + 1):
        for source, fn in (("tencent", lambda: _kline_tencent(symbol)),
                           ("sina", lambda: _kline_sina(code))):
            try:
                bars = fn()
                if not bars or len(bars) < 2:
                    raise RuntimeError(f"{source}: bars<2")
                closes = [b[1] for b in bars]
                bars52 = bars[-WEEK52_DAYS:]
                return {
                    "last_date": bars[-1][0],
                    "price": closes[-1],
                    "prev_close": closes[-2],
                    "low52": min(b[3] for b in bars52),
                    "high52": max(b[2] for b in bars52),
                    "low3y": min(b[3] for b in bars),
                    "high3y": max(b[2] for b in bars),
                    "bars_n": len(bars),
                }
            except Exception as e:  # noqa: BLE001
                last_err = e
                continue
        time.sleep(0.8 * (attempt + 1) + random.uniform(0, 0.3))
    raise RuntimeError(f"kline failed for {symbol}: {last_err}")


def _kline_tencent(symbol):
    url = (
        "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?"
        + urllib.parse.urlencode({"param": f"{symbol},day,,,{KLINE_DAYS},qfq"})
    )
    headers = {**UA_MOBILE, "Referer": "https://gu.qq.com/"}
    data = get_json(url, headers)
    d = ((data or {}).get("data") or {}).get(symbol) or {}
    bars = d.get("qfqday") or d.get("day") or []
    out = []
    for b in bars:
        if len(b) >= 5 and b[2] and b[3] and b[4]:
            out.append((str(b[0]), float(b[2]), float(b[3]), float(b[4])))
    return out


def _kline_sina(code):
    """新浪日K(不复权,JSONP) → [(date, close, high, low), ...]"""
    symbol = to_symbol(code)
    url = (
        "https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_=/CN_MarketDataService.getKLineData?"
        + urllib.parse.urlencode(
            {"symbol": symbol, "scale": 240, "ma": "no", "datalen": KLINE_DAYS}
        )
    )
    req = urllib.request.Request(url, headers=UA_MOBILE)
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    m = re.search(r"\((\[.*\])\)", raw, re.S)
    if not m:
        raise RuntimeError("sina: unexpected payload")
    arr = json.loads(m.group(1))
    out = []
    for it in arr:
        if it.get("day") and it.get("close") and it.get("high") and it.get("low"):
            out.append(
                (str(it["day"]), float(it["close"]), float(it["high"]), float(it["low"]))
            )
    return out


def build_record(code, snap, kl, reference_date=None):
    name = snap.get("name", "")
    price = kl["price"]
    prev_close = kl["prev_close"]
    low52 = kl["low52"]
    high52 = kl["high52"]
    low3y = kl["low3y"]
    high3y = kl["high3y"]
    chg_pct = round((price - prev_close) / prev_close * 100, 2) if prev_close else None
    pct_from_low = round((price - low52) / low52 * 100, 2) if low52 else None
    range_pos = (
        round((price - low52) / (high52 - low52), 4)
        if high52 and low52 and high52 > low52
        else None
    )
    pct_from_low3y = round((price - low3y) / low3y * 100, 2) if low3y else None
    range_pos3y = (
        round((price - low3y) / (high3y - low3y), 4)
        if high3y and low3y and high3y > low3y
        else None
    )
    # 以全市场最新K线日期为基准：盘中/节假日日K尚未更新时，不能把所有股票判为停牌。
    trading = kl["last_date"] >= (reference_date or kl["last_date"])
    new_low_today = trading and price <= low52 * 1.0001
    new_low_3y_today = trading and price <= low3y * 1.0001
    return {
        "code": code,
        "symbol": to_symbol(code),
        "name": name,
        "price": round(price, 2),
        "chg_pct": chg_pct,
        "low52": round(low52, 2),
        "high52": round(high52, 2),
        "pct_from_low": pct_from_low,
        "range_pos": range_pos,
        "low3y": round(low3y, 2),
        "high3y": round(high3y, 2),
        "pct_from_low3y": pct_from_low3y,
        "range_pos3y": range_pos3y,
        "mktcap": snap.get("mktcap"),
        "industry": snap.get("industry"),
        "pe": snap.get("pe"),
        "pb": snap.get("pb"),
        "last_date": kl["last_date"],
        "trading": trading,
        "new_low_today": new_low_today,
        "new_low_3y_today": new_low_3y_today,
        "bars_n": kl.get("bars_n"),
        "is_st": "ST" in name.upper(),
        "is_delist": "退" in name or name.endswith("退"),
        "kline_ok": True,
    }


_today_cache = None


def _today_str():
    global _today_cache
    if _today_cache is None:
        import datetime

        _today_cache = datetime.datetime.now().strftime("%Y-%m-%d")
    return _today_cache


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    print("[1/5] 拉取全市场快照 ...", flush=True)
    t0 = time.time()
    snap_src = "eastmoney"
    snapshots = {}
    try:
        snapshots = fetch_snapshot()
        if len(snapshots) < 1000:
            raise RuntimeError(f"eastmoney 返回数量异常: {len(snapshots)}")
    except Exception as e:  # noqa: BLE001
        print(f"      东财快照不可用({type(e).__name__}: {e}), 切换腾讯列表源 ...", flush=True)
        snap_src = "tencent"
        snapshots = fetch_snapshot_tencent(_load_prev_industry())
    total_snap = len(snapshots)
    if total_snap < 1000:
        raise RuntimeError(f"快照数量异常: {total_snap}(源={snap_src})")
    print(f"      快照 {total_snap} 只(源={snap_src}), 耗时 {time.time()-t0:.1f}s", flush=True)

    print("[2/5] 加载申万一级行业映射 ...", flush=True)
    sw_l1_map, sw_map_date = load_sw_l1_map()
    covered_sw = sum(1 for code in snapshots if code in sw_l1_map)
    print(f"      一级行业覆盖 {covered_sw}/{total_snap} 只, 映射日期 {sw_map_date or '未知'}", flush=True)

    print("[3/5] 并发抓取腾讯日K(760日 ≈ 3年) ...", flush=True)
    t1 = time.time()
    records = []
    kline_by_code = {}
    kline_failed = []
    with ThreadPoolExecutor(max_workers=CONCURRENCY) as ex:
        future_map = {
            ex.submit(fetch_kline, to_symbol(code)): code
            for code in snapshots
        }
        done = 0
        for fut in as_completed(future_map):
            code = future_map[fut]
            done += 1
            if done % 500 == 0:
                print(f"      进度 {done}/{total_snap} ...", flush=True)
            try:
                kl = fut.result()
            except Exception:
                kline_failed.append(code)
                continue
            if kl is None:
                kline_failed.append(code)
                continue
            kline_by_code[code] = kl
    reference_date = max((kl["last_date"] for kl in kline_by_code.values()), default="")
    for code, kl in kline_by_code.items():
        rec = build_record(code, snapshots[code], kl, reference_date)
        rec["sw_l1"] = sw_l1_map.get(code) or "未分类"
        records.append(rec)
    print(f"      交易状态基准日: {reference_date}, 非交易/停牌: {sum(not r['trading'] for r in records)}只", flush=True)
    elapsed = time.time() - t1
    print(f"      K线完成 {len(records)} 只, 失败 {len(kline_failed)} 只, 耗时 {elapsed:.1f}s", flush=True)

    print("[4/5] 计算52周 / 3年低点指标 ...", flush=True)
    # 排序:距低点幅度升序,创新低优先
    records.sort(
        key=lambda r: (
            0 if r["new_low_today"] else 1,
            r["pct_from_low"] if r["pct_from_low"] is not None else 9e9,
        )
    )

    new_lows = sum(1 for r in records if r["new_low_today"])
    near5 = sum(1 for r in records if r["pct_from_low"] is not None and r["pct_from_low"] <= 5)
    near10 = sum(1 for r in records if r["pct_from_low"] is not None and r["pct_from_low"] <= 10)
    below0 = sum(1 for r in records if r["pct_from_low"] is not None and r["pct_from_low"] <= 0)
    # 3年口径统计
    new_lows_3y = sum(1 for r in records if r["new_low_3y_today"])
    near5_3y = sum(1 for r in records if r["pct_from_low3y"] is not None and r["pct_from_low3y"] <= 5)

    payload = {
        "meta": {
            "title": "A股 52周 / 3年新低监测看板",
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "trade_date": reference_date,
            "coverage": f"沪深A股 {total_snap} 只",
            "kline_ok": len(records),
            "kline_failed": len(kline_failed),
            "kline_days": KLINE_DAYS,
            "week52_days": WEEK52_DAYS,
            "snapshot_source": snap_src,
            "sw_l1_covered": covered_sw,
            "sw_l1_map_date": sw_map_date,
        },
        "stats": {
            "total": total_snap,
            "new_lows": new_lows,
            "near5": near5,
            "near10": near10,
            "below0": below0,
            "new_lows_3y": new_lows_3y,
            "near5_3y": near5_3y,
        },
        "stocks": records,
    }

    with open(JSON_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
    print(f"      已写入 {JSON_PATH} ({len(records)} 条)", flush=True)

    print("[5/5] 构建 index.html ...", flush=True)
    build_html(payload)
    print("      完成 ✓", flush=True)


def build_html(payload):
    with open(TEMPLATE_PATH, encoding="utf-8") as f:
        template = f.read()
    data_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    data_json = data_json.replace("</", "<\\/")  # 防 </script> 提前闭合
    html = template.replace("__DATA_PLACEHOLDER__", data_json)
    with open(HTML_PATH, "w", encoding="utf-8") as f:
        f.write(html)


if __name__ == "__main__":
    main()
