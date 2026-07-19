#!/usr/bin/env python3
"""命令行工具：拉取集思录可转债数据。"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any

from .client import JisiluCBClient


def _print(data: Any, fmt: str = "json") -> None:
    if fmt == "json":
        print(json.dumps(data, ensure_ascii=False, indent=2, default=str))
    elif fmt == "csv":
        import pandas as pd

        if isinstance(data, list):
            pd.DataFrame(data).to_csv(sys.stdout, index=False)
        elif isinstance(data, dict) and "rows" in data:
            pd.DataFrame(data["rows"]).to_csv(sys.stdout, index=False)
        else:
            print(json.dumps(data, ensure_ascii=False, default=str))
    else:
        print(data)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="集思录可转债数据 CLI")
    p.add_argument("--username", default=os.getenv("JISILU_USERNAME"))
    p.add_argument("--password", default=os.getenv("JISILU_PASSWORD"))
    p.add_argument("--format", choices=["json", "csv"], default="json")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("user", help="当前登录用户")
    sub.add_parser("list", help="转债列表").add_argument("--chinese", action="store_true")
    sub.add_parser("redeem", help="强赎")
    redeem_c = sub.add_parser("redeem-counting", help="正在强赎计数期的转债")
    redeem_c.add_argument("--min-days", type=int, default=1, help="已计天数下限，默认1")
    redeem_c.add_argument("--include-announced", action="store_true", help="包含已公告强赎")
    sub.add_parser("adjust", help="下修")
    adjust_c = sub.add_parser("adjust-counting", help="正在下修计数期的转债")
    adjust_c.add_argument("--min-days", type=int, default=1, help="已计天数下限，默认1")
    adjust_c.add_argument("--counting-only", action="store_true", help="仅保留未满足条件者（排除已满足）")
    sub.add_parser("put", help="回售")
    pre = sub.add_parser("pre", help="待发")
    pre.add_argument("--history", action="store_true")
    sub.add_parser("delisted", help="退市")
    ann = sub.add_parser("announcements", help="公告")
    ann.add_argument("--code", default="")
    ann.add_argument("--title", default="")
    sub.add_parser("index-quote", help="指数实时")
    idx = sub.add_parser("index-history", help="指数历史")
    idx.add_argument("--limit", type=int, default=10)
    detail = sub.add_parser("detail", help="个券详情")
    detail.add_argument("bond_id")
    detail.add_argument("--hist", action="store_true")
    chart = sub.add_parser("chart", help="价格/溢价率双轴图")
    chart.add_argument("bond_id")
    chart.add_argument("-o", "--output", default="", help="输出 PNG 路径，默认 charts/{bond_id}.png")
    chart.add_argument("--start", default="", help="起始日期 YYYY-MM-DD")
    chart.add_argument("--end", default="", help="结束日期 YYYY-MM-DD")
    chart.add_argument("--convert-value", action="store_true", help="同时画转股价值（左轴虚线）")
    chart.add_argument("--series", action="store_true", help="只输出 JSON 序列，不绘图")
    concept = sub.add_parser("concept", help="概念转债")
    concept.add_argument("name")
    sub.add_parser("concepts-search", help="概念搜索").add_argument("query")
    export = sub.add_parser("export", help="导出主要板块到目录")
    export.add_argument("-o", "--outdir", default="data_export")
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if not args.username or not args.password:
        print("请通过 --username/--password 或环境变量 JISILU_USERNAME/JISILU_PASSWORD 提供账号", file=sys.stderr)
        return 2

    client = JisiluCBClient(username=args.username, password=args.password)
    cmd = args.cmd

    if cmd == "user":
        _print(client.userinfo(), args.format)
    elif cmd == "list":
        _print(client.list(use_chinese=args.chinese), args.format)
    elif cmd == "redeem":
        _print(client.redeem(), args.format)
    elif cmd == "redeem-counting":
        _print(
            client.redeem_counting(
                min_days=args.min_days,
                include_announced=args.include_announced,
            ),
            args.format,
        )
    elif cmd == "adjust":
        data = client.adjust()
        _print(data["rows"] if isinstance(data, dict) else data, args.format)
    elif cmd == "adjust-counting":
        _print(
            client.adjust_counting(
                min_days=args.min_days,
                include_satisfied=not args.counting_only,
            ),
            args.format,
        )
    elif cmd == "put":
        _print(client.put(), args.format)
    elif cmd == "pre":
        _print(client.pre(history=args.history), args.format)
    elif cmd == "delisted":
        _print(client.delisted(), args.format)
    elif cmd == "announcements":
        _print(client.announcements(code=args.code, title=args.title), args.format)
    elif cmd == "index-quote":
        _print(client.index_quote(), args.format)
    elif cmd == "index-history":
        df = client.index_history(as_dataframe=True)
        _print(df.tail(args.limit).to_dict(orient="records"), args.format)
    elif cmd == "detail":
        _print(client.detail(args.bond_id, with_hist=args.hist), args.format)
    elif cmd == "chart":
        if args.series:
            _print(
                client.price_premium_series(
                    args.bond_id,
                    start=args.start or None,
                    end=args.end or None,
                ),
                args.format,
            )
        else:
            out = args.output or f"charts/{args.bond_id}.png"
            path = client.plot_price_premium(
                args.bond_id,
                start=args.start or None,
                end=args.end or None,
                output=out,
                show_convert_value=args.convert_value,
            )
            print(str(path))
    elif cmd == "concept":
        _print(client.concept_bonds(args.name), args.format)
    elif cmd == "concepts-search":
        _print(client.search_concepts(args.query), args.format)
    elif cmd == "export":
        import os
        from pathlib import Path

        out = Path(args.outdir)
        out.mkdir(parents=True, exist_ok=True)
        bundle = client.fetch_all()
        for key, value in bundle.items():
            path = out / f"{key}.json"
            path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
            print(f"wrote {path}")
    else:
        print(f"unknown cmd {cmd}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
