"""可转债历史价格 / 转股溢价率双轴图。"""

from __future__ import annotations

import io
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple, Union

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib import font_manager

JsonDict = Dict[str, Any]
PathLike = Union[str, Path]

# 候选中文字体（按优先级）
_CN_FONT_CANDIDATES = [
    "WenQuanYi Micro Hei",
    "WenQuanYi Zen Hei",
    "Noto Sans CJK SC",
    "Source Han Sans SC",
    "Droid Sans Fallback",
    "SimHei",
    "Microsoft YaHei",
    "PingFang SC",
]


def _setup_chinese_font() -> Optional[str]:
    available = {f.name for f in font_manager.fontManager.ttflist}
    for name in _CN_FONT_CANDIDATES:
        if name in available:
            plt.rcParams["font.sans-serif"] = [name, "DejaVu Sans"]
            plt.rcParams["axes.unicode_minus"] = False
            return name
    # 直接按路径注册常见 Linux 字体
    for path in (
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
        "/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf",
    ):
        if Path(path).exists():
            font_manager.fontManager.addfont(path)
            prop = font_manager.FontProperties(fname=path)
            family = prop.get_name()
            plt.rcParams["font.sans-serif"] = [family, "DejaVu Sans"]
            plt.rcParams["axes.unicode_minus"] = False
            return family
    plt.rcParams["axes.unicode_minus"] = False
    return None


_FONT_NAME = _setup_chinese_font()


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip().replace(",", "")
    if not text or text in {"-", "--", "None", "null"}:
        return None
    if text.endswith("%"):
        text = text[:-1]
    try:
        return float(text)
    except ValueError:
        return None


def hist_to_frame(
    rows: Sequence[Dict[str, Any]],
    *,
    start: Optional[str] = None,
    end: Optional[str] = None,
) -> pd.DataFrame:
    """
    将 detail_hist 原始行转为按日期升序的 DataFrame。

    列：date, price, premium_rt, convert_value, ytm_rt, sprice, volume, ...
    premium_rt / ytm_rt 去掉百分号后转为数值。
    """
    if not rows:
        return pd.DataFrame(columns=["date", "price", "premium_rt", "convert_value"])

    records: List[Dict[str, Any]] = []
    for row in rows:
        date = row.get("last_chg_dt") or row.get("date") or row.get("price_dt")
        if not date:
            continue
        records.append(
            {
                "date": pd.to_datetime(date, errors="coerce"),
                "price": _to_float(row.get("price")),
                "premium_rt": _to_float(row.get("premium_rt")),
                "convert_value": _to_float(row.get("convert_value")),
                "ytm_rt": _to_float(row.get("ytm_rt")),
                "sprice": _to_float(row.get("sprice")),
                "volume": _to_float(row.get("volume")),
                "curr_iss_amt": _to_float(row.get("curr_iss_amt")),
                "bond_id": row.get("bond_id"),
            }
        )
    df = pd.DataFrame(records).dropna(subset=["date"]).sort_values("date")
    if start:
        df = df[df["date"] >= pd.to_datetime(start)]
    if end:
        df = df[df["date"] <= pd.to_datetime(end)]
    return df.reset_index(drop=True)


def series_for_chart(
    rows: Sequence[Dict[str, Any]],
    *,
    start: Optional[str] = None,
    end: Optional[str] = None,
) -> JsonDict:
    """返回便于前端（ECharts 等）制图的 JSON 序列。"""
    df = hist_to_frame(rows, start=start, end=end)
    return {
        "dates": [d.strftime("%Y-%m-%d") for d in df["date"]],
        "price": [None if pd.isna(x) else float(x) for x in df["price"]],
        "premium_rt": [None if pd.isna(x) else float(x) for x in df["premium_rt"]],
        "convert_value": [None if pd.isna(x) else float(x) for x in df["convert_value"]],
        "count": int(len(df)),
    }


def plot_price_premium(
    rows: Sequence[Dict[str, Any]],
    *,
    bond_id: str = "",
    bond_nm: str = "",
    start: Optional[str] = None,
    end: Optional[str] = None,
    title: Optional[str] = None,
    figsize: Tuple[float, float] = (12, 5.5),
    dpi: int = 140,
    show_convert_value: bool = False,
    output: Optional[PathLike] = None,
    return_bytes: bool = False,
) -> Union[Path, bytes, plt.Figure]:
    """
    绘制「转债价格（左轴）+ 转股溢价率（右轴）」双轴图。

    Parameters
    ----------
    rows : detail_hist 原始数据
    output : 若给定路径则保存图片并返回 Path
    return_bytes : True 时返回 PNG bytes（便于 HTTP 直接响应）
    show_convert_value : 是否额外绘制转股价值（虚线，左轴）
    """
    df = hist_to_frame(rows, start=start, end=end)
    if df.empty:
        raise ValueError(f"无可用历史数据: bond_id={bond_id or '?'}")

    name_part = bond_nm or ""
    id_part = bond_id or (str(df["bond_id"].iloc[0]) if "bond_id" in df and len(df) else "")
    if title is None:
        title = f"{name_part} {id_part}".strip() + " 价格 / 转股溢价率"
        title = title.strip()

    fig, ax_left = plt.subplots(figsize=figsize, dpi=dpi)
    ax_right = ax_left.twinx()

    color_price = "#1f4e79"
    color_premium = "#c45c26"
    color_cv = "#6b7280"

    (line_price,) = ax_left.plot(
        df["date"],
        df["price"],
        color=color_price,
        linewidth=1.8,
        label="转债价格",
        zorder=3,
    )
    (line_premium,) = ax_right.plot(
        df["date"],
        df["premium_rt"],
        color=color_premium,
        linewidth=1.5,
        alpha=0.95,
        label="转股溢价率(%)",
        zorder=2,
    )

    lines = [line_price, line_premium]
    if show_convert_value and df["convert_value"].notna().any():
        (line_cv,) = ax_left.plot(
            df["date"],
            df["convert_value"],
            color=color_cv,
            linewidth=1.2,
            linestyle="--",
            alpha=0.85,
            label="转股价值",
            zorder=1,
        )
        lines.append(line_cv)

    ax_left.set_ylabel("价格（元）", color=color_price, fontsize=11)
    ax_right.set_ylabel("转股溢价率（%）", color=color_premium, fontsize=11)
    ax_left.tick_params(axis="y", labelcolor=color_price)
    ax_right.tick_params(axis="y", labelcolor=color_premium)
    ax_left.set_xlabel("日期")
    ax_left.set_title(title, fontsize=13, pad=12)
    ax_left.grid(True, axis="y", linestyle=":", alpha=0.45)
    ax_left.grid(True, axis="x", linestyle=":", alpha=0.25)

    # 溢价率=0 参考线
    ax_right.axhline(0, color=color_premium, linewidth=0.8, alpha=0.35, linestyle="--")

    ax_left.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    ax_left.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=5, maxticks=10))
    fig.autofmt_xdate(rotation=30, ha="right")

    ax_left.legend(lines, [ln.get_label() for ln in lines], loc="upper left", framealpha=0.9)

    # 右下角标注区间
    start_s = df["date"].iloc[0].strftime("%Y-%m-%d")
    end_s = df["date"].iloc[-1].strftime("%Y-%m-%d")
    ax_left.text(
        0.99,
        0.02,
        f"{start_s} ~ {end_s}  n={len(df)}",
        transform=ax_left.transAxes,
        ha="right",
        va="bottom",
        fontsize=8,
        color="#666666",
    )

    fig.tight_layout()

    if output is not None:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(path, bbox_inches="tight", facecolor="white")
        plt.close(fig)
        return path

    if return_bytes:
        buf = io.BytesIO()
        fig.savefig(buf, format="png", bbox_inches="tight", facecolor="white")
        plt.close(fig)
        return buf.getvalue()

    return fig
