"""字段中文映射与状态码说明。"""

from __future__ import annotations

from typing import Any, Dict, Mapping, MutableMapping, Optional

# 列表页（webapi/cb/list/?init=1）核心字段
LIST_FIELDS: Dict[str, str] = {
    "bond_id": "转债代码",
    "bond_nm": "转债名称",
    "bond_py": "转债拼音",
    "price": "现价",
    "increase_rt": "涨跌幅",
    "last_5d_rt": "近5日涨幅",
    "last_20d_rt": "近20日涨幅",
    "last_3m_rt": "近3月涨幅",
    "last_6m_rt": "近6月涨幅",
    "last_1y_rt": "近1年涨幅",
    "this_y_rt": "今年涨幅",
    "stock_id": "正股代码",
    "stock_nm": "正股名称",
    "stock_py": "正股拼音",
    "sprice": "正股价",
    "sincrease_rt": "正股涨跌幅",
    "slast_5d_rt": "正股近5日涨幅",
    "slast_20d_rt": "正股近20日涨幅",
    "slast_3m_rt": "正股近3月涨幅",
    "slast_6m_rt": "正股近6月涨幅",
    "slast_1y_rt": "正股近1年涨幅",
    "sthis_y_rt": "正股今年涨幅",
    "pb": "正股PB",
    "pe": "正股PE",
    "roe": "ROE",
    "dividend_rate": "股息率",
    "pe_temperature": "PE温度",
    "pb_temperature": "PB温度",
    "market_value": "正股市值(亿)",
    "total_market_value": "正股总市值(亿)",
    "revenue": "营收(亿)",
    "revenue_growth": "营收增速",
    "profit": "净利润(亿)",
    "profit_growth": "净利润增速",
    "int_debt_rate": "有息负债率",
    "debt_rate": "资产负债率",
    "pledge_rt": "质押比例",
    "convert_price": "转股价",
    "convert_value": "转股价值",
    "convert_begin": "距转股天数",
    "premium_rt": "转股溢价率",
    "bond_premium_rt": "纯债溢价率",
    "dblow": "双低",
    "bond_value": "纯债价值",
    "option_value": "期权价值",
    "theory_value": "理论价值",
    "deviation_degree": "偏离度",
    "volatility_rate": "波动率",
    "put_convert_price": "回售触发价",
    "force_redeem_price": "强赎触发价",
    "force_redeem_price_tip": "强赎触发比提示",
    "real_force_redeem_price": "实际强赎价",
    "convert_amt_ratio": "转债占比(流通)",
    "convert_amt_ratio2": "转债占比(总市值)",
    "fund_rt": "基金持仓占比",
    "maturity_dt": "到期日",
    "year_left": "剩余年限",
    "list_dt": "上市日",
    "curr_iss_amt": "剩余规模(亿)",
    "orig_iss_amt": "发行规模(亿)",
    "float_iss_amt": "流通规模(亿)",
    "float_iss_value": "流通市值(亿)",
    "amt_chg": "规模变动",
    "volume": "成交额(万)",
    "svolume": "正股成交额",
    "turnover_rt": "换手率",
    "sturnover_rt": "正股换手率",
    "ytm_rt": "到期税前收益",
    "ytm_rt_tax": "到期税后收益",
    "put_ytm_rt": "回售税前收益",
    "put_ytm_rt_tax": "回售税后收益",
    "short_estimate_put_dt": "预计回售日",
    "short_recent_put_dt": "最近回售日",
    "left_put_year": "距回售年限",
    "rating_cd": "债券评级",
    "sw_cd": "申万行业代码",
    "sw_nm_r": "申万行业",
    "market_cd": "市场代码",
    "btype": "类型",  # C=可转债 E=可交换债
    "province": "省份",
    "redeem_status": "强赎天计数",
    "redeem_price_total": "到期赎回价",
    "redeem_remain_days": "强赎剩余天数",
    "redeem_orders": "强赎排序",
    "redeem_dt": "强赎日",
    "adjust_condition": "下修天计数",
    "adjust_remain_days": "下修剩余天数",
    "adjust_orders": "下修排序",
    "adjust_status": "下修状态",
    "adjusted": "是否下修过",
    "adj_cnt": "下修次数",
    "adj_scnt": "下修成功次数",
    "unadj_cnt": "不下修次数",
    "convert_price_valid": "转股价是否有效",
    "convert_price_tips": "转股价提示",
    "convert_cd_tip": "转股提示",
    "convert_date": "转股日",
    "pb_flag": "破净标记",
    "putting": "是否回售中",
    "bond_stdevry": "转债波动率",
    "bond_md": "久期",
    "bond_bias20": "转债20日乖离",
    "stock_bias20": "正股20日乖离",
    "total_cash_value": "剩余本息",
    "ref_yield_info": "纯债YTM参考",
    "last_time": "最后更新时间",
    "price_tips": "价格提示",
    "notes": "备注",
    "icons": "图标状态",
    "owned": "是否自选",
    "hold": "是否持仓",
    "blocked": "是否拉黑",
}

REDEEM_ICON_MAP: Dict[str, str] = {
    "R": "已公告强赎",
    "O": "公告要强赎",
    "G": "公告不强赎",
    "B": "已满足强赎条件",
    "C": "已公告不强赎(临期)",
    "": "",
}

BTYPE_MAP: Dict[str, str] = {
    "C": "可转债",
    "E": "可交换债",
}

ANNOUNCEMENT_TP: Dict[str, str] = {
    "Y": "全部重要",
    "K": "重要",
    "R": "强赎相关",
    "N": "普通",
    "P": "自选",
    "M": "持仓",
}


def rename_fields(row: Mapping[str, Any], mapping: Mapping[str, str] = LIST_FIELDS) -> Dict[str, Any]:
    """将英文字段重命名为中文，未映射字段保留原名。"""
    out: Dict[str, Any] = {}
    for key, value in row.items():
        out[mapping.get(key, key)] = value
    return out


def enrich_row(row: MutableMapping[str, Any]) -> Dict[str, Any]:
    """补充可读状态字段，不删除原始字段。"""
    data = dict(row)
    if "btype" in data:
        data["btype_nm"] = BTYPE_MAP.get(str(data.get("btype") or ""), data.get("btype"))
    icon = data.get("redeem_icon")
    if icon is not None:
        data["redeem_icon_nm"] = REDEEM_ICON_MAP.get(str(icon), str(icon))
    icons = data.get("icons")
    if isinstance(icons, dict):
        # icons 里常见 R/O/G/B/Q2/M 等标记
        data["icon_flags"] = list(icons.keys())
    return data


def maybe_chinese(rows, use_chinese: bool = False, mapping: Optional[Mapping[str, str]] = None):
    mapping = mapping or LIST_FIELDS
    result = []
    for row in rows:
        item = enrich_row(dict(row))
        result.append(rename_fields(item, mapping) if use_chinese else item)
    return result
