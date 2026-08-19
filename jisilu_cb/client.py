"""集思录可转债数据客户端。"""

from __future__ import annotations

import re
import time
from html.parser import HTMLParser
from io import StringIO
from typing import Any, Dict, Iterable, List, Optional, Union

import pandas as pd
import requests

from .auth import BASE_URL, JisiluAuth
from .fields import ANNOUNCEMENT_TP, enrich_row, maybe_chinese

JsonDict = Dict[str, Any]
Rows = List[Dict[str, Any]]


class _DetailTableParser(HTMLParser):
    """从详情页表格抽取 label/value 对。"""

    def __init__(self) -> None:
        super().__init__()
        self.in_td = False
        self.in_th = False
        self.buf: List[str] = []
        self.cells: List[str] = []

    def handle_starttag(self, tag, attrs):
        if tag in ("td", "th"):
            self.in_td = tag == "td"
            self.in_th = tag == "th"
            self.buf = []

    def handle_endtag(self, tag):
        if tag in ("td", "th") and (self.in_td or self.in_th):
            text = re.sub(r"\s+", " ", "".join(self.buf)).strip()
            if text:
                self.cells.append(text)
            self.in_td = self.in_th = False

    def handle_data(self, data):
        if self.in_td or self.in_th:
            self.buf.append(data)


class JisiluCBClient:
    """
    集思录可转债数据 API。

    覆盖页面：
    - /web/data/cb/list           实时列表
    - /web/data/cb/redeem         强赎
    - /web/data/cb/adjust         下修
    - /web/data/cb/put            回售
    - /web/data/cb/pre            待发
    - /web/data/cb/announcement   公告
    - /web/data/cb/index          指数
    - /data/convert_bond_detail/  个券详情
    以及退市、持有人、散点、行业、概念、历史快照等扩展接口。
    """

    def __init__(
        self,
        username: Optional[str] = None,
        password: Optional[str] = None,
        auth: Optional[JisiluAuth] = None,
        timeout: int = 45,
    ) -> None:
        self.auth = auth or JisiluAuth(username=username, password=password)
        self.timeout = timeout

    # ------------------------------------------------------------------ utils
    def _session(self) -> requests.Session:
        self.auth.ensure_login()
        return self.auth.session

    def _headers(self, referer: str = f"{BASE_URL}/web/data/cb/list", **extra: str) -> Dict[str, str]:
        headers = {"Referer": referer}
        headers.update(extra)
        return headers

    def _get_json(self, path: str, params: Optional[Dict[str, Any]] = None, **header_extra: str) -> JsonDict:
        url = path if path.startswith("http") else f"{BASE_URL}{path}"
        resp = self._session().get(url, params=params, headers=self._headers(**header_extra), timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def _post_json(
        self,
        path: str,
        data: Optional[Any] = None,
        params: Optional[Dict[str, Any]] = None,
        **header_extra: str,
    ) -> JsonDict:
        url = path if path.startswith("http") else f"{BASE_URL}{path}"
        headers = self._headers(**header_extra)
        headers.setdefault("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")
        resp = self._session().post(url, data=data if data is not None else {}, params=params, headers=headers, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def _unwrap_list(self, payload: JsonDict, key: str = "data") -> Rows:
        if payload.get("code") not in (None, 200) and "rows" not in payload:
            raise RuntimeError(payload.get("msg") or f"接口错误: {payload}")
        data = payload.get(key, payload.get("rows"))
        if data is None:
            return []
        if isinstance(data, dict):
            # announcement 偶发 dict；统一成 list
            if all(str(k).isdigit() for k in data.keys()):
                rows = []
                for idx, item in data.items():
                    row = dict(item)
                    row.setdefault("row_id", int(idx))
                    rows.append(row)
                return rows
            return [data]
        rows: Rows = []
        for item in data:
            if isinstance(item, dict) and "cell" in item and isinstance(item["cell"], dict):
                cell = dict(item["cell"])
                if "id" in item and "bond_id" not in cell:
                    cell.setdefault("bond_id", item["id"])
                rows.append(enrich_row(cell))
            elif isinstance(item, dict):
                rows.append(enrich_row(item))
            else:
                rows.append({"value": item})
        return rows

    def _as_df(self, rows: Rows, use_chinese: bool = False) -> pd.DataFrame:
        return pd.DataFrame(maybe_chinese(rows, use_chinese=use_chinese))

    # ------------------------------------------------------------------ account
    def userinfo(self) -> JsonDict:
        self.auth.ensure_login()
        return self.auth.userinfo

    def common(self) -> JsonDict:
        """行业树与评级列表。"""
        return self._get_json("/webapi/cb/common/")

    def bonds(self) -> Rows:
        """全部转债代码/名称/正股简表。"""
        return self._unwrap_list(self._get_json("/webapi/cb/bonds/"))

    # ------------------------------------------------------------------ list
    def list(
        self,
        *,
        full: bool = True,
        use_chinese: bool = False,
        as_dataframe: bool = False,
        bond_ids: Optional[Iterable[str]] = None,
    ) -> Union[Rows, pd.DataFrame]:
        """
        可转债实时列表（对应 /web/data/cb/list）。

        full=True 时请求头带 init=1，返回完整静态+行情字段（约 120 项）。
        """
        headers = {"init": "1"} if full else {}
        payload = self._get_json("/webapi/cb/list/", **headers)
        rows = self._unwrap_list(payload)
        if bond_ids is not None:
            wanted = {str(x) for x in bond_ids}
            rows = [r for r in rows if str(r.get("bond_id")) in wanted]
        rows = maybe_chinese(rows, use_chinese=use_chinese)
        return self._as_df(rows) if as_dataframe else rows

    def list_legacy(self, *, listed: str = "Y", as_dataframe: bool = False) -> Union[Rows, pd.DataFrame]:
        """旧版 jqGrid 接口 /data/cbnew/cb_list_new/，字段略少但兼容老脚本。"""
        ts = int(time.time() * 1000)
        payload = self._post_json(
            "/data/cbnew/cb_list_new/",
            data={
                "fprice": "",
                "tprice": "",
                "curr_iss_amt": "",
                "volume": "",
                "svolume": "",
                "premium_rt": "",
                "ytm_rt": "",
                "market": "",
                "rating_cd": "",
                "is_search": "N",
                "btype": "",
                "listed": listed,
                "qflag": "N",
                "sw_cd": "",
                "bond_ids": "",
                "rp": "50",
            },
            params={"___jsl": f"LST___t={ts}"},
            **{"Referer": f"{BASE_URL}/data/cbnew/"},
        )
        rows = self._unwrap_list(payload, key="rows")
        return self._as_df(rows) if as_dataframe else rows

    def industry_group(self, *, as_dataframe: bool = False) -> Union[Rows, pd.DataFrame]:
        """行业分组视图（/webapi/cb_chart/industry_group/）。"""
        payload = self._get_json("/webapi/cb_chart/industry_group/")
        rows = self._unwrap_list(payload)
        meta = {"industry": payload.get("industry")}
        if as_dataframe:
            df = self._as_df(rows)
            df.attrs["industry"] = meta["industry"]
            return df
        return rows

    def scatter(self, *, as_dataframe: bool = False) -> Union[Rows, pd.DataFrame, JsonDict]:
        """溢价率-价格散点数据。"""
        payload = self._get_json("/webapi/cb/scatter/")
        rows = self._unwrap_list(payload)
        if as_dataframe:
            df = self._as_df(rows)
            df.attrs["avgPrice"] = payload.get("avgPrice")
            return df
        return {"rows": rows, "avgPrice": payload.get("avgPrice")}

    # ------------------------------------------------------------------ redeem / adjust / put
    def redeem(self, *, as_dataframe: bool = False, use_chinese: bool = False) -> Union[Rows, pd.DataFrame]:
        """强赎列表（/web/data/cb/redeem）。"""
        rows = maybe_chinese(self._unwrap_list(self._get_json("/webapi/cb/redeem/")), use_chinese)
        return self._as_df(rows) if as_dataframe else rows

    def redeem_counting(
        self,
        *,
        min_days: int = 1,
        include_announced: bool = False,
        as_dataframe: bool = False,
    ) -> Union[Rows, pd.DataFrame]:
        """
        正在强赎计数期的转债。

        判定：redeem_status 形如 ``N/M | T`` 且 N >= min_days；
        默认排除已公告强赎/要强赎（redeem_icon 为 R/O）。
        """
        rows = self.redeem()
        result: Rows = []
        for row in rows:
            status = str(row.get("redeem_status") or "")
            m = re.search(r"(\d+)\s*/\s*(\d+)\s*\|\s*(\d+)", status)
            if not m:
                continue
            counted, need, window = map(int, m.groups())
            if counted < min_days:
                continue
            icon = str(row.get("redeem_icon") or "")
            if not include_announced and icon in {"R", "O"}:
                continue
            item = dict(row)
            item["redeem_counted"] = counted
            item["redeem_need"] = need
            item["redeem_window"] = window
            item["redeem_need_left"] = max(need - counted, 0)
            force = item.get("force_redeem_price")
            sprice = item.get("sprice")
            try:
                if force not in (None, "", "-") and sprice not in (None, "", "-"):
                    item["sprice_vs_force_rt"] = round((float(sprice) / float(force) - 1) * 100, 2)
            except (TypeError, ValueError, ZeroDivisionError):
                item["sprice_vs_force_rt"] = None
            result.append(item)
        result.sort(key=lambda x: (-x["redeem_counted"], x["redeem_need_left"], str(x.get("bond_id"))))
        return self._as_df(result) if as_dataframe else result

    def adjust(self, *, as_dataframe: bool = False, use_chinese: bool = False) -> Union[Rows, pd.DataFrame, JsonDict]:
        """下修列表（/web/data/cb/adjust）。"""
        payload = self._get_json("/webapi/cb/adjust/")
        rows = maybe_chinese(self._unwrap_list(payload), use_chinese)
        if as_dataframe:
            df = self._as_df(rows)
            df.attrs["today"] = payload.get("today")
            df.attrs["remind"] = payload.get("remind")
            return df
        return {"rows": rows, "today": payload.get("today"), "remind": payload.get("remind")}

    def adjust_counting(
        self,
        *,
        min_days: int = 1,
        include_satisfied: bool = True,
        exclude_delisted: bool = True,
        as_dataframe: bool = False,
    ) -> Union[Rows, pd.DataFrame]:
        """
        正在下修计数期的转债。

        判定：``adjust_count`` 形如 ``N/M | T`` 且 N >= min_days。
        - include_satisfied=True 时保留 N>=M（已满足下修条件）的标的
        - exclude_delisted=True 时排除名称含「退」的退市券
        """
        payload = self.adjust()
        rows = payload["rows"] if isinstance(payload, dict) else payload
        result: Rows = []
        for row in rows:
            status = str(row.get("adjust_count") or "")
            m = re.search(r"(\d+)\s*/\s*(\d+)\s*\|\s*(\d+)", status)
            if not m:
                continue
            counted, need, window = map(int, m.groups())
            if counted < min_days:
                continue
            satisfied = counted >= need
            if satisfied and not include_satisfied:
                continue
            name = str(row.get("bond_nm") or "")
            if exclude_delisted and ("退" in name or str(row.get("bond_id", "")).startswith("404")):
                continue
            item = dict(row)
            item["adjust_counted"] = counted
            item["adjust_need"] = need
            item["adjust_window"] = window
            item["adjust_need_left"] = max(need - counted, 0)
            item["adjust_phase"] = "已满足下修条件" if satisfied else "下修计数中"
            # 估算下修触发价 = 转股价 × 触发比
            try:
                cp = float(item.get("convert_price"))
                ratio_raw = item.get("adjust_price_ratio")
                ratio = float(str(ratio_raw).replace("%", "")) if ratio_raw not in (None, "") else None
                trigger = round(cp * ratio / 100.0, 3) if ratio is not None else None
                item["adjust_trigger_price"] = trigger
                sprice = item.get("sprice")
                if trigger and sprice not in (None, "", "-"):
                    item["sprice_vs_adjust_rt"] = round((float(sprice) / trigger - 1) * 100, 2)
            except (TypeError, ValueError, ZeroDivisionError):
                item["adjust_trigger_price"] = None
                item["sprice_vs_adjust_rt"] = None
            result.append(item)
        phase_rank = {"下修计数中": 0, "已满足下修条件": 1}
        result.sort(
            key=lambda x: (
                phase_rank.get(str(x.get("adjust_phase")), 9),
                -int(x.get("adjust_counted") or 0),
                int(x.get("adjust_need_left") or 0),
                str(x.get("bond_id")),
            )
        )
        if as_dataframe:
            df = self._as_df(result)
            if isinstance(payload, dict):
                df.attrs["today"] = payload.get("today")
            return df
        return result

    def adjust_logs(self, bond_id: str, adj_type: Optional[str] = None) -> Rows:
        """单券转股价调整/不下修记录（JSON）。"""
        params: Dict[str, Any] = {"bond_id": bond_id}
        if adj_type is not None:
            params["adj_type"] = adj_type
        return self._unwrap_list(self._get_json("/webapi/cb/get_adjustlog/", params=params))

    def adjust_logs_html(self, bond_id: str, *, as_dataframe: bool = True) -> Union[pd.DataFrame, str]:
        """旧版下修 HTML 表 /data/cbnew/adj_logs/。"""
        url = f"{BASE_URL}/data/cbnew/adj_logs/"
        resp = self._session().get(url, params={"bond_id": bond_id}, headers=self._headers(), timeout=self.timeout)
        resp.raise_for_status()
        text = resp.text.strip()
        if not text or "暂无数据" in text or text.startswith("{"):
            return pd.DataFrame() if as_dataframe else text
        if as_dataframe:
            dfs = pd.read_html(StringIO(text))
            if not dfs:
                return pd.DataFrame()
            df = dfs[0]
            df.columns = [re.sub(r"\s+", "", str(c)) for c in df.columns]
            return df
        return text

    def put(self, *, as_dataframe: bool = False, use_chinese: bool = False) -> Union[Rows, pd.DataFrame]:
        """回售列表（/web/data/cb/put）。"""
        rows = maybe_chinese(self._unwrap_list(self._get_json("/webapi/cb/put/")), use_chinese)
        return self._as_df(rows) if as_dataframe else rows

    # ------------------------------------------------------------------ pre / delisted
    def pre(self, history: Union[bool, str] = False, *, as_dataframe: bool = False) -> Union[Rows, pd.DataFrame]:
        """
        待发转债（/web/data/cb/pre）。

        history=True/'Y' 返回历史待发；False/'N' 仅当前流程中。
        """
        hist = "Y" if history in (True, "Y", "y", 1, "1") else "N"
        rows = self._unwrap_list(self._get_json("/webapi/cb/pre/", params={"history": hist}))
        return self._as_df(rows) if as_dataframe else rows

    def delisted(self, *, as_dataframe: bool = False) -> Union[Rows, pd.DataFrame]:
        """已退市/摘牌转债。"""
        rows = self._unwrap_list(self._get_json("/webapi/cb/delisted/"))
        return self._as_df(rows) if as_dataframe else rows

    # ------------------------------------------------------------------ announcement
    def announcements(
        self,
        *,
        code: str = "",
        title: str = "",
        tp: Optional[List[str]] = None,
        important: bool = False,
        type_: Optional[str] = None,
        as_dataframe: bool = False,
    ) -> Union[Rows, pd.DataFrame]:
        """
        转债公告（/web/data/cb/announcement）。

        tp 取值见 fields.ANNOUNCEMENT_TP：Y/K/R/N/P/M。
        """
        tps = tp or ["Y"]
        # 与前端 qs.stringify({tp:['Y']}) => tp[]=Y 对齐
        form_list = [
            ("code", code or ""),
            ("title", title or ""),
            ("important", "1" if important else "0"),
        ]
        for item in tps:
            form_list.append(("tp[]", item))
        if type_ is not None:
            form_list.append(("type", type_))
        payload = self._post_json("/webapi/cb/announcement_list/", data=form_list)
        rows = self._unwrap_list(payload)
        return self._as_df(rows) if as_dataframe else rows

    @staticmethod
    def announcement_tp_help() -> Dict[str, str]:
        return dict(ANNOUNCEMENT_TP)

    # ------------------------------------------------------------------ index
    def index_quote(self) -> JsonDict:
        """集思录等权指数实时报价（/web/data/cb/index）。"""
        payload = self._get_json("/webapi/cb/index_quote/")
        if payload.get("code") != 200:
            raise RuntimeError(payload.get("msg") or payload)
        return payload.get("data") or {}

    def index_history(self, *, as_dataframe: bool = True) -> Union[pd.DataFrame, JsonDict]:
        """等权指数历史序列。"""
        payload = self._get_json("/webapi/cb/index_history/")
        if payload.get("code") != 200:
            raise RuntimeError(payload.get("msg") or payload)
        data = payload.get("data") or {}
        if not as_dataframe:
            return {"data": data, "rules": payload.get("rules")}
        # 列式转行式
        keys = list(data.keys())
        length = len(data.get("price_dt") or [])
        rows = []
        for i in range(length):
            row = {k: (data[k][i] if i < len(data[k]) else None) for k in keys}
            rows.append(row)
        df = pd.DataFrame(rows)
        df.attrs["rules"] = payload.get("rules")
        return df

    def snapshot(self, date: str) -> str:
        """历史某日列表快照图片 URL。"""
        payload = self._get_json("/webapi/cb/get_snapshot/", params={"date": date})
        if payload.get("code") != 200:
            raise RuntimeError(payload.get("msg") or payload)
        return payload.get("data") or ""

    # ------------------------------------------------------------------ holder / concept
    def holders(self, date: Optional[str] = None, *, as_dataframe: bool = False) -> Union[JsonDict, pd.DataFrame]:
        """转债十大持有人。"""
        params = {"date": date} if date else None
        payload = self._get_json("/webapi/cb/holder/", params=params)
        rows = self._unwrap_list(payload)
        if as_dataframe:
            df = self._as_df(rows)
            df.attrs["date"] = payload.get("date")
            df.attrs["dateList"] = payload.get("dateList")
            return df
        return {"rows": rows, "date": payload.get("date"), "dateList": payload.get("dateList")}

    def search_concepts(self, query: str) -> List[str]:
        """概念关键词搜索（至少 2 字）。"""
        payload = self._post_json("/webapi/cb/search_concepts/", data={"query": query})
        if payload.get("code") != 200:
            raise RuntimeError(payload.get("msg") or payload)
        return list(payload.get("data") or [])

    def concept_bonds(self, name: str) -> Rows:
        """某概念下的转债列表。"""
        payload = self._post_json("/webapi/cb/get_concept_bonds/", data={"name": name})
        if payload.get("code") != 200:
            raise RuntimeError(payload.get("msg") or payload)
        return self._unwrap_list(payload)

    def last_concepts(self) -> Rows:
        """近期新增概念。"""
        return self._unwrap_list(self._get_json("/webapi/cb/get_last_concepts/"))

    # ------------------------------------------------------------------ detail
    def detail_hist(self, bond_id: str, *, as_dataframe: bool = False) -> Union[Rows, pd.DataFrame]:
        """个券历史估值/行情序列 /data/cbnew/detail_hist/{bond_id}。"""
        payload = self._get_json(f"/data/cbnew/detail_hist/{bond_id}")
        rows = self._unwrap_list(payload, key="rows")
        return self._as_df(rows) if as_dataframe else rows

    def _bond_name(self, bond_id: str) -> str:
        for item in self.bonds():
            if str(item.get("bond_id")) == str(bond_id):
                return str(item.get("bond_nm") or "")
        return ""

    def price_premium_series(
        self,
        bond_id: str,
        *,
        start: Optional[str] = None,
        end: Optional[str] = None,
    ) -> JsonDict:
        """历史价格 + 转股溢价率序列（供前端自绘）。"""
        from .chart import series_for_chart

        rows = self.detail_hist(bond_id)
        data = series_for_chart(rows, start=start, end=end)
        data["bond_id"] = bond_id
        data["bond_nm"] = self._bond_name(bond_id)
        return data

    def plot_price_premium(
        self,
        bond_id: str,
        *,
        start: Optional[str] = None,
        end: Optional[str] = None,
        output: Optional[str] = None,
        show_convert_value: bool = False,
        return_bytes: bool = False,
        title: Optional[str] = None,
        dpi: int = 140,
    ):
        """
        绘制双轴图：左轴转债价格，右轴转股溢价率。

        - output: 保存路径（如 charts/110092.png）
        - return_bytes=True: 返回 PNG bytes
        - 二者皆空时返回 matplotlib Figure
        """
        from .chart import plot_price_premium

        rows = self.detail_hist(bond_id)
        bond_nm = self._bond_name(bond_id)
        return plot_price_premium(
            rows,
            bond_id=bond_id,
            bond_nm=bond_nm,
            start=start,
            end=end,
            output=output,
            show_convert_value=show_convert_value,
            return_bytes=return_bytes,
            title=title,
            dpi=dpi,
        )

    def detail_quote(self, bond_id: str) -> JsonDict:
        """五档盘口 /data/cbnew/dish/。"""
        payload = self._get_json("/data/cbnew/dish/", params={"bond_id": bond_id})
        if payload.get("code") not in (None, 200) and "bond" not in payload:
            raise RuntimeError(payload.get("msg") or payload)
        return {"bond": payload.get("bond"), "stock": payload.get("stock"), "msg": payload.get("msg")}

    def detail_page(self, bond_id: str) -> JsonDict:
        """
        解析 /data/convert_bond_detail/{bond_id} 详情页基础条款字段。
        返回 basic(键值对)、raw_cells 以及页面标题。
        """
        url = f"{BASE_URL}/data/convert_bond_detail/{bond_id}"
        resp = self._session().get(url, headers=self._headers(referer=url), timeout=self.timeout)
        resp.raise_for_status()
        html = resp.text
        title_m = re.search(r"<title>(.*?)</title>", html)
        title = title_m.group(1).strip() if title_m else ""

        parser = _DetailTableParser()
        parser.feed(html)
        cells = parser.cells

        # 成对抽取常见条款
        labels = {
            "起息日",
            "上市日",
            "到期日",
            "剩余年限",
            "转股起始日",
            "回售起算日",
            "最后交易日",
            "最后转股日",
            "转股价",
            "回售价",
            "到期赎回价",
            "剩余本息",
            "转股代码",
            "质押代码",
            "申购代码",
            "配售代码",
            "发行规模(亿)",
            "限售规模(亿)",
            "剩余规模(亿)",
            "已转股比例",
            "转债总市值占比",
            "正股总市值(亿)",
            "转债流通市值占比",
            "强赎触发价",
            "回售触发价",
            "评级",
            "债券评级",
        }
        basic: Dict[str, Any] = {"bond_id": bond_id}
        for i, cell in enumerate(cells[:-1]):
            if cell in labels:
                basic[cell] = cells[i + 1]

        # 头部摘要
        for pat, key in [
            (r"价格\s*([0-9.]+)", "价格"),
            (r"转股价值\s*([0-9.]+)", "转股价值"),
            (r"溢价率\s*([-0-9.]+%?)", "溢价率"),
            (r"到期税前收益\s*([-0-9.]+%?)", "到期税前收益"),
            (r"到期税后收益\s*([-0-9.]+%?)", "到期税后收益"),
            (r"涨幅\s*([-0-9.]+%?)", "涨幅"),
            (r"换手率\s*([-0-9.]+%?)", "换手率"),
            (r"成交\(万\)\s*([0-9.]+)", "成交额(万)"),
        ]:
            m = re.search(pat, re.sub(r"<[^>]+>", " ", html))
            if m:
                basic[key] = m.group(1)

        name_m = re.search(r"([^\s<>]+转债|[^\s<>]+EB)\s+" + re.escape(bond_id), re.sub(r"<[^>]+>", " ", html))
        if name_m:
            basic["bond_nm"] = name_m.group(1)

        stock_m = re.search(r"正股\s*([^\s]{2,10})\s*(\d{6})", re.sub(r"<[^>]+>", " ", html))
        if stock_m:
            basic["stock_nm"] = stock_m.group(1)
            basic["stock_id"] = stock_m.group(2)

        return {"bond_id": bond_id, "title": title, "basic": basic, "cells": cells, "url": url}

    def detail(self, bond_id: str, *, with_hist: bool = False, with_quote: bool = True) -> JsonDict:
        """聚合个券详情：条款 + 盘口 +（可选）历史。"""
        result: JsonDict = {"bond_id": bond_id, "page": self.detail_page(bond_id)}
        # 列表中的完整行
        rows = self.list(full=True, bond_ids=[bond_id])
        result["list_row"] = rows[0] if rows else None
        result["adjust_logs"] = self.adjust_logs(bond_id)
        if with_quote:
            try:
                result["quote"] = self.detail_quote(bond_id)
            except Exception as exc:  # noqa: BLE001
                result["quote_error"] = str(exc)
        if with_hist:
            result["hist"] = self.detail_hist(bond_id)
        return result

    # ------------------------------------------------------------------ compare
    def compare(self, bond_ids: Iterable[str]) -> Rows:
        """对比页基础信息。"""
        ids = ",".join(str(x) for x in bond_ids)
        payload = self._post_json("/webapi/cb/compare/", data={"bond_ids": ids})
        return self._unwrap_list(payload)

    def compare_data(self, bond_ids: Iterable[str]) -> Rows:
        """对比页历史序列。"""
        ids = ",".join(str(x) for x in bond_ids)
        payload = self._post_json("/webapi/cb/compare_data/", data={"bond_ids": ids})
        return self._unwrap_list(payload)

    # ------------------------------------------------------------------ bulk export
    def fetch_all(self, *, include_hist_pre: bool = False) -> Dict[str, Any]:
        """一次性拉取主要板块数据，便于落库/缓存。"""
        data = {
            "user": self.userinfo(),
            "list": self.list(full=True),
            "redeem": self.redeem(),
            "adjust": self.adjust(),
            "put": self.put(),
            "pre": self.pre(history=False),
            "announcements": self.announcements(),
            "index_quote": self.index_quote(),
            "delisted": self.delisted(),
            "bonds": self.bonds(),
            "common": self.common(),
            "last_concepts": self.last_concepts(),
        }
        if include_hist_pre:
            data["pre_history"] = self.pre(history=True)
        # adjust 返回 dict
        if isinstance(data["adjust"], dict):
            pass
        return data
