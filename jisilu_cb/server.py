"""FastAPI 服务：将集思录可转债数据封装为本地 REST API。"""

from __future__ import annotations

import os
from functools import lru_cache
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from pydantic import ConfigDict
from pydantic_settings import BaseSettings

from .client import JisiluCBClient


class Settings(BaseSettings):
    model_config = ConfigDict(env_file=".env", env_file_encoding="utf-8")

    jisilu_username: str = ""
    jisilu_password: str = ""


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


@lru_cache(maxsize=1)
def get_client() -> JisiluCBClient:
    settings = get_settings()
    username = settings.jisilu_username or os.getenv("JISILU_USERNAME", "")
    password = settings.jisilu_password or os.getenv("JISILU_PASSWORD", "")
    if not username or not password:
        raise RuntimeError("请配置环境变量 JISILU_USERNAME / JISILU_PASSWORD 或写入 .env")
    return JisiluCBClient(username=username, password=password)


app = FastAPI(
    title="集思录可转债数据 API",
    description="覆盖列表/强赎/下修/回售/待发/公告/指数/详情等接口",
    version="0.1.0",
)


def _ok(data, **extra):
    body = {"code": 200, "msg": "", "data": data}
    body.update(extra)
    return body


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/user")
def api_user():
    try:
        return _ok(get_client().userinfo())
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(500, str(exc)) from exc


@app.get("/api/cb/list")
def api_list(
    full: bool = Query(True, description="是否返回完整字段(init=1)"),
    chinese: bool = Query(False, description="字段名转中文"),
    bond_id: Optional[List[str]] = Query(None, description="过滤转债代码，可重复"),
):
    rows = get_client().list(full=full, use_chinese=chinese, bond_ids=bond_id)
    return _ok(rows, count=len(rows))


@app.get("/api/cb/list/legacy")
def api_list_legacy(listed: str = "Y"):
    rows = get_client().list_legacy(listed=listed)
    return _ok(rows, count=len(rows))


@app.get("/api/cb/redeem")
def api_redeem(chinese: bool = False):
    rows = get_client().redeem(use_chinese=chinese)
    return _ok(rows, count=len(rows))


@app.get("/api/cb/redeem/counting")
def api_redeem_counting(
    min_days: int = Query(1, description="已计天数下限"),
    include_announced: bool = Query(False, description="是否包含已公告强赎/要强赎"),
):
    """正在强赎计数期：status 为 N/M|T 且 N>=min_days，默认排除已公告强赎。"""
    rows = get_client().redeem_counting(min_days=min_days, include_announced=include_announced)
    return _ok(rows, count=len(rows))


@app.get("/api/cb/adjust")
def api_adjust(chinese: bool = False):
    data = get_client().adjust(use_chinese=chinese)
    if isinstance(data, dict):
        return _ok(data["rows"], today=data.get("today"), remind=data.get("remind"), count=len(data["rows"]))
    return _ok(data, count=len(data))


@app.get("/api/cb/adjust/counting")
def api_adjust_counting(
    min_days: int = Query(1, description="已计天数下限"),
    include_satisfied: bool = Query(True, description="是否包含已满足下修条件(N>=M)"),
    exclude_delisted: bool = Query(True, description="是否排除退市券"),
):
    """正在下修计数期：adjust_count 为 N/M|T 且 N>=min_days。"""
    rows = get_client().adjust_counting(
        min_days=min_days,
        include_satisfied=include_satisfied,
        exclude_delisted=exclude_delisted,
    )
    return _ok(rows, count=len(rows))


@app.get("/api/cb/adjust/{bond_id}/logs")
def api_adjust_logs(bond_id: str, adj_type: Optional[str] = None):
    return _ok(get_client().adjust_logs(bond_id, adj_type=adj_type))


@app.get("/api/cb/put")
def api_put(chinese: bool = False):
    rows = get_client().put(use_chinese=chinese)
    return _ok(rows, count=len(rows))


@app.get("/api/cb/pre")
def api_pre(history: bool = False):
    rows = get_client().pre(history=history)
    return _ok(rows, count=len(rows))


@app.get("/api/cb/delisted")
def api_delisted():
    rows = get_client().delisted()
    return _ok(rows, count=len(rows))


@app.get("/api/cb/announcements")
def api_announcements(
    code: str = "",
    title: str = "",
    tp: Optional[List[str]] = Query(None, description="Y/K/R/N/P/M，可多选"),
    important: bool = False,
):
    rows = get_client().announcements(code=code, title=title, tp=tp, important=important)
    return _ok(rows, count=len(rows), tp_help=get_client().announcement_tp_help())


@app.get("/api/cb/index/quote")
def api_index_quote():
    return _ok(get_client().index_quote())


@app.get("/api/cb/index/history")
def api_index_history(limit: Optional[int] = Query(None, description="仅返回最近 N 条")):
    df = get_client().index_history(as_dataframe=True)
    records = df.to_dict(orient="records")
    if limit is not None:
        records = records[-limit:]
    return _ok(records, count=len(records), rules=df.attrs.get("rules"))


@app.get("/api/cb/holders")
def api_holders(date: Optional[str] = None):
    data = get_client().holders(date=date)
    return _ok(data["rows"], date=data.get("date"), dateList=data.get("dateList"), count=len(data["rows"]))


@app.get("/api/cb/concepts/search")
def api_concept_search(q: str = Query(..., min_length=2)):
    return _ok(get_client().search_concepts(q))


@app.get("/api/cb/concepts/{name}/bonds")
def api_concept_bonds(name: str):
    rows = get_client().concept_bonds(name)
    return _ok(rows, count=len(rows))


@app.get("/api/cb/concepts/last")
def api_last_concepts():
    rows = get_client().last_concepts()
    return _ok(rows, count=len(rows))


@app.get("/api/cb/scatter")
def api_scatter():
    data = get_client().scatter()
    return _ok(data["rows"], avgPrice=data.get("avgPrice"), count=len(data["rows"]))


@app.get("/api/cb/industry")
def api_industry():
    rows = get_client().industry_group()
    return _ok(rows, count=len(rows))


@app.get("/api/cb/bonds")
def api_bonds():
    rows = get_client().bonds()
    return _ok(rows, count=len(rows))


@app.get("/api/cb/common")
def api_common():
    return get_client().common()


@app.get("/api/cb/detail/{bond_id}")
def api_detail(bond_id: str, hist: bool = False, quote: bool = True):
    return _ok(get_client().detail(bond_id, with_hist=hist, with_quote=quote))


@app.get("/api/cb/detail/{bond_id}/hist")
def api_detail_hist(bond_id: str):
    rows = get_client().detail_hist(bond_id)
    return _ok(rows, count=len(rows))


@app.get("/api/cb/detail/{bond_id}/quote")
def api_detail_quote(bond_id: str):
    return _ok(get_client().detail_quote(bond_id))


@app.get("/api/cb/detail/{bond_id}/chart")
def api_detail_chart(
    bond_id: str,
    start: Optional[str] = Query(None, description="起始日期 YYYY-MM-DD"),
    end: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    convert_value: bool = Query(False, description="是否叠加转股价值"),
    fmt: str = Query("png", alias="format", description="png 返回图片；json 返回序列数据"),
):
    """
    双轴图：左轴转债价格，右轴转股溢价率。
    - format=png: image/png
    - format=json: 日期/价格/溢价率序列
    """
    client = get_client()
    try:
        if fmt.lower() == "json":
            return _ok(client.price_premium_series(bond_id, start=start, end=end))
        png = client.plot_price_premium(
            bond_id,
            start=start,
            end=end,
            show_convert_value=convert_value,
            return_bytes=True,
        )
        return Response(
            content=png,
            media_type="image/png",
            headers={"Content-Disposition": f'inline; filename="{bond_id}_price_premium.png"'},
        )
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(500, str(exc)) from exc


@app.get("/api/cb/snapshot")
def api_snapshot(date: str = Query(..., description="YYYY-MM-DD")):
    return _ok({"url": get_client().snapshot(date)})


@app.get("/api/cb/all")
def api_all(include_hist_pre: bool = False):
    """聚合主要板块，响应较大。"""
    return _ok(get_client().fetch_all(include_hist_pre=include_hist_pre))


@app.exception_handler(RuntimeError)
async def runtime_error_handler(_, exc: RuntimeError):
    return JSONResponse(status_code=500, content={"code": 500, "msg": str(exc), "data": None})


def main():
    import uvicorn

    host = os.getenv("HOST", "0.0.0.0")
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host=host, port=port, reload=False)


if __name__ == "__main__":
    main()
