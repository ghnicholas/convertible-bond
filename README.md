# convertible-bond / 集思录可转债数据 API

基于 [集思录](https://www.jisilu.cn) 可转债页面封装的 Python 数据客户端与本地 REST API，覆盖：

| 页面 | 能力 |
|------|------|
| `/web/data/cb/list` | 全市场实时列表（完整字段需 `init=1`） |
| `/web/data/cb/redeem` | 强赎进度/条款 |
| `/web/data/cb/adjust` | 下修进度/条款 |
| `/web/data/cb/put` | 回售 |
| `/web/data/cb/pre` | 待发（含历史） |
| `/web/data/cb/announcement` | 公告检索 |
| `/web/data/cb/index` | 等权指数实时 + 历史 |
| `/data/convert_bond_detail/{code}` | 个券条款、盘口、历史、下修日志 |

另含：退市、十大持有人、概念、散点、行业分组、旧版 `cb_list_new` 等。

> 仓库内原有 `cb.R` 为 Wind 指数编制脚本，与本 API 独立。

## 安装

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e .
cp .env.example .env   # 填入账号
```

环境变量：

- `JISILU_USERNAME`：手机号/用户名
- `JISILU_PASSWORD`：密码

登录使用与官网一致的 AES-ECB 加密（`/webapi/account/login_process/`）。

## Python 客户端

```python
from jisilu_cb import JisiluCBClient

client = JisiluCBClient()  # 读取环境变量

# 全市场列表（约 120 个字段）
rows = client.list(full=True)
df = client.list(as_dataframe=True, use_chinese=True)

# 强赎 / 下修 / 回售 / 待发
redeem = client.redeem()
counting = client.redeem_counting()  # 正在强赎计数期（N/M|T 且 N>0）
adjust = client.adjust()          # {"rows","today","remind"}
adj_counting = client.adjust_counting()  # 正在下修计数期
put = client.put()
pre = client.pre(history=False)   # history=True 拉历史待发

# 公告
anns = client.announcements(code="110092", title="赎回", tp=["Y"])

# 指数
quote = client.index_quote()
hist = client.index_history(as_dataframe=True)

# 个券详情
detail = client.detail("110092", with_hist=True)
logs = client.adjust_logs("128013")

# 价格（左轴）+ 转股溢价率（右轴）双轴图
client.plot_price_premium("110092", output="charts/110092.png")
series = client.price_premium_series("110092", start="2024-01-01")

# 概念
names = client.search_concepts("光伏")
bonds = client.concept_bonds("光伏")
```

## CLI

```bash
export JISILU_USERNAME=...
export JISILU_PASSWORD=...

python3 -m jisilu_cb.cli list --format csv > cb_list.csv
python3 -m jisilu_cb.cli redeem
python3 -m jisilu_cb.cli detail 110092 --hist
python3 -m jisilu_cb.cli chart 110092 -o charts/110092.png
python3 -m jisilu_cb.cli chart 110092 --start 2024-01-01 --convert-value
python3 -m jisilu_cb.cli export -o data_export
```

## 本地 REST API

```bash
python3 -m jisilu_cb.server
# 或: uvicorn jisilu_cb.server:app --host 0.0.0.0 --port 8000
```

主要路由：

- `GET /api/cb/list`
- `GET /api/cb/redeem`
- `GET /api/cb/redeem/counting`（正在强赎计数期）
- `GET /api/cb/adjust`
- `GET /api/cb/adjust/counting`（正在下修计数期）
- `GET /api/cb/put`
- `GET /api/cb/pre?history=false`
- `GET /api/cb/announcements?code=&title=&tp=Y`
- `GET /api/cb/index/quote`
- `GET /api/cb/index/history?limit=30`
- `GET /api/cb/detail/{bond_id}?hist=true`
- `GET /api/cb/detail/{bond_id}/hist`
- `GET /api/cb/detail/{bond_id}/quote`
- `GET /api/cb/detail/{bond_id}/chart?format=png&start=&end=`（双轴图 PNG）
- `GET /api/cb/detail/{bond_id}/chart?format=json`（制图用序列）
- `GET /api/cb/delisted`
- `GET /api/cb/holders?date=2026-06-30`
- `GET /api/cb/concepts/search?q=光伏`
- `GET /api/cb/concepts/{name}/bonds`
- `GET /api/cb/all`

文档：`http://127.0.0.1:8000/docs`

## 上游接口说明（逆向摘要）

| 本地方法 | 上游 |
|----------|------|
| `list(full=True)` | `GET /webapi/cb/list/` + Header `init: 1` |
| `redeem/adjust/put/pre` | `GET /webapi/cb/{redeem,adjust,put,pre}/` |
| `announcements` | `POST /webapi/cb/announcement_list/` |
| `index_quote/history` | `GET /webapi/cb/index_quote/`、`/index_history/` |
| `detail_hist` | `GET /data/cbnew/detail_hist/{bond_id}` |
| `detail_quote` | `GET /data/cbnew/dish/?bond_id=` |
| `adjust_logs` | `GET /webapi/cb/get_adjustlog/?bond_id=` |
| `list_legacy` | `POST /data/cbnew/cb_list_new/` |

列表完整字段需会员账号；未登录或非会员时部分估值字段可能为空。

## 注意

- 数据归属集思录，请合理控制频率，仅供研究参考，不构成投资建议。
- **不要**把账号密码提交进仓库；使用环境变量或本地 `.env`。
