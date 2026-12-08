"""维度1 大盘环境章节（§5.3）：指数涨跌与位置 / 两市成交额 / 上涨下跌家数 /
涨停跌停对比 / 外围市场。纯函数：读聚合结果 → 章节块结构。"""

from __future__ import annotations

from typing import Any, Dict, List


def build(env: Dict[str, Any], sentiment: Dict[str, Any],
          margin: Dict[str, Any] = None,
          volume_price: Dict[str, Any] = None,
          capital_anchors: Dict[str, Any] = None,
          news: Dict[str, Any] = None) -> List[Dict[str, Any]]:
    """维度1 章节块。env/market_env 与 sentiment/sentiment 的聚合结果；margin 为 D1 两融；
    volume_price 为量价四象限双锚、capital_anchors 为市场级资金锚（P1/P3，量价资金方案 V1.1）；
    news 为市场要闻（四期方案 §4）。"""
    blocks: List[Dict[str, Any]] = [
        {'type': 'heading', 'level': 2,
         'text': '一、大盘环境（口径说明见复盘框架.MD §2.1）'},
    ]
    if not env.get('available', True):
        blocks.append({'type': 'note',
                       'text': f'⏳ 待补：大盘环境数据（{env.get("reason", "表空")}）'})
        return blocks

    data = env['data']

    # 指数涨跌与位置
    indices = data.get('indices') or []
    if indices:
        blocks.append({'type': 'heading', 'level': 3, 'text': '指数涨跌与位置'})
        blocks.append({'type': 'table',
                       'headers': ['指数', '涨跌幅%', '收盘', '60日位置百分位'],
                       'rows': [[i['name'], i['change_rate'], i['close'],
                                 _pct(i['position_pct'])] for i in indices]})
        blocks.append({'type': 'note',
                       'text': '位置百分位 = (收盘−60日最低)/(60日最高−60日最低)，0=年内窗口底部、100=顶部'})
    else:
        blocks.append({'type': 'note', 'text': '⏳ 待补：指数行情（trade_index_info 为空或未跑 sync-index-kline）'})

    # 上证指数拆分前后专项对比卡（含科创 000001 vs 剔科创 990001，路线 B 沪主板流通市值）
    sse_split = data.get('sse_split')
    if sse_split:
        blocks.extend(_sse_split_blocks(sse_split))

    # 两市成交额
    turnover = data.get('turnover') or {}
    if turnover:
        mkt_names = {'sh': '沪市', 'sz': '深市', 'bj': '北交所'}
        rows = [[mkt_names.get(m, m), _yi(v.get('today')), _yi(v.get('prev'))]
                for m, v in turnover.get('by_market', {}).items()]
        delta = turnover.get('delta')
        delta_pct = turnover.get('delta_pct')
        suffix = ''
        if delta is not None:
            direction = '增加' if delta >= 0 else '减少'
            pct = f'{delta_pct:+.2f}%' if delta_pct is not None else ''
            suffix = f'（较昨{direction} {abs(delta) / 1e8:,.0f} 亿，{pct}）'
        blocks.append({'type': 'heading', 'level': 3, 'text': f'两市成交额{suffix}'})
        blocks.append({'type': 'table', 'headers': ['市场', '今日(亿)', '昨日(亿)'],
                       'rows': rows})
    else:
        blocks.append({'type': 'note', 'text': '⏳ 待补：成交额统计（当日面板为空）'})

    # 上涨/下跌/平盘
    ad = data.get('advance_decline') or {}
    if ad:
        blocks.append({'type': 'heading', 'level': 3, 'text': '涨跌家数'})
        blocks.append({'type': 'para',
                       'text': f"上涨 {ad['up']} 家 / 下跌 {ad['down']} 家 / 平盘 {ad['flat']} 家"
                               f"（有成交 {ad['total']} 家；剔除停牌无成交行）"})

    # D1 两融子块（开发项 D；表空 → 待补）
    if margin is not None:
        if margin.get('available', True):
            md = margin['data']
            blocks.append({'type': 'heading', 'level': 3, 'text': '两融余额'})
            latest_yi = round(md['latest_rzye'] / 1e8) if md.get('latest_rzye') else None
            delta_yi = round(md['delta'] / 1e8, 1) if md.get('delta') is not None else None
            delta_txt = (f"较上一数据日{'增加' if delta_yi >= 0 else '减少'} {abs(delta_yi):,.1f} 亿"
                         if delta_yi is not None else '—')
            blocks.append({'type': 'para',
                           'text': f"融资余额（沪深合计）{latest_yi:,.0f} 亿"
                                   f"（{md.get('latest_date', '—')}），{delta_txt}"
                                   + (f"；6 日趋势 {md['trend']}" if md.get('trend') else '')})
            blocks.append({'type': 'note',
                           'text': '口径：数据日期 T-1（交易所次日盘前发布）；融资余额为'
                                   '沪深两所合计；融券余额仅深市有值（沪市官网无该列），本报告不展示'})
            if md.get('partial_dates'):
                blocks.append({'type': 'note',
                               'text': f"⚠ 以下数据日因一所单边缺数据（未发布/停更）未计入趋势对比："
                                       f"{md['partial_dates']}"})
        else:
            blocks.append({'type': 'note',
                           'text': f"⏳ 待补：两融数据（{margin.get('reason', '表空')}）"})

    # 涨停/跌停对比（复用情绪维度重算结果，口径同链模块）
    m = (sentiment.get('data') or {}) if (sentiment and sentiment.get('available', True)) else {}
    # 量价四象限（三锚/双锚，P1）
    vp = (volume_price or {})
    if vp.get('available'):
        vp_data = vp.get('data') or {}
        anchors = vp_data.get('anchors') or []
        if anchors:
            anchor_label = '三锚' if len(anchors) >= 3 else '双锚'
            blocks.append({'type': 'heading', 'level': 3, 'text': f'量价状态（四象限，{anchor_label}）'})
            blocks.append({'type': 'table',
                           'headers': ['锚', '成交额(亿)', 'vs 5日均额', '当日%', '量能档', '四象限判定', '5日均额趋势'],
                           'rows': [[a['name'], f"{a['amount_yi']:,.0f}",
                                     f"{a['r5']:.2f}" if a.get('r5') is not None else '—',
                                     f"{a['chg']:+.2f}", a.get('volume_state') or '—',
                                     f"{a.get('quad') or '—'}（{a.get('verdict') or '—'}）",
                                     a.get('trend_5d') or '—'] for a in anchors]})
            if vp_data.get('sse_vp_divergence'):
                blocks.append({'type': 'para',
                               'text': f"⚠ {vp_data['sse_vp_divergence']}"})
            blocks.append({'type': 'note',
                           'text': '口径：成交额比值 r5 分档（放量≥1.1/缩量≤0.9）×当日涨跌（±0.3% 算平）→'
                                   '放量涨=健康 / 缩量涨=背离 / 放量跌=恐慌 / 缩量跌=阴跌；'
                                   '各锚独立判定，上证原指与上证剔科创矛盾时点名沪市内部量价分歧'})

    # 市场级资金锚（P3 + P1-6 质量标签：实测/代理/停旧值 + 综合置信度）
    ca = (capital_anchors or {})
    if ca.get('available'):
        cdata = ca.get('data') or {}
        tags = cdata.get('anchor_tags') or {}
        if cdata.get('hkex_date') or cdata.get('etf'):
            blocks.append({'type': 'heading', 'level': 3, 'text': '资金锚（互联互通/ETF 份额）'})
            rows = []
            if cdata.get('hkex_date'):
                rows.append(['北向成交总额', f"{cdata['north_total_yi']:,.1f} 亿",
                             tags.get('north_total', '—'),
                             '外资活跃度（买+卖合计，停披露分项，禁止解读净额）'])
                rows.append(['南向净买入', f"{cdata['south_net_yi']:+,.1f} 亿港元",
                             tags.get('south_net', '—'),
                             '内地资金买港股（Buy−Sell 真净额；0=港股通关闭）'])
            etf = cdata.get('etf') or {}
            if etf.get('chg_yi_fen') is not None:
                rows.append(['头部宽基ETF份额变动', f"{etf['chg_yi_fen']:+.2f} 亿份",
                             tags.get('etf', '—'),
                             f"沪深300/上证50/科创50/创业板等合计（{etf.get('date')} vs {etf.get('prev_date')}）"])
            elif etf.get('note'):
                rows.append(['头部宽基ETF份额变动', '—', tags.get('etf', '—'), etf['note']])
            if rows:
                blocks.append({'type': 'table',
                               'headers': ['锚', '当日值', '质量', '口径'],
                               'rows': rows})
                conf = cdata.get('confidence')
                if conf:
                    blocks.append({'type': 'note',
                                   'text': f'综合置信度：{conf}（实测=表内直取；代理=以关联量'
                                           '替代目标量；停旧值=快照日期早于锚定日，红色警示'
                                           '按停更对待）；北向个股明细锚为停旧值（披露止于'
                                           ' 20240816），不参与综合推导'})

        # ---------- 第三阶段新锚（2026-10-23） ----------
        # 宏观指标锚（低频背景；各指标按自身发布日展示，禁混同日）
        macro = cdata.get('macro') or {}
        macro_items = macro.get('items') or []
        if macro_items:
            blocks.append({'type': 'heading', 'level': 3,
                           'text': '宏观锚（利率/货币量/物价/景气）'})
            rows = [[m['name'],
                     ('—' if m['value'] is None
                      else f"{m['value']:g}{m['unit'] or ''}"),
                     m['trade_date']]
                    for m in macro_items]
            blocks.append({'type': 'table',
                           'headers': ['指标', '最新值', '发布日'],
                           'rows': rows})
            blocks.append({'type': 'note',
                           'text': '口径：各指标按自身发布日展示（月频指标最新发布日'
                                   '可能早于锚定日，属正常）；PPI 源为金十免费'
                                   ' tier（滞后约一年），解读以发布日为准。'
                                   '采集：sync-macro-indicator（低频，日/周一次）'})
        elif cdata.get('hkex_date') or cdata.get('etf'):
            blocks.append({'type': 'para',
                           'text': '宏观锚：未采集（sync-macro-indicator 拉取'
                                   ' LPR/SHIBOR/PMI/M1/M2/社融/CPI/PPI）'})

        # ETF 期权情绪锚（逐标的 PC 率/OI；SSE 口径）
        option = cdata.get('option') or {}
        opt_items = option.get('items') or []
        if opt_items:
            blocks.append({'type': 'heading', 'level': 3,
                           'text': f"ETF 期权情绪（{option.get('trade_date')}）"})
            rows = []
            for o in opt_items:
                pc = o.get('put_call_ratio')
                rows.append([f"{o['underlying_name']}({o['underlying_code']})",
                             f"{o['contract_count']} 只" if o.get('contract_count') is not None else '—',
                             f"{pc:.1f}%" if pc is not None else '—',
                             f"{o['oi_total'] / 1e4:,.0f} 万张" if o.get('oi_total') is not None else '—'])
            blocks.append({'type': 'table',
                           'headers': ['期权标的', '挂牌合约', '认沽/认购成交比', '未平仓合约'],
                           'rows': rows})
            note = ('口径：上交所官方每日统计（T 日盘后）；PC 率=认沽'
                    '成交量÷认购成交量×100（>100 偏防御）；未平仓为'
                    '全市场合计。逐合约 IV/希腊字母见 option_daily 表。'
                    '采集：sync-option-daily')
            if option.get('is_latest_fallback'):
                note += (f"；⚠ 锚定日 {option.get('as_of')} 无统计"
                         f"（SSE 统计接口仅返回最新交易日），本表为库内最新"
                         f"数据日 {option.get('trade_date')}")
            blocks.append({'type': 'note', 'text': note})

        # 北向个股持仓 Top N（明细披露止于 2024-08-16，data_date 显式标注）
        north = cdata.get('north_detail') or {}
        north_items = north.get('items') or []
        if north_items:
            blocks.append({'type': 'heading', 'level': 3,
                           'text': f"北向个股持仓 Top{len(north_items)}"
                                   f"（数据日 {north.get('data_date')}）"})
            rows = [[f"{n['name']}({n['ts_code']})",
                     f"{n['hold_market_value_yi']:,.1f} 亿" if n.get('hold_market_value_yi') is not None else '—',
                     f"{n['hold_ratio']:.2f}%" if n.get('hold_ratio') is not None else '—']
                    for n in north_items]
            blocks.append({'type': 'table',
                           'headers': ['股票', '北向持股市值', '占A股比例'],
                           'rows': rows})
            note = ('口径：东财沪深港通个股持股（沪/深双通道聚合）；'
                    '**交易所 2024-08-19 起停止披露个股每日明细**，'
                    f"当前数据止于 {north.get('max_date')}")
            if north.get('is_latest_fallback'):
                note += '，本表为库内最新数据日（非锚定日）'
            blocks.append({'type': 'note', 'text': note})

    blocks.append({'type': 'heading', 'level': 3, 'text': '涨停/跌停对比'})
    if m.get('limit_up_count') is not None:
        blocks.append({'type': 'para',
                       'text': f"涨停 {m['limit_up_count']} 家 / 跌停 {m['limit_down_count']} 家"
                               f" / 炸板 {m['burst_count']} 家"
                               + (f"（炸板率 {m['burst_rate']:.1%}）" if m.get('burst_rate') is not None else '')})

    # 大小盘风格（I-1 + N2 2026-10-04：沪深300 vs 中证1000 vs 中证2000；正差值=大盘占优）
    spread = data.get('style_spread')
    if spread:
        parts = [f"沪深300 {spread['big']:+.2f}% vs 中证1000 {spread['small']:+.2f}%"]
        if spread.get('small_2000') is not None:
            parts.append(f"中证2000 {spread['small_2000']:+.2f}%")
        parts.append(f"差值(300−1000) {spread['spread']:+.2f} pct")
        if spread.get('spread_2000') is not None:
            parts.append(f"(300−2000) {spread['spread_2000']:+.2f} pct")
        verdict = ('大盘占优' if spread['spread'] >= 0 else '小盘占优')
        blocks.append({'type': 'para',
                       'text': '大小盘风格：' + '，'.join(parts) + f'（{verdict}）'})

    # ---------- 外围（阶段 2 V2.0 §4：日K指数 / 汇率与其他 / 假期观察 / A-H 映射） ----------

    # ① 外围指数（日K）——K 线空时降级回快照全量两值表（B1）
    idx = data.get('overseas_indices') or []
    if idx:
        blocks.append({'type': 'heading', 'level': 3,
                       'text': f"外围指数（{idx[0]['date']}）"})
        blocks.append({'type': 'table',
                       'headers': ['指数', '收盘', '当日%', '5日%', '20日%', '60日位置'],
                       'rows': [[i['name'], i['close'], _signed(i['change_pct']),
                                 _signed(i['chg_5d']), _signed(i['chg_20d']),
                                 _pct(i['position_pct'])] for i in idx]})
        blocks.append({'type': 'note',
                       'text': '口径：overseas_kline_day（腾讯 ifzq，qfq 前复权，市场自身交易日历）；'
                               '60日位置 = (收盘−60日最低)/(60日最高−60日最低)，与 A 股指数章同构；'
                               '当日/5日/20日为该市场日历累计'})
    else:
        fallback = data.get('overseas_all') or []
        if fallback:
            blocks.append({'type': 'heading', 'level': 3,
                           'text': f"外围市场（{fallback[0].get('date', '最新可得')}）"
                                   f"（快照口径，日K缺失）"})
            blocks.append({'type': 'table', 'headers': ['市场', '收盘', '涨跌幅%'],
                           'rows': [[o['name'], o['close'], o['change_pct']]
                                    for o in fallback]})

    # ② 汇率与其他（快照补充项：A50/汇率，含 fx_shkdcny）
    # P1-5（评价-8）：快照陈旧度分级——>10 天涨跌幅停显、>3 天标注"累计值非隔夜"
    overseas = data.get('overseas') or []
    if overseas:
        stale_days = _snapshot_stale_days(overseas[0].get('date'),
                                          data.get('as_of'))
        a50_kline = data.get('a50_source') == 'kline'
        a50_row = next((o for o in overseas if o['name'] == '富时A50期货'), None) \
            if a50_kline else None
        if stale_days is not None and stale_days > 10:
            snap_rows = [[o['name'], o['close']] for o in overseas
                         if not (a50_row and o is a50_row)]
            blocks.append({'type': 'heading', 'level': 3,
                           'text': f"汇率与其他（{overseas[0].get('date', '最新可得')}，"
                                   f"快照过期 {stale_days} 天）"})
            blocks.append({'type': 'table', 'headers': ['市场', '收盘'],
                           'rows': snap_rows})
            a50_note = ''
            if a50_row:
                blocks.append({'type': 'table',
                               'headers': ['市场（日K口径）', '收盘', '涨跌幅%'],
                               'rows': [[a50_row['name'], a50_row['close'],
                                         a50_row.get('change_pct')]]})
                a50_note = (f"A50 为日K口径（{a50_row.get('date')}，新浪全球期货日K，"
                            '隔夜涨跌幅=最新两根收盘环比），不受快照停更显；')
            blocks.append({'type': 'note',
                           'text': a50_note
                                   + f'快照过期 {stale_days} 天（overseas_market_daily '
                                   '最新可得为上述日期），涨跌幅为跨期累计值无隔夜含义，'
                                   '整列停显；汇率为采集时点最新值'})
        else:
            stale_mark = ''
            note_extra = ''
            if stale_days is not None and stale_days > 3:
                stale_mark = f'（快照 {stale_days} 天前，累计值非隔夜）'
                note_extra = f'快照距锚定日 {stale_days} 天，涨跌幅为跨期累计值非隔夜变化；'
            elif stale_days is not None and stale_days < 0:
                # 历史锚定日重跑：快照比锚定日"新"——涨跌幅属快照日口径而非锚定日
                note_extra = (f'快照日期晚于锚定日（{-stale_days} 天，历史重跑场景），'
                              '涨跌幅为快照日口径非锚定日值；')
            blocks.append({'type': 'heading', 'level': 3,
                           'text': f"汇率与其他（{overseas[0].get('date', '最新可得')}）"})
            ov_rows = []
            for o in overseas:
                chg = o.get('change_pct')
                if (o['name'] == '富时A50期货' and chg is not None
                        and o is not a50_row):
                    chg = f"{chg}{stale_mark}"
                ov_rows.append([o['name'], o['close'], chg])
            blocks.append({'type': 'table', 'headers': ['市场', '收盘', '涨跌幅%'],
                           'rows': ov_rows})
            a50_note = ('A50 为日K口径（新浪全球期货日K，隔夜涨跌幅=最新两根收盘环比）；'
                        if a50_row else
                        'A50 期货涨跌幅为本地昨收自算（快照无昨结字段）；')
            blocks.append({'type': 'note',
                           'text': '口径：overseas_market_daily 快照最新可得；'
                                   + note_extra + a50_note + '汇率为采集时点最新值'})

    # ③ 假期外围观察（B4/B5 未触发时为 None）
    hol = data.get('holiday_overseas')
    if hol and hol.get('rows'):
        blocks.append({'type': 'heading', 'level': 3,
                       'text': f"假期外围观察（{hol['prev_date']} 后休市区间，"
                               f"截至 {hol.get('last_date') or '—'}）"})
        blocks.append({'type': 'table',
                       'headers': ['指数', '区间累积%', '区间交易日'],
                       'rows': [[r['name'], _signed(r['accum_pct']), r['days'] or 0]
                                for r in hol['rows']]})
        blocks.append({'type': 'note',
                       'text': '口径：区间（前一 A 股交易日, 锚定日）各市场自身交易日首尾收盘比'
                               '（qfq）；锚定日当日变化计入"外围指数"当日%，不重复计入；'
                               '"截至"随采集推进自动更新，节后首日为完整区间'})

    # ④ A-H/外围映射（Q5 五日窗口 / Q8 对齐 / Q9 溢价参考口径）
    ah = data.get('ah_mapping') or {}
    ah_rows = ah.get('rows') or []
    if ah_rows:
        blocks.append({'type': 'heading', 'level': 3,
                       'text': f"A-H/外围映射（5 日累计，锚定 {data.get('as_of', '—')}）"})
        blocks.append({'type': 'table',
                       'headers': ['H股', 'A侧5日%', 'H侧5日%', '差值', 'AH溢价%'],
                       'rows': [[r['h_name'], _signed(r['chg_a_5d']), _signed(r['chg_h_5d']),
                                 '未对齐' if r['unaligned'] else _signed(r['diff']),
                                 None if r['unaligned'] else _signed(r['premium'], nd=1)]
                                for r in ah_rows]})
        ranked = sorted((r for r in ah_rows
                         if not r['unaligned'] and r.get('diff') is not None),
                        key=lambda r: abs(r['diff']), reverse=True)[:3]
        if ranked:
            naming = '、'.join(f"{r['h_name']} {r['diff']:+.2f}pct" for r in ranked)
            blocks.append({'type': 'para', 'text': f'A−H 差值最大：{naming}'})
        note = ('口径：两侧各自市场日历 5 日累计（当日收盘错一个交易时段，故用 5 日窗口）；'
                '对齐 = 锚定日与该股最近行相差 ≤3 个市场交易日，未对齐行不参与比较与点名；'
                '溢价率 = A 收盘 /（H 收盘 × 港元兑人民币快照）− 1，为参考口径'
                '（A 15:00 / H 16:00 / 汇率采集时点三者错位，两侧复权基准独立滚动），'
                '只作观察不作结论')
        if ah.get('fx') is None:
            note += '；汇率待补（fx_shkdcny 未采集），溢价整列缺'
        blocks.append({'type': 'note', 'text': note})

    # ⑤ 市场要闻（四期方案 §4；news_telegraph 当日快讯，importance 优先）
    blocks.extend(_news_blocks(news))
    return blocks


def _snapshot_stale_days(snap_date: Any, as_of: Any) -> Optional[int]:
    """快照日期与锚定日的自然日差（P1-5；任一不可解析 → None 不标注）。"""
    from datetime import datetime

    def _parse(v: Any) -> Optional[datetime]:
        s = ''.join(ch for ch in str(v or '') if ch.isdigit())
        if len(s) != 8:
            return None
        try:
            return datetime.strptime(s, '%Y%m%d')
        except ValueError:
            return None

    d_snap, d_asof = _parse(snap_date), _parse(as_of)
    if d_snap is None or d_asof is None:
        return None
    return (d_asof - d_snap).days


def _sse_split_blocks(sse_split: Dict[str, Any]) -> List[Dict[str, Any]]:
    """上证指数拆分前后对比专卡（含科创 000001 vs 剔科创 990001，路线 B 沪主板流通市值）。"""
    blocks: List[Dict[str, Any]] = [
        {'type': 'heading', 'level': 3, 'text': '上证指数拆分对比（含科创 vs 剔科创）'},
    ]
    if not sse_split.get('available'):
        blocks.append({
            'type': 'note',
            'text': f"⏳ 待核：{sse_split.get('reason') or '上证指数或上证剔科创当日行情未就位'}",
        })
        return blocks

    raw = sse_split.get('raw') or {}
    st = sse_split.get('stripped') or {}
    diff = sse_split.get('diff') or {}

    def _fmt_pct(v, nd=2):
        return f'{float(v):+.{nd}f}%' if v is not None else '—'

    def _fmt_pp(v, nd=2):
        return f'{float(v):+.{nd}f}pp' if v is not None else '—'

    def _fmt_amt(item):
        a = item.get('amount_yi')
        if a is None:
            return '—'
        d = item.get('amount_delta_pct')
        return f'{float(a):,.0f} 亿' + (f'（{float(d):+.1f}%）' if d is not None else '')

    def _fmt_breadth(item):
        u, d, r = item.get('breadth_up'), item.get('breadth_down'), item.get('up_ratio')
        if u is None or d is None:
            return '—'
        return f'{u} / {d}（上涨 {r:.1f}%）' if r is not None else f'{u} / {d}'

    def _fmt_ret_pair(item):
        r5, r20 = item.get('ret_5d'), item.get('ret_20d')
        if r5 is None and r20 is None:
            return '—'
        return f'{_fmt_pct(r5)} / {_fmt_pct(r20)}'

    star_amt_txt = '—'
    if diff.get('star_amount_yi') is not None:
        sh_txt = (f"（占沪市 {diff['star_amount_share_pct']:.1f}%）"
                  if diff.get('star_amount_share_pct') is not None else '')
        star_amt_txt = f"科创分流 {diff['star_amount_yi']:,.0f} 亿{sh_txt}"

    pt_gap_txt = (f"{diff['point_gap']:+.2f} 点（2020-07-21 同基点 3320.89 起累计）"
                  if diff.get('point_gap') is not None else '—')

    rows = [
        ['当日涨跌幅', _fmt_pct(raw.get('change_rate')), _fmt_pct(st.get('change_rate')),
         f"{_fmt_pp(diff.get('change_rate_pp'))}（{sse_split.get('regime') or '—'}）"],
        ['开盘跳空缺口', _fmt_pct(raw.get('open_gap')), _fmt_pct(st.get('open_gap')),
         _fmt_pp(diff.get('open_gap_pp'))],
        ['收盘点位',
         f"{raw['close']:.2f}" if raw.get('close') is not None else '—',
         f"{st['close']:.2f}" if st.get('close') is not None else '—',
         pt_gap_txt],
        ['5日 / 20日累计', _fmt_ret_pair(raw), _fmt_ret_pair(st),
         f"{_fmt_pp(diff.get('ret_5d_pp'))} / {_fmt_pp(diff.get('ret_20d_pp'))}"],
        ['60日位置百分位',
         f"{raw['position_pct']:.1f}%" if raw.get('position_pct') is not None else '—',
         f"{st['position_pct']:.1f}%" if st.get('position_pct') is not None else '—',
         _fmt_pp(diff.get('position_pp'), 1)],
        ['成交额（较昨）', _fmt_amt(raw), _fmt_amt(st), star_amt_txt],
        ['板内涨/跌家数', _fmt_breadth(raw), _fmt_breadth(st),
         _fmt_pp(diff.get('up_ratio_pp'), 1)],
    ]
    blocks.append({
        'type': 'table',
        'headers': ['对比维度', f"拆分前：{raw.get('name', '上证指数')}({raw.get('code', '000001')})",
                    f"拆分后：{st.get('name', '上证剔科创')}({st.get('code', '990001')})", '差值（前−后）/ 解读'],
        'rows': rows,
    })

    verdict = sse_split.get('verdict')
    if verdict:
        blocks.append({'type': 'para', 'text': f"复盘判读【{sse_split.get('regime', '—')}】：{verdict}"})
    if sse_split.get('position_note'):
        blocks.append({'type': 'para', 'text': f"⚠ {sse_split['position_note']}"})

    # 路线 B 白盒权重贡献 Top3 拉动 / 拖累
    contrib = sse_split.get('contributions') or {}
    pos = contrib.get('top_positive') or []
    neg = contrib.get('top_negative') or []
    if pos or neg:
        pos_s = '、'.join(f"{r['name']}({r['change_rate']:+.2f}%, 贡献{r['contrib_pp']:+.3f}pp)" for r in pos) or '无'
        neg_s = '、'.join(f"{r['name']}({r['change_rate']:+.2f}%, 贡献{r['contrib_pp']:+.3f}pp)" for r in neg) or '无'
        blocks.append({'type': 'para', 'text': f"沪主板权重归因：正向拉动 {pos_s}｜负向拖累 {neg_s}"})

    blocks.append({
        'type': 'note',
        'text': '口径：上证剔科创（sh.990001）按路线 B 由沪市主板（600/601/603/605，含退市历史、剔 ST、'
                '对齐官方新股入指缓冲期）以真实不复权流通市值派许链式正向合成，2020-07-21 锚定 3320.89 点，'
                '严格同日对齐门控；与原上证指数（总股本含科创）并行对照，剥离科创高波动扰动',
    })
    return blocks


def _news_blocks(news: Dict[str, Any] = None) -> List[Dict[str, Any]]:
    """市场要闻小节（缺数据整块不出现；归因=市场叙事口径注记）。"""
    data = (news or {}).get('data') or {}
    items = data.get('items') or []
    if not items:
        return []
    blocks = [{'type': 'heading', 'level': 3, 'text': '市场要闻（新浪 7x24，重要优先）'}]
    for it in items[:10]:
        star = '★ ' if it.get('importance') else ''
        time_part = f"[{it.get('time', '')[11:16]}] " if len(str(it.get('time', ''))) >= 16 else ''
        blocks.append({'type': 'bullets',
                       'items': [f'{star}{time_part}{it.get("title")}']})
    blocks.append({'type': 'note',
                   'text': '口径：新浪 7x24 快讯当日条目（importance=焦点优先，时间倒序）；'
                           '新闻归因是市场叙事，不是核验过的因果；财联社签名接口按'
                           '合规红线不采'})
    return blocks


def _pct(v):
    return f'{v:.0f}%' if v is not None else None


def _signed(v, nd=2):
    """带号两位（溢价一位）小数格式化；None → None（渲染 '—'）"""
    return f'{v:+.{nd}f}' if v is not None else None


def _yi(v):
    return round(v / 1e8) if v else None
