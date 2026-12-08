"""统一财报时点读取器 FinancialReadRepository（V1.3 §4.5 / §4.6 / E02 / E03 闭环）。

特性：
1. 三种可见性模式严格隔离（latest / disclosure_version_asof / system_observed_asof），
   零 ::date 越界后门，不自动静默回退 latest 或旧主表；
2. 默认策略两文档一致：as-of 历史模式 allow_approx_ttm=False，仅 latest 默认 True；
3. 自动合并北交所代码换码别名、注入借壳重组截断基准日；
4. 每次正式读取强制先落盘自包含 .manifest.json.gz（内嵌行情股本切片与全部规则版本），
   并支持 replay(input_hash) 100% 离线复算重放。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from .contracts import VisibilityMode
from .formula_registry import DEFAULT_FORMULA_VERSION, get_formula_engine
from .manifest import InputManifestStore, ManifestReceipt, compute_input_hash
from .taxonomy import TaxonomyBundle, load_taxonomy_bundle

_TZ_SH = timezone(timedelta(hours=8))
SELECTION_POLICY_VERSION = 'sel_v1.3'


def _parse_cutoff(cutoff_at: Any) -> datetime:
    if isinstance(cutoff_at, datetime):
        return cutoff_at if cutoff_at.tzinfo else cutoff_at.replace(tzinfo=_TZ_SH)
    s = str(cutoff_at).strip()
    if len(s) == 8 and s.isdigit():
        # 8 位纯日期 YYYYMMDD 保守解释为当日 15:00:00+08 收盘时刻（绝不自动越界至 24:00！）
        return datetime(int(s[:4]), int(s[4:6]), int(s[6:8]), 15, 0, 0, tzinfo=_TZ_SH)
    dt = datetime.fromisoformat(s)
    return dt if dt.tzinfo else dt.replace(tzinfo=_TZ_SH)


@dataclass
class FinancialBundle:
    """一次冻结的财报联合输入与计算结果包。"""

    cutoff_at: datetime
    visibility_mode: VisibilityMode
    allow_approx_ttm: bool
    scope: str
    formula_version: str
    taxonomy_version: str
    accounting_bridge_version: str
    input_hash: str
    manifest_receipt: Optional[ManifestReceipt]
    statements_by_code: Dict[str, Dict[str, Dict[str, Any]]] = field(default_factory=dict)
    comparatives_by_code: Dict[str, Dict[str, Dict[str, Any]]] = field(default_factory=dict)
    notes_by_code: Dict[str, Dict[str, List[Dict[str, Any]]]] = field(default_factory=dict)
    restructure_break_dates: Dict[str, str] = field(default_factory=dict)
    frozen_market_slice: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    alias_map: Dict[str, str] = field(default_factory=dict)

    def compute_capabilities(self, code: str) -> Dict[str, Any]:
        """用冻结的 formula_version 与 frozen_market_slice 计算单股八大基本面能力。"""
        canon = self.alias_map.get(code, code)
        engine = get_formula_engine(self.formula_version)
        return engine(
            canonical_code=canon,
            statements_by_period=self.statements_by_code.get(canon) or {},
            comparatives_by_report=self.comparatives_by_code.get(canon) or {},
            notes_by_topic=self.notes_by_code.get(canon) or {},
            market_quote=self.frozen_market_slice.get(canon) or self.frozen_market_slice.get(code),
            restructure_break_date=self.restructure_break_dates.get(canon),
            allow_approx_ttm=self.allow_approx_ttm,
        )

    def compute_all(self) -> Dict[str, Dict[str, Any]]:
        codes = sorted(set(self.statements_by_code.keys()) | set(self.frozen_market_slice.keys()))
        return {c: self.compute_capabilities(c) for c in codes}


class FinancialReadRepository:
    """统一财报时点读取与离线重放仓库。"""

    # 进程级强一致热缓存（以 DB 侧 sync_partition_current 修订指纹为键，任何新发布立即失效）
    _LATEST_CACHE: Dict[tuple, List[Dict[str, Any]]] = {}

    def __init__(self, db: Any, data_root: Path, taxonomy_bundle: Optional[TaxonomyBundle] = None):
        self.db = db
        self.data_root = Path(data_root).resolve()
        self.manifest_store = InputManifestStore(self.data_root)
        self.taxonomy = taxonomy_bundle or load_taxonomy_bundle()

    def load_bundle(
        self,
        *,
        cutoff_at: Any,
        visibility_mode: str = VisibilityMode.DISCLOSURE_VERSION_ASOF.value,
        codes: Optional[Sequence[str]] = None,
        scope: str = 'consolidated',
        include_notes: Sequence[str] = ('segment', 'audit_restatement', 'restricted_and_debt', 'governance_contingent'),
        allow_approx_ttm: Optional[bool] = None,
        formula_version: str = DEFAULT_FORMULA_VERSION,
        frozen_market_slice: Optional[Dict[str, Dict[str, Any]]] = None,
        persist_manifest: bool = True,
        compact_wide: bool = False,
    ) -> FinancialBundle:
        """按严格时点契约加载财报与附注并强制持久化自包含输入清单。"""
        mode = VisibilityMode(visibility_mode)
        cutoff_dt = _parse_cutoff(cutoff_at)

        # V1.3 E01 两文档一致的默认近似策略：as-of 严格拒绝，仅 latest 默认分标允许
        if allow_approx_ttm is None:
            eff_allow_approx = (mode == VisibilityMode.LATEST)
        else:
            eff_allow_approx = bool(allow_approx_ttm)

        # 验证公式版本已注册
        get_formula_engine(formula_version)

        alias_map = self.db.resolve_canonical_codes(codes) if codes else {}
        canon_codes = sorted(set(alias_map.values())) if codes else None

        if mode == VisibilityMode.LATEST:
            stmt_rows = self._fetch_latest_cached(canon_codes, scope=scope, compact_wide=compact_wide)
        elif mode == VisibilityMode.DISCLOSURE_VERSION_ASOF:
            stmt_rows = self.db.fetch_published_statements_disclosure_asof(cutoff_dt, canon_codes, scope=scope)
        else:
            stmt_rows = self.db.fetch_published_statements_system_observed_asof(cutoff_dt, canon_codes, scope=scope)

        note_rows = (
            self.db.fetch_published_notes(
                visibility_mode=mode.value, cutoff_at=cutoff_dt,
                canonical_codes=canon_codes, topics=list(include_notes), scope=scope,
            )
            if include_notes else []
        )

        all_canons = sorted(
            {str(r['canonical_code']) for r in stmt_rows}
            | (set(canon_codes) if canon_codes else set())
        )
        break_dates = self.db.fetch_restructure_break_dates(all_canons) if all_canons else {}

        # 按 (canonical_code, fact_period) 去重选优（已按 SQL 优先级排好序，首行即选定版本）
        stmts_by_code: Dict[str, Dict[str, Dict[str, Any]]] = {}
        comps_by_code: Dict[str, Dict[str, Dict[str, Any]]] = {}
        selected_stmt_ids: List[str] = []
        selected_revisions: Dict[str, str] = {}

        for r in stmt_rows:
            c = str(r['canonical_code'])
            rp = str(r['report_period'])
            fp = str(r['fact_period'])
            sid = str(r['stmt_version_id'])
            if r.get('is_comparative'):
                if rp not in comps_by_code.setdefault(c, {}):
                    comps_by_code[c][rp] = r
                    selected_stmt_ids.append(sid)
            else:
                if fp not in stmts_by_code.setdefault(c, {}):
                    stmts_by_code[c][fp] = r
                    selected_stmt_ids.append(sid)
                    if r.get('lineage_revision_id'):
                        selected_revisions[f'{c}:{rp}:{scope}'] = str(r['lineage_revision_id'])

        notes_by_code: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
        selected_note_ids: List[str] = []
        seen_note_keys = set()
        for nr in note_rows:
            nk = (nr['canonical_code'], nr['fact_period'], nr['topic'], nr['axis'], nr['item_key'])
            if nk in seen_note_keys:
                continue
            seen_note_keys.add(nk)
            notes_by_code.setdefault(str(nr['canonical_code']), {}).setdefault(str(nr['topic']), []).append(nr)
            selected_note_ids.append(str(nr['note_id']))

        # 规范化行情切片为精确十进制字符串，避免浮点序列化差异
        norm_market: Dict[str, Dict[str, Any]] = {}
        for k, v in (frozen_market_slice or {}).items():
            ck = alias_map.get(k, k)
            norm_market[ck] = {mk: (str(mv) if mv is not None else None) for mk, mv in v.items()}

        manifest_payload = {
            'schema_version': 'fin_manifest_v1.3',
            'cutoff_at': cutoff_dt.isoformat(),
            'visibility_mode': mode.value,
            'allow_approx_ttm': eff_allow_approx,
            'scope': scope,
            'taxonomy_version': self.taxonomy.taxonomy_version,
            'accounting_bridge_version': self.taxonomy.accounting_bridge_version,
            'selection_policy_version': SELECTION_POLICY_VERSION,
            'formula_version': formula_version,
            'selected_revisions': dict(sorted(selected_revisions.items())),
            'selected_stmt_version_ids': sorted(set(selected_stmt_ids)),
            'selected_note_ids': sorted(set(selected_note_ids)),
            'restructure_break_dates': dict(sorted(break_dates.items())),
            'frozen_market_slice': dict(sorted(norm_market.items())),
        }

        receipt: Optional[ManifestReceipt] = None
        if persist_manifest:
            receipt = self.manifest_store.persist(manifest_payload)
            input_hash = receipt.input_hash
        else:
            input_hash = compute_input_hash(manifest_payload)

        return FinancialBundle(
            cutoff_at=cutoff_dt,
            visibility_mode=mode,
            allow_approx_ttm=eff_allow_approx,
            scope=scope,
            formula_version=formula_version,
            taxonomy_version=self.taxonomy.taxonomy_version,
            accounting_bridge_version=self.taxonomy.accounting_bridge_version,
            input_hash=input_hash,
            manifest_receipt=receipt,
            statements_by_code=stmts_by_code,
            comparatives_by_code=comps_by_code,
            notes_by_code=notes_by_code,
            restructure_break_dates=break_dates,
            frozen_market_slice=norm_market,
            alias_map=alias_map,
        )

    def _fetch_latest_cached(
        self,
        canon_codes: Optional[List[str]],
        *,
        scope: str,
        compact_wide: bool,
    ) -> List[Dict[str, Any]]:
        """基于 sync_partition_current 修订指纹的强一致热缓存读取（仅用于 latest 视图）。"""
        fp_fn = getattr(self.db, 'fetch_latest_revision_fingerprint', None)
        if not callable(fp_fn):
            return self.db.fetch_published_statements_latest(canon_codes, scope=scope)
        rev_fp = fp_fn('financial_statement')
        # 全市场或大批量(>500股)统一按全市场快照缓存再内存中按 codes 过滤，最大化多日回放热命中率
        use_full_cache = (canon_codes is None) or (len(canon_codes) > 500)
        cache_key = (id(self.db) if getattr(self.db, '_in_memory_stub', False) else 'db', rev_fp, scope, compact_wide)
        if use_full_cache:
            cached = self._LATEST_CACHE.get(cache_key)
            if cached is None:
                # 仅保留最近 4 组快照防内存膨胀
                if len(self._LATEST_CACHE) >= 4:
                    self._LATEST_CACHE.clear()
                try:
                    cached = self.db.fetch_published_statements_latest(
                        None, scope=scope, compact_wide=compact_wide
                    )
                except TypeError:
                    cached = self.db.fetch_published_statements_latest(None, scope=scope)
                self._LATEST_CACHE[cache_key] = cached
            if canon_codes is None:
                return cached
            cset = set(canon_codes)
            return [r for r in cached if r['canonical_code'] in cset]
        try:
            return self.db.fetch_published_statements_latest(
                canon_codes, scope=scope, compact_wide=compact_wide
            )
        except TypeError:
            return self.db.fetch_published_statements_latest(canon_codes, scope=scope)

    def replay(self, input_hash: str) -> FinancialBundle:
        """100% 离线确定性重放（E03.3 / T12 闭环）：

        仅从自包含 .manifest.json.gz 读取行情切片、公式版本、重组截断日，并按不可变主键
        取回当时锁定的 statement/note 版本行；不受日后行情更新、股本变动、公式升级或新冲突裁定影响！
        """
        m = self.manifest_store.load(input_hash)
        stmt_rows = self.db.fetch_statements_by_version_ids(m.get('selected_stmt_version_ids') or [])
        note_rows = self.db.fetch_notes_by_ids(m.get('selected_note_ids') or [])

        stmts_by_code: Dict[str, Dict[str, Dict[str, Any]]] = {}
        comps_by_code: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for r in stmt_rows:
            c = str(r['canonical_code'])
            if r.get('is_comparative'):
                comps_by_code.setdefault(c, {})[str(r['report_period'])] = r
            else:
                stmts_by_code.setdefault(c, {})[str(r['fact_period'])] = r

        notes_by_code: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
        for nr in note_rows:
            notes_by_code.setdefault(str(nr['canonical_code']), {}).setdefault(str(nr['topic']), []).append(nr)

        return FinancialBundle(
            cutoff_at=_parse_cutoff(m['cutoff_at']),
            visibility_mode=VisibilityMode(m['visibility_mode']),
            allow_approx_ttm=bool(m['allow_approx_ttm']),
            scope=str(m['scope']),
            formula_version=str(m['formula_version']),
            taxonomy_version=str(m['taxonomy_version']),
            accounting_bridge_version=str(m['accounting_bridge_version']),
            input_hash=input_hash,
            manifest_receipt=None,
            statements_by_code=stmts_by_code,
            comparatives_by_code=comps_by_code,
            notes_by_code=notes_by_code,
            restructure_break_dates=dict(m.get('restructure_break_dates') or {}),
            frozen_market_slice=dict(m.get('frozen_market_slice') or {}),
        )
