"""Git 版本化 YAML 科目字典、源映射与跨准则合成加载器（V1.3 §4.1.2）。

启动加载 backend/src/financial/taxonomy/*.yaml 并按规范化 JSON 计算内容 SHA-256，
作为不可变 taxonomy_version / accounting_bridge_version 绑定至版本表与输入清单。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

TAXONOMY_DIR = Path(__file__).resolve().parent / 'taxonomy'


def _canonical_sha256(obj: Any) -> str:
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class TaxonomyBundle:
    """冻结的科目字典、源映射与跨准则合成配置包。"""

    taxonomy: Dict[str, Any]
    gpcw_mapping: Dict[str, Any]
    eastmoney_mapping: Dict[str, Any]
    accounting_bridge: Dict[str, Any]
    taxonomy_version: str                 # 16~32 位确定性内容哈希前缀（schema + sha256）
    accounting_bridge_version: str

    @property
    def metrics(self) -> Dict[str, Dict[str, Any]]:
        return self.taxonomy.get('metrics') or {}

    def is_metric_applicable(
        self, metric_code: str, template: str, report_year: Optional[int] = None
    ) -> bool:
        """判断科目在指定行业模板与报告年度下是否适用（用于精确区分 not_applicable）。"""
        meta = self.metrics.get(metric_code)
        if not meta:
            return False
        templates = meta.get('templates') or []
        if template not in templates:
            return False
        eff_year = meta.get('effective_from_year')
        if eff_year is not None and report_year is not None and report_year < int(eff_year):
            return False
        return True

    def core_column_for(self, metric_code: str) -> Optional[str]:
        meta = self.metrics.get(metric_code)
        return meta.get('core_column') if meta else None

    def required_core_metrics(
        self, template: str = 'general', report_year: Optional[int] = None
    ) -> List[str]:
        return [
            code for code in self.metrics
            if self.is_metric_applicable(code, template, report_year)
        ]


@lru_cache(maxsize=4)
def load_taxonomy_bundle(taxonomy_dir: Optional[str] = None) -> TaxonomyBundle:
    """加载并冻结 YAML 字典与源映射包（进程级缓存）。"""
    root = Path(taxonomy_dir) if taxonomy_dir else TAXONOMY_DIR
    tax = yaml.safe_load((root / 'taxonomy_v1.yaml').read_text(encoding='utf-8'))
    gpcw = yaml.safe_load((root / 'mapping_tdx_gpcw_v1.yaml').read_text(encoding='utf-8'))
    em = yaml.safe_load((root / 'mapping_eastmoney_v1.yaml').read_text(encoding='utf-8'))
    bridge = yaml.safe_load((root / 'accounting_bridge_v1.yaml').read_text(encoding='utf-8'))

    tax_hash = _canonical_sha256({'tax': tax, 'gpcw': gpcw, 'em': em})[:16]
    bridge_hash = _canonical_sha256(bridge)[:16]
    return TaxonomyBundle(
        taxonomy=tax,
        gpcw_mapping=gpcw,
        eastmoney_mapping=em,
        accounting_bridge=bridge,
        taxonomy_version=f"tax1:{tax_hash}",
        accounting_bridge_version=f"brg1:{bridge_hash}",
    )
