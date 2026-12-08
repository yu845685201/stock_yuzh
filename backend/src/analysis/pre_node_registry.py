# -*- coding: utf-8 -*-
"""分析链前置数据处理节点注册表（pre_nodes）。

设计定位：
- 既有 ``AnalysisModule`` 为逐股纯函数（只读、产出 CSV 列，见 module_base.py）；
- ``ChainPreNode`` 为链级前置处理节点：在 ``ChainEngine.run()`` 解析锚定日 ``as_of`` 后、
  加载全市场逐股日 K 之前执行一次，专门承担跨股截面数据预处理与持久化落库
  （如按路线 B 正向合成衍生指数写入 ``trade_index_info``），不污染逐股 CSV schema。
"""

from __future__ import annotations

import logging
import time
from abc import ABC, abstractmethod
from typing import Any, ClassVar, Dict, List, Optional, Type

logger = logging.getLogger(__name__)


class ChainPreNode(ABC):
    """链级前置数据处理节点抽象基类。"""

    name: ClassVar[str] = ""
    name_en: ClassVar[str] = ""
    description: ClassVar[str] = ""
    default_params: ClassVar[Dict[str, Any]] = {}

    def __init__(self, params: Optional[Dict[str, Any]] = None):
        merged = dict(self.default_params)
        if params:
            unknown = sorted(set(params) - set(merged))
            if unknown:
                raise ValueError(
                    f"前置节点 {self.name_en} 不支持参数: {', '.join(unknown)}；"
                    f"可用参数: {', '.join(sorted(merged)) or '无'}"
                )
            merged.update(params)
        self.params: Dict[str, Any] = merged

    @abstractmethod
    def run(self, config_manager, as_of: str) -> Dict[str, Any]:
        """执行链级前置数据处理，返回可序列化的执行摘要 dict。"""


class SseExStarIndexPreNode(ChainPreNode):
    """上证剔科创衍生指数合成前置节点（路线 B 沪主板流通市值正向合成 → trade_index_info）。"""

    name: ClassVar[str] = "上证剔科创指数合成"
    name_en: ClassVar[str] = "sse_ex_star_index"
    description: ClassVar[str] = (
        "按沪市主板(600/601/603/605)流通市值正向合成上证剔科创指数(sh.990001)，"
        "幂等补齐至锚定日并写入 trade_index_info 表"
    )
    default_params: ClassVar[Dict[str, Any]] = {
        "ts_code": None,
        "code": None,
        "name": None,
        "base_date": None,
        "base_point": None,
        "min_listed_days": None,
        "fast_entry_top_n": None,
        "fast_entry_days": None,
        "dry_run": False,
    }

    def run(self, config_manager, as_of: str) -> Dict[str, Any]:
        from ..sync.derived_index_manager import SseExStarIndexBuilder

        started = time.monotonic()
        spec_overrides = {
            k: v for k, v in self.params.items()
            if k != "dry_run" and v is not None
        }
        builder = SseExStarIndexBuilder(
            config_manager=config_manager,
            spec=spec_overrides or None,
        )
        res = builder.ensure_up_to_date(
            as_of=as_of,
            dry_run=bool(self.params.get("dry_run", False)),
        )
        stats = res.get("stats") or {}
        return {
            "name": self.name,
            "name_en": self.name_en,
            "success": bool(res.get("success")),
            "ts_code": res.get("ts_code"),
            "index_name": res.get("index_name"),
            "rows": int(stats.get("rows", 0)),
            "last_date": stats.get("last_date"),
            "last_close": stats.get("last_close"),
            "last_change_rate": stats.get("last_change_rate"),
            "errors": list(res.get("errors") or []),
            "duration_seconds": round(time.monotonic() - started, 2),
        }


#: 已注册前置节点映射（name_en → 类）
PRE_NODE_REGISTRY: Dict[str, Type[ChainPreNode]] = {
    SseExStarIndexPreNode.name_en: SseExStarIndexPreNode,
}


def available_pre_nodes() -> List[str]:
    return sorted(PRE_NODE_REGISTRY)


def build_pre_node(name_en: str, params: Optional[Dict[str, Any]] = None) -> ChainPreNode:
    cls = PRE_NODE_REGISTRY.get(name_en)
    if cls is None:
        available = ", ".join(available_pre_nodes()) or "（无）"
        raise ValueError(f"未知前置节点: {name_en}；可用前置节点: {available}")
    return cls(params)
