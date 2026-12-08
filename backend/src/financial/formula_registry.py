"""多版本不可变公式注册表（V1.3 §4.6.2 / E03.3 闭环）。

任何已用于正式发布的 formula_version（如 fin_metrics_v1.0）实现永久冻结；
规则修改必须注册新版本号（如 fin_metrics_v1.1），replay 严格按历史清单指定的
formula_version 动态加载，禁止静默调用最新公式。
"""

from __future__ import annotations

from typing import Any, Callable, Dict

from .metrics import compute_eight_capabilities_v1_0

DEFAULT_FORMULA_VERSION = 'fin_metrics_v1.0'

FORMULA_REGISTRY: Dict[str, Callable[..., Dict[str, Any]]] = {
    'fin_metrics_v1.0': compute_eight_capabilities_v1_0,
}


def get_formula_engine(formula_version: str) -> Callable[..., Dict[str, Any]]:
    """按版本号精确检索不可变公式引擎；未知版本号直接报错拒算，禁止静默回退最新版。"""
    fn = FORMULA_REGISTRY.get(formula_version)
    if fn is None:
        raise KeyError(
            f'未知或已移除的公式版本: {formula_version!r}（已注册版本: {sorted(FORMULA_REGISTRY)}）'
        )
    return fn
