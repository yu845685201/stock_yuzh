"""链配置解析（方案 §3.4）。

``chains/`` 下一个 YAML 一条链，**无默认链**——``analyze run`` 必须显式指定
``--chain`` 或 ``--modules``，否则报错退出。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from .env_assembly import ENV_ASSEMBLERS
from .lookback import Lookback

CHAINS_DIR = Path(__file__).resolve().parent / "chains"


@dataclass
class ModuleSpec:
    """链中的一个模块条目。"""

    name_en: str
    params: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ChainConfig:
    """一条分析链。"""

    chain: str
    description: str = ""
    #: 分析窗口：锚定日往前加载多久的日 K 线。默认 1 年（见 lookback.py）
    lookback: Lookback = field(default_factory=Lookback.default)
    #: 链级前置数据处理节点（在加载全市场逐股日 K 之前执行一次，如衍生指数合成写库）
    pre_nodes: List[ModuleSpec] = field(default_factory=list)
    modules: List[ModuleSpec] = field(default_factory=list)
    #: 数据域（整合方案 §1.3）：a_share（默认） / overseas_indices / overseas_stocks
    domain: str = "a_share"
    #: 截面环境装配（env_assembly.assemble_env）：None（默认，不装配）/
    #: 字符串或字符串列表（a_share_candidates 候选查表 / a_share_valuation
    #: 个股估值摘要；多个装配依序合并进 ctx.upstream）
    env: Optional[object] = None
    source_path: Optional[Path] = None

    def env_list(self) -> List[str]:
        """env 装配标识列表（空 = 不装配）。"""
        if not self.env:
            return []
        if isinstance(self.env, str):
            return [self.env]
        return [str(x) for x in self.env]


def _parse_env(raw) -> Optional[List[str]]:
    """env 字段规范化：None / 字符串 / 字符串列表 → Optional[List[str]]。"""
    if not raw:
        return None
    if isinstance(raw, str):
        return [raw]
    if isinstance(raw, (list, tuple)):
        return [str(x) for x in raw if x]
    raise ValueError(f"链配置 env 字段类型非法: {type(raw).__name__}（支持字符串或列表）")


def list_chain_files(chains_dir: Path = CHAINS_DIR) -> List[Path]:
    if not chains_dir.exists():
        return []
    return sorted(p for p in chains_dir.glob("*.yaml") if p.is_file())


def list_chains(chains_dir: Path = CHAINS_DIR) -> List[ChainConfig]:
    """加载 ``chains/`` 下全部链配置。"""
    return [load_chain(path.stem, chains_dir) for path in list_chain_files(chains_dir)]


def load_chain(name: str, chains_dir: Path = CHAINS_DIR) -> ChainConfig:
    """按链名加载 ``chains/<name>.yaml``。未知链名直接报错。"""
    if not name or not str(name).strip():
        raise ValueError("链名不能为空")
    path = chains_dir / f"{name}.yaml"
    if not path.exists():
        available = ", ".join(p.stem for p in list_chain_files(chains_dir)) or "（无）"
        raise ValueError(f"未知分析链: {name}；可用链: {available}")

    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}

    chain = ChainConfig(
        chain=str(raw.get("chain") or name),
        description=str(raw.get("description") or ""),
        lookback=Lookback.parse(raw["lookback"]) if "lookback" in raw else Lookback.default(),
        domain=str(raw.get("domain") or "a_share"),
        env=_parse_env(raw.get("env")),
        source_path=path,
    )
    # env 非法值加载即报错（防拼错静默空装配）
    for env_name in chain.env_list():
        if env_name not in ENV_ASSEMBLERS:
            raise ValueError(
                f"链配置 {path} 的 env 非法: {env_name}"
                f"（可用: {', '.join(ENV_ASSEMBLERS)} 或不配置）"
            )
    if chain.domain not in ("a_share", "overseas_indices", "overseas_stocks"):
        raise ValueError(
            f"链配置 {path} 的 domain 非法: {chain.domain}"
            f"（可用: a_share / overseas_indices / overseas_stocks）"
        )

    pre_nodes = raw.get("pre_nodes")
    if pre_nodes is not None:
        if not isinstance(pre_nodes, list):
            raise ValueError(f"链配置 {path} 的 pre_nodes 必须是列表")
        for idx, item in enumerate(pre_nodes):
            if isinstance(item, str):
                chain.pre_nodes.append(ModuleSpec(name_en=item))
                continue
            if not isinstance(item, dict) or "name" not in item:
                raise ValueError(
                    f"链配置 {path} 第 {idx + 1} 个前置节点条目格式非法: {item!r}"
                )
            params = item.get("params") or {}
            if not isinstance(params, dict):
                raise ValueError(
                    f"链配置 {path} 前置节点 {item['name']} 的 params 必须是映射"
                )
            chain.pre_nodes.append(
                ModuleSpec(name_en=str(item["name"]), params=dict(params))
            )

    modules = raw.get("modules")
    if not isinstance(modules, list) or not modules:
        raise ValueError(f"链配置 {path} 的 modules 必须是非空列表")

    for idx, item in enumerate(modules):
        if isinstance(item, str):
            chain.modules.append(ModuleSpec(name_en=item))
            continue
        if not isinstance(item, dict) or "name" not in item:
            raise ValueError(f"链配置 {path} 第 {idx + 1} 个模块条目格式非法: {item!r}")
        params = item.get("params") or {}
        if not isinstance(params, dict):
            raise ValueError(f"链配置 {path} 模块 {item['name']} 的 params 必须是映射")
        chain.modules.append(ModuleSpec(name_en=str(item["name"]), params=dict(params)))

    _validate(chain, chains_dir)
    return chain


def parse_modules_option(option: str) -> List[ModuleSpec]:
    """解析 ``--modules a,b`` 临时链。"""
    names = [n.strip() for n in str(option).split(",") if n.strip()]
    if not names:
        raise ValueError("--modules 不能为空")
    return [ModuleSpec(name_en=n) for n in names]


def _validate(chain: ChainConfig, chains_dir: Path) -> None:
    """启动即校验：链名/前置节点/模块名/参数非法一律报错退出，不静默跳过（§3.4）。"""
    from .module_registry import build, load_registry
    from .pre_node_registry import PRE_NODE_REGISTRY, build_pre_node

    seen_pre = set()
    for spec in chain.pre_nodes:
        if spec.name_en in seen_pre:
            raise ValueError(f"链 {chain.chain} 中前置节点 {spec.name_en} 重复配置")
        seen_pre.add(spec.name_en)
        if spec.name_en not in PRE_NODE_REGISTRY:
            available = ", ".join(sorted(PRE_NODE_REGISTRY)) or "（无）"
            raise ValueError(
                f"链 {chain.chain} 引用了未知前置节点: {spec.name_en}；可用前置节点: {available}"
            )
        build_pre_node(spec.name_en, spec.params)

    registry = load_registry()
    seen = set()
    for spec in chain.modules:
        if spec.name_en in seen:
            raise ValueError(f"链 {chain.chain} 中模块 {spec.name_en} 重复配置")
        seen.add(spec.name_en)
        if spec.name_en not in registry:
            available = ", ".join(sorted(registry)) or "（无）"
            raise ValueError(
                f"链 {chain.chain} 引用了未知模块: {spec.name_en}；可用模块: {available}"
            )
        build(spec.name_en, spec.params)  # 参数校验（未知参数会抛错）


def available_chain_names(chains_dir: Path = CHAINS_DIR) -> List[str]:
    return [p.stem for p in list_chain_files(chains_dir)]
