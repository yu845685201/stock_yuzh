"""财报结构化数据领域包（V1.3 规格修订版）。

集中管理：
- 五态值语义与强类型契约（contracts）
- Git 版本化 YAML 科目字典、源映射与跨准则合成配置（taxonomy）
- 全源内容寻址不可变归档与存量 PDF 增量指纹索引（artifacts）
- 两级短季报安全公告角色分类与表头复验（document_classifier）
- 动态源精度勾稽、topic×scope 附注校验矩阵与法定分母（quality）
- 五态安全算术、TTM 四级状态机与多版本公式注册表（formula_registry / metrics）
- 自包含输入清单与统一时点读取器（manifest / repository）
- 年报/半年报附注 PDF 靶向提取器（pdf_note_extractor）
"""

from .contracts import (
    AnchorCheckStatus,
    DocRole,
    IndustryTemplate,
    NoteAvailability,
    PrecisionClass,
    TtmStatus,
    ValidationProfile,
    ValueStatus,
    VisibilityMode,
)

__all__ = [
    'AnchorCheckStatus',
    'DocRole',
    'IndustryTemplate',
    'NoteAvailability',
    'PrecisionClass',
    'TtmStatus',
    'ValidationProfile',
    'ValueStatus',
    'VisibilityMode',
]
