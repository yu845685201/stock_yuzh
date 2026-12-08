"""自包含不可变输入清单持久化与离线重放校验（V1.3 §4.6.2 / E03.3 闭环）。

将当次正式计算的：
- 时点与策略参数（cutoff_at, visibility_mode, allow_approx_ttm, scope）
- 全部规则版本号（taxonomy_version, accounting_bridge_version, selection_policy_version, formula_version）
- 锁定的不可变财报发布修订与版本 ID 集合（selected_revisions, selected_stmt_version_ids, selected_note_ids）
- **内嵌的当次行情价格与总股本精确十进制数值切片（frozen_market_slice，5600股约 60~80KB gzip）**
合并序列化计算 input_hash，先落盘至 data/financial_manifests/{p2}/{hash}.manifest.json.gz
并读回验证完整性后，才允许写业务结果表，确保日后行情/股本/公式/新裁定变化不影响离线 100% 重放！
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional


def canonical_manifest_bytes(payload: Dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(',', ':'), default=str).encode('utf-8')


def compute_input_hash(payload: Dict[str, Any]) -> str:
    return hashlib.sha256(canonical_manifest_bytes(payload)).hexdigest()


@dataclass(frozen=True)
class ManifestReceipt:
    input_hash: str
    rel_path: str
    abs_path: Path
    file_bytes: int


class InputManifestStore:
    """自包含不可变输入清单仓库。"""

    def __init__(self, data_root: Path):
        self.data_root = Path(data_root).resolve()
        self.manifests_root = self.data_root / 'financial_manifests'

    def _path_for(self, input_hash: str) -> Path:
        return self.manifests_root / input_hash[:2] / f'{input_hash}.manifest.json.gz'

    def persist(self, manifest_payload: Dict[str, Any]) -> ManifestReceipt:
        """规范化计算 input_hash → 原子落盘 .manifest.json.gz → 读回校验 SHA-256。"""
        raw = canonical_manifest_bytes(manifest_payload)
        input_hash = hashlib.sha256(raw).hexdigest()
        target = self._path_for(input_hash)
        rel_path = str(target.relative_to(self.data_root))

        if target.exists() and target.stat().st_size > 0:
            # 二次校验已存在清单未损坏
            existing_raw = gzip.decompress(target.read_bytes())
            if hashlib.sha256(existing_raw).hexdigest() == input_hash:
                return ManifestReceipt(
                    input_hash=input_hash, rel_path=rel_path,
                    abs_path=target, file_bytes=target.stat().st_size,
                )

        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(target.suffix + f'.{os.getpid()}.tmp')
        try:
            compressed = gzip.compress(raw, compresslevel=6)
            with open(tmp, 'wb') as f:
                f.write(compressed)
                f.flush()
                os.fsync(f.fileno())
            verify_raw = gzip.decompress(tmp.read_bytes())
            if hashlib.sha256(verify_raw).hexdigest() != input_hash:
                raise IOError(f'输入清单读回哈希不一致: {target}')
            tmp.replace(target)
        except Exception:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise

        return ManifestReceipt(
            input_hash=input_hash, rel_path=rel_path,
            abs_path=target, file_bytes=target.stat().st_size,
        )

    def load(self, input_hash: str) -> Dict[str, Any]:
        """按 input_hash 加载自包含清单并强制校验完整性防篡改。"""
        target = self._path_for(input_hash)
        if not target.exists():
            raise FileNotFoundError(f'输入清单不存在: {target}')
        raw = gzip.decompress(target.read_bytes())
        actual = hashlib.sha256(raw).hexdigest()
        if actual != input_hash:
            raise ValueError(f'输入清单完整性校验失败: 期望 {input_hash} 实测 {actual}')
        return json.loads(raw.decode('utf-8'))
