"""全源不可变原件归档器与存量 345.5 GiB PDF 增量指纹索引（V1.3 §4.4.1 / §4.4.3 / P0-3 闭环）。

核心保证：
1. 所有季度包(.zip)、结构化接口响应(.json.gz)、新下载PDF(.pdf) 100% 落盘内容寻址归档，
   先写 .tmp 并校验可读性与 SHA-256 后原子 rename，禁止“只算哈希不留原件”。
2. 存量 data/financial_pdf/ 下 174,596 份 PDF 原地建增量指纹索引（缓存键 (rel_path, size, mtime_ns)），
   不复制搬迁 345.5 GiB 文件，二次运行对未变文件零重读盘，支持 --max-files 预算与断点续跑。
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ArtifactReceipt:
    """不可变原件落盘凭据。"""

    kind: str                  # gpcw | api_json | pdf
    sha256: str
    rel_path: str
    abs_path: Path
    file_bytes: int
    deduplicated: bool


class ArtifactStore:
    """内容寻址不可变原件归档仓库（data/financial_artifacts/{kind}/sha256/{p2}/{sha}.{ext}）。"""

    def __init__(self, data_root: Path):
        self.data_root = Path(data_root).resolve()
        self.artifacts_root = self.data_root / 'financial_artifacts'

    def _target_path(self, kind: str, sha256_hex: str, ext: str) -> Path:
        return self.artifacts_root / kind / 'sha256' / sha256_hex[:2] / f'{sha256_hex}.{ext}'

    def store_bytes(self, kind: str, raw_bytes: bytes, ext: str, *, compress_gzip: bool = False) -> ArtifactReceipt:
        """将原始字节按内容 SHA-256 原子落盘（同一内容自动去重，不重复写盘）。

        注意：sha256 始终基于原始未压缩字节计算，确保无论是否 gzip 存储内容指纹恒定！
        """
        sha = hashlib.sha256(raw_bytes).hexdigest()
        final_ext = f'{ext}.gz' if compress_gzip and not ext.endswith('.gz') else ext
        target = self._target_path(kind, sha, final_ext)
        rel_path = str(target.relative_to(self.data_root))

        if target.exists() and target.stat().st_size > 0:
            return ArtifactReceipt(
                kind=kind, sha256=sha, rel_path=rel_path,
                abs_path=target, file_bytes=target.stat().st_size, deduplicated=True,
            )

        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(target.suffix + f'.{os.getpid()}.tmp')
        payload = gzip.compress(raw_bytes, compresslevel=6) if compress_gzip else raw_bytes
        try:
            with open(tmp, 'wb') as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            # 读回校验完整性
            read_back = gzip.decompress(tmp.read_bytes()) if compress_gzip else tmp.read_bytes()
            if hashlib.sha256(read_back).hexdigest() != sha:
                raise IOError(f'原件落盘读回 SHA-256 校验不一致: {target}')
            tmp.replace(target)
        except Exception:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise

        return ArtifactReceipt(
            kind=kind, sha256=sha, rel_path=rel_path,
            abs_path=target, file_bytes=target.stat().st_size, deduplicated=False,
        )

    def store_json(self, kind: str, payload: Any) -> ArtifactReceipt:
        """将接口 JSON 规范序列化后按内容去重 gzip 归档（.json.gz）。"""
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
        return self.store_bytes(kind, raw, 'json', compress_gzip=True)

    def read_bytes(self, rel_path: str, expected_sha256: Optional[str] = None) -> bytes:
        """离线读取已归档原件并做 SHA-256 完整性校验。"""
        path = (self.data_root / rel_path).resolve()
        if not path.exists():
            raise FileNotFoundError(f'原件不存在: {path}')
        raw = path.read_bytes()
        data = gzip.decompress(raw) if path.suffix == '.gz' else raw
        if expected_sha256:
            actual = hashlib.sha256(data).hexdigest()
            if actual != expected_sha256:
                raise ValueError(f'原件 SHA-256 损坏: 期望 {expected_sha256} 实测 {actual}')
        return data

    def verify_exists_and_readable(self, rel_path: str, expected_sha256: Optional[str] = None) -> bool:
        try:
            self.read_bytes(rel_path, expected_sha256=expected_sha256)
            return True
        except Exception:
            return False


def sha256_file_stream(path: Path, chunk_size: int = 1024 * 1024) -> str:
    """流式计算大文件 SHA-256（避免大 PDF 一次性读入内存）。"""
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        while True:
            buf = f.read(chunk_size)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


class PdfInventoryIndexer:
    """存量 PDF 原地增量指纹索引器（基于 (rel_path, file_bytes, mtime_ns) 缓存，零重复扫盘）。"""

    def __init__(self, data_root: Path, index_path: Optional[Path] = None):
        self.data_root = Path(data_root).resolve()
        self.pdf_root = self.data_root / 'financial_pdf'
        self.index_path = index_path or (self.data_root / 'financial_artifacts' / 'pdf_inventory_index.json')

    def load_index(self) -> Dict[str, Dict[str, Any]]:
        if not self.index_path.exists():
            return {}
        try:
            return json.loads(self.index_path.read_text(encoding='utf-8'))
        except Exception:
            return {}

    def save_index(self, entries: Dict[str, Dict[str, Any]]) -> None:
        self.index_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.index_path.with_suffix('.tmp')
        tmp.write_text(json.dumps(entries, ensure_ascii=False, sort_keys=True), encoding='utf-8')
        tmp.replace(self.index_path)

    def scan_incremental(
        self,
        max_hash_files: Optional[int] = None,
        reclassify_content: bool = False,
        target_subdirs: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """增量扫描 data/financial_pdf/，未变化文件跳过 SHA-256 计算；支持预算上限与续跑。"""
        from .document_classifier import DocRole, verify_pdf_full_report_content

        index = self.load_index()
        stats = {
            'scanned': 0, 'cached_hits': 0, 'hashed_new': 0,
            'reclassified_non_report': 0, 'budget_stopped': False, 'errors': 0,
        }
        if not self.pdf_root.exists():
            return stats

        dirs = (
            [self.pdf_root / d for d in target_subdirs if (self.pdf_root / d).is_dir()]
            if target_subdirs
            else sorted(p for p in self.pdf_root.iterdir() if p.is_dir())
        )
        hashed_budget = 0
        for d in dirs:
            for pdf in sorted(d.glob('*.pdf')):
                stats['scanned'] += 1
                rel = str(pdf.relative_to(self.data_root))
                st = pdf.stat()
                cached = index.get(rel)
                if (
                    cached is not None
                    and cached.get('file_bytes') == st.st_size
                    and cached.get('mtime_ns') == st.st_mtime_ns
                    and cached.get('sha256')
                    and (not reclassify_content or cached.get('content_role') is not None)
                ):
                    stats['cached_hits'] += 1
                    continue

                if max_hash_files is not None and hashed_budget >= max_hash_files:
                    stats['budget_stopped'] = True
                    break
                try:
                    sha = (
                        cached['sha256']
                        if (cached and cached.get('file_bytes') == st.st_size
                            and cached.get('mtime_ns') == st.st_mtime_ns and cached.get('sha256'))
                        else sha256_file_stream(pdf)
                    )
                    entry: Dict[str, Any] = {
                        'rel_path': rel,
                        'file_bytes': st.st_size,
                        'mtime_ns': st.st_mtime_ns,
                        'sha256': sha,
                    }
                    if reclassify_content:
                        cls = verify_pdf_full_report_content(pdf)
                        entry['content_role'] = cls.role.value
                        entry['content_sub_reason'] = cls.sub_reason
                        entry['pages'] = cls.pages
                        if cls.role != DocRole.FULL_REPORT:
                            stats['reclassified_non_report'] += 1
                    index[rel] = entry
                    stats['hashed_new'] += 1
                    hashed_budget += 1
                except Exception as e:
                    logger.warning(f'PDF 增量索引失败 {rel}: {e}')
                    stats['errors'] += 1
            if stats['budget_stopped']:
                break

        self.save_index(index)
        stats['total_indexed'] = len(index)
        return stats
