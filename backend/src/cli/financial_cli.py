"""财报结构化数据专属 CLI 命令组（V1.3 §5）。

提供延迟导入的只读探路、Hotfix 止血、存量 PDF 增量指纹索引、五表采集发布与离线重放入口：
- financial hotfix-sync       P0-Hotfix 季度包同步 + 受控兼容投射 + 精确披露日回填 + 倒签清洗
- financial ingest-gpcw       通达信 GPCW 季度包结构化入五表（归档 .zip + 两阶段发布）
- financial ingest-em         东方财富元级三表 + 主营分部 + 审计意见入五表（归档 .json.gz）
- financial index-pdfs        存量 345.5 GiB PDF 原地增量指纹索引与非正文角色重判
- financial replay            按自包含 input_hash 100% 离线确定性重放八大指标
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

import click


@click.group(name='financial')
@click.pass_context
def financial_group(ctx):
    """财报结构化数据 V1.3 采集、索引、发布与重放命令组"""
    ctx.ensure_object(dict)


@financial_group.command('hotfix-sync')
@click.option('--periods', default=None, help='逗号分隔报告期 YYYYMMDD（缺省最新 8 期）')
@click.option('--cleanup-backdated', is_flag=True, help='同步执行存量公告版本倒签清洗（备份+标 legacy_unknown）')
@click.option('--dry-run', is_flag=True, help='仅演练不落库')
@click.pass_context
def hotfix_sync(ctx, periods: Optional[str], cleanup_backdated: bool, dry_run: bool):
    """P0-Hotfix：季度包入版本表 → 受控投射旧主表 → 精确披露日回填"""
    from src.sync.financial_version_manager import FinancialVersionManager

    cm = ctx.obj['config_manager']
    mgr = FinancialVersionManager(cm)
    if cleanup_backdated and not dry_run:
        clean_res = mgr.db.cleanup_backdated_announcement_versions()
        click.echo(f'存量倒签清洗: {json.dumps(clean_res, ensure_ascii=False)}')
    p_list = [p.strip() for p in periods.split(',') if p.strip()] if periods else None
    res = mgr.run_gpcw_hotfix_sync(periods=p_list, dry_run=dry_run)
    click.echo(json.dumps(res, ensure_ascii=False, indent=2, default=str))


@financial_group.command('ingest-gpcw')
@click.option('--period', required=True, help='报告期 YYYYMMDD，如 20260930')
@click.option('--codes', default=None, help='逗号分隔股票代码（缺省全市场）')
@click.option('--dry-run', is_flag=True, help='仅解析校验不写库')
@click.pass_context
def ingest_gpcw(ctx, period: str, codes: Optional[str], dry_run: bool):
    """L1 通达信季度包结构化入五表（含原件 .zip 归档与两阶段提交后确认发布）"""
    from src.sync.financial_structured_manager import FinancialStructuredManager

    cm = ctx.obj['config_manager']
    mgr = FinancialStructuredManager(cm)
    code_list = [c.strip() for c in codes.split(',') if c.strip()] if codes else None
    res = mgr.ingest_gpcw_period(period, codes=code_list, dry_run=dry_run)
    click.echo(json.dumps(res, ensure_ascii=False, indent=2, default=str))


@financial_group.command('ingest-em')
@click.option('--codes', required=True, help='逗号分隔股票代码，如 sh.688110,sz.000001')
@click.option('--max-periods', default=8, type=int, help='拉取最新报告期数（默认 8）')
@click.option('--no-segments', is_flag=True, help='跳过主营业务分部抓取')
@click.option('--dry-run', is_flag=True, help='仅抓取校验不写库')
@click.pass_context
def ingest_em(ctx, codes: str, max_periods: int, no_segments: bool, dry_run: bool):
    """L2 东方财富元级精度三表、主营分部与审计意见入五表"""
    from src.sync.financial_structured_manager import FinancialStructuredManager

    cm = ctx.obj['config_manager']
    mgr = FinancialStructuredManager(cm)
    results = []
    for c in [x.strip() for x in codes.split(',') if x.strip()]:
        results.append(mgr.ingest_eastmoney_stock(
            c, max_periods=max_periods, include_segments=not no_segments, dry_run=dry_run
        ))
    click.echo(json.dumps(results, ensure_ascii=False, indent=2, default=str))


@financial_group.command('index-pdfs')
@click.option('--max-files', default=5000, type=int, help='单次最多新计算哈希的文件数预算')
@click.option('--reclassify/--no-reclassify', default=True, help='是否复验内容识别非正文误收')
@click.pass_context
def index_pdfs(ctx, max_files: int, reclassify: bool):
    """存量 PDF 原地增量指纹索引与非正文角色重判（零文件搬迁，支持断点续跑）"""
    from src.sync.financial_structured_manager import FinancialStructuredManager

    cm = ctx.obj['config_manager']
    mgr = FinancialStructuredManager(cm)
    res = mgr.index_existing_pdfs(max_hash_files=max_files, reclassify_content=reclassify)
    click.echo(json.dumps(res, ensure_ascii=False, indent=2, default=str))


@financial_group.command('replay')
@click.option('--input-hash', required=True, help='自包含清单 SHA-256 input_hash')
@click.option('--code', default=None, help='只输出单股结果（缺省输出汇总）')
@click.pass_context
def replay(ctx, input_hash: str, code: Optional[str]):
    """基于自包含 .manifest.json.gz 离线 100% 确定性重放历史指标"""
    from src.database import DatabaseConnection
    from src.financial.repository import FinancialReadRepository

    cm = ctx.obj['config_manager']
    cfg = cm.load_config()
    data_root = Path((cfg.get('storage') or {}).get('data_dir') or Path(__file__).resolve().parents[3] / 'data')
    repo = FinancialReadRepository(DatabaseConnection(cm), data_root=data_root)
    bundle = repo.replay(input_hash)
    if code:
        out = bundle.compute_capabilities(code)
    else:
        all_res = bundle.compute_all()
        out = {
            'input_hash': bundle.input_hash,
            'cutoff_at': bundle.cutoff_at.isoformat(),
            'visibility_mode': bundle.visibility_mode.value,
            'formula_version': bundle.formula_version,
            'stocks_computed': len(all_res),
        }
    click.echo(json.dumps(out, ensure_ascii=False, indent=2, default=str))
