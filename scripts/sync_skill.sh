#!/usr/bin/env bash
# 将仓库内唯一权威技能母版 stock_yuzh/skills/stock-analysis-chain 幂等同步至各端目录并校验 SHA-256
# 覆盖：Antigravity (~/.agents/skills)、Codex (~/.codex/skills)、WorkBuddy (~/.workbuddy/skills)、
#       工作区 .workbuddy/skills 与 .zcode/skills（如存在）
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
WS_ROOT="$(cd "${REPO_ROOT}/.." && pwd)"
SRC_DIR="${REPO_ROOT}/skills/stock-analysis-chain"

if [[ ! -f "${SRC_DIR}/SKILL.md" ]]; then
  echo "[error] 权威母版不存在: ${SRC_DIR}/SKILL.md" >&2
  exit 1
fi

TARGETS=(
  "${HOME}/.agents/skills/stock-analysis-chain"
  "${HOME}/.codex/skills/stock-analysis-chain"
  "${HOME}/.workbuddy/skills/stock-analysis-chain"
  "${WS_ROOT}/.workbuddy/skills/stock-analysis-chain"
)

if [[ -d "${WS_ROOT}/.zcode/skills/stock-analysis-chain" ]] || [[ -d "${WS_ROOT}/.zcode" ]]; then
  TARGETS+=("${WS_ROOT}/.zcode/skills/stock-analysis-chain")
fi

SRC_HASH="$(shasum -a 256 "${SRC_DIR}/SKILL.md" | awk '{print $1}')"
echo "母版: ${SRC_DIR}"
echo "SHA256(SKILL.md): ${SRC_HASH}"
echo

for dst in "${TARGETS[@]}"; do
  mkdir -p "${dst}"
  rsync -a --delete \
    --exclude '__pycache__/' \
    --exclude '*.pyc' \
    --exclude '.DS_Store' \
    --exclude '_user_meta.json' \
    "${SRC_DIR}/" "${dst}/"
  DST_HASH="$(shasum -a 256 "${dst}/SKILL.md" | awk '{print $1}')"
  if [[ "${DST_HASH}" != "${SRC_HASH}" ]]; then
    echo "✗ 同步校验失败: ${dst} (${DST_HASH})" >&2
    exit 1
  fi
  echo "✓ 已同步并校验一致: ${dst}"
done

echo
echo "全部 ${#TARGETS[@]} 端同步完成。"
