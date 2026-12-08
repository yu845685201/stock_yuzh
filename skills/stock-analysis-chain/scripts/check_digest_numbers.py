#!/usr/bin/env python3
"""薄包装转发脚本（T5 2026-12-02）：单一真源已迁入仓库 backend/src/review/check_digest.py。"""

from __future__ import annotations

import sys
from pathlib import Path

_BACKEND_DIR = Path('/Users/yuzh/develop/os/os_yuzh/04_工具/stock_yuzh_base/stock_yuzh/backend')
if str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))

from src.review.check_digest import *  # noqa: F401, F403, E402
from src.review.check_digest import main  # noqa: E402

if __name__ == '__main__':
    sys.exit(main())
