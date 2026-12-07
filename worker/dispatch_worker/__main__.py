"""支持 python -m dispatch_worker。"""

import sys

from .main import main

if __name__ == "__main__":
    sys.exit(main())
