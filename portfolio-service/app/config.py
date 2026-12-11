from decimal import Decimal
import os
import re

DATABASE_URL = os.environ["DATABASE_URL"]
USERS_SERVICE_URL = os.environ["USERS_SERVICE_URL"]
INITIAL_CASH = Decimal(os.getenv("INITIAL_CASH", "10000.000000"))
GRPC_PORT = int(os.getenv("GRPC_PORT", "50051"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "3.0"))

SYMBOL_REGEX = re.compile(r"^[A-Z0-9.\-]{1,15}$")