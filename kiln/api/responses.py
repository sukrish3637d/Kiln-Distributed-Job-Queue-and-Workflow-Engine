from typing import Any

import orjson
from starlette.responses import Response


class OrjsonResponse(Response):
    """Fast `orjson`-backed JSON response without FastAPI's deprecated `ORJSONResponse`."""

    media_type = "application/json"

    def render(self, content: Any) -> bytes:
        return orjson.dumps(
            content,
            option=orjson.OPT_NON_STR_KEYS | orjson.OPT_SERIALIZE_NUMPY,
        )
