import importlib
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter()


@router.get("/api/ping")
async def ping():
    return {"message": "pong"}


def _call_module(kata: str, action: str, payload: dict | None = None) -> JSONResponse:
    try:
        module = importlib.import_module(f"src.{kata}")
        func = getattr(module, action)
        if payload:
            result = func(**payload)
        else:
            result = func()
        return JSONResponse(content={"ok": True, "data": result})
    except ModuleNotFoundError:
        return JSONResponse(status_code=404, content={"ok": False, "error": f"Module '{kata}' not found"})
    except AttributeError:
        return JSONResponse(status_code=404, content={"ok": False, "error": f"Action '{action}' not found in '{kata}'"})
    except Exception as e:
        return JSONResponse(status_code=500, content={"ok": False, "error": str(e)})


@router.get("/api/{kata}/{action}")
async def get_action(kata: str, action: str):
    return _call_module(kata, action)


@router.post("/api/{kata}/{action}")
async def post_action(kata: str, action: str, request: Request):
    payload = await request.json()
    return _call_module(kata, action, payload)
