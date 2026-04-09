import os
import uvicorn
from fastapi import FastAPI
from src.router import router

app = FastAPI(title="RabbitMQ Katas")
app.include_router(router)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 4000))
    uvicorn.run("src.main:app", host="0.0.0.0", port=port, reload=True)
