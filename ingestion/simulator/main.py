from fastapi import FastAPI
app = FastAPI(title="StreamPulse Simulator Control API")

@app.get("/health")
def health():
    return {"status": "skeleton_ok", "service": "simulator"}
