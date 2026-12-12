from fastapi import FastAPI
app = FastAPI(title="StreamPulse Backend API")

@app.get("/api/health")
def health():
    return {"status": "skeleton_ok", "service": "backend"}
