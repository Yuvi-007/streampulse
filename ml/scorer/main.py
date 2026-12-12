from fastapi import FastAPI
app = FastAPI(title="StreamPulse ML Scorer & Reranker")

@app.get("/health")
def health():
    return {"status": "skeleton_ok", "service": "ml-scorer"}
