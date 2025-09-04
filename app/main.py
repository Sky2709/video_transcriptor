import os
from dotenv import load_dotenv
from fastapi import FastAPI, UploadFile, File
from fastapi.responses import JSONResponse
import uuid
import aiofiles
from celery.result import AsyncResult

# Load environment variables
load_dotenv()

# Directories
UPLOAD_DIR = os.getenv("UPLOAD_DIR", "uploads")
RESULT_DIR = os.getenv("RESULT_DIR", "results")
os.makedirs(UPLOAD_DIR, exist_ok=True)
os.makedirs(RESULT_DIR, exist_ok=True)

# Import celery app + task (lazy load inside Celery worker)
from app.tasks import process_video_task, celery_app

# FastAPI app
app = FastAPI(title="Video -> Transcript -> Summary")

@app.post("/upload-video/")
async def upload_video(file: UploadFile = File(...)):
    video_id = str(uuid.uuid4())
    filename = f"{video_id}.mp4"
    file_path = os.path.join(UPLOAD_DIR, filename)

    async with aiofiles.open(file_path, "wb") as out_file:
        content = await file.read()
        await out_file.write(content)

    # Queue the Celery task
    task = process_video_task.delay(video_id, file_path)
    return {
        "message": "uploaded",
        "video_id": video_id,
        "task_id": task.id
    }

@app.get("/get-summary/{task_id}")
async def get_summary(task_id: str):
    task_result = AsyncResult(task_id, app=celery_app)

    if not task_result.ready():
        return JSONResponse({"status": "processing"}, status_code=202)

    if task_result.successful():
        return task_result.result  # should already have {status, transcript, summary}
    else:
        return {"status": "failed", "error": str(task_result.result)}
