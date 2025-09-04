This project provides an API to upload a video, transcribe its audio using OpenAI Whisper, and summarize the transcript using a HuggingFace model. It uses FastAPI for the web API and Celery for background processing.

Features
Upload video files via API
Extract audio and transcribe using Whisper (supports multilingual)
Summarize transcript using HuggingFace transformers
Asynchronous processing with Celery and Redis
Requirements
Python 3.8+
FFmpeg (must be installed and in your PATH)
Redis (for Celery broker and backend)
Installation
1. Clone the repository:
git clone https://github.com/Sky2709/video_transcriptor.git
cd video_pipeline

2. Create and activate a virtual environment:
python -m venv venv
# On Windows:
venv\Scripts\activate
# On Linux/Mac:
source venv/bin/activate

3. Install dependencies:
pip install -r requirements.txt

4. Set up environment variables (optional): Create a .env file in the root directory and set:
UPLOAD_DIR=uploads
RESULT_DIR=results
CELERY_BROKER_URL=redis://localhost:6379/0
CELERY_RESULT_BACKEND=redis://localhost:6379/0

5. Start Redis server (if not already running).

Usage
1. Start the Celery worker
celery -A app.tasks worker --loglevel=info --pool=threads --concurrency=1

2. Start the FastAPI server
uvicorn app.main:app --reload

3. API Endpoints
POST /upload-video/

Upload a video file.
Returns: video_id, task_id

GET /get-summary/{task_id}
Get the status and result (transcript, summary) for a task.

Notes
The first run will download large ML models (Whisper, BART) and may take several minutes.
Make sure you have enough disk space and a stable internet connection for model downloads.
Results are saved in the results/ directory as JSON files.
