# app/tasks.py
import os
import re
import json
from celery import Celery
from moviepy.editor import VideoFileClip

# Lazy model loading
whisper_model = None
summarizer = None

# Celery app config
celery_app = Celery(
    "worker",
    broker=os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/0"),
    backend=os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/0"),
)

# Celery config (safe defaults for small machines / Windows)
celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    worker_concurrency=1,   # safe default
    task_track_started=True,
    worker_pool="threads",  # threads on Windows
    worker_pool_restarts=True,
)


def load_models():
    """
    Lazy-load Whisper + Summarizer models.
    """
    global whisper_model, summarizer

    if whisper_model is None:
        import whisper
        print("[DEBUG] Loading Whisper medium model...")
        whisper_model = whisper.load_model("medium")  # multilingual accuracy
        print("[DEBUG] Whisper model loaded.")

    if summarizer is None:
        from transformers import pipeline
        print("[DEBUG] Loading multilingual summarizer (mT5 XLSum)...")
        summarizer = pipeline(
            "summarization", model="csebuetnlp/mT5_multilingual_XLSum"
        )
        print("[DEBUG] Summarizer model loaded.")


@celery_app.task(bind=True)
def process_video_task(self, video_id: str, file_path: str):
    """
    Step 1. Extract audio from video
    Step 2. Run Whisper transcription
    Step 3. Summarize transcript
    Step 4. Save result in results/<video_id>.json
    """
    try:
        print(f"[DEBUG] Task started for video_id={video_id}, file_path={file_path}")
        results_dir = os.getenv("RESULT_DIR", "results")
        os.makedirs(results_dir, exist_ok=True)
        result_file = os.path.join(results_dir, f"{video_id}.json")

        # --- Step 1. Extract audio ---
        print("[DEBUG] Extracting audio from video...")
        self.update_state(state="PROGRESS", meta={"step": "extracting audio"})
        video = VideoFileClip(file_path)
        audio_path = os.path.join(results_dir, f"{video_id}.wav")

        if not os.path.exists(audio_path):
            video.audio.write_audiofile(
                audio_path,
                logger=None,
                verbose=False,
                codec="pcm_s16le",  # uncompressed
                ffmpeg_params=[
                    "-ar", "16000",  # 16kHz sample rate
                    "-ac", "1"       # mono
                ],
            )
        video.close()
        print(f"[DEBUG] Audio extracted to {audio_path}")

        # --- Step 2. Transcription ---
        print("[DEBUG] Loading models and transcribing audio...")
        self.update_state(state="PROGRESS", meta={"step": "transcribing"})
        load_models()

        result = whisper_model.transcribe(
            audio_path,
            language=None,       # auto-detect Hindi/English
            task="transcribe",   # keep original language
            word_timestamps=True,
            fp16=False,
            temperature=0.0,
            beam_size=5,
            best_of=5,
        )

        segments = [seg["text"].strip() for seg in result.get("segments", [])]
        transcript = " ".join(segments).strip() if segments else result["text"].strip()

        print(f"[DEBUG] Transcription complete. Length={len(transcript)} chars")

        # --- Step 3. Summarization ---
        print("[DEBUG] Summarizing transcript...")
        self.update_state(state="PROGRESS", meta={"step": "summarizing"})

        if len(transcript.split()) > 20:
            try:
                summary = summarizer(
                    transcript,
                    max_length=80,   # tuned for ~1-min clips
                    min_length=20,
                    do_sample=False,
                )[0]["summary_text"]
            except Exception as e:
                print(f"[ERROR] Summarizer failed: {e}, falling back to extractive")
                sentences = re.split(r"[.!?।]", transcript)
                sentences = [s.strip() for s in sentences if s.strip()]
                if len(sentences) >= 2:
                    summary = f"{sentences[0]} ... {sentences[-1]}"
                else:
                    summary = transcript
        else:
            summary = transcript

        print(f"[DEBUG] Summarization complete. Length={len(summary)} chars")

        # --- Step 4. Save Results ---
        result_data = {
            "status": "completed",
            "transcript": transcript,
            "summary": summary,
        }

        with open(result_file, "w", encoding="utf-8") as f:
            json.dump(result_data, f, indent=2, ensure_ascii=False)

        print(f"[DEBUG] Results saved to {result_file}")
        return result_data

    except Exception as e:
        print(f"[ERROR] Exception in process_video_task: {e}")
        return {"status": "failed", "error": str(e)}




# # app/tasks.py
# import os
# from celery import Celery
# from moviepy.editor import VideoFileClip

# # Lazy model loading (import only when needed)
# whisper_model = None
# summarizer = None

# # Celery app config
# celery_app = Celery(
#     "worker",
#     broker=os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/0"),
#     backend=os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/0"),
# )

# # Celery config (safe defaults for small machines)
# celery_app.conf.update(
#     task_serializer="json",
#     result_serializer="json",
#     accept_content=["json"],
#     worker_concurrency=1,   # force single worker (equivalent to --concurrency=1)
#     task_track_started=True,
#     # Windows-specific fixes for permission issues
#     worker_pool="threads",  # Use threads instead of processes on Windows
#     worker_pool_restarts=True,
# )


# def load_models():
#     """
#     Load heavy models lazily when first needed.
#     """
#     global whisper_model, summarizer
#     if whisper_model is None:
#         import whisper
#         print("[DEBUG] Loading Whisper model...")
#         # Use native whisper library - much faster and more reliable
#         # Small model for better accuracy with Hindi/English mixed content
#         whisper_model = whisper.load_model("medium")  # Better accuracy for multilingual
#         print("[DEBUG] Whisper model loaded.")

#     if summarizer is None:
#         # Skip loading heavy summarizer to avoid memory issues
#         # We'll use simple extractive summarization instead
#         summarizer = "facebook/bart-large-cnn"  # Flag to use simple summarization
#         print("[DEBUG] Using simple extractive summarization (no model loading).")


# @celery_app.task(bind=True)
# def process_video_task(self, video_id: str, file_path: str):
#     """
#     Step 1. Extract audio from video
#     Step 2. Run Whisper transcription
#     Step 3. Summarize transcript
#     Step 4. Save result in results/<video_id>.json
#     """
#     try:
#         print(f"[DEBUG] Task started for video_id={video_id}, file_path={file_path}")
#         results_dir = os.getenv("RESULT_DIR", "results")
#         os.makedirs(results_dir, exist_ok=True)
#         result_file = os.path.join(results_dir, f"{video_id}.json")

#         # Extract audio from video
#         print("[DEBUG] Extracting audio from video...")
#         self.update_state(state="PROGRESS", meta={"step": "extracting audio"})
#         video = VideoFileClip(file_path)
#         audio_path = os.path.join(results_dir, f"{video_id}.wav")
        
#         # Extract with better quality settings and audio enhancement
#         video.audio.write_audiofile(
#             audio_path, 
#             logger=None,
#             verbose=False,
#             codec='pcm_s16le',  # Uncompressed audio for better quality
#             ffmpeg_params=[
#                 '-ar', '16000',  # 16kHz sample rate (Whisper's preferred)
#                 '-af', 'volume=2.0,highpass=f=80,lowpass=f=8000',  # Boost volume and filter noise
#                 '-ac', '1'  # Convert to mono for better processing
#             ]
#         )
        
#         # Check audio duration
#         audio_duration = video.audio.duration
#         video_duration = video.duration
#         print(f"[DEBUG] Video duration: {video_duration}s, Audio duration: {audio_duration}s")
        
#         video.close()
#         print(f"[DEBUG] Audio extracted to {audio_path}")
        
#         # Verify audio file size and duration
#         audio_file_size = os.path.getsize(audio_path)
#         print(f"[DEBUG] Audio file size: {audio_file_size} bytes")
        
#         # Quick check with librosa if available, otherwise use moviepy
#         try:
#             import librosa
#             y, sr = librosa.load(audio_path, sr=None)
#             actual_duration = len(y) / sr
#             print(f"[DEBUG] Actual audio duration from file: {actual_duration}s")
#         except ImportError:
#             print("[DEBUG] librosa not available, skipping audio verification")

#         # Transcribe
#         print("[DEBUG] Loading models and transcribing audio...")
#         self.update_state(state="PROGRESS", meta={"step": "transcribing"})
#         load_models()  # Lazy load here
#         print("[DEBUG] Running Whisper transcription...")
        
#         # Use native whisper with settings optimized for complete transcription
#         result = whisper_model.transcribe(
#             audio_path, 
#             language=None,  # Auto-detect language (better than forcing Hindi)
#             task="transcribe",  # Don't translate, preserve original language
#             verbose=True,  # Enable verbose to see what's happening
#             word_timestamps=True,  # Get detailed timing info
#             fp16=False,  # Better compatibility on CPU
#             temperature=0.0,  # More deterministic results
#             beam_size=5,  # Better accuracy
#             best_of=5,  # Multiple attempts for better results
#             condition_on_previous_text=True,  # Better context for long audio
#             no_speech_threshold=0.2,  # Much more sensitive to catch quiet speech
#             logprob_threshold=-1.5,  # Less aggressive filtering
#             compression_ratio_threshold=2.4,  # Allow some repetitive content
#             # Remove initial_prompt to avoid hallucination
#         )
#         transcript = result["text"].strip()
        
#         # Debug: Check if we got segments for detailed analysis
#         if "segments" in result:
#             print(f"[DEBUG] Found {len(result['segments'])} segments")
#             total_segment_duration = sum(seg.get('end', 0) - seg.get('start', 0) for seg in result['segments'])
#             print(f"[DEBUG] Total segment duration: {total_segment_duration}s")
            
#             # Always try segment-based reconstruction for more complete results
#             segment_texts = [seg.get('text', '').strip() for seg in result['segments'] if seg.get('text', '').strip()]
#             full_transcript = ' '.join(segment_texts).strip()
            
#             print(f"[DEBUG] Main transcript length: {len(transcript)}")
#             print(f"[DEBUG] Segment-based transcript length: {len(full_transcript)}")
            
#             # Use the longer transcript
#             if len(full_transcript) > len(transcript):
#                 print(f"[DEBUG] Using segment-based transcript (more complete)")
#                 transcript = full_transcript
            
#             # Debug: Show last few segments and check for gaps
#             if len(result['segments']) > 0:
#                 last_segment = result['segments'][-1]
#                 print(f"[DEBUG] Last segment: {last_segment.get('text', '')} (end: {last_segment.get('end', 0)}s)")
                
#                 # Check for significant gaps between segments
#                 gaps = []
#                 for i in range(1, len(result['segments'])):
#                     prev_end = result['segments'][i-1].get('end', 0)
#                     curr_start = result['segments'][i].get('start', 0)
#                     gap = curr_start - prev_end
#                     if gap > 5.0:  # Gap longer than 5 seconds
#                         gaps.append((prev_end, curr_start, gap))
#                         print(f"[DEBUG] Found gap: {prev_end:.1f}s to {curr_start:.1f}s ({gap:.1f}s)")
                
#                 # If we have significant gaps, try with more aggressive settings
#                 if gaps and sum(gap[2] for gap in gaps) > 10:  # More than 10s total gaps
#                     print("[DEBUG] Significant gaps detected, retrying with more aggressive settings...")
#                     result_aggressive = whisper_model.transcribe(
#                         audio_path,
#                         language=None,
#                         task="transcribe",
#                         verbose=False,
#                         no_speech_threshold=0.1,  # Very sensitive
#                         logprob_threshold=-2.0,  # Very permissive
#                         compression_ratio_threshold=3.0,
#                         temperature=0.2,  # Slightly higher for variety
#                         condition_on_previous_text=False
#                     )
                    
#                     # Compare results and use the more complete one
#                     if "segments" in result_aggressive:
#                         aggressive_duration = sum(seg.get('end', 0) - seg.get('start', 0) for seg in result_aggressive['segments'])
#                         original_duration = sum(seg.get('end', 0) - seg.get('start', 0) for seg in result['segments'])
                        
#                         print(f"[DEBUG] Original coverage: {original_duration:.1f}s, Aggressive coverage: {aggressive_duration:.1f}s")
                        
#                         if aggressive_duration > original_duration * 1.2:  # 20% more coverage
#                             print("[DEBUG] Using aggressive transcription (better coverage)")
#                             result = result_aggressive
#                             transcript = result["text"].strip()
#         else:
#             print("[DEBUG] No segments found in result")
        
#         # Clean up repetitive text and artifacts
#         import re
        
#         # Check for hallucination patterns
#         words = transcript.split()
#         if len(words) > 5:
#             # Count most common phrases
#             from collections import Counter
#             word_counts = Counter(words)
#             most_common_word, count = word_counts.most_common(1)[0]
            
#             # If a single word/phrase appears more than 50% of the time, it's likely hallucination
#             if count > len(words) * 0.5:
#                 print(f"[DEBUG] Detected possible hallucination: '{most_common_word}' appears {count}/{len(words)} times")
#                 # Try without language forcing
#                 print("[DEBUG] Retrying transcription without language constraint...")
#                 result_retry = whisper_model.transcribe(
#                     audio_path,
#                     language=None,
#                     task="transcribe",
#                     verbose=False,
#                     temperature=0.2,  # Slightly higher temperature for variety
#                     no_speech_threshold=0.6,  # Standard threshold
#                     condition_on_previous_text=False  # Don't use previous context
#                 )
#                 transcript_retry = result_retry["text"].strip()
                
#                 # Use retry result if it's different and not repetitive
#                 retry_words = transcript_retry.split()
#                 if len(retry_words) > 0:
#                     retry_word_counts = Counter(retry_words)
#                     retry_most_common, retry_count = retry_word_counts.most_common(1)[0]
#                     if retry_count <= len(retry_words) * 0.3:  # Less repetitive
#                         print("[DEBUG] Using retry transcription (less repetitive)")
#                         transcript = transcript_retry
#                         result = result_retry  # Update result for segment analysis
        
#         # Remove excessive repetition of phrases
#         transcript = re.sub(r'(\b\w+\b)(\s+\1){3,}', r'\1', transcript)
#         # Remove excessive whitespace
#         transcript = re.sub(r'\s+', ' ', transcript)
        
#         # Fix common Hindi-English transcription issues
#         transcript = transcript.replace("copy-carned", "copy kar ke")
#         transcript = transcript.replace("copy-cararned", "copy kar ke")
#         transcript = transcript.replace("Y-Commonator", "Y Combinator")
#         transcript = transcript.replace("be to list", "BetaList")
#         transcript = transcript.replace("venture-be", "VentureBeat")
        
#         print(f"[DEBUG] Transcription complete. Transcript length: {len(transcript)}")

#         # Summarize with better handling
#         print("[DEBUG] Summarizing transcript...")
#         self.update_state(state="PROGRESS", meta={"step": "summarizing"})
        
#         # Detect if content is primarily Hindi
#         import unicodedata
#         hindi_chars = sum(1 for char in transcript if unicodedata.name(char, '').startswith('DEVANAGARI'))
#         total_chars = len([c for c in transcript if c.isalpha()])
#         is_hindi_content = hindi_chars > (total_chars * 0.3) if total_chars > 0 else False
        
#         print(f"[DEBUG] Hindi content detected: {is_hindi_content} ({hindi_chars}/{total_chars} Hindi chars)")
        
#         # Only summarize if transcript is long enough
#         if len(transcript.split()) > 20:
#             # Use simple extractive summarization for all content to avoid memory issues
#             sentences = transcript.split('।')  # Hindi sentence delimiter
#             if len(sentences) < 2:
#                 sentences = transcript.split('.')  # Fallback to English delimiter
            
#             # Clean empty sentences
#             sentences = [s.strip() for s in sentences if s.strip()]
            
#             if len(sentences) >= 3:
#                 # Take first, middle, and last sentences
#                 middle_idx = len(sentences) // 2
#                 summary = f"{sentences[0]}। {sentences[middle_idx]}। {sentences[-1]}"
#             elif len(sentences) >= 2:
#                 # Take first and last sentences
#                 summary = f"{sentences[0]}। {sentences[-1]}"
#             else:
#                 # Just truncate if no clear sentences
#                 summary = transcript[:200] + "..." if len(transcript) > 200 else transcript
#         else:
#             summary = "Transcript too short for meaningful summarization."
            
#         print("[DEBUG] Summarization complete.")

#         # Save results
#         result = {
#             "status": "completed",
#             "transcript": transcript,
#             "summary": summary,
#         }
#         import json

#         with open(result_file, "w", encoding="utf-8") as f:
#             json.dump(result, f, indent=2, ensure_ascii=False)  # Proper Unicode support
#         print(f"[DEBUG] Results saved to {result_file}")

#         return result

#     except Exception as e:
#         print(f"[ERROR] Exception in process_video_task: {e}")
#         return {"status": "failed", "error": str(e)}
