from fastapi import FastAPI, Depends, HTTPException, status, UploadFile, File, Query, Path, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import OAuth2PasswordBearer
from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any
from datetime import datetime
import uuid
import os
import logging
import tempfile
import shutil
import subprocess
from enum import Enum as PyEnum
from dotenv import load_dotenv
from sqlalchemy import create_engine, Column, String, DateTime, Integer, ForeignKey, JSON, Enum
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session, relationship
from sqlalchemy.exc import IntegrityError
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from jose import JWTError, jwt
import magic
import cv2
import pytesseract
from PIL import Image
import speech_recognition as sr
from celery import Celery
from celery.result import AsyncResult

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("media-processing-service.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Database setup
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@db:5432/cloudvault")
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# MinIO/S3 setup
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET_NAME = os.getenv("MINIO_BUCKET_NAME", "cloudvault")
MINIO_SECURE = os.getenv("MINIO_SECURE", "False").lower() == "true"

# Initialize MinIO/S3 client
s3_client = boto3.client(
    's3',
    endpoint_url=f"http://{MINIO_ENDPOINT}" if not MINIO_SECURE else f"https://{MINIO_ENDPOINT}",
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
    region_name='us-east-1'  # Required for AWS S3, can be any for MinIO
)

# Celery setup for background tasks
CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", "redis://redis:6379/0")
CELERY_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0")

celery = Celery(
    "media_tasks",
    broker=CELERY_BROKER_URL,
    backend=CELERY_RESULT_BACKEND
)

# Security settings
SECRET_KEY = os.getenv("SECRET_KEY", "your-secret-key-keep-it-safe")
ALGORITHM = "HS256"

# OAuth2 scheme
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/auth/token")

app = FastAPI(
    title="CloudVault Media Processing Service",
    description="Media processing service for CloudVault Cloud Storage",
    version="1.0.0"
)

# Middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # In production, specify your frontend domain
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.add_middleware(GZipMiddleware, minimum_size=1000)

# Database models
class ProcessingType(PyEnum):
    THUMBNAIL = "thumbnail"
    VIDEO_CONVERSION = "video_conversion"
    IMAGE_CLASSIFICATION = "image_classification"
    OCR = "ocr"
    SPEECH_RECOGNITION = "speech_recognition"

class ProcessingStatus(PyEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"

class DBProcessingTask(Base):
    __tablename__ = "processing_tasks"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, index=True, nullable=False)
    user_id = Column(String, index=True, nullable=False)
    task_id = Column(String, index=True, nullable=True)  # Celery task ID
    processing_type = Column(Enum(ProcessingType), nullable=False)
    status = Column(Enum(ProcessingStatus), default=ProcessingStatus.PENDING)
    result = Column(JSON, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    error_message = Column(String, nullable=True)

class DBThumbnail(Base):
    __tablename__ = "thumbnails"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, ForeignKey("processing_tasks.file_id"), nullable=False)
    processing_task_id = Column(String, ForeignKey("processing_tasks.id"), nullable=False)
    path = Column(String, nullable=False)
    width = Column(Integer, nullable=False)
    height = Column(Integer, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class DBVideoConversion(Base):
    __tablename__ = "video_conversions"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, ForeignKey("processing_tasks.file_id"), nullable=False)
    processing_task_id = Column(String, ForeignKey("processing_tasks.id"), nullable=False)
    path = Column(String, nullable=False)
    format = Column(String, nullable=False)
    resolution = Column(String, nullable=False)
    bitrate = Column(String, nullable=False)
    duration = Column(Float, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class DBImageClassification(Base):
    __tablename__ = "image_classifications"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, ForeignKey("processing_tasks.file_id"), nullable=False)
    processing_task_id = Column(String, ForeignKey("processing_tasks.id"), nullable=False)
    categories = Column(JSON, nullable=False)
    confidence_scores = Column(JSON, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class DBOcrResult(Base):
    __tablename__ = "ocr_results"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, ForeignKey("processing_tasks.file_id"), nullable=False)
    processing_task_id = Column(String, ForeignKey("processing_tasks.id"), nullable=False)
    text = Column(String, nullable=False)
    confidence = Column(Float, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class DBSpeechRecognition(Base):
    __tablename__ = "speech_recognitions"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, ForeignKey("processing_tasks.file_id"), nullable=False)
    processing_task_id = Column(String, ForeignKey("processing_tasks.id"), nullable=False)
    text = Column(String, nullable=False)
    confidence = Column(Float, nullable=True)
    language = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

# Create database tables
Base.metadata.create_all(bind=engine)

# Pydantic models
class ProcessingTaskBase(BaseModel):
    file_id: str
    processing_type: ProcessingType

class ProcessingTaskCreate(ProcessingTaskBase):
    pass

class ProcessingTaskUpdate(BaseModel):
    status: Optional[ProcessingStatus] = None
    result: Optional[Dict[str, Any]] = None
    error_message: Optional[str] = None

class ProcessingTaskInDBBase(ProcessingTaskBase):
    id: str
    user_id: str
    task_id: Optional[str]
    status: ProcessingStatus
    created_at: datetime
    updated_at: datetime
    
    class Config:
        orm_mode = True

class ProcessingTask(ProcessingTaskInDBBase):
    pass

class ThumbnailBase(BaseModel):
    file_id: str
    processing_task_id: str
    width: int
    height: int

class ThumbnailCreate(ThumbnailBase):
    pass

class ThumbnailInDBBase(ThumbnailBase):
    id: str
    path: str
    created_at: datetime
    
    class Config:
        orm_mode = True

class Thumbnail(ThumbnailInDBBase):
    pass

class VideoConversionBase(BaseModel):
    file_id: str
    processing_task_id: str
    format: str
    resolution: str
    bitrate: str
    duration: float

class VideoConversionCreate(VideoConversionBase):
    pass

class VideoConversionInDBBase(VideoConversionBase):
    id: str
    path: str
    created_at: datetime
    
    class Config:
        orm_mode = True

class VideoConversion(VideoConversionInDBBase):
    pass

class ImageClassificationBase(BaseModel):
    file_id: str
    processing_task_id: str
    categories: List[str]
    confidence_scores: List[float]

class ImageClassificationCreate(ImageClassificationBase):
    pass

class ImageClassificationInDBBase(ImageClassificationBase):
    id: str
    created_at: datetime
    
    class Config:
        orm_mode = True

class ImageClassification(ImageClassificationInDBBase):
    pass

class OcrResultBase(BaseModel):
    file_id: str
    processing_task_id: str
    text: str
    confidence: Optional[float] = None

class OcrResultCreate(OcrResultBase):
    pass

class OcrResultInDBBase(OcrResultBase):
    id: str
    created_at: datetime
    
    class Config:
        orm_mode = True

class OcrResult(OcrResultInDBBase):
    pass

class SpeechRecognitionBase(BaseModel):
    file_id: str
    processing_task_id: str
    text: str
    confidence: Optional[float] = None
    language: Optional[str] = None

class SpeechRecognitionCreate(SpeechRecognitionBase):
    pass

class SpeechRecognitionInDBBase(SpeechRecognitionBase):
    id: str
    created_at: datetime
    
    class Config:
        orm_mode = True

class SpeechRecognition(SpeechRecognitionInDBBase):
    pass

class TaskResponse(BaseModel):
    id: str
    file_id: str
    processing_type: ProcessingType
    status: ProcessingStatus
    created_at: datetime
    updated_at: datetime
    result: Optional[Dict[str, Any]] = None
    error_message: Optional[str] = None

class ThumbnailRequest(BaseModel):
    width: int = Field(..., gt=0, le=1024)
    height: int = Field(..., gt=0, le=1024)

class VideoConversionRequest(BaseModel):
    format: str = Field(..., pattern=r'^(mp4|webm|avi|mkv)$')
    resolution: Optional[str] = Field(None, pattern=r'^\d+x\d+$')
    bitrate: Optional[str] = None

class ProcessingResult(BaseModel):
    success: bool
    message: str
    result: Optional[Dict[str, Any]] = None

# Database dependency
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# Security functions
async def get_current_user_id(token: str = Depends(oauth2_scheme)) -> str:
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        user_id: str = payload.get("sub")
        if user_id is None:
            raise credentials_exception
        return user_id
    except JWTError:
        raise credentials_exception

# File service functions
def get_file_path(user_id: str, file_id: str, extension: Optional[str] = None) -> str:
    """Generate file path for storage"""
    if extension:
        return f"users/{user_id}/files/{file_id}.{extension}"
    return f"users/{user_id}/files/{file_id}"

def get_thumbnail_path(user_id: str, file_id: str, width: int, height: int) -> str:
    """Generate thumbnail path for storage"""
    return f"users/{user_id}/thumbnails/{file_id}_{width}x{height}.jpg"

def get_converted_video_path(user_id: str, file_id: str, format: str) -> str:
    """Generate converted video path for storage"""
    return f"users/{user_id}/converted_videos/{file_id}.{format}"

def download_file_from_storage(file_path: str, local_path: str) -> bool:
    """Download file from MinIO/S3 to local path"""
    try:
        s3_client.download_file(
            Bucket=MINIO_BUCKET_NAME,
            Key=file_path,
            Filename=local_path
        )
        logger.info(f"File downloaded from storage: {file_path} to {local_path}")
        return True
    except ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey':
            logger.error(f"File not found in storage: {file_path}")
        else:
            logger.error(f"Error downloading file from storage: {e}")
        return False
    except Exception as e:
        logger.error(f"Unexpected error downloading file: {e}")
        return False

def upload_file_to_storage(local_path: str, storage_path: str, content_type: str) -> bool:
    """Upload file from local path to MinIO/S3"""
    try:
        s3_client.upload_file(
            Filename=local_path,
            Bucket=MINIO_BUCKET_NAME,
            Key=storage_path,
            ExtraArgs={"ContentType": content_type}
        )
        logger.info(f"File uploaded to storage: {local_path} to {storage_path}")
        return True
    except NoCredentialsError:
        logger.error(f"Credentials not available for MinIO/S3")
        return False
    except ClientError as e:
        logger.error(f"Error uploading file to storage: {e}")
        return False
    except Exception as e:
        logger.error(f"Unexpected error uploading file: {e}")
        return False

# Media processing functions
def generate_thumbnail(input_path: str, output_path: str, width: int, height: int) -> bool:
    """Generate thumbnail from image or video"""
    try:
        # Check if input is an image or video
        mime_type = magic.from_file(input_path, mime=True)
        
        if mime_type.startswith('image/'):
            # Process as image
            with Image.open(input_path) as img:
                img.thumbnail((width, height))
                img.save(output_path, 'JPEG')
            logger.info(f"Image thumbnail generated: {output_path}")
            return True
        elif mime_type.startswith('video/'):
            # Process as video
            cap = cv2.VideoCapture(input_path)
            if not cap.isOpened():
                logger.error(f"Could not open video file: {input_path}")
                return False
            
            # Get the first frame
            ret, frame = cap.read()
            if not ret:
                logger.error(f"Could not read frame from video: {input_path}")
                cap.release()
                return False
            
            # Resize frame
            frame = cv2.resize(frame, (width, height))
            
            # Save frame as JPEG
            cv2.imwrite(output_path, frame)
            cap.release()
            logger.info(f"Video thumbnail generated: {output_path}")
            return True
        else:
            logger.error(f"Unsupported file type for thumbnail generation: {mime_type}")
            return False
    except Exception as e:
        logger.error(f"Error generating thumbnail: {e}")
        return False

def convert_video(input_path: str, output_path: str, format: str, resolution: Optional[str] = None, bitrate: Optional[str] = None) -> bool:
    """Convert video to specified format"""
    try:
        # Build FFmpeg command
        cmd = ['ffmpeg', '-i', input_path, '-y']
        
        # Add resolution parameter if specified
        if resolution:
            cmd.extend(['-s', resolution])
        
        # Add bitrate parameter if specified
        if bitrate:
            cmd.extend(['-b:v', bitrate])
        
        # Add output format
        cmd.append(output_path)
        
        # Execute FFmpeg command
        result = subprocess.run(cmd, capture_output=True, text=True)
        
        if result.returncode != 0:
            logger.error(f"FFmpeg error: {result.stderr}")
            return False
        
        logger.info(f"Video converted: {input_path} to {output_path}")
        return True
    except Exception as e:
        logger.error(f"Error converting video: {e}")
        return False

def classify_image(input_path: str) -> Optional[Dict[str, Any]]:
    """Classify image content"""
    try:
        # This is a placeholder - in a real implementation, you would use a pre-trained model
        # For example, using TensorFlow/PyTorch with a model like ResNet, MobileNet, etc.
        
        # Simulate image classification
        categories = ["nature", "beach", "mountains", "city", "forest"]
        confidence_scores = [0.85, 0.75, 0.10, 0.05, 0.05]
        
        # Sort by confidence score
        results = sorted(zip(categories, confidence_scores), key=lambda x: x[1], reverse=True)
        
        logger.info(f"Image classified: {input_path}")
        return {
            "categories": [r[0] for r in results],
            "confidence_scores": [r[1] for r in results]
        }
    except Exception as e:
        logger.error(f"Error classifying image: {e}")
        return None

def perform_ocr(input_path: str) -> Optional[Dict[str, Any]]:
    """Perform OCR on image"""
    try:
        # Check if input is an image
        mime_type = magic.from_file(input_path, mime=True)
        if not mime_type.startswith('image/'):
            logger.error(f"Unsupported file type for OCR: {mime_type}")
            return None
        
        # Perform OCR
        with Image.open(input_path) as img:
            text = pytesseract.image_to_string(img)
            data = pytesseract.image_to_data(img, output_type=pytesseract.Output.DICT)
        
        # Calculate average confidence
        confidences = [int(c) for c in data['conf'] if c != '-1']
        avg_confidence = sum(confidences) / len(confidences) if confidences else None
        
        logger.info(f"OCR performed: {input_path}")
        return {
            "text": text.strip(),
            "confidence": avg_confidence
        }
    except Exception as e:
        logger.error(f"Error performing OCR: {e}")
        return None

def perform_speech_recognition(input_path: str) -> Optional[Dict[str, Any]]:
    """Perform speech recognition on audio file"""
    try:
        # Check if input is an audio file
        mime_type = magic.from_file(input_path, mime=True)
        if not mime_type.startswith('audio/'):
            logger.error(f"Unsupported file type for speech recognition: {mime_type}")
            return None
        
        # Perform speech recognition
        recognizer = sr.Recognizer()
        with sr.AudioFile(input_path) as source:
            audio = recognizer.record(source)
        
        # Try to recognize using Google Web Speech API
        try:
            text = recognizer.recognize_google(audio)
            logger.info(f"Speech recognition successful: {input_path}")
            return {
                "text": text,
                "confidence": None,  # Google Web Speech API doesn't return confidence
                "language": "en-US"
            }
        except sr.UnknownValueError:
            logger.error(f"Could not understand audio: {input_path}")
            return {"text": "", "confidence": 0.0, "language": "en-US"}
        except sr.RequestError as e:
            logger.error(f"Could not request results from speech recognition service: {e}")
            return None
    except Exception as e:
        logger.error(f"Error performing speech recognition: {e}")
        return None

# Celery tasks
@celery.task(bind=True)
def process_media_task(self, task_id: str, user_id: str, file_id: str, processing_type: str, params: Dict[str, Any]):
    """Celery task for media processing"""
    logger.info(f"Starting media processing task: {task_id}, type: {processing_type}")
    
    # Get database session
    db = SessionLocal()
    
    try:
        # Update task status to processing
        task = db.query(DBProcessingTask).filter(DBProcessingTask.id == task_id).first()
        if not task:
            logger.error(f"Processing task not found: {task_id}")
            return
        
        task.status = ProcessingStatus.PROCESSING
        task.task_id = self.request.id
        db.commit()
        
        # Get file information from File Service (in a real implementation, you would call the File Service API)
        # For this example, we'll assume the file exists and has the following properties
        file_extension = "jpg"  # This would come from the File Service
        file_mime_type = "image/jpeg"  # This would come from the File Service
        
        # Generate file path
        file_path = get_file_path(user_id, file_id, file_extension)
        
        # Create temporary directory
        with tempfile.TemporaryDirectory() as temp_dir:
            # Download file from storage
            local_input_path = os.path.join(temp_dir, f"input.{file_extension}")
            if not download_file_from_storage(file_path, local_input_path):
                task.status = ProcessingStatus.FAILED
                task.error_message = "Failed to download file from storage"
                db.commit()
                return
            
            # Perform processing based on type
            result = None
            if processing_type == ProcessingType.THUMBNAIL.value:
                # Generate thumbnail
                width = params.get("width", 200)
                height = params.get("height", 200)
                
                local_output_path = os.path.join(temp_dir, f"thumbnail_{width}x{height}.jpg")
                if generate_thumbnail(local_input_path, local_output_path, width, height):
                    # Upload thumbnail to storage
                    thumbnail_path = get_thumbnail_path(user_id, file_id, width, height)
                    if upload_file_to_storage(local_output_path, thumbnail_path, "image/jpeg"):
                        # Create thumbnail record
                        thumbnail = DBThumbnail(
                            file_id=file_id,
                            processing_task_id=task_id,
                            path=thumbnail_path,
                            width=width,
                            height=height
                        )
                        db.add(thumbnail)
                        db.commit()
                        
                        result = {
                            "thumbnail_id": thumbnail.id,
                            "path": thumbnail.path,
                            "width": thumbnail.width,
                            "height": thumbnail.height
                        }
                    else:
                        task.status = ProcessingStatus.FAILED
                        task.error_message = "Failed to upload thumbnail to storage"
                        db.commit()
                        return
                else:
                    task.status = ProcessingStatus.FAILED
                    task.error_message = "Failed to generate thumbnail"
                    db.commit()
                    return
            
            elif processing_type == ProcessingType.VIDEO_CONVERSION.value:
                # Convert video
                format = params.get("format", "mp4")
                resolution = params.get("resolution")
                bitrate = params.get("bitrate")
                
                local_output_path = os.path.join(temp_dir, f"output.{format}")
                if convert_video(local_input_path, local_output_path, format, resolution, bitrate):
                    # Get video information
                    import cv2
                    cap = cv2.VideoCapture(local_output_path)
                    duration = cap.get(cv2.CAP_PROP_FRAME_COUNT) / cap.get(cv2.CAP_PROP_FPS)
                    resolution = f"{int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))}x{int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))}"
                    cap.release()
                    
                    # Upload converted video to storage
                    converted_path = get_converted_video_path(user_id, file_id, format)
                    content_type = f"video/{format}"
                    if upload_file_to_storage(local_output_path, converted_path, content_type):
                        # Create video conversion record
                        video_conversion = DBVideoConversion(
                            file_id=file_id,
                            processing_task_id=task_id,
                            path=converted_path,
                            format=format,
                            resolution=resolution,
                            bitrate=bitrate or "auto",
                            duration=duration
                        )
                        db.add(video_conversion)
                        db.commit()
                        
                        result = {
                            "video_conversion_id": video_conversion.id,
                            "path": video_conversion.path,
                            "format": video_conversion.format,
                            "resolution": video_conversion.resolution,
                            "bitrate": video_conversion.bitrate,
                            "duration": video_conversion.duration
                        }
                    else:
                        task.status = ProcessingStatus.FAILED
                        task.error_message = "Failed to upload converted video to storage"
                        db.commit()
                        return
                else:
                    task.status = ProcessingStatus.FAILED
                    task.error_message = "Failed to convert video"
                    db.commit()
                    return
            
            elif processing_type == ProcessingType.IMAGE_CLASSIFICATION.value:
                # Classify image
                classification_result = classify_image(local_input_path)
                if classification_result:
                    # Create image classification record
                    image_classification = DBImageClassification(
                        file_id=file_id,
                        processing_task_id=task_id,
                        categories=classification_result["categories"],
                        confidence_scores=classification_result["confidence_scores"]
                    )
                    db.add(image_classification)
                    db.commit()
                    
                    result = {
                        "image_classification_id": image_classification.id,
                        "categories": image_classification.categories,
                        "confidence_scores": image_classification.confidence_scores
                    }
                else:
                    task.status = ProcessingStatus.FAILED
                    task.error_message = "Failed to classify image"
                    db.commit()
                    return
            
            elif processing_type == ProcessingType.OCR.value:
                # Perform OCR
                ocr_result = perform_ocr(local_input_path)
                if ocr_result:
                    # Create OCR result record
                    ocr_db_result = DBOcrResult(
                        file_id=file_id,
                        processing_task_id=task_id,
                        text=ocr_result["text"],
                        confidence=ocr_result["confidence"]
                    )
                    db.add(ocr_db_result)
                    db.commit()
                    
                    result = {
                        "ocr_result_id": ocr_db_result.id,
                        "text": ocr_db_result.text,
                        "confidence": ocr_db_result.confidence
                    }
                else:
                    task.status = ProcessingStatus.FAILED
                    task.error_message = "Failed to perform OCR"
                    db.commit()
                    return
            
            elif processing_type == ProcessingType.SPEECH_RECOGNITION.value:
                # Perform speech recognition
                speech_result = perform_speech_recognition(local_input_path)
                if speech_result:
                    # Create speech recognition record
                    speech_db_result = DBSpeechRecognition(
                        file_id=file_id,
                        processing_task_id=task_id,
                        text=speech_result["text"],
                        confidence=speech_result["confidence"],
                        language=speech_result["language"]
                    )
                    db.add(speech_db_result)
                    db.commit()
                    
                    result = {
                        "speech_recognition_id": speech_db_result.id,
                        "text": speech_db_result.text,
                        "confidence": speech_db_result.confidence,
                        "language": speech_db_result.language
                    }
                else:
                    task.status = ProcessingStatus.FAILED
                    task.error_message = "Failed to perform speech recognition"
                    db.commit()
                    return
            
            else:
                task.status = ProcessingStatus.FAILED
                task.error_message = f"Unsupported processing type: {processing_type}"
                db.commit()
                return
            
            # Update task status and result
            task.status = ProcessingStatus.COMPLETED
            task.result = result
            db.commit()
            
            logger.info(f"Media processing task completed: {task_id}")
            return result
    
    except Exception as e:
        logger.error(f"Error processing media task {task_id}: {e}")
        
        # Update task status to failed
        if task:
            task.status = ProcessingStatus.FAILED
            task.error_message = str(e)
            db.commit()
        
        return None
    finally:
        db.close()

# API routes
@app.get("/health", tags=["system"])
async def health_check():
    """Health check endpoint for Media Processing Service"""
    return {"status": "healthy", "service": "media-processing-service"}

@app.post("/api/v1/media/process", response_model=TaskResponse, tags=["media"])
async def create_processing_task(
    processing_type: ProcessingType,
    file_id: str,
    params: Optional[Dict[str, Any]] = None,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Create a new media processing task"""
    # Validate parameters based on processing type
    if processing_type == ProcessingType.THUMBNAIL:
        if not params:
            params = {"width": 200, "height": 200}
        else:
            # Validate width and height
            width = params.get("width", 200)
            height = params.get("height", 200)
            
            if not isinstance(width, int) or width <= 0 or width > 1024:
                raise HTTPException(status_code=400, detail="Width must be an integer between 1 and 1024")
            
            if not isinstance(height, int) or height <= 0 or height > 1024:
                raise HTTPException(status_code=400, detail="Height must be an integer between 1 and 1024")
            
            params["width"] = width
            params["height"] = height
    
    elif processing_type == ProcessingType.VIDEO_CONVERSION:
        if not params:
            params = {"format": "mp4"}
        else:
            # Validate format
            format = params.get("format", "mp4").lower()
            if format not in ["mp4", "webm", "avi", "mkv"]:
                raise HTTPException(status_code=400, detail="Format must be one of: mp4, webm, avi, mkv")
            
            params["format"] = format
    
    # Create processing task record
    task_id = str(uuid.uuid4())
    db_task = DBProcessingTask(
        id=task_id,
        file_id=file_id,
        user_id=user_id,
        processing_type=processing_type,
        status=ProcessingStatus.PENDING
    )
    
    try:
        db.add(db_task)
        db.commit()
        db.refresh(db_task)
        
        # Start Celery task
        celery_task = process_media_task.delay(
            task_id=str(db_task.id),
            user_id=user_id,
            file_id=file_id,
            processing_type=processing_type.value,
            params=params or {}
        )
        
        # Update task with Celery task ID
        db_task.task_id = celery_task.id
        db.commit()
        
        logger.info(f"Processing task created: {db_task.id} by user {user_id}")
        return db_task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating processing task: {e}")
        raise HTTPException(status_code=500, detail="Error creating processing task")

@app.get("/api/v1/media/tasks", response_model=List[TaskResponse], tags=["media"])
async def list_processing_tasks(
    file_id: Optional[str] = None,
    processing_type: Optional[ProcessingType] = None,
    status: Optional[ProcessingStatus] = None,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """List processing tasks for the current user"""
    query = db.query(DBProcessingTask).filter(DBProcessingTask.user_id == user_id)
    
    if file_id:
        query = query.filter(DBProcessingTask.file_id == file_id)
    
    if processing_type:
        query = query.filter(DBProcessingTask.processing_type == processing_type)
    
    if status:
        query = query.filter(DBProcessingTask.status == status)
    
    tasks = query.order_by(DBProcessingTask.created_at.desc()).all()
    return tasks

@app.get("/api/v1/media/tasks/{task_id}", response_model=TaskResponse, tags=["media"])
async def get_processing_task(
    task_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get processing task details"""
    task = db.query(DBProcessingTask).filter(
        DBProcessingTask.id == task_id,
        DBProcessingTask.user_id == user_id
    ).first()
    
    if not task:
        raise HTTPException(status_code=404, detail="Processing task not found")
    
    # If task is pending or processing, check Celery task status
    if task.status in [ProcessingStatus.PENDING, ProcessingStatus.PROCESSING] and task.task_id:
        try:
            celery_task = AsyncResult(task.task_id, app=celery)
            
            if celery_task.state == 'SUCCESS':
                task.status = ProcessingStatus.COMPLETED
                task.result = celery_task.result
                db.commit()
            elif celery_task.state == 'FAILURE':
                task.status = ProcessingStatus.FAILED
                task.error_message = str(celery_task.result) if celery_task.result else "Unknown error"
                db.commit()
            elif celery_task.state == 'PROGRESS':
                task.status = ProcessingStatus.PROCESSING
                db.commit()
        except Exception as e:
            logger.error(f"Error checking Celery task status: {e}")
    
    return task

@app.post("/api/v1/media/files/{file_id}/thumbnail", response_model=TaskResponse, tags=["media"])
async def generate_file_thumbnail(
    file_id: str,
    thumbnail_request: ThumbnailRequest,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Generate thumbnail for a file"""
    # Create processing task
    task_id = str(uuid.uuid4())
    db_task = DBProcessingTask(
        id=task_id,
        file_id=file_id,
        user_id=user_id,
        processing_type=ProcessingType.THUMBNAIL,
        status=ProcessingStatus.PENDING
    )
    
    try:
        db.add(db_task)
        db.commit()
        db.refresh(db_task)
        
        # Start Celery task
        celery_task = process_media_task.delay(
            task_id=str(db_task.id),
            user_id=user_id,
            file_id=file_id,
            processing_type=ProcessingType.THUMBNAIL.value,
            params={
                "width": thumbnail_request.width,
                "height": thumbnail_request.height
            }
        )
        
        # Update task with Celery task ID
        db_task.task_id = celery_task.id
        db.commit()
        
        logger.info(f"Thumbnail generation task created: {db_task.id} for file {file_id} by user {user_id}")
        return db_task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating thumbnail generation task: {e}")
        raise HTTPException(status_code=500, detail="Error creating thumbnail generation task")

@app.get("/api/v1/media/files/{file_id}/thumbnail", response_model=Thumbnail, tags=["media"])
async def get_file_thumbnail(
    file_id: str,
    width: int = 200,
    height: int = 200,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get thumbnail for a file"""
    # Check if thumbnail exists
    thumbnail = db.query(DBThumbnail).filter(
        DBThumbnail.file_id == file_id,
        DBThumbnail.width == width,
        DBThumbnail.height == height
    ).first()
    
    if not thumbnail:
        raise HTTPException(status_code=404, detail="Thumbnail not found")
    
    return thumbnail

@app.post("/api/v1/media/files/{file_id}/convert", response_model=TaskResponse, tags=["media"])
async def convert_video_file(
    file_id: str,
    conversion_request: VideoConversionRequest,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Convert video file to specified format"""
    # Create processing task
    task_id = str(uuid.uuid4())
    db_task = DBProcessingTask(
        id=task_id,
        file_id=file_id,
        user_id=user_id,
        processing_type=ProcessingType.VIDEO_CONVERSION,
        status=ProcessingStatus.PENDING
    )
    
    try:
        db.add(db_task)
        db.commit()
        db.refresh(db_task)
        
        # Start Celery task
        celery_task = process_media_task.delay(
            task_id=str(db_task.id),
            user_id=user_id,
            file_id=file_id,
            processing_type=ProcessingType.VIDEO_CONVERSION.value,
            params={
                "format": conversion_request.format,
                "resolution": conversion_request.resolution,
                "bitrate": conversion_request.bitrate
            }
        )
        
        # Update task with Celery task ID
        db_task.task_id = celery_task.id
        db.commit()
        
        logger.info(f"Video conversion task created: {db_task.id} for file {file_id} by user {user_id}")
        return db_task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating video conversion task: {e}")
        raise HTTPException(status_code=500, detail="Error creating video conversion task")

@app.post("/api/v1/media/files/{file_id}/classify", response_model=TaskResponse, tags=["media"])
async def classify_image_file(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Classify image file content"""
    # Create processing task
    task_id = str(uuid.uuid4())
    db_task = DBProcessingTask(
        id=task_id,
        file_id=file_id,
        user_id=user_id,
        processing_type=ProcessingType.IMAGE_CLASSIFICATION,
        status=ProcessingStatus.PENDING
    )
    
    try:
        db.add(db_task)
        db.commit()
        db.refresh(db_task)
        
        # Start Celery task
        celery_task = process_media_task.delay(
            task_id=str(db_task.id),
            user_id=user_id,
            file_id=file_id,
            processing_type=ProcessingType.IMAGE_CLASSIFICATION.value,
            params={}
        )
        
        # Update task with Celery task ID
        db_task.task_id = celery_task.id
        db.commit()
        
        logger.info(f"Image classification task created: {db_task.id} for file {file_id} by user {user_id}")
        return db_task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating image classification task: {e}")
        raise HTTPException(status_code=500, detail="Error creating image classification task")

@app.get("/api/v1/media/files/{file_id}/classification", response_model=ImageClassification, tags=["media"])
async def get_image_classification(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get image classification results"""
    # Get the latest classification result
    classification = db.query(DBImageClassification).filter(
        DBImageClassification.file_id == file_id
    ).order_by(DBImageClassification.created_at.desc()).first()
    
    if not classification:
        raise HTTPException(status_code=404, detail="Image classification result not found")
    
    return classification

@app.post("/api/v1/media/files/{file_id}/ocr", response_model=TaskResponse, tags=["media"])
async def perform_file_ocr(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Perform OCR on image file"""
    # Create processing task
    task_id = str(uuid.uuid4())
    db_task = DBProcessingTask(
        id=task_id,
        file_id=file_id,
        user_id=user_id,
        processing_type=ProcessingType.OCR,
        status=ProcessingStatus.PENDING
    )
    
    try:
        db.add(db_task)
        db.commit()
        db.refresh(db_task)
        
        # Start Celery task
        celery_task = process_media_task.delay(
            task_id=str(db_task.id),
            user_id=user_id,
            file_id=file_id,
            processing_type=ProcessingType.OCR.value,
            params={}
        )
        
        # Update task with Celery task ID
        db_task.task_id = celery_task.id
        db.commit()
        
        logger.info(f"OCR task created: {db_task.id} for file {file_id} by user {user_id}")
        return db_task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating OCR task: {e}")
        raise HTTPException(status_code=500, detail="Error creating OCR task")

@app.get("/api/v1/media/files/{file_id}/ocr", response_model=OcrResult, tags=["media"])
async def get_file_ocr_result(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get OCR result for image file"""
    # Get the latest OCR result
    ocr_result = db.query(DBOcrResult).filter(
        DBOcrResult.file_id == file_id
    ).order_by(DBOcrResult.created_at.desc()).first()
    
    if not ocr_result:
        raise HTTPException(status_code=404, detail="OCR result not found")
    
    return ocr_result

@app.post("/api/v1/media/files/{file_id}/speech", response_model=TaskResponse, tags=["media"])
async def perform_file_speech_recognition(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Perform speech recognition on audio file"""
    # Create processing task
    task_id = str(uuid.uuid4())
    db_task = DBProcessingTask(
        id=task_id,
        file_id=file_id,
        user_id=user_id,
        processing_type=ProcessingType.SPEECH_RECOGNITION,
        status=ProcessingStatus.PENDING
    )
    
    try:
        db.add(db_task)
        db.commit()
        db.refresh(db_task)
        
        # Start Celery task
        celery_task = process_media_task.delay(
            task_id=str(db_task.id),
            user_id=user_id,
            file_id=file_id,
            processing_type=ProcessingType.SPEECH_RECOGNITION.value,
            params={}
        )
        
        # Update task with Celery task ID
        db_task.task_id = celery_task.id
        db.commit()
        
        logger.info(f"Speech recognition task created: {db_task.id} for file {file_id} by user {user_id}")
        return db_task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating speech recognition task: {e}")
        raise HTTPException(status_code=500, detail="Error creating speech recognition task")

@app.get("/api/v1/media/files/{file_id}/speech", response_model=SpeechRecognition, tags=["media"])
async def get_file_speech_result(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get speech recognition result for audio file"""
    # Get the latest speech recognition result
    speech_result = db.query(DBSpeechRecognition).filter(
        DBSpeechRecognition.file_id == file_id
    ).order_by(DBSpeechRecognition.created_at.desc()).first()
    
    if not speech_result:
        raise HTTPException(status_code=404, detail="Speech recognition result not found")
    
    return speech_result

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8003,
        reload=True,
        workers=4
    )
