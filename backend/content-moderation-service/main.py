from fastapi import FastAPI, Depends, HTTPException, status, UploadFile, File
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
from enum import Enum as PyEnum
from dotenv import load_dotenv
from sqlalchemy import create_engine, Column, String, DateTime, Integer, ForeignKey, JSON, Enum, Boolean
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session, relationship
from sqlalchemy.exc import IntegrityError
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from jose import JWTError, jwt
import magic
from celery import Celery
from celery.result import AsyncResult

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("content-moderation-service.log"),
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
    "moderation_tasks",
    broker=CELERY_BROKER_URL,
    backend=CELERY_RESULT_BACKEND
)

# Security settings
SECRET_KEY = os.getenv("SECRET_KEY", "your-secret-key-keep-it-safe")
ALGORITHM = "HS256"

# OAuth2 scheme
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/auth/token")

app = FastAPI(
    title="CloudVault Content Moderation Service",
    description="Content moderation service for CloudVault Cloud Storage",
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
class ModerationStatus(PyEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    APPROVED = "approved"
    REJECTED = "rejected"
    FLAGGED = "flagged"

class ModerationType(PyEnum):
    AUTO = "auto"
    MANUAL = "manual"

class ModerationCategory(PyEnum):
    NUDITY = "nudity"
    VIOLENCE = "violence"
    HATE_SPEECH = "hate_speech"
    HARASSMENT = "harassment"
    FALSE_INFORMATION = "false_information"
    COPYRIGHT_VIOLATION = "copyright_violation"
    OTHER = "other"

class DBModerationTask(Base):
    __tablename__ = "moderation_tasks"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, index=True, nullable=False)
    user_id = Column(String, index=True, nullable=False)
    task_id = Column(String, index=True, nullable=True)  # Celery task ID
    status = Column(Enum(ModerationStatus), default=ModerationStatus.PENDING)
    moderation_type = Column(Enum(ModerationType), default=ModerationType.AUTO)
    categories = Column(JSON, nullable=True)  # List of ModerationCategory
    confidence_scores = Column(JSON, nullable=True)
    is_safe = Column(Boolean, nullable=True)
    safety_score = Column(Integer, nullable=True)  # 0-100
    reviewer_id = Column(String, nullable=True)
    review_notes = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    error_message = Column(String, nullable=True)

class DBUserReport(Base):
    __tablename__ = "user_reports"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, index=True, nullable=False)
    reporter_id = Column(String, index=True, nullable=False)
    category = Column(Enum(ModerationCategory), nullable=False)
    description = Column(String, nullable=True)
    status = Column(Enum(ModerationStatus), default=ModerationStatus.PENDING)
    moderator_id = Column(String, nullable=True)
    moderation_notes = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

# Create database tables
Base.metadata.create_all(bind=engine)

# Pydantic models
class ModerationTaskBase(BaseModel):
    file_id: str
    moderation_type: Optional[ModerationType] = None

class ModerationTaskCreate(ModerationTaskBase):
    pass

class ModerationTaskUpdate(BaseModel):
    status: Optional[ModerationStatus] = None
    categories: Optional[List[ModerationCategory]] = None
    confidence_scores: Optional[List[float]] = None
    is_safe: Optional[bool] = None
    safety_score: Optional[int] = None
    reviewer_id: Optional[str] = None
    review_notes: Optional[str] = None
    error_message: Optional[str] = None

class ModerationTaskInDBBase(ModerationTaskBase):
    id: str
    user_id: str
    task_id: Optional[str]
    status: ModerationStatus
    created_at: datetime
    updated_at: datetime
    
    class Config:
        orm_mode = True

class ModerationTask(ModerationTaskInDBBase):
    pass

class UserReportBase(BaseModel):
    file_id: str
    category: ModerationCategory
    description: Optional[str] = None

class UserReportCreate(UserReportBase):
    pass

class UserReportUpdate(BaseModel):
    status: Optional[ModerationStatus] = None
    moderator_id: Optional[str] = None
    moderation_notes: Optional[str] = None

class UserReportInDBBase(UserReportBase):
    id: str
    reporter_id: str
    status: ModerationStatus
    created_at: datetime
    updated_at: datetime
    
    class Config:
        orm_mode = True

class UserReport(UserReportInDBBase):
    pass

class ModerationResult(BaseModel):
    success: bool
    is_safe: bool
    safety_score: int
    categories: Optional[List[Dict[str, Any]]] = None
    message: str

class ModerationTaskResponse(BaseModel):
    id: str
    file_id: str
    status: ModerationStatus
    moderation_type: ModerationType
    is_safe: Optional[bool]
    safety_score: Optional[int]
    categories: Optional[List[ModerationCategory]]
    confidence_scores: Optional[List[float]]
    created_at: datetime
    updated_at: datetime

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

async def get_current_moderator(token: str = Depends(oauth2_scheme)) -> str:
    # In a real implementation, this would check if the user has moderator privileges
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
        
        # For this example, we'll assume all authenticated users are moderators
        # In a real implementation, you would check the user's role
        return user_id
    except JWTError:
        raise credentials_exception

# File service functions
def get_file_path(user_id: str, file_id: str, extension: Optional[str] = None) -> str:
    """Generate file path for storage"""
    if extension:
        return f"users/{user_id}/files/{file_id}.{extension}"
    return f"users/{user_id}/files/{file_id}"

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

# Content moderation functions
def moderate_image(input_path: str) -> Optional[Dict[str, Any]]:
    """Moderate image content"""
    try:
        # This is a placeholder - in a real implementation, you would use a pre-trained model
        # or a third-party API like AWS Rekognition, Google Cloud Vision, etc.
        
        # Simulate image moderation
        categories = [
            ModerationCategory.NUDITY.value,
            ModerationCategory.VIOLENCE.value,
            ModerationCategory.HATE_SPEECH.value
        ]
        confidence_scores = [0.1, 0.05, 0.01]  # Low confidence for all categories
        
        # Calculate safety score (0-100)
        safety_score = 95  # High safety score
        is_safe = True
        
        logger.info(f"Image moderated: {input_path}")
        return {
            "is_safe": is_safe,
            "safety_score": safety_score,
            "categories": categories,
            "confidence_scores": confidence_scores
        }
    except Exception as e:
        logger.error(f"Error moderating image: {e}")
        return None

def moderate_video(input_path: str) -> Optional[Dict[str, Any]]:
    """Moderate video content"""
    try:
        # This is a placeholder - in a real implementation, you would use a pre-trained model
        # or a third-party API to analyze video frames
        
        # Simulate video moderation
        categories = [
            ModerationCategory.VIOLENCE.value
        ]
        confidence_scores = [0.2]  # Moderate confidence for violence
        
        # Calculate safety score (0-100)
        safety_score = 80  # Moderate safety score
        is_safe = True
        
        logger.info(f"Video moderated: {input_path}")
        return {
            "is_safe": is_safe,
            "safety_score": safety_score,
            "categories": categories,
            "confidence_scores": confidence_scores
        }
    except Exception as e:
        logger.error(f"Error moderating video: {e}")
        return None

def moderate_text(text: str) -> Optional[Dict[str, Any]]:
    """Moderate text content"""
    try:
        # This is a placeholder - in a real implementation, you would use a pre-trained model
        # or a third-party API for text moderation
        
        # Simulate text moderation
        categories = []
        confidence_scores = []
        
        # Check for profanity (simplified example)
        profane_words = ["bad", "words", "list"]
        for word in profane_words:
            if word in text.lower():
                categories.append(ModerationCategory.HATE_SPEECH.value)
                confidence_scores.append(0.9)
        
        # Calculate safety score (0-100)
        safety_score = 100 - (len(categories) * 20)
        is_safe = len(categories) == 0
        
        logger.info(f"Text moderated: {text[:50]}...")
        return {
            "is_safe": is_safe,
            "safety_score": safety_score,
            "categories": categories,
            "confidence_scores": confidence_scores
        }
    except Exception as e:
        logger.error(f"Error moderating text: {e}")
        return None

def moderate_file(input_path: str) -> Optional[Dict[str, Any]]:
    """Moderate file content based on type"""
    try:
        # Determine file type
        mime_type = magic.from_file(input_path, mime=True)
        
        if mime_type.startswith('image/'):
            return moderate_image(input_path)
        elif mime_type.startswith('video/'):
            return moderate_video(input_path)
        elif mime_type in ['text/plain', 'application/pdf', 'application/msword', 
                          'application/vnd.openxmlformats-officedocument.wordprocessingml.document']:
            # For text documents, we would extract text first (placeholder)
            text = "Sample text content for moderation"
            return moderate_text(text)
        else:
            logger.warning(f"Unsupported file type for moderation: {mime_type}")
            # Assume safe for unsupported types
            return {
                "is_safe": True,
                "safety_score": 100,
                "categories": [],
                "confidence_scores": []
            }
    except Exception as e:
        logger.error(f"Error moderating file: {e}")
        return None

# Celery tasks
@celery.task(bind=True)
def moderate_content_task(self, task_id: str, user_id: str, file_id: str):
    """Celery task for content moderation"""
    logger.info(f"Starting content moderation task: {task_id}")
    
    # Get database session
    db = SessionLocal()
    
    try:
        # Update task status to processing
        task = db.query(DBModerationTask).filter(DBModerationTask.id == task_id).first()
        if not task:
            logger.error(f"Moderation task not found: {task_id}")
            return
        
        task.status = ModerationStatus.PROCESSING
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
                task.status = ModerationStatus.FAILED
                task.error_message = "Failed to download file from storage"
                db.commit()
                return
            
            # Perform content moderation
            moderation_result = moderate_file(local_input_path)
            if not moderation_result:
                task.status = ModerationStatus.FAILED
                task.error_message = "Failed to moderate file content"
                db.commit()
                return
            
            # Update task with moderation results
            task.status = ModerationStatus.APPROVED if moderation_result["is_safe"] else ModerationStatus.REJECTED
            task.is_safe = moderation_result["is_safe"]
            task.safety_score = moderation_result["safety_score"]
            task.categories = moderation_result["categories"]
            task.confidence_scores = moderation_result["confidence_scores"]
            db.commit()
            
            logger.info(f"Content moderation task completed: {task_id}, Safe: {moderation_result['is_safe']}, Score: {moderation_result['safety_score']}")
            return moderation_result
    
    except Exception as e:
        logger.error(f"Error processing moderation task {task_id}: {e}")
        
        # Update task status to failed
        if task:
            task.status = ModerationStatus.FAILED
            task.error_message = str(e)
            db.commit()
        
        return None
    finally:
        db.close()

# API routes
@app.get("/health", tags=["system"])
async def health_check():
    """Health check endpoint for Content Moderation Service"""
    return {"status": "healthy", "service": "content-moderation-service"}

@app.post("/api/v1/content/moderate", response_model=ModerationTaskResponse, tags=["moderation"])
async def create_moderation_task(
    file_id: str,
    moderation_type: Optional[ModerationType] = ModerationType.AUTO,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Create a new content moderation task"""
    # Check if moderation task already exists for this file
    existing_task = db.query(DBModerationTask).filter(
        DBModerationTask.file_id == file_id,
        DBModerationTask.status.in_([ModerationStatus.PENDING, ModerationStatus.PROCESSING])
    ).first()
    
    if existing_task:
        raise HTTPException(status_code=400, detail="Moderation task already exists for this file")
    
    # Create moderation task record
    task_id = str(uuid.uuid4())
    db_task = DBModerationTask(
        id=task_id,
        file_id=file_id,
        user_id=user_id,
        moderation_type=moderation_type,
        status=ModerationStatus.PENDING
    )
    
    try:
        db.add(db_task)
        db.commit()
        db.refresh(db_task)
        
        # Start Celery task if it's an auto moderation
        if moderation_type == ModerationType.AUTO:
            celery_task = moderate_content_task.delay(
                task_id=str(db_task.id),
                user_id=user_id,
                file_id=file_id
            )
            
            # Update task with Celery task ID
            db_task.task_id = celery_task.id
            db.commit()
        
        logger.info(f"Moderation task created: {db_task.id} for file {file_id} by user {user_id}")
        return db_task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating moderation task: {e}")
        raise HTTPException(status_code=500, detail="Error creating moderation task")

@app.get("/api/v1/content/tasks", response_model=List[ModerationTaskResponse], tags=["moderation"])
async def list_moderation_tasks(
    file_id: Optional[str] = None,
    status: Optional[ModerationStatus] = None,
    moderation_type: Optional[ModerationType] = None,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """List moderation tasks for the current user"""
    query = db.query(DBModerationTask).filter(DBModerationTask.user_id == user_id)
    
    if file_id:
        query = query.filter(DBModerationTask.file_id == file_id)
    
    if status:
        query = query.filter(DBModerationTask.status == status)
    
    if moderation_type:
        query = query.filter(DBModerationTask.moderation_type == moderation_type)
    
    tasks = query.order_by(DBModerationTask.created_at.desc()).all()
    return tasks

@app.get("/api/v1/content/tasks/{task_id}", response_model=ModerationTaskResponse, tags=["moderation"])
async def get_moderation_task(
    task_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get moderation task details"""
    task = db.query(DBModerationTask).filter(
        DBModerationTask.id == task_id,
        DBModerationTask.user_id == user_id
    ).first()
    
    if not task:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    
    # If task is pending or processing and it's an auto task, check Celery task status
    if task.moderation_type == ModerationType.AUTO and task.status in [ModerationStatus.PENDING, ModerationStatus.PROCESSING] and task.task_id:
        try:
            celery_task = AsyncResult(task.task_id, app=celery)
            
            if celery_task.state == 'SUCCESS':
                result = celery_task.result
                if result:
                    task.status = ModerationStatus.APPROVED if result["is_safe"] else ModerationStatus.REJECTED
                    task.is_safe = result["is_safe"]
                    task.safety_score = result["safety_score"]
                    task.categories = result["categories"]
                    task.confidence_scores = result["confidence_scores"]
                    db.commit()
            elif celery_task.state == 'FAILURE':
                task.status = ModerationStatus.FAILED
                task.error_message = str(celery_task.result) if celery_task.result else "Unknown error"
                db.commit()
            elif celery_task.state == 'PROGRESS':
                task.status = ModerationStatus.PROCESSING
                db.commit()
        except Exception as e:
            logger.error(f"Error checking Celery task status: {e}")
    
    return task

@app.post("/api/v1/content/files/{file_id}/moderate", response_model=ModerationTaskResponse, tags=["moderation"])
async def moderate_file_content(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Moderate content of a specific file"""
    # Check if moderation task already exists for this file
    existing_task = db.query(DBModerationTask).filter(
        DBModerationTask.file_id == file_id,
        DBModerationTask.status.in_([ModerationStatus.PENDING, ModerationStatus.PROCESSING])
    ).first()
    
    if existing_task:
        raise HTTPException(status_code=400, detail="Moderation task already exists for this file")
    
    # Create moderation task record
    task_id = str(uuid.uuid4())
    db_task = DBModerationTask(
        id=task_id,
        file_id=file_id,
        user_id=user_id,
        moderation_type=ModerationType.AUTO,
        status=ModerationStatus.PENDING
    )
    
    try:
        db.add(db_task)
        db.commit()
        db.refresh(db_task)
        
        # Start Celery task
        celery_task = moderate_content_task.delay(
            task_id=str(db_task.id),
            user_id=user_id,
            file_id=file_id
        )
        
        # Update task with Celery task ID
        db_task.task_id = celery_task.id
        db.commit()
        
        logger.info(f"File moderation task created: {db_task.id} for file {file_id} by user {user_id}")
        return db_task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating file moderation task: {e}")
        raise HTTPException(status_code=500, detail="Error creating file moderation task")

@app.get("/api/v1/content/files/{file_id}/moderation", response_model=ModerationTaskResponse, tags=["moderation"])
async def get_file_moderation_status(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get moderation status for a specific file"""
    # Get the latest moderation task for this file
    task = db.query(DBModerationTask).filter(
        DBModerationTask.file_id == file_id,
        DBModerationTask.user_id == user_id
    ).order_by(DBModerationTask.created_at.desc()).first()
    
    if not task:
        raise HTTPException(status_code=404, detail="Moderation task not found for this file")
    
    # If task is pending or processing, check Celery task status
    if task.moderation_type == ModerationType.AUTO and task.status in [ModerationStatus.PENDING, ModerationStatus.PROCESSING] and task.task_id:
        try:
            celery_task = AsyncResult(task.task_id, app=celery)
            
            if celery_task.state == 'SUCCESS':
                result = celery_task.result
                if result:
                    task.status = ModerationStatus.APPROVED if result["is_safe"] else ModerationStatus.REJECTED
                    task.is_safe = result["is_safe"]
                    task.safety_score = result["safety_score"]
                    task.categories = result["categories"]
                    task.confidence_scores = result["confidence_scores"]
                    db.commit()
            elif celery_task.state == 'FAILURE':
                task.status = ModerationStatus.FAILED
                task.error_message = str(celery_task.result) if celery_task.result else "Unknown error"
                db.commit()
            elif celery_task.state == 'PROGRESS':
                task.status = ModerationStatus.PROCESSING
                db.commit()
        except Exception as e:
            logger.error(f"Error checking Celery task status: {e}")
    
    return task

@app.post("/api/v1/content/files/{file_id}/report", response_model=UserReport, tags=["moderation"])
async def report_file(
    file_id: str,
    report: UserReportCreate,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Report a file for content moderation"""
    # Create user report record
    db_report = DBUserReport(
        file_id=file_id,
        reporter_id=user_id,
        category=report.category,
        description=report.description,
        status=ModerationStatus.PENDING
    )
    
    try:
        db.add(db_report)
        db.commit()
        db.refresh(db_report)
        
        logger.info(f"File reported: {file_id} by user {user_id}, Category: {report.category}")
        return db_report
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error reporting file: {e}")
        raise HTTPException(status_code=500, detail="Error reporting file")

# Moderator routes
@app.get("/api/v1/content/moderator/tasks", response_model=List[ModerationTaskResponse], tags=["moderator"])
async def list_all_moderation_tasks(
    status: Optional[ModerationStatus] = None,
    moderation_type: Optional[ModerationType] = None,
    moderator_id: str = Depends(get_current_moderator),
    db: Session = Depends(get_db)
):
    """List all moderation tasks (moderator only)"""
    query = db.query(DBModerationTask)
    
    if status:
        query = query.filter(DBModerationTask.status == status)
    
    if moderation_type:
        query = query.filter(DBModerationTask.moderation_type == moderation_type)
    
    tasks = query.order_by(DBModerationTask.created_at.desc()).all()
    return tasks

@app.get("/api/v1/content/moderator/reports", response_model=List[UserReport], tags=["moderator"])
async def list_user_reports(
    status: Optional[ModerationStatus] = None,
    category: Optional[ModerationCategory] = None,
    moderator_id: str = Depends(get_current_moderator),
    db: Session = Depends(get_db)
):
    """List user reports (moderator only)"""
    query = db.query(DBUserReport)
    
    if status:
        query = query.filter(DBUserReport.status == status)
    
    if category:
        query = query.filter(DBUserReport.category == category)
    
    reports = query.order_by(DBUserReport.created_at.desc()).all()
    return reports

@app.put("/api/v1/content/moderator/tasks/{task_id}", response_model=ModerationTaskResponse, tags=["moderator"])
async def update_moderation_task(
    task_id: str,
    task_update: ModerationTaskUpdate,
    moderator_id: str = Depends(get_current_moderator),
    db: Session = Depends(get_db)
):
    """Update moderation task (moderator only)"""
    task = db.query(DBModerationTask).filter(DBModerationTask.id == task_id).first()
    
    if not task:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    
    # Update task fields
    if task_update.status is not None:
        task.status = task_update.status
    
    if task_update.categories is not None:
        task.categories = [c.value for c in task_update.categories]
    
    if task_update.confidence_scores is not None:
        task.confidence_scores = task_update.confidence_scores
    
    if task_update.is_safe is not None:
        task.is_safe = task_update.is_safe
    
    if task_update.safety_score is not None:
        task.safety_score = task_update.safety_score
    
    task.reviewer_id = moderator_id
    
    if task_update.review_notes is not None:
        task.review_notes = task_update.review_notes
    
    if task_update.error_message is not None:
        task.error_message = task_update.error_message
    
    try:
        db.commit()
        db.refresh(task)
        logger.info(f"Moderation task updated by moderator {moderator_id}: {task_id}")
        return task
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error updating moderation task: {e}")
        raise HTTPException(status_code=500, detail="Error updating moderation task")

@app.put("/api/v1/content/moderator/reports/{report_id}", response_model=UserReport, tags=["moderator"])
async def update_user_report(
    report_id: str,
    report_update: UserReportUpdate,
    moderator_id: str = Depends(get_current_moderator),
    db: Session = Depends(get_db)
):
    """Update user report (moderator only)"""
    report = db.query(DBUserReport).filter(DBUserReport.id == report_id).first()
    
    if not report:
        raise HTTPException(status_code=404, detail="User report not found")
    
    # Update report fields
    if report_update.status is not None:
        report.status = report_update.status
    
    report.moderator_id = moderator_id
    
    if report_update.moderation_notes is not None:
        report.moderation_notes = report_update.moderation_notes
    
    try:
        db.commit()
        db.refresh(report)
        logger.info(f"User report updated by moderator {moderator_id}: {report_id}")
        return report
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    except Exception as e:
        db.rollback()
        logger.error(f"Error updating user report: {e}")
        raise HTTPException(status_code=500, detail="Error updating user report")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8004,
        reload=True,
        workers=4
    )
