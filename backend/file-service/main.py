from fastapi import FastAPI, Depends, HTTPException, status, UploadFile, File, Query, Path, Body
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, StreamingResponse, JSONResponse
from fastapi.security import OAuth2PasswordBearer
from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any, Union
from datetime import datetime
import uuid
import os
import logging
import mimetypes
from dotenv import load_dotenv
from sqlalchemy import create_engine, Column, String, DateTime, Integer, ForeignKey, JSON, Enum
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session, relationship
from sqlalchemy.exc import IntegrityError
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from jose import JWTError, jwt
from urllib.parse import unquote
import magic
from enum import Enum as PyEnum

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("file-service.log"),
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
MINIO_ACCESS_KEY = os.getenv("MINio_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINio_BUCKET_NAME = os.getenv("MINIO_BUCKET_NAME", "cloudvault")
MINIO_SECURE = os.getenv("MINIO_SECURE", "False").lower() == "true"

# Initialize MinIO/S3 client
s3_client = boto3.client(
    's3',
    endpoint_url=f"http://{MINIO_ENDPOINT}" if not MINio_SECURE else f"https://{MINIO_ENDPOINT}",
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
    region_name='us-east-1'  # Required for AWS S3, can be any for MinIO
)

# Create bucket if it doesn't exist
try:
    s3_client.head_bucket(Bucket=MINio_BUCKET_NAME)
except ClientError as e:
    if e.response['Error']['Code'] == '404':
        s3_client.create_bucket(Bucket=minio_BUCKET_NAME)
        logger.info(f"Created new bucket: {minio_BUCKET_NAME}")
    else:
        logger.error(f"Error checking/creating bucket: {e}")
        raise

# Security settings
SECRET_KEY = os.getenv("SECRET_KEY", "your-secret-key-keep-it-safe")
ALGORITHM = "HS256"

# OAuth2 scheme
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/auth/token")

app = FastAPI(
    title="CloudVault File Service",
    description="File management service for CloudVault Cloud Storage",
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
class FileStatus(PyEnum):
    UPLOADING = "uploading"
    COMPLETED = "completed"
    PROCESSING = "processing"
    PROCESSED = "processed"
    MODERATION_PENDING = "moderation_pending"
    MODERATION_APPROVED = "moderation_approved"
    MODERATION_REJECTED = "moderation_rejected"

class DBFile(Base):
    __tablename__ = "files"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    user_id = Column(String, index=True, nullable=False)
    folder_id = Column(String, ForeignKey("folders.id"), nullable=True)
    name = Column(String, nullable=False)
    original_name = Column(String, nullable=False)
    path = Column(String, nullable=False)
    size = Column(Integer, nullable=False)
    type = Column(String, nullable=False)  # file or folder
    mime_type = Column(String, nullable=True)
    extension = Column(String, nullable=True)
    status = Column(Enum(FileStatus), default=FileStatus.UPLOADING)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    last_accessed_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    metadata = Column(JSON, nullable=True)
    
    # Relationships
    folder = relationship("DBFolder", back_populates="files")
    tags = relationship("DBTag", secondary="file_tags", back_populates="files")

class DBFolder(Base):
    __tablename__ = "folders"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    user_id = Column(String, index=True, nullable=False)
    name = Column(String, nullable=False)
    parent_id = Column(String, ForeignKey("folders.id"), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    # Relationships
    parent = relationship("DBFolder", remote_side=[id], back_populates="children")
    children = relationship("DBFolder", back_populates="parent")
    files = relationship("DBFile", back_populates="folder")

class DBTag(Base):
    __tablename__ = "tags"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    user_id = Column(String, index=True, nullable=False)
    name = Column(String, nullable=False)
    color = Column(String, default="#000000")
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    # Relationships
    files = relationship("DBFile", secondary="file_tags", back_populates="tags")

class DBFileTag(Base):
    __tablename__ = "file_tags"
    
    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    file_id = Column(String, ForeignKey("files.id"), nullable=False)
    tag_id = Column(String, ForeignKey("tags.id"), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

# Create database tables
Base.metadata.create_all(bind=engine)

# Pydantic models
class FileBase(BaseModel):
    name: Optional[str] = None
    folder_id: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None

class FileCreate(FileBase):
    name: str
    parent_folder_id: Optional[str] = None

class FileUpdate(FileBase):
    pass

class FileInDBBase(FileBase):
    id: str
    user_id: str
    original_name: str
    path: str
    size: int
    type: str
    mime_type: Optional[str]
    extension: Optional[str]
    status: FileStatus
    created_at: datetime
    updated_at: datetime
    last_accessed_at: datetime
    
    class Config:
        orm_mode = True

class File(FileInDBBase):
    pass

class FolderBase(BaseModel):
    name: str
    parent_id: Optional[str] = None

class FolderCreate(FolderBase):
    pass

class FolderUpdate(BaseModel):
    name: Optional[str] = None
    parent_id: Optional[str] = None

class FolderInDBBase(FolderBase):
    id: str
    user_id: str
    created_at: datetime
    updated_at: datetime
    
    class Config:
        orm_mode = True

class Folder(FolderInDBBase):
    pass

class TagBase(BaseModel):
    name: str
    color: Optional[str] = None

class TagCreate(TagBase):
    pass

class TagUpdate(BaseModel):
    name: Optional[str] = None
    color: Optional[str] = None

class TagInDBBase(TagBase):
    id: str
    user_id: str
    created_at: datetime
    updated_at: datetime
    
    class Config:
        orm_mode = True

class Tag(TagInDBBase):
    pass

class FileTag(BaseModel):
    file_id: str
    tag_id: str

class FileResponse(BaseModel):
    id: str
    name: str
    original_name: str
    path: str
    size: int
    type: str
    mime_type: Optional[str]
    extension: Optional[str]
    status: FileStatus
    folder_id: Optional[str]
    created_at: datetime
    updated_at: datetime
    tags: Optional[List[Tag]] = None
    metadata: Optional[Dict[str, Any]] = None

class FolderResponse(BaseModel):
    id: str
    name: str
    parent_id: Optional[str]
    created_at: datetime
    updated_at: datetime
    files_count: Optional[int] = None
    subfolders_count: Optional[int] = None

class UploadResponse(BaseModel):
    id: str
    name: str
    original_name: str
    size: int
    mime_type: str
    status: FileStatus
    created_at: datetime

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

def get_folder_path(user_id: str, folder_id: str) -> str:
    """Generate folder path for storage"""
    return f"users/{user_id}/folders/{folder_id}"

def get_file_mime_type(file_path: str) -> str:
    """Detect file MIME type"""
    mime = magic.from_file(file_path, mime=True)
    return mime or "application/octet-stream"

def get_file_extension(filename: str) -> Optional[str]:
    """Get file extension from filename"""
    if "." in filename:
        return filename.split(".")[-1].lower()
    return None

def get_file_metadata(file_path: str) -> Dict[str, Any]:
    """Get file metadata"""
    # This is a placeholder - in a real implementation, you might extract EXIF data, etc.
    return {}

# API routes
@app.get("/health", tags=["system"])
async def health_check():
    """Health check endpoint for File Service"""
    return {"status": "healthy", "service": "file-service"}

# Folder routes
@app.post("/api/v1/folders", response_model=FolderResponse, tags=["folders"])
async def create_folder(
    folder: FolderCreate,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Create a new folder"""
    # Check if parent folder exists and belongs to the user
    if folder.parent_id:
        parent_folder = db.query(DBFolder).filter(
            DBFolder.id == folder.parent_id,
            DBFolder.user_id == user_id
        ).first()
        if not parent_folder:
            raise HTTPException(status_code=404, detail="Parent folder not found")
    
    # Check if folder with the same name exists in the parent folder
    existing_folder = db.query(DBFolder).filter(
        DBFolder.name == folder.name,
        DBFolder.parent_id == folder.parent_id,
        DBFolder.user_id == user_id
    ).first()
    if existing_folder:
        raise HTTPException(status_code=400, detail="Folder with this name already exists")
    
    # Create new folder
    db_folder = DBFolder(
        user_id=user_id,
        name=folder.name,
        parent_id=folder.parent_id
    )
    
    try:
        db.add(db_folder)
        db.commit()
        db.refresh(db_folder)
        logger.info(f"Folder created: {db_folder.id} by user {user_id}")
        
        # Return folder with counts
        files_count = db.query(DBFile).filter(
            DBFile.folder_id == db_folder.id,
            DBFile.user_id == user_id
        ).count()
        
        subfolders_count = db.query(DBFolder).filter(
            DBFolder.parent_id == db_folder.id,
            DBFolder.user_id == user_id
        ).count()
        
        return {
            **db_folder.__dict__,
            "files_count": files_count,
            "subfolders_count": subfolders_count
        }
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )

@app.get("/api/v1/folders", response_model=List[FolderResponse], tags=["folders"])
async def list_folders(
    parent_id: Optional[str] = None,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """List folders for the current user"""
    query = db.query(DBFolder).filter(DBFolder.user_id == user_id)
    
    if parent_id is not None:
        if parent_id.lower() == "root":
            query = query.filter(DBFolder.parent_id == None)
        else:
            # Check if parent folder exists and belongs to the user
            parent_folder = db.query(DBFolder).filter(
                DBFolder.id == parent_id,
                DBFolder.user_id == user_id
            ).first()
            if not parent_folder:
                raise HTTPException(status_code=404, detail="Parent folder not found")
            
            query = query.filter(DBFolder.parent_id == parent_id)
    
    folders = query.all()
    
    # Add file and subfolder counts
    result = []
    for folder in folders:
        files_count = db.query(DBFile).filter(
            DBFile.folder_id == folder.id,
            DBFile.user_id == user_id
        ).count()
        
        subfolders_count = db.query(DBFolder).filter(
            DBFolder.parent_id == folder.id,
            DBFolder.user_id == user_id
        ).count()
        
        result.append({
            **folder.__dict__,
            "files_count": files_count,
            "subfolders_count": subfolders_count
        })
    
    return result

@app.get("/api/v1/folders/{folder_id}", response_model=FolderResponse, tags=["folders"])
async def get_folder(
    folder_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get folder details"""
    folder = db.query(DBFolder).filter(
        DBFolder.id == folder_id,
        DBFolder.user_id == user_id
    ).first()
    
    if not folder:
        raise HTTPException(status_code=404, detail="Folder not found")
    
    # Add file and subfolder counts
    files_count = db.query(DBFile).filter(
        DBFile.folder_id == folder.id,
        DBFile.user_id == user_id
    ).count()
    
    subfolders_count = db.query(DBFolder).filter(
        DBFolder.parent_id == folder.id,
        DBFolder.user_id == user_id
    ).count()
    
    return {
        **folder.__dict__,
        "files_count": files_count,
        "subfolders_count": subfolders_count
    }

@app.put("/api/v1/folders/{folder_id}", response_model=FolderResponse, tags=["folders"])
async def update_folder(
    folder_id: str,
    folder_update: FolderUpdate,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Update folder"""
    folder = db.query(DBFolder).filter(
        DBFolder.id == folder_id,
        DBFolder.user_id == user_id
    ).first()
    
    if not folder:
        raise HTTPException(status_code=404, detail="Folder not found")
    
    # Check if moving to a different parent folder
    if folder_update.parent_id is not None:
        if folder_update.parent_id == folder_id:
            raise HTTPException(status_code=400, detail="A folder cannot be its own parent")
        
        # Check if parent folder exists and belongs to the user
        if folder_update.parent_id.lower() != "root":
            parent_folder = db.query(DBFolder).filter(
                DBFolder.id == folder_update.parent_id,
                DBFolder.user_id == user_id
            ).first()
            if not parent_folder:
                raise HTTPException(status_code=404, detail="Parent folder not found")
    
    # Check if folder with the same name exists in the new parent folder
    new_parent_id = folder_update.parent_id if folder_update.parent_id and folder_update.parent_id.lower() != "root" else None
    if folder_update.name or new_parent_id is not None:
        name = folder_update.name if folder_update.name else folder.name
        existing_folder = db.query(DBFolder).filter(
            DBFolder.name == name,
            DBFolder.parent_id == new_parent_id,
            DBFolder.user_id == user_id,
            DBFolder.id != folder_id
        ).first()
        if existing_folder:
            raise HTTPException(status_code=400, detail="Folder with this name already exists in the target location")
    
    # Update folder
    if folder_update.name:
        folder.name = folder_update.name
    
    if folder_update.parent_id is not None:
        if folder_update.parent_id.lower() == "root":
            folder.parent_id = None
        else:
            folder.parent_id = folder_update.parent_id
    
    try:
        db.commit()
        db.refresh(folder)
        logger.info(f"Folder updated: {folder.id} by user {user_id}")
        
        # Add file and subfolder counts
        files_count = db.query(DBFile).filter(
            DBFile.folder_id == folder.id,
            DBFile.user_id == user_id
        ).count()
        
        subfolders_count = db.query(DBFolder).filter(
            DBFolder.parent_id == folder.id,
            DBFolder.user_id == user_id
        ).count()
        
        return {
            **folder.__dict__,
            "files_count": files_count,
            "subfolders_count": subfolders_count
        }
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )

@app.delete("/api/v1/folders/{folder_id}", status_code=204, tags=["folders"])
async def delete_folder(
    folder_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Delete folder"""
    folder = db.query(DBFolder).filter(
        DBFolder.id == folder_id,
        DBFolder.user_id == user_id
    ).first()
    
    if not folder:
        raise HTTPException(status_code=404, detail="Folder not found")
    
    # Check if folder is empty
    files_count = db.query(DBFile).filter(
        DBFile.folder_id == folder.id,
        DBFile.user_id == user_id
    ).count()
    
    subfolders_count = db.query(DBFolder).filter(
        DBFolder.parent_id == folder.id,
        DBFolder.user_id == user_id
    ).count()
    
    if files_count > 0 or subfolders_count > 0:
        raise HTTPException(status_code=400, detail="Folder is not empty")
    
    db.delete(folder)
    db.commit()
    logger.info(f"Folder deleted: {folder.id} by user {user_id}")
    return None

# File routes
@app.post("/api/v1/files/upload", response_model=UploadResponse, tags=["files"])
async def upload_file(
    file: UploadFile = File(...),
    folder_id: Optional[str] = None,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Upload a new file"""
    # Check if folder exists and belongs to the user
    if folder_id:
        folder = db.query(DBFolder).filter(
            DBFolder.id == folder_id,
            DBFolder.user_id == user_id
        ).first()
        if not folder:
            raise HTTPException(status_code=404, detail="Folder not found")
    
    # Generate file ID and path
    file_id = str(uuid.uuid4())
    extension = get_file_extension(file.filename)
    file_path = get_file_path(user_id, file_id, extension)
    
    # Get file size
    file.file.seek(0, 2)  # Move to the end of the file
    file_size = file.file.tell()
    file.file.seek(0)  # Reset to the beginning
    
    # Get MIME type
    mime_type = file.content_type or mimetypes.guess_type(file.filename)[0] or "application/octet-stream"
    
    # Create file record in database
    db_file = DBFile(
        id=file_id,
        user_id=user_id,
        folder_id=folder_id,
        name=file.filename,
        original_name=file.filename,
        path=file_path,
        size=file_size,
        type="file",
        mime_type=mime_type,
        extension=extension,
        status=FileStatus.UPLOADING
    )
    
    try:
        db.add(db_file)
        db.commit()
        db.refresh(db_file)
        logger.info(f"File record created: {file_id} by user {user_id}")
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )
    
    # Upload file to MinIO/S3
    try:
        s3_client.upload_fileobj(
            file.file,
            minio_BUCKET_NAME,
            file_path,
            ExtraArgs={"ContentType": mime_type}
        )
        logger.info(f"File uploaded: {file_path} to bucket {minio_BUCKET_NAME}")
        
        # Update file status
        db_file.status = FileStatus.COMPLETED
        db.commit()
        db.refresh(db_file)
        
        return {
            "id": db_file.id,
            "name": db_file.name,
            "original_name": db_file.original_name,
            "size": db_file.size,
            "mime_type": db_file.mime_type,
            "status": db_file.status,
            "created_at": db_file.created_at
        }
    except NoCredentialsError:
        db.rollback()
        logger.error(f"Credentials not available for MinIO/S3")
        raise HTTPException(status_code=500, detail="Storage service credentials not available")
    except ClientError as e:
        db.rollback()
        logger.error(f"Error uploading file to MinIO/S3: {e}")
        raise HTTPException(status_code=500, detail="Error uploading file to storage")
    except Exception as e:
        db.rollback()
        logger.error(f"Unexpected error uploading file: {e}")
        raise HTTPException(status_code=500, detail="Unexpected error uploading file")

@app.get("/api/v1/files", response_model=List[FileResponse], tags=["files"])
async def list_files(
    folder_id: Optional[str] = None,
    type_filter: Optional[str] = None,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """List files for the current user"""
    query = db.query(DBFile).filter(DBFile.user_id == user_id)
    
    if folder_id is not None:
        if folder_id.lower() == "root":
            query = query.filter(DBFile.folder_id == None)
        else:
            # Check if folder exists and belongs to the user
            folder = db.query(DBFolder).filter(
                DBFolder.id == folder_id,
                DBFolder.user_id == user_id
            ).first()
            if not folder and folder_id is not None:
                raise HTTPException(status_code=404, detail="Folder not found")
            
            query = query.filter(DBFile.folder_id == folder_id)
    
    if type_filter:
        if type_filter.lower() == "image":
            query = query.filter(DBFile.mime_type.like("image/%"))
        elif type_filter.lower() == "video":
            query = query.filter(DBFile.mime_type.like("video/%"))
        elif type_filter.lower() == "audio":
            query = query.filter(DBFile.mime_type.like("audio/%"))
        elif type_filter.lower() == "document":
            query = query.filter(DBFile.mime_type.in_(["application/pdf", "application/msword", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "application/vnd.ms-excel", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"]))
    
    files = query.all()
    
    # Add tags to each file
    result = []
    for file in files:
        tags = db.query(DBTag).join(DBFileTag).filter(
            DBFileTag.file_id == file.id
        ).all()
        
        result.append({
            **file.__dict__,
            "tags": tags
        })
    
    return result

@app.get("/api/v1/files/{file_id}", response_model=FileResponse, tags=["files"])
async def get_file(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get file details"""
    file = db.query(DBFile).filter(
        DBFile.id == file_id,
        DBFile.user_id == user_id
    ).first()
    
    if not file:
        raise HTTPException(status_code=404, detail="File not found")
    
    # Get tags
    tags = db.query(DBTag).join(DBFileTag).filter(
        DBFileTag.file_id == file.id
    ).all()
    
    # Update last accessed time
    file.last_accessed_at = datetime.utcnow()
    db.commit()
    db.refresh(file)
    
    return {
        **file.__dict__,
        "tags": tags
    }

@app.get("/api/v1/files/{file_id}/download", tags=["files"])
async def download_file(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Download a file"""
    file = db.query(DBFile).filter(
        DBFile.id == file_id,
        DBFile.user_id == user_id
    ).first()
    
    if not file:
        raise HTTPException(status_code=404, detail="File not found")
    
    # Check if file is available for download
    if file.status in [FileStatus.MODERATION_PENDING, FileStatus.MODERATION_REJECTED]:
        raise HTTPException(status_code=403, detail="File is not available for download")
    
    # Get file from MinIO/S3
    try:
        response = s3_client.get_object(
            Bucket=minio_BUCKET_NAME,
            Key=file.path
        )
        
        # Update last accessed time
        file.last_accessed_at = datetime.utcnow()
        db.commit()
        
        logger.info(f"File downloaded: {file.id} by user {user_id}")
        
        return StreamingResponse(
            response['Body'],
            media_type=file.mime_type,
            headers={
                "Content-Disposition": f"attachment; filename={unquote(file.name)}",
                "Content-Length": str(file.size)
            }
        )
    except ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey':
            logger.error(f"File not found in storage: {file.path}")
            raise HTTPException(status_code=404, detail="File not found in storage")
        else:
            logger.error(f"Error downloading file from storage: {e}")
            raise HTTPException(status_code=500, detail="Error downloading file from storage")
    except Exception as e:
        logger.error(f"Unexpected error downloading file: {e}")
        raise HTTPException(status_code=500, detail="Unexpected error downloading file")

@app.put("/api/v1/files/{file_id}", response_model=FileResponse, tags=["files"])
async def update_file(
    file_id: str,
    file_update: FileUpdate,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Update file metadata"""
    file = db.query(DBFile).filter(
        DBFile.id == file_id,
        DBFile.user_id == user_id
    ).first()
    
    if not file:
        raise HTTPException(status_code=404, detail="File not found")
    
    # Check if moving to a different folder
    if file_update.folder_id is not None:
        if file_update.folder_id.lower() == "root":
            new_folder_id = None
        else:
            # Check if folder exists and belongs to the user
            folder = db.query(DBFolder).filter(
                DBFolder.id == file_update.folder_id,
                DBFolder.user_id == user_id
            ).first()
            if not folder:
                raise HTTPException(status_code=404, detail="Folder not found")
            new_folder_id = folder.id
        
        # Check if file with the same name exists in the new folder
        if file_update.name or new_folder_id != file.folder_id:
            name = file_update.name if file_update.name else file.name
            existing_file = db.query(DBFile).filter(
                DBFile.name == name,
                DBFile.folder_id == new_folder_id,
                DBFile.user_id == user_id,
                DBFile.id != file_id
            ).first()
            if existing_file:
                raise HTTPException(status_code=400, detail="File with this name already exists in the target location")
        
        file.folder_id = new_folder_id
    
    # Update file name
    if file_update.name:
        # Check if file with the same name exists in the same folder
        existing_file = db.query(DBFile).filter(
            DBFile.name == file_update.name,
            DBFile.folder_id == file.folder_id,
            DBFile.user_id == user_id,
            DBFile.id != file_id
        ).first()
        if existing_file:
            raise HTTPException(status_code=400, detail="File with this name already exists in the current folder")
        
        file.name = file_update.name
    
    # Update metadata
    if file_update.metadata is not None:
        file.metadata = file_update.metadata
    
    try:
        db.commit()
        db.refresh(file)
        logger.info(f"File updated: {file.id} by user {user_id}")
        
        # Get tags
        tags = db.query(DBTag).join(DBFileTag).filter(
            DBFileTag.file_id == file.id
        ).all()
        
        return {
            **file.__dict__,
            "tags": tags
        }
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )

@app.delete("/api/v1/files/{file_id}", status_code=204, tags=["files"])
async def delete_file(
    file_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Delete a file"""
    file = db.query(DBFile).filter(
        DBFile.id == file_id,
        DBFile.user_id == user_id
    ).first()
    
    if not file:
        raise HTTPException(status_code=404, detail="File not found")
    
    # Delete file from MinIO/S3
    try:
        s3_client.delete_object(
            Bucket=minio_BUCKET_NAME,
            Key=file.path
        )
        logger.info(f"File deleted from storage: {file.path}")
    except ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey':
            logger.warning(f"File not found in storage: {file.path}")
        else:
            logger.error(f"Error deleting file from storage: {e}")
            raise HTTPException(status_code=500, detail="Error deleting file from storage")
    
    # Delete file tags
    db.query(DBFileTag).filter(DBFileTag.file_id == file.id).delete()
    
    # Delete file from database
    db.delete(file)
    db.commit()
    logger.info(f"File deleted: {file.id} by user {user_id}")
    return None

# Tag routes
@app.post("/api/v1/tags", response_model=Tag, tags=["tags"])
async def create_tag(
    tag: TagCreate,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Create a new tag"""
    # Check if tag with the same name exists
    existing_tag = db.query(DBTag).filter(
        DBTag.name == tag.name,
        DBTag.user_id == user_id
    ).first()
    if existing_tag:
        raise HTTPException(status_code=400, detail="Tag with this name already exists")
    
    # Create new tag
    db_tag = DBTag(
        user_id=user_id,
        name=tag.name,
        color=tag.color or "#000000"
    )
    
    try:
        db.add(db_tag)
        db.commit()
        db.refresh(db_tag)
        logger.info(f"Tag created: {db_tag.id} by user {user_id}")
        return db_tag
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )

@app.get("/api/v1/tags", response_model=List[Tag], tags=["tags"])
async def list_tags(
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """List tags for the current user"""
    tags = db.query(DBTag).filter(DBTag.user_id == user_id).all()
    return tags

@app.get("/api/v1/tags/{tag_id}", response_model=Tag, tags=["tags"])
async def get_tag(
    tag_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Get tag details"""
    tag = db.query(DBTag).filter(
        DBTag.id == tag_id,
        DBTag.user_id == user_id
    ).first()
    
    if not tag:
        raise HTTPException(status_code=404, detail="Tag not found")
    
    return tag

@app.put("/api/v1/tags/{tag_id}", response_model=Tag, tags=["tags"])
async def update_tag(
    tag_id: str,
    tag_update: TagUpdate,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Update tag"""
    tag = db.query(DBTag).filter(
        DBTag.id == tag_id,
        DBTag.user_id == user_id
    ).first()
    
    if not tag:
        raise HTTPException(status_code=404, detail="Tag not found")
    
    # Check if tag with the same name exists
    if tag_update.name and tag_update.name != tag.name:
        existing_tag = db.query(DBTag).filter(
            DBTag.name == tag_update.name,
            DBTag.user_id == user_id,
            DBTag.id != tag_id
        ).first()
        if existing_tag:
            raise HTTPException(status_code=400, detail="Tag with this name already exists")
    
    # Update tag
    if tag_update.name:
        tag.name = tag_update.name
    
    if tag_update.color:
        tag.color = tag_update.color
    
    try:
        db.commit()
        db.refresh(tag)
        logger.info(f"Tag updated: {tag.id} by user {user_id}")
        return tag
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )

@app.delete("/api/v1/tags/{tag_id}", status_code=204, tags=["tags"])
async def delete_tag(
    tag_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Delete tag"""
    tag = db.query(DBTag).filter(
        DBTag.id == tag_id,
        DBTag.user_id == user_id
    ).first()
    
    if not tag:
        raise HTTPException(status_code=404, detail="Tag not found")
    
    # Remove tag from all files
    db.query(DBFileTag).filter(DBFileTag.tag_id == tag_id).delete()
    
    # Delete tag
    db.delete(tag)
    db.commit()
    logger.info(f"Tag deleted: {tag.id} by user {user_id}")
    return None

# File-Tag association routes
@app.post("/api/v1/files/{file_id}/tags", response_model=List[Tag], tags=["files", "tags"])
async def add_tags_to_file(
    file_id: str,
    tag_ids: List[str] = Body(..., embed=True),
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Add tags to a file"""
    # Check if file exists and belongs to the user
    file = db.query(DBFile).filter(
        DBFile.id == file_id,
        DBFile.user_id == user_id
    ).first()
    
    if not file:
        raise HTTPException(status_code=404, detail="File not found")
    
    # Check if tags exist and belong to the user
    tags = []
    for tag_id in tag_ids:
        tag = db.query(DBTag).filter(
            DBTag.id == tag_id,
            DBTag.user_id == user_id
        ).first()
        
        if not tag:
            raise HTTPException(status_code=404, detail=f"Tag {tag_id} not found")
        
        tags.append(tag)
    
    # Add tags to file
    for tag in tags:
        # Check if tag is already associated with the file
        existing_association = db.query(DBFileTag).filter(
            DBFileTag.file_id == file_id,
            DBFileTag.tag_id == tag.id
        ).first()
        
        if not existing_association:
            db_file_tag = DBFileTag(
                file_id=file_id,
                tag_id=tag.id
            )
            db.add(db_file_tag)
    
    try:
        db.commit()
        logger.info(f"Tags added to file: {file_id} by user {user_id}")
        
        # Get all tags for the file
        file_tags = db.query(DBTag).join(DBFileTag).filter(
            DBFileTag.file_id == file_id
        ).all()
        
        return file_tags
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=400,
            detail="Database integrity error"
        )

@app.delete("/api/v1/files/{file_id}/tags/{tag_id}", status_code=204, tags=["files", "tags"])
async def remove_tag_from_file(
    file_id: str,
    tag_id: str,
    user_id: str = Depends(get_current_user_id),
    db: Session = Depends(get_db)
):
    """Remove a tag from a file"""
    # Check if file exists and belongs to the user
    file = db.query(DBFile).filter(
        DBFile.id == file_id,
        DBFile.user_id == user_id
    ).first()
    
    if not file:
        raise HTTPException(status_code=404, detail="File not found")
    
    # Check if tag exists and belongs to the user
    tag = db.query(DBTag).filter(
        DBTag.id == tag_id,
        DBTag.user_id == user_id
    ).first()
    
    if not tag:
        raise HTTPException(status_code=404, detail="Tag not found")
    
    # Check if tag is associated with the file
    file_tag = db.query(DBFileTag).filter(
        DBFileTag.file_id == file_id,
        DBFileTag.tag_id == tag_id
    ).first()
    
    if not file_tag:
        raise HTTPException(status_code=404, detail="Tag is not associated with this file")
    
    # Remove tag from file
    db.delete(file_tag)
    db.commit()
    logger.info(f"Tag removed from file: {file_id} by user {user_id}")
    return None

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8002,
        reload=True,
        workers=4
    )
