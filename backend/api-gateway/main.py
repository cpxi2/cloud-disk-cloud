from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse, RedirectResponse
import httpx
import os
from dotenv import load_dotenv
import logging
from datetime import datetime

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("api-gateway.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="CloudVault API Gateway",
    description="API Gateway for CloudVault Cloud Storage Service",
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

# Service URLs from environment variables
SERVICE_URLS = {
    "user": os.getenv("USER_SERVICE_URL", "http://user-service:8001"),
    "file": os.getenv("FILE_SERVICE_URL", "http://file-service:8002"),
    "media": os.getenv("MEDIA_SERVICE_URL", "http://media-processing-service:8003"),
    "content": os.getenv("CONTENT_SERVICE_URL", "http://content-moderation-service:8004"),
    "auth": os.getenv("AUTH_SERVICE_URL", "http://auth-service:8005"),
    "notification": os.getenv("NOTIFICATION_SERVICE_URL", "http://notification-service:8006"),
    "search": os.getenv("SEARCH_SERVICE_URL", "http://search-service:8007"),
    "sharing": os.getenv("SHARING_SERVICE_URL", "http://sharing-service:8008"),
}

# Create HTTP client with connection pooling
client = httpx.AsyncClient(timeout=30.0)

# Request logging middleware
@app.middleware("http")
async def log_requests(request: Request, call_next):
    start_time = datetime.utcnow()
    response = await call_next(request)
    process_time = (datetime.utcnow() - start_time).total_seconds() * 1000  # in milliseconds
    
    logger.info(
        f"Request: {request.method} {request.url.path} | "
        f"Status: {response.status_code} | "
        f"Duration: {process_time:.2f}ms | "
        f"Client: {request.client.host}"
    )
    
    return response

# Health check endpoint
@app.get("/health", tags=["system"])
async def health_check():
    """Health check endpoint for API Gateway"""
    return {"status": "healthy", "service": "api-gateway"}

# Service health check endpoint
@app.get("/health/{service_name}", tags=["system"])
async def service_health_check(service_name: str):
    """Check health of a specific microservice"""
    if service_name not in SERVICE_URLS:
        return JSONResponse(
            status_code=404,
            content={"error": f"Service {service_name} not found"}
        )
    
    try:
        response = await client.get(f"{SERVICE_URLS[service_name]}/health")
        return response.json()
    except Exception as e:
        logger.error(f"Error checking health for {service_name}: {str(e)}")
        return JSONResponse(
            status_code=503,
            content={"status": "unhealthy", "service": service_name, "error": str(e)}
        )

# User Service Routes
@app.api_route("/api/v1/users/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def user_service_proxy(request: Request, path: str):
    """Proxy requests to User Service"""
    url = f"{SERVICE_URLS['user']}/api/v1/users/{path}"
    return await proxy_request(request, url)

# Auth Service Routes
@app.api_route("/api/v1/auth/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def auth_service_proxy(request: Request, path: str):
    """Proxy requests to Auth Service"""
    url = f"{SERVICE_URLS['auth']}/api/v1/auth/{path}"
    return await proxy_request(request, url)

# File Service Routes
@app.api_route("/api/v1/files/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def file_service_proxy(request: Request, path: str):
    """Proxy requests to File Service"""
    url = f"{SERVICE_URLS['file']}/api/v1/files/{path}"
    return await proxy_request(request, url)

# Folder Service Routes
@app.api_route("/api/v1/folders/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def folder_service_proxy(request: Request, path: str):
    """Proxy requests to Folder Service (part of File Service)"""
    url = f"{SERVICE_URLS['file']}/api/v1/folders/{path}"
    return await proxy_request(request, url)

# Media Processing Service Routes
@app.api_route("/api/v1/media/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def media_service_proxy(request: Request, path: str):
    """Proxy requests to Media Processing Service"""
    url = f"{SERVICE_URLS['media']}/api/v1/media/{path}"
    return await proxy_request(request, url)

# Content Moderation Service Routes
@app.api_route("/api/v1/content/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def content_service_proxy(request: Request, path: str):
    """Proxy requests to Content Moderation Service"""
    url = f"{SERVICE_URLS['content']}/api/v1/content/{path}"
    return await proxy_request(request, url)

# Notification Service Routes
@app.api_route("/api/v1/notifications/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def notification_service_proxy(request: Request, path: str):
    """Proxy requests to Notification Service"""
    url = f"{SERVICE_URLS['notification']}/api/v1/notifications/{path}"
    return await proxy_request(request, url)

# Search Service Routes
@app.api_route("/api/v1/search/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def search_service_proxy(request: Request, path: str):
    """Proxy requests to Search Service"""
    url = f"{SERVICE_URLS['search']}/api/v1/search/{path}"
    return await proxy_request(request, url)

# Sharing Service Routes
@app.api_route("/api/v1/shares/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def sharing_service_proxy(request: Request, path: str):
    """Proxy requests to Sharing Service"""
    url = f"{SERVICE_URLS['sharing']}/api/v1/shares/{path}"
    return await proxy_request(request, url)

# Tag Service Routes
@app.api_route("/api/v1/tags/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def tag_service_proxy(request: Request, path: str):
    """Proxy requests to Tag Service (part of File Service)"""
    url = f"{SERVICE_URLS['file']}/api/v1/tags/{path}"
    return await proxy_request(request, url)

# Root route redirect to docs
@app.get("/")
async def root():
    return RedirectResponse(url="/docs")

# Proxy request implementation
async def proxy_request(request: Request, url: str):
    """Proxy the incoming request to the specified URL"""
    try:
        # Read request body
        body = await request.body()
        
        # Prepare headers
        headers = dict(request.headers)
        headers.pop("host", None)  # Remove host header to avoid conflicts
        
        # Make the request to the target service
        response = await client.request(
            method=request.method,
            url=url,
            headers=headers,
            content=body,
            params=request.query_params,
        )
        
        # Return the response from the target service
        return Response(
            content=response.content,
            status_code=response.status_code,
            headers=dict(response.headers)
        )
    except httpx.TimeoutException:
        logger.error(f"Request timed out: {request.method} {url}")
        return JSONResponse(
            status_code=504,
            content={"error": "Request timed out"}
        )
    except httpx.RequestError as e:
        logger.error(f"Request error: {str(e)}")
        return JSONResponse(
            status_code=503,
            content={"error": "Service unavailable"}
        )
    except Exception as e:
        logger.error(f"Unexpected error: {str(e)}")
        return JSONResponse(
            status_code=500,
            content={"error": "Internal server error"}
        )

# Shutdown event handler
@app.on_event("shutdown")
async def shutdown_event():
    """Close the HTTP client when the application shuts down"""
    await client.aclose()
    logger.info("API Gateway shutdown complete")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        workers=4
    )
