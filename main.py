"""
FastAPI - Schema Extractor API
Coordinates schema extraction and relationship detection via Azure Functions.

Endpoints
─────────────────────────────────────────────────────────────────────
CORE
  POST   /api/process                          Initial processing
  GET    /api/status/{user_id}/{job_id}        Poll job status / get result

AI RETRY  (shown when model_source = "rule_based_fallback")
  POST   /api/retry-ai/{user_id}/{job_id}      Re-run AI ER modeling only

RELATIONSHIP EDITING  (for React Flow node-based UI)
  GET    /api/relationships/{user_id}/{job_id}              List all
  POST   /api/relationships/{user_id}/{job_id}              Add new
  PATCH  /api/relationships/{user_id}/{job_id}              Edit existing
  DELETE /api/relationships/{user_id}/{job_id}              Delete one

ENTITY / KEY EDITING
  GET    /api/entities/{user_id}/{job_id}                   List all entities
  PATCH  /api/entities/{user_id}/{job_id}/{entity_name}     Edit PK / column meta

SCHEMA EDITING  (existing)
  PUT    /api/schema/{user_id}/{job_id}/{table_name}        Update data types
  GET    /api/debug/list-schemas/{user_id}/{job_id}
  GET    /api/debug/view-schema/{user_id}/{job_id}/{table_name}
"""

from dotenv import load_dotenv
import os

load_dotenv()

from fastapi import FastAPI, HTTPException, Body, Query
from pydantic import BaseModel, Field
from fastapi.middleware.cors import CORSMiddleware
from azure.storage.blob import BlobServiceClient
from azure.core.exceptions import ResourceNotFoundError
import json
from datetime import datetime
import logging
import requests
from typing import Optional, List
import time
import msal


app = FastAPI(
    title="Schema Extractor API",
    description="API for extracting schemas, detecting relationships, and editing ER models",
    version="3.0.0"
)

# 2. Define allowed origins
origins = [
    "http://localhost:8080",
    "http://localhost:3000", 
    "http://127.0.0.1:8080",
    "http://localhost:9000",
    "https://www.veriton.ai",    
    "https://veriton.ai",   

]

# 3. Add the middleware to the app
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,            # Allows specific origins
    allow_credentials=True,
    allow_methods=["*"],              # Allows all methods (GET, POST, PUT, DELETE, etc.)
    allow_headers=["*"],              # Allows all headers (Authorization, Content-Type, etc.)
)



logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ============================================================
# CONFIGURATION
# ============================================================
STORAGE_ACCOUNT_NAME = os.getenv("STORAGE_ACCOUNT_NAME")
STORAGE_ACCOUNT_KEY  = os.getenv("STORAGE_ACCOUNT_KEY")
USER_CONTAINER_NAME  = os.getenv("USER_CONTAINER_NAME", "userdata")
RELATIONSHIPS_CONTAINER_NAME = os.getenv("RELATIONSHIPS_CONTAINER_NAME", "relationships")
NORMALIZED_CONTAINER_NAME    = os.getenv("NORMALIZED_CONTAINER_NAME", "normalized")
METADATA_CONTAINER_NAME      = os.getenv("METADATA_CONTAINER_NAME", "metadata")



FUNCTION_APP_URL     = os.getenv("FUNCTION_APP_URL", "http://localhost:7071")
FUNCTION_KEY         = os.getenv("FUNCTION_KEY")

if not STORAGE_ACCOUNT_NAME or not STORAGE_ACCOUNT_KEY:
    logger.error("❌ Missing STORAGE_ACCOUNT_NAME or STORAGE_ACCOUNT_KEY")
    raise ValueError("Azure Storage credentials not configured")

if not FUNCTION_KEY:
    logger.warning("⚠️ FUNCTION_KEY not set - function calls may fail")

conn_str = (
    f"DefaultEndpointsProtocol=https;"
    f"AccountName={STORAGE_ACCOUNT_NAME};"
    f"AccountKey={STORAGE_ACCOUNT_KEY};"
    f"EndpointSuffix=core.windows.net"
)

blob_service_client = BlobServiceClient.from_connection_string(conn_str)


 
# ---------------------------------------------------------
# FABRIC CONFIG
# ---------------------------------------------------------

WORKSPACE_ID  = os.getenv("WORKSPACE_ID")
SPARK_JOB_DEFINITION_ID  = os.getenv("SPARK_JOB_DEFINITION_ID")
MATERIALIZE_JOB_DEFINITION_ID  = os.getenv("MATERIALIZE_JOB_DEFINITION_ID")


# ---------------------------------------------------------
# AZURE AD AUTH
# ---------------------------------------------------------
 
CLIENT_ID  = os.getenv("CLIENT_ID")
TENANT_ID  = os.getenv("TENANT_ID")
CLIENT_SECRET  = os.getenv("CLIENT_SECRET")

AUTHORITY = f"https://login.microsoftonline.com/{TENANT_ID}"
SCOPE = ["https://api.fabric.microsoft.com/.default"]
 


# ============================================================
# PYDANTIC MODELS
# ============================================================

class ProcessRequest(BaseModel):
    user_id: str
    job_id: str


class ProcessResponse(BaseModel):
    status: str
    message: str
    stage:  Optional[str] = None
    data:   Optional[dict] = None


# ── Relationship editing ──────────────────────────────────────

class RelationshipPayload(BaseModel):
    """
    Used for both POST (create) and PATCH (edit) a relationship.
    For PATCH, supply relationship_id to identify which one to update.
    """
    relationship_id:  Optional[str] = Field(
        None,
        description="Required for PATCH. Omit for POST (auto-generated)."
    )
    from_table:       str  = Field(..., description="Child / source entity name")
    from_column:      str  = Field(..., description="FK column on the child entity")
    to_table:         str  = Field(..., description="Parent / target entity name")
    to_column:        str  = Field(..., description="PK column on the parent entity")
    relationship_type: str = Field(..., description="e.g. 1:M, M:1, 1:1, M:N")
    description:      Optional[str] = None


class DeleteRelationshipPayload(BaseModel):
    relationship_id: str = Field(..., description="ID of the relationship to delete")


# ── Entity / key editing ──────────────────────────────────────

class ColumnMetaUpdate(BaseModel):
    """Optional per-column overrides when editing an entity."""
    name:          str
    is_primary_key: Optional[bool]  = None
    is_foreign_key: Optional[bool]  = None
    data_type:     Optional[str]   = None
    references:    Optional[str]   = None   # "OtherEntity" — FK target entity name


class EntityPatchPayload(BaseModel):
    """
    Payload for PATCH /api/entities/{user_id}/{job_id}/{entity_name}

    Allows the user to:
      - Change which column(s) are the primary key
      - Mark/unmark columns as foreign keys and set their reference
      - Change a column's data type
    """
    primary_keys: Optional[List[str]] = Field(
        None,
        description="New list of PK column names. Replaces existing PK entirely."
    )
    columns: Optional[List[ColumnMetaUpdate]] = Field(
        None,
        description="Per-column updates. Only supplied columns are changed."
    )


# ============================================================
# HELPERS
# ============================================================

def canonical(name: str) -> str:
    """
    Enforce consistent entity naming across the entire system.
    """
    return name.strip().lower() if name else name


def normalize_table_name(table_name: str) -> str:
    """Strips .csv / .parquet / .json extension from table name."""
    name, ext = os.path.splitext(table_name)
    if ext.lower() in [".csv", ".parquet", ".json"]:
        return name
    return table_name


def _get_relationship_data(user_id: str, job_id: str) -> dict:
    """
    Load relationship.json from blob. Raises HTTPException 404 if missing.
    """
    try:
        container_client = blob_service_client.get_container_client(RELATIONSHIPS_CONTAINER_NAME)
        relationship_path = f"{user_id}/{job_id}/relationship.json"
        blob              = container_client.get_blob_client(relationship_path)
        return json.loads(blob.download_blob().readall())
    except Exception:
        raise HTTPException(
            404, f"No relationship data found for job {user_id}/{job_id}. "
                  "Run /api/process first."
        )


def _save_relationship_data(user_id: str, job_id: str, data: dict) -> None:
    """Overwrite relationship.json in blob with updated data."""
    container_client  = blob_service_client.get_container_client(RELATIONSHIPS_CONTAINER_NAME)
    relationship_path = f"{user_id}/{job_id}/relationship.json"
    blob              = container_client.get_blob_client(relationship_path)
    blob.upload_blob(json.dumps(data, indent=2), overwrite=True)

def _sync_normalized_schemas(
    user_id: str,
    job_id: str,
    rel_data: dict
) -> None:
    """
    After any relationship add / edit / delete, re-sync the affected
    normalized schema files in the normalized/ folder.

    What it does:
    - Rebuilds foreign_keys list on each normalized schema from
      the current relationships[] in relationship.json
    - Updates primary_keys if they changed on an entity
    - Saves only the schemas that actually changed
    """
    container_client = blob_service_client.get_container_client(NORMALIZED_CONTAINER_NAME)
    normalized_prefix = f"{user_id}/{job_id}/"

    # Only runs when model was AI-generated (fallback has no normalized schemas)
    if rel_data.get("model_source") != "ai":
        logger.info("⏭️  Skipping normalized schema sync — model_source is not 'ai'")
        return

    # Build a map of entity_name → current FK list from relationships[]
    fk_map: dict[str, list] = {}
    for rel in rel_data.get("relationships", []):
        child = canonical(rel.get("from_table"))
        parent = canonical(rel.get("to_table"))

        if not child or child == "fact_table":
            continue
        fk_map.setdefault(child, []).append({
            "column": rel.get("from_column"),
            "references_table": parent,
            "references_column": rel.get("to_column")
        })

    # Build entity PK map from tables[]
    pk_map: dict[str, list] = {
        (t.get("table_name") or t.get("table")): t.get("primary_keys", [])
        for t in rel_data.get("tables", [])
    }

    # Load and update each normalized schema file
    blobs = list(container_client.list_blobs(name_starts_with=normalized_prefix))
    for blob in blobs:
        blob_name   = blob.name.split("/")[-1]
        if not blob_name.startswith("schema_") or not blob_name.endswith(".json"):
            continue

        blob_client   = container_client.get_blob_client(blob.name)
        schema        = json.loads(blob_client.download_blob().readall())
        entity_name   = schema.get("table_name", "")
        changed       = False

        # Sync primary_keys
        new_pks = pk_map.get(entity_name, schema.get("primary_keys", []))
        if new_pks != schema.get("primary_keys"):
            schema["primary_keys"] = new_pks
            # Reflect in columns
            for col in schema.get("columns", []):
                col["is_primary_key"] = col["column_name"] in new_pks
            changed = True

        # Sync foreign_keys
        new_fks = fk_map.get(entity_name, [])
        if new_fks != schema.get("foreign_keys"):
            schema["foreign_keys"] = new_fks
            # Reflect is_foreign_key flag on columns
            fk_cols = {fk["column"] for fk in new_fks}
            for col in schema.get("columns", []):
                new_flag = col["column_name"] in fk_cols
                if col.get("is_foreign_key") != new_flag:
                    col["is_foreign_key"] = new_flag
                    changed = True
            changed = True

        if changed:
            schema["last_synced"] = datetime.utcnow().isoformat()
            blob_client.upload_blob(json.dumps(schema, indent=2), overwrite=True)
            logger.info(f"   🔄 Synced normalized schema: {entity_name}")

def check_job_exists(user_id: str, job_id: str) -> Optional[dict]:
    """Return relationship data if job is completed, else None."""
    try:
        return _get_relationship_data(user_id, job_id)
    except HTTPException:
        return None


def trigger_azure_function(
    user_id: str,
    job_id: str,
    extra_payload: Optional[dict] = None,
    timeout: int = 10
) -> dict:
    """
    Trigger the Azure Function (processJob) with optional extra payload keys.
    Returns a result dict with success / error info.
    """
    try:
        function_url = f"{FUNCTION_APP_URL}/api/processJob"
        payload = {
            "user_id":        user_id,
            "job_id":         job_id,
            "container_names": {
                "userdata":       USER_CONTAINER_NAME,
                "relationships":  RELATIONSHIPS_CONTAINER_NAME,
                "normalized":     NORMALIZED_CONTAINER_NAME,
                "metadata":       METADATA_CONTAINER_NAME,
            }
        }
        if extra_payload:
            payload.update(extra_payload)

        params = {"code": FUNCTION_KEY} if FUNCTION_KEY else {}

        logger.info(f"🚀 Calling Azure Function: {function_url}")
        logger.info(f"   Payload: {payload}")

        response = requests.post(
            function_url, json=payload, params=params, timeout=timeout
        )

        logger.info(f"   Response status : {response.status_code}")

        if response.status_code in (200, 202):
            try:
                return {"success": True,  "status_code": response.status_code,
                        "data": response.json()}
            except Exception:
                return {"success": True,  "status_code": response.status_code,
                        "data": None}
        else:
            logger.error(f"❌ Azure Function error body: {response.text}")
            return {"success": False, "status_code": response.status_code,
                    "error": response.text}

    except requests.Timeout:
        logger.warning(f"⏱️ Request timed out after {timeout}s — function may still be running")
        return {"success": True, "status_code": 202, "timeout": True,
                "message": "Timeout — function may still be processing"}
    except Exception as e:
        logger.exception(f"❌ Error calling Azure Function: {e}")
        return {"success": False, "error": str(e)}


def _make_relationship_id(rel: dict) -> str:
    """
    Generate a stable ID for a relationship from its key fields.
    Used so the frontend can reference a specific edge.
    """
    return (
        f"{rel.get('from_table', '')}."
        f"{rel.get('from_column', '')}-->"
        f"{rel.get('to_table', '')}."
        f"{rel.get('to_column', '')}"
    )


def _ensure_relationship_ids(rel_data: dict) -> dict:
    """
    Back-fill relationship_id on any relationship that doesn't have one.
    Called on load so editing always has IDs to work with.
    """
    for rel in rel_data.get("relationships", []):
        rel["from_table"] = canonical(rel.get("from_table"))
        rel["to_table"]   = canonical(rel.get("to_table"))

        if not rel.get("relationship_id"):
            rel["relationship_id"] = _make_relationship_id(rel)
    return rel_data


# ============================================================
# CORE ENDPOINTS
# ============================================================

@app.post("/api/process", response_model=ProcessResponse)
def process_job(request: ProcessRequest):
    """
    Initial processing: extract schemas and build ER model.
    Triggers the Azure Function to discover files, extract schemas,
    run AI ER modeling (with rule-based fallback), and save results.
    """
    try:
        user_id = request.user_id
        job_id  = request.job_id

        logger.info(f"📥 Process request: {user_id}/{job_id}")

        # Return cached result if already done
        existing_data = check_job_exists(user_id, job_id)
        if existing_data:
            logger.info(f"✅ Already processed: {user_id}/{job_id}")
            return ProcessResponse(
                status="completed",
                message="Processing already completed",
                stage="completed",
                data=existing_data
            )

        result = trigger_azure_function(user_id, job_id, timeout=120)

        if not result.get("success"):
            raise HTTPException(500, 
                f"Failed to trigger processing: {result.get('error')} | "
                f"status={result.get('status_code')} | "
                f"data={result.get('data')}"
    )

        if result.get("data") and result["data"].get("status") == "completed":
            logger.info("✅ Processing completed immediately")
            return ProcessResponse(
                status="completed",
                message="Processing completed successfully",
                stage="completed",
                data=result["data"].get("data")
            )

        return ProcessResponse(
            status="processing",
            message="Job accepted and processing started",
            stage="processing"
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


@app.get("/api/status/{user_id}/{job_id}", response_model=ProcessResponse)
def get_status(user_id: str, job_id: str):
    """
    Poll job status. Returns full relationship data when completed.

    The response data includes:
      model_source       → "ai" | "rule_based_fallback"
      ai_retry_available → true if retry button should be shown
    """
    try:
        logger.info(f"📊 Status check: {user_id}/{job_id}")

        relationship_data = check_job_exists(user_id, job_id)
        if relationship_data:
            return ProcessResponse(
                status="completed",
                message="Processing completed successfully",
                stage="completed",
                data=relationship_data
            )

        # Check job_status.json for in-progress info
        container_client = blob_service_client.get_container_client(METADATA_CONTAINER_NAME)
        job_status_path  = f"{user_id}/{job_id}/job_status.json"

        try:
            job_status_blob = container_client.get_blob_client(job_status_path)
            job_data        = json.loads(job_status_blob.download_blob().readall().decode())

            stage = job_data.get("status", "unknown")
            stage_messages = {
                "initiated":                  "Job initiated",
                "processing":                 "Discovering and processing files",
                "schema_extraction_complete": "Schemas extracted, analysing relationships",
                "analyzing_relationships":    "Detecting table relationships",
                "regenerating_relationships": "Regenerating relationships after schema update",
                "retrying_ai":                "Re-running AI ER modeling",
                "completed":                  "Processing completed",
                "failed": (
                    f"Processing failed: {job_data.get('error', 'Unknown error')}"
                )
            }

            message = stage_messages.get(stage, f"Status: {stage}")
            status  = "failed" if stage == "failed" else stage

            return ProcessResponse(status=status, message=message, stage=stage)

        except Exception:
            raise HTTPException(404, f"Job not found: {user_id}/{job_id}")

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


# ============================================================
# AI RETRY ENDPOINT
# ============================================================

@app.post("/api/retry-ai/{user_id}/{job_id}", response_model=ProcessResponse)
def retry_ai_modeling(user_id: str, job_id: str):
    """
    Re-run only the AI ER modeling step on existing schemas.

    Called when the frontend shows:
      "⚠️ AI modeling failed. Showing basic structure."
      [Retry AI Modeling] button

    The Azure Function is triggered with ai_only=true, which skips
    file discovery and schema extraction entirely and jumps straight
    to AI ER modeling using the schemas already saved in blob storage.

    Returns the same structure as /api/status when complete.
    """
    try:
        logger.info(f"🔁 AI retry requested: {user_id}/{job_id}")

        # Make sure the job exists at all
        container_client = blob_service_client.get_container_client(USER_CONTAINER_NAME)
        job_status_path = f"{user_id}/{job_id}/job_status.json"
        try:
            job_status_blob = container_client.get_blob_client(job_status_path)
            job_status_blob.download_blob().readall()   # just check it exists
        except Exception:
            raise HTTPException(
                404, f"Job {user_id}/{job_id} not found. Run /api/process first."
            )

        # Trigger the function in ai_only mode
        result = trigger_azure_function(
            user_id, job_id,
            extra_payload={"ai_only": True},
            timeout=120
        )

        if not result.get("success"):
            raise HTTPException(
                500, f"AI retry failed: {result.get('error', 'Unknown error')}"
            )

        if result.get("data") and result["data"].get("status") == "completed":
            logger.info("✅ AI retry completed immediately")
            return ProcessResponse(
                status="completed",
                message="AI modeling retry completed successfully",
                stage="completed",
                data=result["data"].get("data")
            )

        return ProcessResponse(
            status="processing",
            message="AI retry started — poll /api/status for completion",
            stage="retrying_ai"
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ AI retry error: {e}")
        raise HTTPException(500, str(e))


# ============================================================
# RELATIONSHIP EDITING ENDPOINTS
# ============================================================


@app.get("/api/relationships/{user_id}/{job_id}")
def list_relationships(user_id: str, job_id: str):
    """
    Return all relationships for a job, with IDs back-filled.
    The React Flow UI uses these as edges between entity nodes.
    """
    try:
        rel_data = _ensure_relationship_ids(_get_relationship_data(user_id, job_id))
        rels     = rel_data.get("relationships", [])

        logger.info(f"📋 Listing {len(rels)} relationships for {user_id}/{job_id}")
        return {
            "user_id":       user_id,
            "job_id":        job_id,
            "count":         len(rels),
            "relationships": rels
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


@app.post("/api/relationships/{user_id}/{job_id}")
def add_relationship(user_id: str, job_id: str, payload: RelationshipPayload):
    """
    Add a new relationship (edge) between two entities.

    The user creates this in the React Flow UI by dragging an edge
    from one entity node's column to another entity node's column.

    Validates:
    - Both from_table and to_table must exist in the ER model
    - The same from_table → to_table pair must not already exist
      with the same columns (prevents duplicates)
    """
    try:
        rel_data = _ensure_relationship_ids(_get_relationship_data(user_id, job_id))

        # Validate that both entities exist
        entity_names = {
            canonical(t.get("table_name") or t.get("table"))
            for t in rel_data.get("tables", [])
        }
        if canonical(payload.from_table) not in entity_names:
            raise HTTPException(
                400,
                f"Entity '{payload.from_table}' not found in ER model. "
                f"Known entities: {sorted(entity_names)}"
            )
        if canonical(payload.to_table) not in entity_names:
                raise HTTPException(
                400,
                f"Entity '{payload.to_table}' not found in ER model. "
                f"Known entities: {sorted(entity_names)}"
            )

        # Prevent duplicate edges
        existing_rels = rel_data.get("relationships", [])
        for rel in existing_rels:
            if (
                canonical(rel.get("from_table")) == canonical(payload.from_table) and
                rel.get("from_column") == payload.from_column and
                canonical(rel.get("to_table")) == canonical(payload.to_table) and
                rel.get("to_column") == payload.to_column
            ):
                raise HTTPException(
                    409,
                    f"Relationship {payload.from_table}.{payload.from_column} → "
                    f"{payload.to_table}.{payload.to_column} already exists."
                )

        new_rel = {
            "from_table":        canonical(payload.from_table),
            "from_column":       payload.from_column,
            "to_table": canonical(payload.to_table),
            "to_column":         payload.to_column,
            "relationship_type": payload.relationship_type,
            "description":       payload.description or "",
            "confidence":        None,      # user-defined, no AI confidence
            "user_defined":      True,
            "created_at":        datetime.utcnow().isoformat()
        }
        new_rel["relationship_id"] = _make_relationship_id(new_rel)

        rel_data.setdefault("relationships", []).append(new_rel)
        rel_data["last_modified"] = datetime.utcnow().isoformat()

        _save_relationship_data(user_id, job_id, rel_data)
        _sync_normalized_schemas(user_id, job_id, rel_data)

        logger.info(
            f"✅ Added relationship: {payload.from_table}.{payload.from_column} "
            f"→ {payload.to_table}.{payload.to_column}"
        )
        return {
            "status":      "created",
            "message":     "Relationship added successfully",
            "relationship": new_rel
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


@app.patch("/api/relationships/{user_id}/{job_id}")
def edit_relationship(user_id: str, job_id: str, payload: RelationshipPayload):
    """
    Edit an existing relationship.

    Supply relationship_id (returned from GET /api/relationships or
    from the add response) to identify which edge to update.

    Typical use: user changes cardinality (1:M → M:N), or re-maps
    the FK/PK columns by dragging edges in the React Flow UI.
    """
    try:
        if not payload.relationship_id:
            raise HTTPException(
                400, "relationship_id is required for PATCH. "
                     "Get it from GET /api/relationships."
            )

        rel_data = _ensure_relationship_ids(_get_relationship_data(user_id, job_id))
        rels     = rel_data.get("relationships", [])

        target_idx = next(
            (i for i, r in enumerate(rels)
             if r.get("relationship_id") == payload.relationship_id),
            None
        )

        if target_idx is None:
            raise HTTPException(
                404,
                f"Relationship '{payload.relationship_id}' not found. "
                "Use GET /api/relationships to see valid IDs."
            )

        old_rel = rels[target_idx]

        
        entity_names = {
            canonical(t.get("table_name") or t.get("table"))
            for t in rel_data.get("tables", [])
        }

        if canonical(payload.from_table) not in entity_names:
            raise HTTPException(400, f"Entity '{payload.from_table}' not found in ER model.")

        if canonical(payload.to_table) not in entity_names:
            raise HTTPException(400, f"Entity '{payload.to_table}' not found in ER model.")

        updated_rel = {
            **old_rel,
            "from_table":        canonical(payload.from_table),
            "from_column":       payload.from_column,
            "to_table": canonical(payload.to_table),
            "to_column":         payload.to_column,
            "relationship_type": payload.relationship_type,
            "description":       payload.description or old_rel.get("description", ""),
            "user_defined":      True,
            "updated_at":        datetime.utcnow().isoformat()
        }
        # Re-generate ID in case columns changed
        updated_rel["relationship_id"] = _make_relationship_id(updated_rel)

        rels[target_idx]               = updated_rel
        rel_data["relationships"]      = rels
        rel_data["last_modified"]      = datetime.utcnow().isoformat()

        _save_relationship_data(user_id, job_id, rel_data)
        _sync_normalized_schemas(user_id, job_id, rel_data)

        logger.info(
            f"✅ Updated relationship '{payload.relationship_id}' → "
            f"'{updated_rel['relationship_id']}'"
        )
        return {
            "status":          "updated",
            "message":         "Relationship updated successfully",
            "old_id":          payload.relationship_id,
            "relationship":    updated_rel
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


@app.delete("/api/relationships/{user_id}/{job_id}")
def delete_relationship(user_id: str, job_id: str, payload: DeleteRelationshipPayload):
    """
    Delete a relationship by its relationship_id.

    Called when the user selects an edge in the React Flow diagram
    and clicks Delete / presses Backspace.
    """
    try:
        rel_data  = _ensure_relationship_ids(_get_relationship_data(user_id, job_id))
        rels      = rel_data.get("relationships", [])

        original_count = len(rels)
        filtered       = [r for r in rels if r.get("relationship_id") != payload.relationship_id]

        if len(filtered) == original_count:
            raise HTTPException(
                404,
                f"Relationship '{payload.relationship_id}' not found."
            )

        rel_data["relationships"] = filtered
        rel_data["last_modified"] = datetime.utcnow().isoformat()

        _save_relationship_data(user_id, job_id, rel_data)
        _sync_normalized_schemas(user_id, job_id, rel_data)

        logger.info(f"🗑️  Deleted relationship '{payload.relationship_id}'")
        return {
            "status":          "deleted",
            "message":         "Relationship deleted successfully",
            "relationship_id": payload.relationship_id
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


# ============================================================
# ENTITY / KEY EDITING ENDPOINTS
# ============================================================

@app.get("/api/entities/{user_id}/{job_id}")
def list_entities(user_id: str, job_id: str):
    """
    Return all entities with their columns, PKs, surrogate key flags,
    and FK references.

    Used to populate entity nodes in the React Flow diagram and to
    let the user pick which column to use as PK.
    """
    try:
        rel_data = _get_relationship_data(user_id, job_id)
        tables   = rel_data.get("tables", [])

        logger.info(f"📋 Listing {len(tables)} entities for {user_id}/{job_id}")
        return {
            "user_id":        user_id,
            "job_id":         job_id,
            "count":          len(tables),
            "model_source":   rel_data.get("model_source", "unknown"),
            "ai_retry_available": rel_data.get("ai_retry_available", False),
            "entities":       tables
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


@app.get("/api/normalized/{user_id}/{job_id}")
def list_normalized_schemas(user_id: str, job_id: str):
    """
    List all normalized logical schemas generated by AI decomposition.
    These are the derived entities (Startup, Industry, Investor, etc.)
    ready to be passed to DDL generation or Fabric warehouse creation.

    Returns empty list if model_source is rule_based_fallback
    (no normalization was possible without AI).
    """
    try:
        rel_data = _get_relationship_data(user_id, job_id)

        if rel_data.get("model_source") != "ai":
            return {
                "user_id":       user_id,
                "job_id":        job_id,
                "model_source":  rel_data.get("model_source"),
                "ai_retry_available": rel_data.get("ai_retry_available", False),
                "count":         0,
                "schemas":       [],
                "message": (
                    "No normalized schemas available — AI modeling was not used. "
                    "Use POST /api/retry-ai to attempt AI normalization."
                )
            }

        container_client  = blob_service_client.get_container_client(NORMALIZED_CONTAINER_NAME)
        normalized_prefix = f"{user_id}/{job_id}/"
        blobs             = list(container_client.list_blobs(name_starts_with=normalized_prefix))

        schemas = []
        for blob in blobs:
            if not blob.name.split("/")[-1].startswith("schema_"):
                continue
            blob_client = container_client.get_blob_client(blob.name)
            schema      = json.loads(blob_client.download_blob().readall())
            schemas.append(schema)

        logger.info(f"📋 Returning {len(schemas)} normalized schemas for {user_id}/{job_id}")
        return {
            "user_id":      user_id,
            "job_id":       job_id,
            "model_source": rel_data.get("model_source"),
            "count":        len(schemas),
            "schemas":      schemas
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))

@app.patch("/api/entities/{user_id}/{job_id}/{entity_name}")
def edit_entity(user_id: str, job_id: str, entity_name: str, payload: EntityPatchPayload):
    """
    Edit an entity's primary key assignment or column metadata.

    Typical uses from the React Flow UI:
      1. User clicks a column and marks it as PK  → supply primary_keys
      2. User drags an edge from column A to another entity's PK
         → supply columns with is_foreign_key=true and references="OtherEntity"
      3. User changes a column's data type inline

    Rules enforced:
      - Surrogate keys cannot be removed or changed to source columns here
        (they are AI-generated logical keys; use the AI retry to regenerate)
      - A column with null_percentage > 5 cannot be set as PK
        (mirrors the same guard in shared.py)
    """
    NULL_THRESHOLD = 5.0

    try:
        rel_data = _get_relationship_data(user_id, job_id)
        tables   = rel_data.get("tables", [])

        # Find the target entity
        target_idx = next(
            (i for i, t in enumerate(tables)
             if (t.get("table_name") or t.get("table")) == entity_name),
            None
        )
        if target_idx is None:
            entity_names = [(t.get("table_name") or t.get("table")) for t in tables]
            raise HTTPException(
                404,
                f"Entity '{entity_name}' not found. "
                f"Known entities: {sorted(entity_names)}"
            )

        entity = tables[target_idx]
        changes = []

        # ── 1. Update primary keys ───────────────────────────────────
        if payload.primary_keys is not None:
            # Validate: none of the requested PKs should be high-null
            entity_columns = {
                (c.get("name") or c.get("column_name")): c
                for c in entity.get("columns", [])
            }
            for pk_col in payload.primary_keys:
                col_meta = entity_columns.get(pk_col)
                if col_meta is None:
                    raise HTTPException(
                        400,
                        f"Column '{pk_col}' does not exist in entity '{entity_name}'."
                    )
                null_pct = col_meta.get("null_percentage", 0.0)
                if null_pct > NULL_THRESHOLD:
                    raise HTTPException(
                        400,
                        f"Column '{pk_col}' has {null_pct}% nulls and cannot be a primary key "
                        f"(threshold: {NULL_THRESHOLD}%)."
                    )

            old_pks = entity.get("primary_keys", [])
            entity["primary_keys"] = payload.primary_keys

            # Reflect PK change on column-level flags
            for col in entity.get("columns", []):
                col_name = col.get("name") or col.get("column_name")
                col["is_primary_key"] = col_name in payload.primary_keys

            changes.append(f"primary_keys: {old_pks} → {payload.primary_keys}")

        # ── 2. Update per-column metadata ────────────────────────────
        if payload.columns:
            col_index = {
                (c.get("name") or c.get("column_name")): c
                for c in entity.get("columns", [])
            }

            for col_update in payload.columns:
                col = col_index.get(col_update.name)
                if col is None:
                    raise HTTPException(
                        400,
                        f"Column '{col_update.name}' not found in entity '{entity_name}'."
                    )

                # Block editing surrogate keys — they are AI-generated
                # Skip surrogate keys silently — they can't be edited
                if col.get("is_surrogate", False):
                    continue

                if col_update.is_primary_key is not None:
                    # Same null guard
                    if col_update.is_primary_key:
                        null_pct = col.get("null_percentage", 0.0)
                        if null_pct > NULL_THRESHOLD:
                            raise HTTPException(
                                400,
                                f"Column '{col_update.name}' has {null_pct}% nulls "
                                f"and cannot be a primary key."
                            )
                    col["is_primary_key"] = col_update.is_primary_key
                    changes.append(
                        f"{col_update.name}.is_primary_key → {col_update.is_primary_key}"
                    )

                if col_update.is_foreign_key is not None:
                    col["is_foreign_key"] = col_update.is_foreign_key
                    changes.append(
                        f"{col_update.name}.is_foreign_key → {col_update.is_foreign_key}"
                    )

                if col_update.data_type is not None:
                    old_type = col.get("data_type")
                    col["data_type"] = col_update.data_type
                    changes.append(
                        f"{col_update.name}.data_type: {old_type} → {col_update.data_type}"
                    )

                if col_update.references is not None:
                    col["references"] = col_update.references
                    changes.append(
                        f"{col_update.name}.references → {col_update.references}"
                    )

                # Refresh display_label and tooltip based on updated flags
                if col.get("is_primary_key"):
                    col["tooltip"] = (
                        col.get("tooltip", "").replace("Source column", "Primary key")
                        if "Primary key" not in col.get("tooltip", "")
                        else col["tooltip"]
                    )

        # ── 3. Persist ───────────────────────────────────────────────
        entity["last_edited_at"]  = datetime.utcnow().isoformat()
        entity["user_edited"]     = True
        tables[target_idx]        = entity
        rel_data["tables"]        = tables
        rel_data["last_modified"] = datetime.utcnow().isoformat()

        _save_relationship_data(user_id, job_id, rel_data)

        logger.info(f"✅ Entity '{entity_name}' updated:")
        for change in changes:
            logger.info(f"   • {change}")

        return {
            "status":      "updated",
            "message":     f"Entity '{entity_name}' updated successfully",
            "changes":     changes,
            "entity":      entity
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


# ============================================================
# SCHEMA EDITING ENDPOINT  (preserved from original)
# ============================================================

@app.put("/api/schema/{user_id}/{job_id}/{table_name}")
def update_schema(user_id: str, job_id: str, table_name: str, request: dict = Body(...)):
    """
    Update column data types in a schema file and sync to relationship data.
    """
    
    clean_table_name = normalize_table_name(table_name) 
    try:
        logger.info(f"📝 Update schema: {user_id}/{job_id}/{table_name}")
        norm_container = blob_service_client.get_container_client(NORMALIZED_CONTAINER_NAME)
        meta_container = blob_service_client.get_container_client(METADATA_CONTAINER_NAME)
        

        # Find schema file
        # Try normalized/ first
        normalized_prefix = f"{user_id}/{job_id}/"

        norm_blobs = list(norm_container.list_blobs(name_starts_with=normalized_prefix))

        schema_path = next(
            (b.name for b in norm_blobs if b.name.endswith(f"schema_{clean_table_name}.json")), 
            None
        )

        if schema_path:
            # Use the normalized client if found there
            blob_client = norm_container.get_blob_client(schema_path)
        else:
            # 3. Fallback: Search in the 'metadata' container
            meta_blobs = list(meta_container.list_blobs(name_starts_with=normalized_prefix))
            schema_path = next(
                (b.name for b in meta_blobs if b.name.endswith(f"schema_{clean_table_name}.json")), 
                None
            )
            
            if not schema_path:
                raise HTTPException(404, f"Schema not found for table: {table_name}")
            
            # Use the metadata client if found here
            blob_client = meta_container.get_blob_client(schema_path)
        schema_data = json.loads(blob_client.download_blob().readall())

        updated_cols = request.get("columns", [])
        if not updated_cols:
            raise HTTPException(400, "No columns provided in request body")

        updates_map   = {col.get("column_name"): col for col in updated_cols}
        updated_count = 0

        for col in schema_data.get("columns", []):
            col_name = col.get("column_name")
            if col_name in updates_map:
                update_data = updates_map[col_name]
                if "data_type" in update_data and update_data["data_type"] != col.get("data_type"):
                    col["data_type"] = update_data["data_type"]
                    updated_count += 1
                for field in ["sample_values", "nullable", "is_potential_key"]:
                    if field in update_data:
                        col[field] = update_data[field]

        if updated_count == 0:
            raise HTTPException(400, "No changes detected in provided columns")

        blob_client.upload_blob(json.dumps(schema_data, indent=2), overwrite=True)
        logger.info(f"✅ Schema saved: {updated_count} columns updated")

        # Sync to relationship.json
        relationship_path = f"{user_id}/{job_id}/relationship.json"
        try:
            
            rel_container = blob_service_client.get_container_client(RELATIONSHIPS_CONTAINER_NAME)
            rel_blob  = rel_container.get_blob_client(relationship_path)
            rel_data  = json.loads(rel_blob.download_blob().readall())
            tname_clean = schema_data.get("table_name")

            for table in rel_data.get("tables", []):
                if (table.get("table_name") or table.get("table")) == tname_clean:
                    for col in table.get("columns", []):
                        col_name = col.get("name") or col.get("column_name")
                        if col_name in updates_map and "data_type" in updates_map[col_name]:
                            col["data_type"] = updates_map[col_name]["data_type"]

            # Also sync fact_table FK columns
            for table in rel_data.get("tables", []):
                if (table.get("table_name") or table.get("table")) == "fact_table":
                    for fk in table.get("foreign_keys", []):
                        if fk.get("references_table") == tname_clean:
                            ref_col = fk.get("references_column")
                            if ref_col in updates_map and "data_type" in updates_map[ref_col]:
                                for col in table.get("columns", []):
                                    if (col.get("name") or col.get("column_name")) == fk.get("column"):
                                        col["data_type"] = updates_map[ref_col]["data_type"]

            rel_data["last_modified"] = datetime.utcnow().isoformat()
            rel_blob.upload_blob(json.dumps(rel_data, indent=2), overwrite=True)
            logger.info("✅ Relationship data synced with schema update")

            return {
                "status":          "success",
                "message":         "Schema updated and relationships synced",
                "columns_updated": updated_count,
                "table_name":      tname_clean,
                "data":            rel_data
            }

        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"❌ Failed to sync relationship data: {e}")
            return {
                "status":          "partial_success",
                "message":         "Schema updated but relationship sync failed",
                "columns_updated": updated_count,
                "table_name":      schema_data.get("table_name"),
                "error":           str(e)
            }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Error: {e}")
        raise HTTPException(500, str(e))


# ============================================================
# DEBUG ENDPOINTS  (preserved from original)
# ============================================================

@app.get("/api/debug/list-schemas/{user_id}/{job_id}")
def list_schemas(user_id: str, job_id: str):
    """List all normalized entity schemas for a job."""
    try:
        norm_container     = blob_service_client.get_container_client(NORMALIZED_CONTAINER_NAME)
        normalized_prefix  = f"{user_id}/{job_id}/"

        schema_files = []
        for blob in norm_container.list_blobs(name_starts_with=normalized_prefix):
            filename = blob.name.split("/")[-1]
            if not filename.startswith("schema_") or not filename.endswith(".json"):
                continue

            # Read the file to get column count
            blob_client  = norm_container.get_blob_client(blob.name)
            schema_data  = json.loads(blob_client.download_blob().readall())
            column_count = len(schema_data.get("columns", []))
            entity_name  = schema_data.get("table_name", filename.replace("schema_", "").replace(".json", ""))

            schema_files.append({
                "filename":      filename,
                "full_path":     blob.name,
                "entity_name":   entity_name,
                "column_count":  column_count,
                "is_normalized": schema_data.get("is_normalized", True),
                "derived_from":  schema_data.get("derived_from", ""),
                "surrogate_keys": schema_data.get("surrogate_keys", []),
                "primary_keys":  schema_data.get("primary_keys", []),
                "last_modified": blob.last_modified.isoformat() if blob.last_modified else None
            })

        return {
            "user_id":            user_id,
            "job_id":             job_id,
            "schema_files_count": len(schema_files),
            "schema_files":       schema_files
        }

    except Exception as e:
        logger.exception(f"Error: {e}")
        raise HTTPException(500, str(e))

@app.get("/api/debug/view-schema/{user_id}/{job_id}/{table_name}")
def view_schema(user_id: str, job_id: str, table_name: str):
    """Get detailed schema with PK/FK/surrogate information."""
    try:
        clean_table_name = normalize_table_name(table_name)

        norm_container = blob_service_client.get_container_client(NORMALIZED_CONTAINER_NAME)
        meta_container = blob_service_client.get_container_client(METADATA_CONTAINER_NAME)

        normalized_prefix = f"{user_id}/{job_id}/"
        metadata_prefix   = f"{user_id}/{job_id}/"

        # 1️⃣ Try normalized container first
        norm_blobs = list(norm_container.list_blobs(name_starts_with=normalized_prefix))
        schema_path = next(
            (b.name for b in norm_blobs
            if b.name.endswith(f"schema_{clean_table_name}.json")),
            None
        )

        blob_client = None

        if schema_path:
            blob_client = norm_container.get_blob_client(schema_path)
        else:
            # 2️⃣ Fallback to metadata container
            meta_blobs = list(meta_container.list_blobs(name_starts_with=metadata_prefix))
            schema_path = next(
                (b.name for b in meta_blobs
                if b.name.endswith(f"schema_{clean_table_name}.json")),
                None
            )

            if not schema_path:
                raise HTTPException(404, f"Schema not found: {table_name}")

            blob_client = meta_container.get_blob_client(schema_path)

        # ✅ KEEP THIS ONE - All redundant code after this has been removed
        schema_data = json.loads(blob_client.download_blob().readall())

        # Load relationship data for PK/FK/surrogate info
        primary_keys   = []
        foreign_keys   = []
        surrogate_keys = []
        table_type     = "TABLE"

        try:
            rel_data = _get_relationship_data(user_id, job_id)
            for table in rel_data.get("tables", []):
                if (table.get("table_name") or table.get("table")) == table_name:
                    primary_keys   = table.get("primary_keys", [])
                    foreign_keys   = table.get("foreign_keys", [])
                    surrogate_keys = table.get("surrogate_keys", [])
                    model_tables   = rel_data.get("model", {})
                    if table_name == model_tables.get("fact_table"):
                        table_type = "FACT"
                    elif table_name in model_tables.get("dimension_tables", []):
                        table_type = "DIM"
                    break
        except HTTPException:
            pass

        fk_map = {fk.get("column"): fk for fk in foreign_keys}

        columns_with_keys = []
        for col in schema_data.get("columns", []):
            col_name = col.get("column_name")
            key_type = ""
            if col_name in primary_keys:
                key_type = "PK"
            elif col_name in fk_map:
                key_type = "FK"

            sample_values = col.get("sample_values", [])

            col_info = {
                "column_name":     col_name,
                "data_type":       col.get("data_type"),
                "example":         sample_values[0] if sample_values else None,
                "key":             key_type,
                "nullable":        col.get("nullable"),
                "null_percentage": col.get("null_percentage", 0.0),
                "is_potential_key": col.get("is_potential_key", False),
                "is_surrogate":    col_name in surrogate_keys,
                "display_label":   f"{col_name} ✨" if col_name in surrogate_keys else col_name,
                "tooltip": (
                    "AI-generated surrogate key — not present in source file."
                    if col_name in surrogate_keys
                    else f"Source column from {table_name}"
                )
            }

            if col_name in fk_map:
                col_info["fk_references"] = {
                    "table":  fk_map[col_name].get("references_table"),
                    "column": fk_map[col_name].get("references_column")
                }

            columns_with_keys.append(col_info)

        return {
            "schema_file":   schema_path,
            "table_name":    schema_data.get("table_name"),
            "table_type":    table_type,
            "row_count":      0 if schema_data.get("is_normalized") else schema_data.get("row_count"),
            "column_count":  schema_data.get("column_count"),
            "primary_keys":  primary_keys,
            "surrogate_keys": surrogate_keys,
            "columns":       columns_with_keys
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"Error: {e}")
        raise HTTPException(500, str(e))


# ---------------------------------------------------------
# TOKEN HELPER
# ---------------------------------------------------------
def get_access_token():
    app_msal = msal.ConfidentialClientApplication(
        CLIENT_ID,
        authority=AUTHORITY,
        client_credential=CLIENT_SECRET
    )
 
    token = app_msal.acquire_token_for_client(scopes=SCOPE)
    if "access_token" not in token:
        raise RuntimeError(token.get("error_description", token))
 
    return token["access_token"]
 

@app.post("/fabric/run-spark-job")
def run_spark_job(
    user_id: str = Query(...),
    job_id: str = Query(...)
):
    try:
        access_token = get_access_token()
 
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json"
        }
 
        submit_url = (
            f"https://api.fabric.microsoft.com/v1/workspaces/"
            f"{WORKSPACE_ID}/sparkJobDefinitions/"
            f"{SPARK_JOB_DEFINITION_ID}/jobs/instances"
            f"?jobType=sparkjob"
        )
 
        payload = {
            "executionData": {
                "commandLineArguments": f"{user_id} {job_id}"
            }
        }
 
        resp = requests.post(submit_url, json=payload, headers=headers)
 
        if resp.status_code != 202:
            raise HTTPException(
                status_code=500,
                detail={
                    "message": "Job submission failed",
                    "status_code": resp.status_code,
                    "response": resp.text
                }
            )
 
        location = resp.headers.get("Location")
        if not location:
            raise HTTPException(
                status_code=500,
                detail="No Location header returned by Fabric API"
            )
 
        job_instance_id = location.split("/")[-1]
 
        return {
            "message": "Spark job submitted successfully",
            "job_instance_id": job_instance_id,
            "status_url": f"/fabric/run-spark-job/status?job_instance_id={job_instance_id}"
        }
 
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
 
 
 



@app.get("/fabric/run-spark-job/status")
def get_job_status(job_instance_id: str = Query(...)):
    try:
        access_token = get_access_token()
        headers      = {"Authorization": f"Bearer {access_token}"}

        status_url = (
            f"https://api.fabric.microsoft.com/v1/workspaces/"
            f"{WORKSPACE_ID}/sparkJobDefinitions/"
            f"{SPARK_JOB_DEFINITION_ID}/jobs/instances/{job_instance_id}"
        )

        resp = requests.get(status_url, headers=headers)

        if resp.status_code != 200:
            raise HTTPException(
                status_code=500,
                detail=f"Status check failed: {resp.text}"
            )

        data = resp.json()

        return {
            "job_instance_id": job_instance_id,
            "status":     data.get("status"),       # NotStarted, Running, Succeeded, Failed
            "start_time": data.get("startTime"),
            "end_time":   data.get("endTime"),
            "message":    data.get("failureReason") if data.get("status") == "Failed" else None
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# Add this to your config section

@app.post("/api/materialize")
def materialize_tables(
    user_id:        str = Query(...),
    job_id:         str = Query(...),
    container_name: str = Query(default="userdata")
):
    try:
        access_token = get_access_token()

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type":  "application/json"
        }

        submit_url = (
            f"https://api.fabric.microsoft.com/v1/workspaces/"
            f"{WORKSPACE_ID}/sparkJobDefinitions/"
            f"{MATERIALIZE_JOB_DEFINITION_ID}/jobs/instances"
            f"?jobType=sparkjob"
        )

        payload = {
            "executionData": {
                "commandLineArguments": f"{user_id} {job_id} {container_name} {STORAGE_ACCOUNT_NAME} {STORAGE_ACCOUNT_KEY}"
            }
        }

        resp = requests.post(submit_url, json=payload, headers=headers)

        if resp.status_code != 202:
            raise HTTPException(
                status_code=500,
                detail={
                    "message":     "Materialization job submission failed",
                    "status_code": resp.status_code,
                    "response":    resp.text
                }
            )

        location        = resp.headers.get("Location")
        job_instance_id = location.split("/")[-1]

        return {
            "message":         "Materialization job submitted successfully",
            "job_instance_id": job_instance_id,
            "user_id":         user_id,
            "job_id":          job_id,
            "status_url":      f"/api/materialize/status?job_instance_id={job_instance_id}&user_id={user_id}&job_id={job_id}"
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/materialize/status")
def get_materialize_status(
    job_instance_id: str = Query(...),
    user_id:         str = Query(...),
    job_id:          str = Query(...)
):
    try:
        access_token = get_access_token()
        headers      = {"Authorization": f"Bearer {access_token}"}

        status_url = (
            f"https://api.fabric.microsoft.com/v1/workspaces/"
            f"{WORKSPACE_ID}/sparkJobDefinitions/"
            f"{MATERIALIZE_JOB_DEFINITION_ID}/jobs/instances/{job_instance_id}"
        )

        resp          = requests.get(status_url, headers=headers)
        data          = resp.json()
        fabric_status = data.get("status")

        materialized_tables = []
        failed_tables       = []

        if fabric_status in ["Succeeded", "Completed"]:
            try:
                # Use the client already defined at top of file
                container = blob_service_client.get_container_client(METADATA_CONTAINER_NAME)
                status_path = f"{user_id}/{job_id}/job_status.json"
                status_blob = container.get_blob_client(status_path)
                
                status_content = status_blob.download_blob().readall()
                status_data = json.loads(status_content)
                
                materialized_tables = status_data.get("materialized_tables", [])
                failed_tables = status_data.get("failed_tables", [])
                
                logger.info(f"✅ Found {len(materialized_tables)} tables in job_status.json for job {job_id}")
            except Exception as e:
                logger.error(f"⚠️ Could not read job_status.json at {user_id}/{job_id}: {str(e)}")
                # This explains why materialized_tables stays []
                
        table_prefix = f"{user_id}_{job_id}"

        return {
            "job_instance_id":     job_instance_id,
            "fabric_status":       fabric_status,
            "materialized_tables": materialized_tables,
            "failed_tables":       failed_tables,
            "table_prefix":        table_prefix,
            "ready_for_preview": fabric_status in ["Succeeded", "Completed"] and len(materialized_tables) > 0,
            "start_time":          data.get("startTime"),
            "end_time":            data.get("endTime"),
            "error":               data.get("failureReason") if fabric_status == "Failed" else None
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/preview/tables")
def get_preview_tables(user_id: str = Query(...), job_id: str = Query(...)):
    try:
        container = blob_service_client.get_container_client(METADATA_CONTAINER_NAME)
        blob      = container.get_blob_client(
            f"{user_id}/{job_id}/preview_metadata.json"
        )
        data = json.loads(blob.download_blob().readall())
        return data
    except Exception as e:
        raise HTTPException(404, "Preview metadata not found. Run materialization first.")


@app.get("/api/preview/table")
def get_table_preview(
    user_id:    str = Query(...),
    job_id:     str = Query(...),
    table_name: str = Query(...)
):
    try:
        container = blob_service_client.get_container_client(METADATA_CONTAINER_NAME)
        blob      = container.get_blob_client(
            f"{user_id}/{job_id}/preview_{table_name}.json"
        )
        data = json.loads(blob.download_blob().readall())
        return data
    except Exception as e:
        raise HTTPException(404, f"Preview not found for table: {table_name}")
# ============================================================
# STARTUP / SHUTDOWN
# ============================================================

@app.on_event("startup")
async def startup_event():
    logger.info("=" * 60)
    logger.info("🚀 Schema Extractor API v3.0.0 Starting")
    logger.info(f"   Storage Account : {STORAGE_ACCOUNT_NAME}")
    logger.info(f"   Container       : {USER_CONTAINER_NAME}")
    logger.info(f"   Function URL    : {FUNCTION_APP_URL}")
    logger.info(f"   Function Key    : {'Set' if FUNCTION_KEY else 'Not Set'}")
    logger.info("=" * 60)






@app.on_event("shutdown")
async def shutdown_event():
    logger.info("👋 Schema Extractor API Shutting Down")





if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")