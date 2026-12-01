"""FastAPI application exposing the segment recorder API."""

from __future__ import annotations

import hashlib
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

import anyio
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .config import Settings
from .errors import ApiError
from .store import Store


class HoldRequest(BaseModel):
    start: int = Field(
        ..., description="First segment number to retain; must be recorded"
    )
    end: int = Field(
        ..., description="Last segment number to retain; may be unrecorded"
    )


class HandoverRequest(BaseModel):
    final_number: int = Field(
        ...,
        description=(
            "Last segment number the retiring old recorder ever produced. The"
            " new recorder's relative number 0 is stored as final_number + 1."
        ),
    )


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    settings = settings or Settings.from_env()
    store = Store(
        settings.data_dir,
        slot_count=settings.slot_count,
        max_segment_bytes=settings.max_segment_bytes,
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        store.open()
        try:
            yield
        finally:
            store.close()

    app = FastAPI(
        title="Recorder ring buffer",
        version="1.0.0",
        lifespan=lifespan,
        description=(
            "Single-channel ring-buffer recorder. The recorder uploads "
            "equal-sized, consecutively numbered segments; operators retain "
            "ranges for later retrieval."
        ),
    )
    app.state.settings = settings
    app.state.store = store

    @app.exception_handler(ApiError)
    async def _api_error(_: Request, exc: ApiError) -> JSONResponse:
        body = {"error": exc.code, "message": exc.message}
        body.update(exc.extra)
        return JSONResponse(status_code=exc.status_code, content=body)

    # ------------------------------------------------------------- health/status

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/status")
    def status() -> dict:
        return store.snapshot()

    # -------------------------------------------------------------- handover

    @app.get("/handover")
    def get_handover() -> dict:
        handover = store.handover()
        if handover is None:
            return {"handover": None}
        return {"handover": Store._handover_view(handover)}

    @app.post("/handover", status_code=201)
    def create_handover(payload: HandoverRequest, response: Response) -> dict:
        """Register the one-time retirement handover for this data volume."""
        handover = store.register_handover(payload.final_number)
        response.headers["Location"] = "/handover"
        return {"handover": Store._handover_view(handover)}

    # --------------------------------------------------------------- segments

    async def _spool_body(
        number: int, request: Request
    ) -> tuple[Path, int, str]:
        """Stream an upload body into a spool file, validating size and hash."""
        tmp_path = store.new_spool_path(number)
        digest = hashlib.sha256()
        size = 0
        handle = await anyio.to_thread.run_sync(open, tmp_path, "wb")
        try:
            async for chunk in request.stream():
                if not chunk:
                    continue
                size += len(chunk)
                if store.max_segment_bytes and size > store.max_segment_bytes:
                    raise ApiError(
                        413,
                        "segment_too_large",
                        f"segment exceeds the {store.max_segment_bytes}-byte limit",
                        max_segment_bytes=store.max_segment_bytes,
                    )
                digest.update(chunk)
                await anyio.to_thread.run_sync(handle.write, chunk)
            await anyio.to_thread.run_sync(handle.flush)
            await anyio.to_thread.run_sync(os.fsync, handle.fileno())
        except BaseException:
            await anyio.to_thread.run_sync(handle.close)
            tmp_path.unlink(missing_ok=True)
            raise
        await anyio.to_thread.run_sync(handle.close)
        if size == 0:
            tmp_path.unlink(missing_ok=True)
            raise ApiError(422, "empty_segment", "segment body is empty")
        return tmp_path, size, digest.hexdigest()

    def _upload_response(
        outcome, *, relative_number: Optional[int] = None
    ) -> dict:
        state = store.buffer_state()
        numbers = state["numbers"]
        body = {
            "number": outcome.segment.number,
            "size": outcome.segment.size,
            "sha256": outcome.segment.sha256,
            "duplicate": outcome.duplicate,
            "evicted": [s.number for s in outcome.evicted],
            "first_segment": numbers[0] if numbers else None,
            "last_segment": numbers[-1] if numbers else None,
            "used_slots": len(numbers),
            "slot_count": store.slot_count,
        }
        if relative_number is not None:
            handover = store.handover()
            body["relative_number"] = relative_number
            body["handover_final"] = (
                handover.final_number if handover is not None else None
            )
        return body

    @app.put("/segments/{number}")
    async def put_segment(
        number: int,
        request: Request,
        response: Response,
        sha256: Optional[str] = None,
    ) -> dict:
        if number < 0:
            raise ApiError(422, "invalid_number", "segment number must be >= 0")
        # Cheap pre-spool rejection: after a handover the old entry only serves
        # the old recorder's frozen range, and before one it must not go behind
        # the buffer window.  Commit time re-validates under the catalogue lock.
        await anyio.to_thread.run_sync(store.legacy_precheck, number)

        tmp_path, size, actual = await _spool_body(number, request)
        try:
            if sha256 is not None and actual != sha256.strip().lower():
                raise ApiError(
                    422,
                    "checksum_mismatch",
                    "uploaded body does not match the supplied sha256",
                    expected=sha256,
                    actual=actual,
                )
            outcome = await anyio.to_thread.run_sync(
                store.commit_upload, number, tmp_path, size, actual, "legacy"
            )
        finally:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass

        response.status_code = 200 if outcome.duplicate else 201
        return _upload_response(outcome)

    @app.put("/new-recorder/segments/{relative_number}")
    async def put_new_recorder_segment(
        relative_number: int,
        request: Request,
        response: Response,
        sha256: Optional[str] = None,
    ) -> dict:
        """Independent entry for the new recorder; its numbering restarts at 0.

        Relative number ``r`` is stored under cache number
        ``handover.final_number + 1 + r``.  Available only after a handover has
        been registered.  The new recorder may upload before every late old
        segment has arrived.
        """
        if relative_number < 0:
            raise ApiError(
                422, "invalid_number", "new-recorder segment number must be >= 0"
            )
        number = await anyio.to_thread.run_sync(
            store.new_recorder_number, relative_number
        )
        tmp_path, size, actual = await _spool_body(number, request)
        try:
            if sha256 is not None and actual != sha256.strip().lower():
                raise ApiError(
                    422,
                    "checksum_mismatch",
                    "uploaded body does not match the supplied sha256",
                    expected=sha256,
                    actual=actual,
                )
            outcome = await anyio.to_thread.run_sync(
                store.commit_upload, number, tmp_path, size, actual, "new"
            )
        finally:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass

        response.status_code = 200 if outcome.duplicate else 201
        return _upload_response(outcome, relative_number=relative_number)

    @app.get("/segments")
    def list_segments() -> dict:
        state = store.buffer_state()
        numbers = state["numbers"]
        sizes = state["sizes"]
        return {
            "segments": [
                {"number": n, "size": sizes[n]} for n in numbers
            ],
            "first_segment": numbers[0] if numbers else None,
            "last_segment": numbers[-1] if numbers else None,
            "used_slots": len(numbers),
            "slot_count": store.slot_count,
            "slot_exhausted": len(numbers) >= store.slot_count,
        }

    # ------------------------------------------------------------------ holds

    @app.post("/holds", status_code=201)
    def create_hold(payload: HoldRequest, response: Response) -> dict:
        hold, plan = store.create_hold(payload.start, payload.end)
        response.headers["Location"] = f"/holds/{hold.id}"
        body = store.hold_view(hold)
        body["required_segments"] = plan["required_segments"]
        return body

    @app.get("/holds")
    def list_holds() -> dict:
        return {"holds": [store.hold_view(h) for h in store.holds()]}

    @app.get("/holds/{hold_id}")
    def get_hold(hold_id: str) -> dict:
        hold = store.hold(hold_id)
        if hold is None:
            raise ApiError(404, "hold_not_found", f"no hold {hold_id!r}")
        return store.hold_view(hold)

    @app.delete("/holds/{hold_id}", status_code=204)
    def delete_hold(hold_id: str) -> Response:
        store.release_hold(hold_id)
        return Response(status_code=204)

    @app.get("/holds/{hold_id}/segments")
    def list_hold_segments(hold_id: str) -> dict:
        hold, numbers = store.recorded_in_hold(hold_id)
        return {
            "id": hold.id,
            "start": hold.start,
            "end": hold.end,
            "recorded": numbers,
            "count": len(numbers),
            "complete": len(numbers) == hold.size,
        }

    @app.get("/holds/{hold_id}/segments/{number}")
    def download_segment(hold_id: str, number: int) -> Response:
        hold, segment, handle = store.open_segment_in_hold(hold_id, number)
        headers = {
            "Content-Length": str(segment.size),
            "X-Segment-Number": str(segment.number),
            "X-Segment-Sha256": segment.sha256,
            "X-Hold-Id": hold.id,
            "Content-Disposition": f'attachment; filename="segment-{segment.number}.bin"',
        }

        def body():
            try:
                while True:
                    chunk = handle.read(1 << 20)
                    if not chunk:
                        break
                    yield chunk
            finally:
                handle.close()

        return StreamingResponse(
            body(), media_type="application/octet-stream", headers=headers
        )

    return app


app = create_app()
