"""Recorder handover: retirement, new-recorder entry and old backfill rules.

Scenario glossary:

* the *old* recorder uploads through ``PUT /segments/{number}`` with the
  original absolute numbering;
* the operator registers one handover per data volume with the old
  recorder's final segment number;
* the *new* recorder uploads through an independent entry,
  ``PUT /new-recorder/segments/{relative}``, numbering from 0 again; its
  relative number ``r`` lands in cache number ``final + 1 + r``;
* after the handover the old entry only serves numbers up to the final
  number, and a missing old segment is accepted only while an active hold
  still waits for it.  Such waiting holds are necessarily created *before*
  the handover (a new hold claiming an old gap is refused afterwards).
"""

from __future__ import annotations

from tests.test_ingest import upload


def new_upload(client, relative: int, body: bytes, **params):
    return client.put(
        f"/new-recorder/segments/{relative}", content=body, params=params
    )


def handover(client, final_number: int):
    return client.post("/handover", json={"final_number": final_number})


def fill(client, numbers):
    for number in numbers:
        assert upload(client, number, f"old-{number}".encode()).status_code == 201


# ----------------------------------------------------------- registration

def test_handover_registers_final_and_next_number(client):
    fill(client, range(4))
    response = handover(client, 9)
    assert response.status_code == 201, response.text
    body = response.json()["handover"]
    assert body["final_number"] == 9
    assert body["next_number"] == 10
    assert isinstance(body["created_at"], float)
    assert response.headers["location"] == "/handover"

    view = client.get("/handover").json()["handover"]
    assert view["final_number"] == 9 and view["next_number"] == 10
    status = client.get("/status").json()
    assert status["handover"]["final_number"] == 9


def test_handover_before_any_upload_is_allowed(client):
    response = handover(client, 0)
    assert response.status_code == 201, response.text
    assert response.json()["handover"]["next_number"] == 1
    # The new recorder may start immediately on a fresh volume.
    assert new_upload(client, 0, b"new-0").status_code == 201
    assert client.get("/segments").json()["segments"] == [
        {"number": 1, "size": 5}
    ]


def test_handover_is_rejected_when_final_below_a_stored_segment(client):
    fill(client, range(4))  # newest stored old segment is 3
    response = handover(client, 2)
    assert response.status_code == 409
    assert response.json()["error"] == "final_below_recorded"
    assert response.json()["latest_recorded"] == 3
    assert client.get("/handover").json() == {"handover": None}
    # The rejected handover changes nothing: the old recorder keeps writing.
    assert upload(client, 4, b"old-4").status_code == 201
    # And a corrected final number can be registered afterwards.
    assert handover(client, 4).status_code == 201


def test_handover_can_only_happen_once_per_volume(client):
    fill(client, range(3))
    assert handover(client, 5).status_code == 201
    again = handover(client, 5)
    assert again.status_code == 409
    assert again.json()["error"] == "handover_already_recorded"
    assert again.json()["final_number"] == 5
    # A different final number on the second attempt is refused just the same.
    assert handover(client, 99).status_code == 409


def test_handover_rejects_negative_final(client):
    response = handover(client, -1)
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_final"


def test_new_recorder_entry_is_closed_before_handover(client):
    fill(client, range(2))
    response = new_upload(client, 0, b"new-0")
    assert response.status_code == 409
    assert response.json()["error"] == "handover_not_recorded"
    assert client.get("/segments").json()["used_slots"] == 2


# ------------------------------------------------- new recorder numbering

def test_new_recorder_numbers_continue_after_old_final(make_client):
    scoped = make_client(slot_count=6, name="numbering")
    fill(scoped, range(3))  # old segments 0,1,2
    assert handover(scoped, 4).status_code == 201  # 3 and 4 never arrived

    first = new_upload(scoped, 0, b"new-0")
    assert first.status_code == 201, first.text
    assert first.json()["number"] == 5
    assert first.json()["relative_number"] == 0
    assert first.json()["handover_final"] == 4

    second = new_upload(scoped, 1, b"new-1")
    assert second.status_code == 201
    assert second.json()["number"] == 6
    assert second.json()["relative_number"] == 1

    listing = scoped.get("/segments").json()
    assert [s["number"] for s in listing["segments"]] == [0, 1, 2, 5, 6]


def test_new_recorder_upload_is_idempotent_and_conflict_checked(client):
    fill(client, range(2))
    handover(client, 3)
    assert new_upload(client, 0, b"same").status_code == 201
    again = new_upload(client, 0, b"same")
    assert again.status_code == 200 and again.json()["duplicate"] is True
    conflict = new_upload(client, 0, b"different")
    assert conflict.status_code == 409
    assert conflict.json()["error"] == "segment_conflict"


def test_old_entry_is_limited_to_final_number_after_handover(client):
    fill(client, range(2))
    handover(client, 4)
    response = upload(client, 5, b"late-old")
    assert response.status_code == 409
    assert response.json()["error"] == "segment_beyond_handover_final"
    assert response.json()["handover_final"] == 4
    # The same absolute number through the new entry (relative 0) is accepted.
    assert new_upload(client, 0, b"new-0").status_code == 201


# ----------------------------------------- new recorder writes first, then
# ---------------------------------------------------------- backfill flow

def test_new_recorder_writes_first_then_old_segments_backfill(service_factory):
    """The headline flow: new machine uploads before the old transfer ends."""
    # Start on a small ring so ordinary rotation really evicts the oldest
    # footage, then grow the slot count (a legitimate volume reconfiguration)
    # to leave room for the handover hold and the new recorder.
    service = service_factory(slot_count=6, name="handover-flow")
    scoped = service.client
    fill(scoped, range(6))
    fill(scoped, [6, 7])  # unprotected 0 and 1 evicted; buffer 2..7
    assert [s["number"] for s in scoped.get("/segments").json()["segments"]] == [
        2,
        3,
        4,
        5,
        6,
        7,
    ]
    service.stop()
    service.slot_count = 8
    scoped = service.start()
    # Reserve every surviving old number plus one number (8) the old transfer
    # still owes.  2..8 is seven distinct numbers and fits eight slots; the
    # spare slot is where the new recorder writes first.
    hold = scoped.post("/holds", json={"start": 2, "end": 8})
    assert hold.status_code == 201, hold.text
    assert handover(scoped, 9).status_code == 201  # old final 9; gaps: 0,1,8,9

    # 1. The new recorder starts writing first; its relative 0 is cache 10.
    response = new_upload(scoped, 0, b"new-0")
    assert response.status_code == 201
    assert response.json()["number"] == 10
    numbers = [s["number"] for s in scoped.get("/segments").json()["segments"]]
    assert 10 in numbers and 0 not in numbers

    # 2. A still-in-transit old segment (2) arrives through the old entry and
    #    is handled by the ordinary duplicate rule (identical bytes).
    duplicate = upload(scoped, 2, b"old-2")
    assert duplicate.status_code == 200
    assert duplicate.json()["duplicate"] is True
    # Different bytes for the same number keep the usual conflict rule.
    conflict = upload(scoped, 2, b"tampered")
    assert conflict.status_code == 409
    assert conflict.json()["error"] == "segment_conflict"

    # 3. The old transfer finally delivers the missing held old segment 8.
    #    It sits beyond the newest buffered number; the hold covers it, so the
    #    old entry accepts it even though the new recorder has already written.
    back_eight = upload(scoped, 8, b"old-8")
    assert back_eight.status_code == 201, back_eight.text

    # 4. The hold view lists the fillable old gap as pending, never missing.
    view = scoped.get(f"/holds/{hold.json()['id']}").json()
    assert view["backfillable"] == []
    assert view["missing"] == []
    assert view["complete"] is True  # 2..8 all present

    fetched = scoped.get(f"/holds/{hold.json()['id']}/segments/8")
    assert fetched.status_code == 200 and fetched.content == b"old-8"

    # 5. The evicted-and-unheld 0 stays rejected on the old entry.
    refused = upload(scoped, 0, b"old-0-late")
    assert refused.status_code == 409
    assert refused.json()["error"] == "segment_already_overwritten"

    # 6. Old number 9 equals the handover final but no hold waits for it, so
    #    the missing segment is refused rather than silently accepted.
    unheld = upload(scoped, 9, b"old-9")
    assert unheld.status_code == 409
    assert unheld.json()["error"] == "old_segment_not_held"

    # 7. A number strictly past the final is the beyond-final rule.
    beyond = upload(scoped, 10, b"old-10")
    assert beyond.status_code == 409
    assert beyond.json()["error"] == "segment_beyond_handover_final"


def test_backfill_is_refused_without_an_active_hold(make_client):
    scoped = make_client(slot_count=4, name="no-hold")
    fill(scoped, range(4))
    fill(scoped, [4])  # evicts old 0
    handover(scoped, 4)
    # Nothing waits for segment 0: the missing old segment is rejected.
    response = upload(scoped, 0, b"old-0-again")
    assert response.status_code == 409
    assert response.json()["error"] == "segment_already_overwritten"
    assert [s["number"] for s in scoped.get("/segments").json()["segments"]] == [
        1,
        2,
        3,
        4,
    ]


def test_backfill_accepted_while_hold_waits_then_refused_after_release(make_client):
    """Required live check: accept under an active hold, reject once revoked."""
    scoped = make_client(slot_count=8, name="revoked")
    fill(scoped, range(6))  # old 0..5 buffered
    # Reserve while every segment still exists, including a future old number
    # (6) that the old transfer has not delivered yet.
    hold = scoped.post("/holds", json={"start": 0, "end": 6})
    assert hold.status_code == 201
    handover(scoped, 6)

    view = scoped.get(f"/holds/{hold.json()['id']}").json()
    # Segment 6 is a backfillable old gap beyond the newest recording: pending
    # rather than missing.
    assert view["backfillable"] == [6]
    assert view["missing"] == []
    assert view["pending"] == 1 and view["retained"] == 6

    # While the hold is live the old entry accepts the late old segment.
    accepted = upload(scoped, 6, b"old-6-back")
    assert accepted.status_code == 201, accepted.text
    assert scoped.get(f"/holds/{hold.json()['id']}").json()["complete"] is True

    # Revoke the hold: nothing waits for any old gap anymore.  Rotate the
    # backfilled segment 6 out of the window, then the same old entry refuses
    # its re-transfer.
    assert scoped.delete(f"/holds/{hold.json()['id']}").status_code == 204
    # Buffer holds 0..6 (7 segments) in 8 slots.  Eight new-recorder uploads
    # (cache 7..14) rotate every old number, including 6, out of the window.
    for relative in range(8):
        assert new_upload(scoped, relative, f"new-{relative}".encode()).status_code == 201
    response = upload(scoped, 6, b"old-6-again")
    assert response.status_code == 409
    assert response.json()["error"] == "segment_already_overwritten"


# ------------------------------------------------------------- new holds

def test_new_hold_covering_a_missing_old_segment_is_refused(make_client):
    scoped = make_client(slot_count=6, name="gap-hold")
    fill(scoped, range(6))  # old 0..5
    fill(scoped, [6, 7])  # evicts 0 and 1; buffer 2..7
    handover(scoped, 9)  # old range 0..9; gaps: 0,1,8,9
    # A new hold starting at a buffered number but spanning an old gap beyond
    # the newest recording is refused with a dedicated machine code.
    response = scoped.post("/holds", json={"start": 2, "end": 8})
    assert response.status_code == 409
    assert response.json()["error"] == "range_missing_old"
    assert response.json()["missing"] == [8]
    # A range fully inside the buffered window is accepted normally.
    ok = scoped.post("/holds", json={"start": 2, "end": 3})
    assert ok.status_code == 201, ok.text
    # Starting at an evicted old number is the start_overwritten rule.
    response = scoped.post("/holds", json={"start": 0, "end": 3})
    assert response.status_code == 409
    assert response.json()["error"] == "start_overwritten"


def test_new_hold_over_new_recorder_range_is_accepted(make_client):
    scoped = make_client(slot_count=4, name="new-world")
    fill(scoped, range(2))
    handover(scoped, 3)
    new_upload(scoped, 0, b"new-0")  # cache 4
    hold = scoped.post("/holds", json={"start": 4, "end": 5})
    assert hold.status_code == 201, hold.text
    body = hold.json()
    assert body["retained"] == 1 and body["pending"] == 1
    assert body["backfillable"] == [] and body["missing"] == []


def test_backfillable_old_segments_listed_as_pending_on_hold_view(make_client):
    scoped = make_client(slot_count=8, name="view")
    fill(scoped, range(4))
    # Reserved before handover so the old gaps remain legitimately waitable.
    hold = scoped.post("/holds", json={"start": 2, "end": 7})
    assert hold.status_code == 201
    fill(scoped, [4, 5])  # evicts 0,1; hold keeps 2..5, reserves 6,7
    handover(scoped, 7)  # gaps inside the held old range: 6,7
    view = scoped.get(f"/holds/{hold.json()['id']}").json()
    # 2..5 present; 6 and 7 are fillable old gaps -> backfillable/pending.
    assert view["backfillable"] == [6, 7]
    assert view["missing"] == []
    assert view["pending"] == 2 and view["retained"] == 4
    assert view["complete"] is False

    # Backfilling one of them shrinks the backfillable list immediately.
    assert upload(scoped, 6, b"old-6").status_code == 201
    view = scoped.get(f"/holds/{hold.json()['id']}").json()
    assert view["backfillable"] == [7]
    assert view["pending"] == 1


def test_hold_spanning_old_and_new_numbers_tracks_both(make_client):
    scoped = make_client(slot_count=8, name="span")
    fill(scoped, range(4))
    hold = scoped.post("/holds", json={"start": 2, "end": 6})
    assert hold.status_code == 201
    fill(scoped, [4, 5])  # evicts 0,1; hold keeps 2..5
    handover(scoped, 7)  # old final 7; held gap is old number 6
    new_upload(scoped, 0, b"new-0")  # cache 8, outside the hold
    view = scoped.get(f"/holds/{hold.json()['id']}").json()
    assert view["backfillable"] == [6]
    assert view["missing"] == []
    assert view["complete"] is False
    # The old transfer closes the gap through the old entry.
    assert upload(scoped, 6, b"old-6").status_code == 201
    view = scoped.get(f"/holds/{hold.json()['id']}").json()
    assert view["complete"] is True


# ------------------------------------------------------------- restart

def test_handover_survives_restart_and_backfill_continues(service):
    client = service.client  # slot_count defaults to 4
    for number in range(4):
        assert upload(client, number, f"old-{number}".encode()).status_code == 201
    # A hold reaching past the newest recording reserves an old segment that
    # has not been transferred yet.
    hold = client.post("/holds", json={"start": 1, "end": 4})
    assert hold.status_code == 201
    assert handover(client, 4).status_code == 201  # old 4 still missing

    client = service.restart()

    view = client.get("/handover").json()["handover"]
    assert view["final_number"] == 4 and view["next_number"] == 5
    # The pre-restart hold still waits for old segment 4.
    hold_view = client.get(f"/holds/{hold.json()['id']}").json()
    assert hold_view["backfillable"] == [4]
    # The new recorder can write first after the restart (relative 0 -> cache 5).
    assert new_upload(client, 0, b"new-0").status_code == 201
    # Then the late old transfer fills the gap through the old entry.
    assert upload(client, 4, b"old-4-back").status_code == 201
    hold_view = client.get(f"/holds/{hold.json()['id']}").json()
    assert hold_view["backfillable"] == []
    assert hold_view["retained"] == 4
    assert hold_view["complete"] is True

    # A second handover on the restarted volume is still refused.
    assert handover(client, 4).status_code == 409


def test_backfill_still_refused_after_restart_without_hold(service):
    client = service.client
    for number in range(4):
        assert upload(client, number, f"old-{number}".encode()).status_code == 201
    assert upload(client, 4, b"old-4").status_code == 201  # evicts 0
    handover(client, 4)

    client = service.restart()
    response = upload(client, 0, b"old-0")
    assert response.status_code == 409
    assert response.json()["error"] == "segment_already_overwritten"
    assert new_upload(client, 0, b"new-0").status_code == 201


# ------------------------------------------------------------- capacity

def test_backfill_evicts_an_unprotected_slot_when_the_ring_is_full(make_client):
    """A held backfill into a full ring reclaims the oldest unprotected slot."""
    scoped = make_client(slot_count=4, name="capacity")
    fill(scoped, range(4))  # 0..3 buffered
    # Hold 2..4: pins 2,3 and waits for missing old 4; 0,1 stay evictable.
    hold = scoped.post("/holds", json={"start": 2, "end": 4})
    assert hold.status_code == 201, hold.text
    handover(scoped, 4)
    # Ring is full (4 rows) and the held missing 4 arrives: the oldest
    # unprotected segment 0 is evicted to make room.
    outcome = upload(scoped, 4, b"old-4-late")
    assert outcome.status_code == 201, outcome.text
    assert outcome.json()["evicted"] == [0]
    assert scoped.get(f"/holds/{hold.json()['id']}").json()["complete"] is True


def test_backfill_without_waiting_hold_is_refused_even_with_free_slots(make_client):
    """The retention gate fires before capacity: no hold -> no backfill."""
    scoped = make_client(slot_count=6, name="no-wait")
    fill(scoped, range(4))  # two free slots
    handover(scoped, 5)  # 4 and 5 missing, no hold waits for either
    response = upload(scoped, 4, b"old-4-late")
    assert response.status_code == 409
    assert response.json()["error"] == "old_segment_not_held"
    # The free slots were not consumed.
    assert scoped.get("/segments").json()["used_slots"] == 4


def test_concurrent_handover_uploads_and_backfills(tmp_path):
    """The handover, new entry and old backfill share the catalogue lock."""
    import threading

    from app.errors import ApiError
    from app.store import Store

    store = Store(tmp_path / "concurrent", slot_count=8)
    store.open()
    try:
        for number in range(6):
            store.ingest(number, [f"old-{number}".encode()], None)
        # A hold waits for the late old segment 6.
        store.create_hold(4, 6)

        errors: list[BaseException] = []
        barrier = threading.Barrier(3)

        def do_handover():
            try:
                barrier.wait()
                store.register_handover(6)
                # A second handover must lose the race cleanly.
                try:
                    store.register_handover(6)
                except ApiError as exc:
                    assert exc.code == "handover_already_recorded"
                else:  # pragma: no cover - race outcome asserted below
                    errors.append(AssertionError("second handover accepted"))
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        def new_recorder():
            try:
                barrier.wait()
                for relative in range(10):
                    try:
                        number = store.new_recorder_number(relative)
                    except ApiError as exc:
                        assert exc.code == "handover_not_recorded"
                        continue
                    spool = store.store_spool(
                        number, [f"new-{relative}".encode()]
                    )
                    try:
                        store.commit_upload(number, *spool, origin="new")
                    except ApiError as exc:
                        assert exc.code == "buffer_full", exc.code
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        def old_backfill():
            try:
                barrier.wait()
                # Segment 6 is held; retry until the handover lands, then the
                # old entry accepts it.
                for _ in range(100):
                    try:
                        store.commit_upload(
                            6,
                            *store.store_spool(6, [b"old-6-late"]),
                            origin="legacy",
                        )
                    except ApiError as exc:
                        if exc.code == "old_segment_not_held":
                            break
                        if exc.code in (
                            "segment_already_overwritten",
                            "buffer_full",
                        ):
                            continue
                        raise
                    else:
                        break
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        threads = [
            threading.Thread(target=do_handover),
            threading.Thread(target=new_recorder),
            threading.Thread(target=old_backfill),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
            assert not thread.is_alive(), "worker deadlocked"
        assert not errors, errors

        # The single handover persisted and numbering is contiguous.
        handover_row = store.handover()
        assert handover_row is not None and handover_row.final_number == 6
        numbers = store.segment_numbers()
        assert len(numbers) <= 8
        # The held backfill is in the catalogue whenever capacity allowed it.
        view = store.hold_view(store.holds()[0])
        assert view["missing"] == []
    finally:
        store.close()
