# Copyright 2024 Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You
# may not use this file except in compliance with the License. A copy of
# the License is located at
#
# http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF
# ANY KIND, either express or implied. See the License for the specific
# language governing permissions and limitations under the License.
"""Approval support for uploads.

The approval machinery snapshots the body that is about to be uploaded,
computes its size and SHA-256, and consults a user supplied ``approve``
callback exactly once.  The snapshot is the single source of bytes used for
the subsequent S3 requests, which guarantees that the object that gets
committed is byte-for-byte identical to the body that was approved even if
the original source is mutated or replaced while waiting for a decision.

Bodies larger than :data:`APPROVED_BODY_IN_MEMORY_LIMIT` spill out of memory
into a temporary file, so the amount of body data retained in memory by the
approval machinery never exceeds that limit.

The user supplied callback runs on a dedicated, unbounded worker that is
separate from the bounded request executor.  The submission thread only waits
interruptibly on the decision.  Consequently a callback that blocks never
occupies an S3 request thread: unrelated transfers keep making requests even
when request concurrency is one, and ``TransferFuture.cancel()`` stays
responsive.
"""

import hashlib
import logging
import threading
from tempfile import SpooledTemporaryFile

from s3transfer.exceptions import CancelledError, UploadRejectedError

logger = logging.getLogger(__name__)

# The maximum amount of approved body data that may be retained in memory.
# Bodies larger than this are spooled to a temporary file.
APPROVED_BODY_IN_MEMORY_LIMIT = 8 * 1024 * 1024

# Size of each read made while snapshotting the source.  Reads always use a
# positive length, including for non-seekable streams, and short reads are
# followed by additional reads.
_SNAPSHOT_READ_SIZE = 1024 * 1024

# How long the submission thread waits on a blocking decision before
# re-checking whether the transfer was cancelled or otherwise reached a
# terminal state.
_CANCELLATION_POLL_INTERVAL = 0.05


class _UnboundedThreadExecutor:
    """Runs each submitted callable on a new daemon thread.

    Unlike a bounded :class:`~concurrent.futures.ThreadPoolExecutor`,
    submitting never blocks on a free worker: a blocked approval callback
    cannot delay ``TransferFuture.cancel()`` or prevent another callback from
    starting.  Threads are daemons and are never joined, so a permanently
    blocked callback cannot hold up interpreter shutdown.
    """

    def submit(self, fn, *args, **kwargs):
        thread = threading.Thread(
            target=fn,
            args=args,
            kwargs=kwargs,
            name='s3-approval',
            daemon=True,
        )
        thread.start()
        return thread


# Shared executor that runs the potentially blocking user callbacks.  It is
# intentionally unbounded and separate from the request executor so a blocked
# callback never stalls S3 request threads.
_approval_executor = _UnboundedThreadExecutor()


class ApprovalDecision:
    """The (possibly pending) outcome of an approval consultation."""

    APPROVED = 'approved'
    REJECTED = 'rejected'

    def __init__(self):
        self._event = threading.Event()
        self.outcome = None
        # When the approve callback raised, the exception it raised.  It is
        # chained onto the UploadRejectedError raised from result().
        self.cause = None

    def wait(self, transfer_coordinator):
        """Wait for the callback's outcome, honoring terminal coordinator state.

        Returns ``True`` when the callback produced a recorded decision and
        the transfer had not already been cancelled or failed while waiting,
        otherwise ``False``.  A late approval never publishes the object:
        once the coordinator is done the decision is ignored even if it
        arrives afterwards.
        """
        while not self._event.wait(_CANCELLATION_POLL_INTERVAL):
            if transfer_coordinator.done():
                return False
        return not transfer_coordinator.done()

    def set(self, outcome, cause=None):
        self.outcome = outcome
        self.cause = cause
        self._event.set()


class ApprovalGate:
    """Snapshots an upload body and consults the approve callback once."""

    def __init__(self, osutil, transfer_coordinator):
        self._osutil = osutil
        self._transfer_coordinator = transfer_coordinator

    def prepare(self, transfer_future):
        """Snapshot the body and return the metadata needed for approval.

        The snapshot replaces ``call_args.fileobj`` so every subsequent
        request reads the bytes that were actually approved.

        :returns: A tuple of ``(bucket, key, size, sha256_hexdigest)``.
        """
        call_args = transfer_future.meta.call_args
        snapshot, size, sha256 = self._snapshot(call_args.fileobj)
        # The snapshot is the canonical body from here on.  Closing it is
        # tied to the transfer so it stays readable for every request and is
        # always reclaimed, including on rejection or cancellation.
        self._transfer_coordinator.add_done_callback(snapshot.close)
        call_args.fileobj = snapshot
        transfer_future.meta.provide_transfer_size(size)
        return call_args.bucket, call_args.key, size, sha256

    def consult(self, approve, bucket, key, size, sha256):
        """Invoke the approve callback once and wait interruptibly for it.

        The callback runs on the dedicated approval executor, so it never
        occupies a request-executor thread and cannot block cancellation.

        :returns: An :class:`ApprovalDecision` whose ``outcome`` is set when
            the callback returned normally, or ``None`` when the transfer was
            cancelled or failed before the callback produced a decision.
        """
        decision = ApprovalDecision()

        def _invoke():
            try:
                approved = approve(bucket, key, size, sha256)
            except BaseException as e:
                logger.debug(
                    'Approval callback raised for s3://%s/%s',
                    bucket,
                    key,
                    exc_info=True,
                )
                decision.set(ApprovalDecision.REJECTED, cause=e)
                return
            if approved is True:
                decision.set(ApprovalDecision.APPROVED)
            else:
                decision.set(ApprovalDecision.REJECTED)

        _approval_executor.submit(_invoke)
        accepted = decision.wait(self._transfer_coordinator)
        if not accepted:
            return None
        return decision

    def reject_error(self, decision, bucket, key):
        """Build the UploadRejectedError for a rejected decision."""
        error = UploadRejectedError(
            'Upload was rejected by the approve callback for '
            f's3://{bucket}/{key}.'
        )
        if decision.cause is not None:
            error.__cause__ = decision.cause
        return error

    def _snapshot(self, fileobj):
        """Read the full body into a memory-bounded spool.

        :returns: A tuple of ``(snapshot, size, sha256_hexdigest)`` where the
            snapshot is positioned at the beginning of the body.
        """
        opened_here = None
        try:
            if isinstance(fileobj, str):
                opened_here = self._osutil.open(fileobj, 'rb')
                source = opened_here
            else:
                source = fileobj
            digest = hashlib.sha256()
            snapshot = SpooledTemporaryFile(
                max_size=APPROVED_BODY_IN_MEMORY_LIMIT, mode='w+b'
            )
            size = 0
            while True:
                if self._transfer_coordinator.done():
                    raise (
                        self._transfer_coordinator.exception
                        or CancelledError()
                    )
                # Always read with a positive length.  Non-seekable streams
                # are only ever asked for a fixed number of bytes and short
                # reads are followed by further reads.
                chunk = source.read(_SNAPSHOT_READ_SIZE)
                if not chunk:
                    break
                # Guard against a misbehaving readable that returns None
                # instead of b'' at EOF.
                if not isinstance(chunk, (bytes, bytearray)):
                    raise TypeError(
                        'read() of the upload source must return bytes, '
                        f'got {type(chunk).__name__}'
                    )
                snapshot.write(chunk)
                digest.update(chunk)
                size += len(chunk)
            snapshot.seek(0)
            return snapshot, size, digest.hexdigest()
        finally:
            if opened_here is not None:
                opened_here.close()


class MultipartAbortGuard:
    """Owns the single AbortMultipartUpload for an approval-gated upload

    The submission flow aborts explicitly on rejection or cancellation so
    that abort errors are propagated to ``future.result()``.  A failure
    cleanup is also registered (in case an UploadPart fails after approval);
    the guard ensures at most one AbortMultipartUpload request is ever made.
    """

    def __init__(self, client, bucket, key):
        self._client = client
        self._bucket = bucket
        self._key = key
        self._lock = threading.Lock()
        self._aborted = False

    def abort(self, upload_id):
        """Abort the multipart upload, propagating any error.

        Returns without making a request if the upload was already aborted or
        ``upload_id`` is ``None``.
        """
        with self._lock:
            if self._aborted or upload_id is None:
                return
            self._aborted = True
        self._client.abort_multipart_upload(
            Bucket=self._bucket, Key=self._key, UploadId=upload_id
        )

    def failure_cleanup(self, upload_id):
        """Failure-cleanup compatible entry point.

        Failure cleanups log and swallow exceptions, which is appropriate for
        unexpected post-approval failures.
        """
        self.abort(upload_id)
