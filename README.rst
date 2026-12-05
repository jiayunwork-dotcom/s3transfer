=====================================================
s3transfer - An Amazon S3 Transfer Manager for Python
=====================================================

S3transfer is a Python library for managing Amazon S3 transfers.
This project is maintained and published by Amazon Web Services.

.. note::

  This project is not currently GA. If you are planning to use this code in
  production, make sure to lock to a minor version as interfaces may break
  from minor version to minor version. For a basic, stable interface of
  s3transfer, try the interfaces exposed in `boto3 <https://boto3.readthedocs.io/en/latest/guide/s3.html#using-the-transfer-manager>`__

Downloading to a non-seekable stream with progress
---------------------------------------------------

``TransferManager.download`` accepts not only filenames and seekable
file-like objects (such as ``io.BytesIO`` or an open binary file) but also
forward-only, non-seekable binary streams -- for example a pipe, a socket
sink, or any object implementing ``write`` with ``seekable()`` returning
``False``. The stream starts empty and every successful ``write`` receives
all of the bytes passed to it.

Because such a stream cannot seek back over bytes that a retried request
may deliver again, downloads to a non-seekable stream coordinate writes by
absolute object offset:

* Object bytes are handed to the stream in their original order, and each
  byte is written exactly once, including when a ``Body.read()`` fails after
  producing chunks and the GET is retried.
* Single GET and parallel/ranged GET downloads use the same ordered write
  coordination. Later segments may be read first and buffered, but their
  bytes are only written once all preceding bytes have been written.
* ``on_progress`` subscribers receive the number of bytes **successfully
  written** to the stream. Amounts are always positive and are never
  rewound or double counted; the sum of all reported amounts equals the
  number of bytes currently in the stream.
* When ``HeadObject`` returns an ``ETag``, every GetObject request (including
  every retry) carries ``IfMatch`` set to that ETag, pinning the download to
  the same object version. A ``VersionId`` supplied in ``extra_args`` is
  forwarded to every request as well.
* A non-seekable download requires the object version to be pinned: either
  ``VersionId`` in ``extra_args`` or an ETag from ``HeadObject``. If neither
  is available the transfer fails with
  ``s3transfer.exceptions.S3DownloadFailedError`` before any byte is written.
  An ``IfMatch`` precondition failure raises the same exception.
* If retries are exhausted the future raises
  ``s3transfer.exceptions.RetriesExceededError``; cancellation raises
  ``concurrent.futures.CancelledError``. In both cases the stream contains
  only a contiguous prefix of the object and the accumulated progress matches
  the stream length.

The following example downloads an evidence object into an in-memory
forward-only stream while subscribing to progress::

    import threading

    import boto3
    from s3transfer.manager import TransferManager, TransferConfig
    from s3transfer.subscribers import BaseSubscriber


    class ForwardOnlyEvidenceStream:
        """A write-only stream that cannot seek (a pipe/socket sink behaves
        the same way)."""

        def __init__(self):
            self._chunks = []

        def seekable(self):
            return False

        def writable(self):
            return True

        def write(self, data):
            # Every successful write appends all received bytes.
            self._chunks.append(bytes(data))
            return len(data)

        def read_all(self):
            return b"".join(self._chunks)


    class ProgressSubscriber(BaseSubscriber):
        def __init__(self):
            self._bytes_transferred = 0
            self._lock = threading.Lock()

        def on_progress(self, future, bytes_transferred, **kwargs):
            # For non-seekable downloads bytes_transferred is the number of
            # bytes just successfully written; it is never negative.
            with self._lock:
                self._bytes_transferred += bytes_transferred
            print(f"{self._bytes_transferred} bytes written")

        @property
        def bytes_transferred(self):
            with self._lock:
                return self._bytes_transferred


    s3_client = boto3.client("s3", region_name="us-west-2")
    manager = TransferManager(
        s3_client,
        TransferConfig(
            multipart_threshold=8 * 1024 * 1024,
            multipart_chunksize=8 * 1024 * 1024,
            max_request_concurrency=10,
            num_download_attempts=5,
        ),
    )

    evidence_stream = ForwardOnlyEvidenceStream()
    progress = ProgressSubscriber()

    future = manager.download(
        bucket="evidence-bucket",
        key="case-123/evidence.bin",
        fileobj=evidence_stream,
        # Pin the exact version when the forensic record must not change
        # between retries. When omitted, the HeadObject ETag is used via
        # IfMatch on every GetObject request.
        extra_args={"VersionId": "abc123"},
        subscribers=[progress],
    )

    # Raises RetriesExceededError, S3DownloadFailedError or CancelledError
    # if the transfer does not complete.
    future.result()

    evidence_bytes = evidence_stream.read_all()
    assert progress.bytes_transferred == len(evidence_bytes)

The same subscriber works with a plain file path or a seekable
``io.BytesIO``; those targets keep the original download and progress
behavior (including progress rewinds after a retried single GET to a
seekable file).
