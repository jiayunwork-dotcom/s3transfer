# Copyright 2026 Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You
# may not use this file except in compliance with the License. A copy of
# the License is located at
#
# http://aws.amazon.com/apache2.0/
#
# or in the "license" accompanying this file. This file is distributed on
# an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
# express or implied. See the License for the specific language governing
# permissions and limitations under the License.
"""Regression tests for downloads to forward-only (non-seekable) streams.

These tests exercise the guarantees described in the acceptance criteria:
each object byte is written exactly once and in order across retries and
parallel ranged reads, progress counts only successfully written bytes,
Every GET carries the HeadObject ETag as IfMatch and VersionId is forwarded,
and failed/cancelled transfers leave a contiguous stream prefix whose
length matches the accumulated progress.
"""

import concurrent.futures
import copy
import threading
import time
import unittest
from io import BytesIO

from botocore.exceptions import ClientError

from s3transfer.compat import SOCKET_ERROR
from s3transfer.exceptions import (
    CancelledError,
    RetriesExceededError,
    S3DownloadFailedError,
)
from s3transfer.manager import TransferConfig, TransferManager
from s3transfer.subscribers import BaseSubscriber
from tests import (
    RecordingSubscriber,
    StreamWithError,
    StubbedClientTest,
    skip_if_using_serial_implementation,
)

BUCKET = 'mybucket'
KEY = 'mykey'
ETAG = 'myetag'
CONTENT = b'abcdefghijklmnop'  # 16 bytes


class AppendOnlyStream:
    """A forward-only binary stream that appends every successful write."""

    def __init__(self):
        self._lock = threading.RLock()
        self.buf = bytearray()
        self.write_parts = []
        self.write_count = 0

    def seekable(self):
        return False

    def writable(self):
        return True

    def write(self, data):
        with self._lock:
            self.write_count += 1
            self.write_parts.append(bytes(data))
            self.buf.extend(data)
        return len(data)

    @property
    def data(self):
        with self._lock:
            return bytes(self.buf)

    @property
    def length(self):
        with self._lock:
            return len(self.buf)

    def wait_for_length(self, n, timeout=10.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.length >= n:
                return True
            time.sleep(0.005)
        return False

    def snapshot(self):
        with self._lock:
            return self.write_count, len(self.buf), list(self.write_parts)


class CancelAfterProgress(BaseSubscriber):
    """Records progress calls and cancels the future after the Nth one."""

    def __init__(self, after_calls=1):
        self._after_calls = after_calls
        self._count = 0
        self._lock = threading.Lock()
        self.on_progress_calls = []

    def on_progress(self, future, bytes_transferred, **kwargs):
        with self._lock:
            self.on_progress_calls.append(
                {'bytes_transferred': bytes_transferred}
            )
            self._count += 1
            should_cancel = self._count >= self._after_calls
        if should_cancel:
            future.cancel()

    def calculate_bytes_seen(self):
        return sum(
            call['bytes_transferred'] for call in self.on_progress_calls
        )


class ImmediateBody:
    def __init__(self, data):
        self._stream = BytesIO(data)

    def read(self, n=-1):
        return self._stream.read(n)


class BlockingBody:
    """Body whose first read blocks until ``release`` is set."""

    def __init__(self, data, entered, release):
        self._stream = BytesIO(data)
        self._entered = entered
        self._release = release
        self._first_read = True

    def read(self, n=-1):
        if self._first_read:
            self._first_read = False
            self._entered.set()
            if not self._release.wait(timeout=15.0):
                raise RuntimeError('blocking body was never released')
        return self._stream.read(n)


class FakeEvents:
    def register_first(self, *args, **kwargs):
        pass

    def register_last(self, *args, **kwargs):
        pass


class FakeMeta:
    events = FakeEvents()


class FakeS3Client:
    """Minimal S3 client recording every request's parameters."""

    def __init__(self, head_response, get_handler):
        self.meta = FakeMeta()
        self._head_response = head_response
        self._get_handler = get_handler
        self.head_calls = []
        self.get_calls = []

    def head_object(self, **kwargs):
        self.head_calls.append(kwargs)
        return dict(self._head_response)

    def get_object(self, **kwargs):
        self.get_calls.append(kwargs)
        return self._get_handler(**kwargs)


def precondition_failed():
    return ClientError(
        {
            'Error': {
                'Code': 'PreconditionFailed',
                'Message': 'precondition failed',
            }
        },
        'GetObject',
    )


def make_manager(client, **config_kwargs):
    config_kwargs.setdefault('max_request_concurrency', 4)
    return TransferManager(client, TransferConfig(**config_kwargs))


def run_to_settle(manager, future, timeout=20.0):
    """Block on future.result() in a watchdog thread, then shut manager down.

    Returns the exception raised by result() or None on success.
    """
    outcome = {}

    def runner():
        try:
            future.result()
            outcome['result'] = True
        except BaseException as exc:  # noqa: BLE001 - recorded for assertions
            outcome['exc'] = exc

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        raise AssertionError('future.result() did not settle in time')
    manager.shutdown()
    return outcome.get('exc')


class TestNonSeekableStreamDownload(unittest.TestCase):
    def test_single_get_retry_writes_each_byte_once_with_write_progress(self):
        stream = AppendOnlyStream()
        subscriber = RecordingSubscriber()
        script = [
            lambda **kw: {
                'Body': StreamWithError(
                    copy.deepcopy(BytesIO(CONTENT)), SOCKET_ERROR, 1
                )
            },
            lambda **kw: {
                'Body': StreamWithError(
                    copy.deepcopy(BytesIO(CONTENT)), SOCKET_ERROR, 1
                )
            },
            lambda **kw: {'Body': BytesIO(CONTENT)},
        ]

        def get_handler(**kwargs):
            self.assertEqual(
                kwargs,
                {'Bucket': BUCKET, 'Key': KEY, 'IfMatch': ETAG},
            )
            return script.pop(0)(**kwargs)

        client = FakeS3Client(
            head_response={'ContentLength': len(CONTENT), 'ETag': ETAG},
            get_handler=get_handler,
        )
        manager = make_manager(
            client,
            io_chunksize=4,
            num_download_attempts=5,
            max_request_concurrency=1,
        )
        future = manager.download(
            BUCKET, KEY, stream, subscribers=[subscriber]
        )
        exc = run_to_settle(manager, future)
        self.assertIsNone(exc)

        self.assertEqual(client.head_calls, [{'Bucket': BUCKET, 'Key': KEY}])
        self.assertEqual(len(client.get_calls), 3)
        for call in client.get_calls:
            self.assertEqual(call['IfMatch'], ETAG)

        self.assertEqual(stream.data, CONTENT)
        self.assertEqual(b''.join(stream.write_parts), CONTENT)
        # The retried prefix was deduplicated; only unseen chunks are written.
        self.assertEqual(
            stream.write_parts,
            [b'abcd', b'efgh', b'ijkl', b'mnop'],
        )
        amounts = [
            call['bytes_transferred'] for call in subscriber.on_progress_calls
        ]
        self.assertEqual(amounts, [4, 4, 4, 4])
        self.assertTrue(all(amount > 0 for amount in amounts))
        self.assertEqual(subscriber.calculate_bytes_seen(), stream.length)

        # No further writes or progress after settlement.
        counts = stream.snapshot()[:2]
        calls = list(subscriber.on_progress_calls)
        time.sleep(0.15)
        self.assertEqual(stream.snapshot()[:2], counts)
        self.assertEqual(list(subscriber.on_progress_calls), calls)

    def test_ranged_get_retry_dedup_and_ordered_progress(self):
        stream = AppendOnlyStream()
        subscriber = RecordingSubscriber()
        part_size = 4
        ranges = ['bytes=0-3', 'bytes=4-7', 'bytes=8-11', 'bytes=12-']
        parts = [
            CONTENT[i : i + part_size]
            for i in range(0, len(CONTENT), part_size)
        ]
        part1_attempts = {'count': 0}

        def get_handler(**kwargs):
            rng = kwargs['Range']
            self.assertEqual(kwargs['IfMatch'], ETAG)
            index = ranges.index(rng)
            if index == 1:
                part1_attempts['count'] += 1
                if part1_attempts['count'] == 1:
                    return {
                        'Body': StreamWithError(
                            copy.deepcopy(BytesIO(parts[index])),
                            SOCKET_ERROR,
                            1,
                        )
                    }
            return {'Body': BytesIO(parts[index])}

        client = FakeS3Client(
            head_response={'ContentLength': len(CONTENT), 'ETag': ETAG},
            get_handler=get_handler,
        )
        manager = make_manager(
            client,
            multipart_threshold=1,
            multipart_chunksize=part_size,
            io_chunksize=part_size,
            num_download_attempts=4,
            max_request_concurrency=1,
        )
        future = manager.download(
            BUCKET, KEY, stream, subscribers=[subscriber]
        )
        exc = run_to_settle(manager, future)
        self.assertIsNone(exc)

        self.assertEqual(
            {call['Range'] for call in client.get_calls}, set(ranges)
        )
        self.assertEqual(len(client.get_calls), 5)  # part 1 retried once
        self.assertTrue(
            all(call.get('IfMatch') == ETAG for call in client.get_calls)
        )
        self.assertEqual(stream.data, CONTENT)
        self.assertEqual(b''.join(stream.write_parts), CONTENT)
        amounts = [
            call['bytes_transferred'] for call in subscriber.on_progress_calls
        ]
        self.assertTrue(all(amount > 0 for amount in amounts))
        self.assertEqual(subscriber.calculate_bytes_seen(), stream.length)

    def test_version_id_forwarded_to_head_and_every_ranged_get(self):
        stream = AppendOnlyStream()
        seen_get = []
        part_size = 4

        def get_handler(**kwargs):
            seen_get.append(kwargs)
            rng = kwargs['Range']
            start = int(rng.split('=')[1].split('-')[0])
            end_part = rng.split('-')[1]
            end = int(end_part) if end_part else len(CONTENT) - 1
            if len(seen_get) == 1:
                return {
                    'Body': StreamWithError(
                        copy.deepcopy(BytesIO(CONTENT[start : end + 1])),
                        SOCKET_ERROR,
                        1,
                    )
                }
            return {'Body': BytesIO(CONTENT[start : end + 1])}

        client = FakeS3Client(
            head_response={'ContentLength': len(CONTENT)},  # no ETag
            get_handler=get_handler,
        )
        manager = make_manager(
            client,
            multipart_threshold=1,
            multipart_chunksize=part_size,
            io_chunksize=part_size,
            num_download_attempts=3,
            max_request_concurrency=1,
        )
        future = manager.download(
            BUCKET,
            KEY,
            stream,
            extra_args={'VersionId': 'version-xyz'},
            subscribers=[RecordingSubscriber()],
        )
        exc = run_to_settle(manager, future)
        self.assertIsNone(exc)

        self.assertEqual(
            client.head_calls,
            [{'Bucket': BUCKET, 'Key': KEY, 'VersionId': 'version-xyz'}],
        )
        self.assertEqual(len(seen_get), 5)
        for call in seen_get:
            self.assertEqual(call['VersionId'], 'version-xyz')
            self.assertNotIn('IfMatch', call)
        self.assertEqual(stream.data, CONTENT)

    def test_missing_version_and_etag_fails_before_any_write(self):
        for ranged in (False, True):
            with self.subTest(ranged=ranged):
                stream = AppendOnlyStream()
                get_calls = []

                def get_handler(**kwargs):
                    get_calls.append(kwargs)
                    return {'Body': BytesIO(CONTENT)}

                client = FakeS3Client(
                    head_response={'ContentLength': len(CONTENT)},
                    get_handler=get_handler,
                )
                config_kwargs = {'io_chunksize': 4}
                if ranged:
                    config_kwargs.update(
                        multipart_threshold=1, multipart_chunksize=4
                    )
                manager = make_manager(client, **config_kwargs)
                future = manager.download(
                    BUCKET, KEY, stream, subscribers=[RecordingSubscriber()]
                )
                exc = run_to_settle(manager, future)

                self.assertIsInstance(exc, S3DownloadFailedError)
                self.assertEqual(stream.length, 0)
                self.assertEqual(stream.write_parts, [])
                self.assertEqual(get_calls, [])
                self.assertEqual(len(client.head_calls), 1)

    def test_ifmatch_precondition_failure_raises_download_failed(self):
        stream = AppendOnlyStream()

        def get_handler(**kwargs):
            self.assertEqual(kwargs['IfMatch'], ETAG)
            raise precondition_failed()

        client = FakeS3Client(
            head_response={'ContentLength': len(CONTENT), 'ETag': ETAG},
            get_handler=get_handler,
        )
        manager = make_manager(client)
        future = manager.download(BUCKET, KEY, stream)
        exc = run_to_settle(manager, future)
        self.assertIsInstance(exc, S3DownloadFailedError)
        self.assertIn('did not match expected ETag', str(exc))
        self.assertEqual(stream.length, 0)

    def test_ranged_ifmatch_failure_retains_written_prefix(self):
        stream = AppendOnlyStream()
        subscriber = RecordingSubscriber()

        def get_handler(**kwargs):
            rng = kwargs['Range']
            self.assertEqual(kwargs['IfMatch'], ETAG)
            if rng == 'bytes=8-11':
                # Wait for the preceding contiguous parts to be written so
                # the retained-prefix assertion is deterministic.
                self.assertTrue(stream.wait_for_length(8))
                self.assertEqual(subscriber.calculate_bytes_seen(), 8)
                raise precondition_failed()
            start = int(rng.split('=')[1].split('-')[0])
            end_part = rng.split('-')[1]
            end = int(end_part) if end_part else len(CONTENT) - 1
            return {'Body': ImmediateBody(CONTENT[start : end + 1])}

        client = FakeS3Client(
            head_response={'ContentLength': len(CONTENT), 'ETag': ETAG},
            get_handler=get_handler,
        )
        manager = make_manager(
            client,
            multipart_threshold=1,
            multipart_chunksize=4,
            io_chunksize=4,
            max_request_concurrency=1,
        )
        future = manager.download(
            BUCKET, KEY, stream, subscribers=[subscriber]
        )
        exc = run_to_settle(manager, future)
        self.assertIsInstance(exc, S3DownloadFailedError)
        self.assertEqual(stream.data, CONTENT[:8])
        amounts = [
            call['bytes_transferred'] for call in subscriber.on_progress_calls
        ]
        self.assertEqual(amounts, [4, 4])
        self.assertEqual(subscriber.calculate_bytes_seen(), stream.length)

    @skip_if_using_serial_implementation(
        'Parallel segment reads require real threads'
    )
    def test_parallel_segments_ordered_prefix_while_next_read_blocked(self):
        stream = AppendOnlyStream()
        subscriber = RecordingSubscriber()
        entered_part1 = threading.Event()
        release_part1 = threading.Event()

        def get_handler(**kwargs):
            rng = kwargs['Range']
            if rng == 'bytes=0-3':
                return {'Body': ImmediateBody(CONTENT[0:4])}
            if rng == 'bytes=4-7':
                return {
                    'Body': BlockingBody(
                        CONTENT[4:8], entered_part1, release_part1
                    )
                }
            if rng == 'bytes=8-11':
                # The later segment finishes reading first and is buffered.
                return {'Body': ImmediateBody(CONTENT[8:12])}
            return {'Body': ImmediateBody(CONTENT[12:16])}

        client = FakeS3Client(
            head_response={'ContentLength': len(CONTENT), 'ETag': ETAG},
            get_handler=get_handler,
        )
        manager = make_manager(
            client,
            multipart_threshold=1,
            multipart_chunksize=4,
            io_chunksize=4,
            max_request_concurrency=4,
        )
        future = manager.download(
            BUCKET, KEY, stream, subscribers=[subscriber]
        )

        self.assertTrue(entered_part1.wait(10))
        self.assertTrue(stream.wait_for_length(4))
        deadline = time.monotonic() + 10
        while (
            subscriber.calculate_bytes_seen() < 4
            and time.monotonic() < deadline
        ):
            time.sleep(0.005)
        self.assertFalse(release_part1.is_set())
        # The contiguous prefix is written and counted while the next
        # segment's read is still blocked.
        self.assertEqual(stream.data, CONTENT[0:4])
        self.assertEqual(
            [c['bytes_transferred'] for c in subscriber.on_progress_calls],
            [4],
        )
        # The out-of-order later segment must not bypass ordering.
        self.assertEqual(stream.length, 4)

        release_part1.set()
        exc = run_to_settle(manager, future)
        self.assertIsNone(exc)

        self.assertEqual(stream.data, CONTENT)
        self.assertEqual(b''.join(stream.write_parts), CONTENT)
        self.assertEqual(
            [c['bytes_transferred'] for c in subscriber.on_progress_calls],
            [4, 4, 4, 4],
        )
        self.assertEqual(subscriber.calculate_bytes_seen(), stream.length)
        self.assertEqual(
            {call['Range'] for call in client.get_calls},
            {'bytes=0-3', 'bytes=4-7', 'bytes=8-11', 'bytes=12-'},
        )
        self.assertTrue(
            all(call.get('IfMatch') == ETAG for call in client.get_calls)
        )

    def test_retries_exhausted_leaves_matching_contiguous_prefix(self):
        stream = AppendOnlyStream()
        subscriber = RecordingSubscriber()
        attempts = []

        def get_handler(**kwargs):
            attempts.append(kwargs)
            return {
                'Body': StreamWithError(
                    copy.deepcopy(BytesIO(CONTENT)), SOCKET_ERROR, 1
                )
            }

        client = FakeS3Client(
            head_response={'ContentLength': len(CONTENT), 'ETag': ETAG},
            get_handler=get_handler,
        )
        manager = make_manager(
            client,
            io_chunksize=4,
            num_download_attempts=3,
            max_request_concurrency=1,
        )
        future = manager.download(
            BUCKET, KEY, stream, subscribers=[subscriber]
        )
        exc = run_to_settle(manager, future)

        self.assertIsInstance(exc, RetriesExceededError)
        self.assertEqual(len(attempts), 3)
        self.assertTrue(all(call['IfMatch'] == ETAG for call in attempts))
        # Whatever was successfully written is a contiguous object prefix and
        # the progress total equals the stream length.
        self.assertTrue(CONTENT.startswith(stream.data))
        amounts = [
            call['bytes_transferred'] for call in subscriber.on_progress_calls
        ]
        self.assertTrue(all(amount > 0 for amount in amounts))
        self.assertEqual(subscriber.calculate_bytes_seen(), stream.length)

        counts = stream.snapshot()[:2]
        calls = list(subscriber.on_progress_calls)
        time.sleep(0.2)
        self.assertEqual(stream.snapshot()[:2], counts)
        self.assertEqual(list(subscriber.on_progress_calls), calls)

    def test_cancellation_leaves_matching_contiguous_prefix(self):
        stream = AppendOnlyStream()
        subscriber = CancelAfterProgress(after_calls=1)

        def get_handler(**kwargs):
            return {'Body': BytesIO(CONTENT)}

        client = FakeS3Client(
            head_response={'ContentLength': len(CONTENT), 'ETag': ETAG},
            get_handler=get_handler,
        )
        manager = make_manager(
            client, io_chunksize=2, max_request_concurrency=1
        )
        future = manager.download(
            BUCKET, KEY, stream, subscribers=[subscriber]
        )
        exc = run_to_settle(manager, future)

        # s3transfer.exceptions.CancelledError is the same class as
        # concurrent.futures.CancelledError used by TransferFuture.
        self.assertIsInstance(exc, CancelledError)
        self.assertIs(CancelledError, concurrent.futures.CancelledError)
        # The stream holds only a contiguous object prefix and the reported
        # progress totals exactly the bytes actually written.
        self.assertTrue(CONTENT.startswith(stream.data))
        self.assertGreater(stream.length, 0)
        amounts = [
            call['bytes_transferred'] for call in subscriber.on_progress_calls
        ]
        self.assertTrue(all(amount > 0 for amount in amounts))
        self.assertEqual(subscriber.calculate_bytes_seen(), stream.length)

        counts = stream.snapshot()[:2]
        calls = list(subscriber.on_progress_calls)
        time.sleep(0.2)
        self.assertEqual(stream.snapshot()[:2], counts)
        self.assertEqual(list(subscriber.on_progress_calls), calls)


class TestNonSeekableStreamDownloadWithStubber(StubbedClientTest):
    """End-to-end coverage using botocore's Stubber and the test helpers."""

    def setUp(self):
        super().setUp()
        self.stream = AppendOnlyStream()
        self.subscriber = RecordingSubscriber()
        self.config = TransferConfig(
            max_request_concurrency=1,
            io_chunksize=3,
            num_download_attempts=3,
        )
        self.manager = TransferManager(self.client, self.config)

    def tearDown(self):
        self.manager.shutdown()
        super().tearDown()

    def test_single_get_retry_with_stubber(self):
        content = b'my content'
        self.stubber.add_response(
            'head_object',
            {'ContentLength': len(content), 'ETag': ETAG},
            expected_params={'Bucket': BUCKET, 'Key': KEY},
        )
        get_expected = {
            'Bucket': BUCKET,
            'Key': KEY,
            'IfMatch': ETAG,
        }
        self.stubber.add_response(
            'get_object',
            {
                'Body': StreamWithError(
                    copy.deepcopy(BytesIO(content)), SOCKET_ERROR, 1
                )
            },
            expected_params=get_expected,
        )
        self.stubber.add_response(
            'get_object',
            {'Body': BytesIO(content)},
            expected_params=get_expected,
        )

        future = self.manager.download(
            BUCKET, KEY, self.stream, subscribers=[self.subscriber]
        )
        future.result()

        self.stubber.assert_no_pending_responses()
        self.assertEqual(self.stream.data, content)
        self.assertEqual(self.subscriber.calculate_bytes_seen(), len(content))
        amounts = [
            call['bytes_transferred']
            for call in self.subscriber.on_progress_calls
        ]
        self.assertTrue(all(amount > 0 for amount in amounts))
        # The first attempt wrote the first 3 bytes; the retry's re-delivery
        # of that prefix was deduplicated and only the remaining 7 bytes
        # were appended.
        self.assertEqual(b''.join(self.stream.write_parts), content)


if __name__ == '__main__':
    unittest.main()
