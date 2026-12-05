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
import hashlib
import os
import tempfile
import threading
from io import BytesIO

from botocore.awsrequest import AWSRequest
from botocore.exceptions import ClientError
from botocore.stub import ANY

from s3transfer.approval import APPROVED_BODY_IN_MEMORY_LIMIT
from s3transfer.exceptions import CancelledError, UploadRejectedError
from s3transfer.manager import TransferConfig, TransferManager
from s3transfer.utils import ChunksizeAdjuster
from tests import (
    NonSeekableReader,
    StubbedClientTest,
    mock,
    skip_if_using_serial_implementation,
)


class RecordingApprover:
    """Records every consultation of the approve callback."""

    def __init__(self, decision=True, raise_exc=None, block=None):
        self.calls = []
        self._decision = decision
        self._raise_exc = raise_exc
        self._block = block

    def __call__(self, bucket, key, size, sha256):
        self.calls.append(
            {'bucket': bucket, 'key': key, 'size': size, 'sha256': sha256}
        )
        if self._block is not None:
            self._block.entered.set()
            self._block.release.wait(10)
        if self._raise_exc is not None:
            raise self._raise_exc
        return self._decision


class BlockingApproval:
    """An approve callback that blocks until explicitly released."""

    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.calls = []

    def __call__(self, bucket, key, size, sha256):
        self.calls.append((bucket, key, size, sha256))
        self.entered.set()
        assert self.release.wait(10), 'approval was not released in time'
        return True


class ShortReadStream:
    """A non-seekable stream whose read() returns fewer bytes than asked."""

    def __init__(self, data, read_size=4):
        self._data = data
        self._read_size = read_size

    def readable(self):
        return True

    def seekable(self):
        return False

    def read(self, n=-1):
        # Only ever accept positive-length reads.
        assert n is not None and n > 0
        amount = min(n, self._read_size, len(self._data))
        chunk, self._data = self._data[:amount], self._data[amount:]
        return chunk


class BaseApprovalTest(StubbedClientTest):
    def setUp(self):
        super().setUp()
        # Use tiny multipart settings but disable the enforced minimum
        # chunk size so multipart behavior is testable cheaply.
        self.adjuster_patch = mock.patch(
            's3transfer.upload.ChunksizeAdjuster',
            lambda: ChunksizeAdjuster(min_size=1),
        )
        self.adjuster_patch.start()
        self.config = TransferConfig(max_request_concurrency=1)
        self._manager = TransferManager(self.client, self.config)

        self.tempdir = tempfile.mkdtemp()
        self.filename = os.path.join(self.tempdir, 'myfile')
        self.content = b'my content'
        with open(self.filename, 'wb') as f:
            f.write(self.content)

        self.bucket = 'mybucket'
        self.key = 'mykey'

        self.sent_bodies = []
        self.client.meta.events.register(
            'before-parameter-build.s3.*', self._collect_body
        )
        self.operations = []
        self.client.meta.events.register(
            'before-parameter-build.s3.*', self._record_operation
        )

    def tearDown(self):
        super().tearDown()
        self.adjuster_patch.stop()
        import shutil

        shutil.rmtree(self.tempdir)

    def _collect_body(self, params, model, **kwargs):
        if 'Body' in params:
            request = AWSRequest(
                method='PUT',
                url='https://s3.amazonaws.com',
                data=params['Body'],
            )
            self.client.meta.events.emit(
                f'request-created.s3.{model.name}',
                request=request,
                operation_name=model.name,
            )
            body = params['Body']
            collected = b''
            while True:
                chunk = body.read(8 * 1024)
                if not chunk:
                    break
                collected += chunk
            self.sent_bodies.append(collected)

    def _record_operation(self, params, model, **kwargs):
        self.operations.append((model.name, params.get('Key')))

    @property
    def operation_names(self):
        return [name for name, _ in self.operations]

    @property
    def manager(self):
        return self._manager

    def expected_sha256(self, body=None):
        return hashlib.sha256(
            self.content if body is None else body
        ).hexdigest()


class TestApprovalValidation(BaseApprovalTest):
    def test_approve_must_be_keyword_only(self):
        with self.assertRaises(TypeError):
            self.manager.upload(
                self.filename, self.bucket, self.key, None, [], lambda *a: True
            )

    def test_none_approve_uploads_normally(self):
        self.stubber.add_response('put_object', {})
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=None
        )
        future.result()
        self.assertEqual(self.sent_bodies, [self.content])

    def test_omitted_approve_uploads_normally(self):
        self.stubber.add_response('put_object', {})
        future = self.manager.upload(self.filename, self.bucket, self.key)
        future.result()
        self.assertEqual(self.sent_bodies, [self.content])

    def test_non_callable_approve_raises_type_error_immediately(self):
        with self.assertRaises(TypeError):
            self.manager.upload(
                self.filename, self.bucket, self.key, approve='not-callable'
            )
        # No S3 request should have been made.
        self.assertEqual(self.operations, [])


class TestApprovedPutObject(BaseApprovalTest):
    def test_approval_arguments_for_filename(self):
        self.stubber.add_response('put_object', {})
        approver = RecordingApprover()
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=approver
        )
        future.result()
        self.assertEqual(
            approver.calls,
            [
                {
                    'bucket': self.bucket,
                    'key': self.key,
                    'size': len(self.content),
                    'sha256': self.expected_sha256(),
                }
            ],
        )
        self.assertEqual(self.sent_bodies, [self.content])

    def test_approval_arguments_for_seekable_stream(self):
        self.stubber.add_response('put_object', {})
        approver = RecordingApprover()
        future = self.manager.upload(
            BytesIO(self.content), self.bucket, self.key, approve=approver
        )
        future.result()
        self.assertEqual(approver.calls[0]['size'], len(self.content))
        self.assertEqual(approver.calls[0]['sha256'], self.expected_sha256())

    def test_approval_respects_current_stream_position(self):
        self.stubber.add_response('put_object', {})
        approver = RecordingApprover()
        stream = BytesIO(self.content)
        offset = 3
        stream.seek(offset)
        future = self.manager.upload(
            stream, self.bucket, self.key, approve=approver
        )
        future.result()
        expected = self.content[offset:]
        self.assertEqual(approver.calls[0]['size'], len(expected))
        self.assertEqual(
            approver.calls[0]['sha256'], hashlib.sha256(expected).hexdigest()
        )
        self.assertEqual(self.sent_bodies, [expected])

    def test_approval_for_nonseekable_stream(self):
        self.stubber.add_response('put_object', {})
        approver = RecordingApprover()
        future = self.manager.upload(
            NonSeekableReader(self.content),
            self.bucket,
            self.key,
            approve=approver,
        )
        future.result()
        self.assertEqual(approver.calls[0]['size'], len(self.content))
        self.assertEqual(self.sent_bodies, [self.content])

    def test_nonseekable_stream_with_short_reads(self):
        self.stubber.add_response('put_object', {})
        approver = RecordingApprover()
        stream = ShortReadStream(self.content)
        future = self.manager.upload(
            stream, self.bucket, self.key, approve=approver
        )
        future.result()
        self.assertEqual(approver.calls[0]['size'], len(self.content))
        self.assertEqual(approver.calls[0]['sha256'], self.expected_sha256())
        self.assertEqual(self.sent_bodies, [self.content])

    def test_approve_called_exactly_once(self):
        self.stubber.add_response('put_object', {})
        approver = RecordingApprover()
        self.manager.upload(
            self.filename, self.bucket, self.key, approve=approver
        ).result()
        self.assertEqual(len(approver.calls), 1)

    def test_approved_body_used_even_if_source_mutated(self):
        self.stubber.add_response('put_object', {})

        def approver(bucket, key, size, sha256):
            # Rewrite the source file while approval is being consulted.
            with open(self.filename, 'wb') as f:
                f.write(b'completely different and longer replacement body')
            return True

        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=approver
        )
        future.result()
        self.assertEqual(self.sent_bodies, [self.content])

    def test_only_put_object_is_sent_on_approval(self):
        self.stubber.add_response('put_object', {})
        self.manager.upload(
            self.filename, self.bucket, self.key, approve=lambda *a: True
        ).result()
        self.assertEqual(self.operation_names, ['PutObject'])


class TestRejectedPutObject(BaseApprovalTest):
    def _assert_rejected(self, approver):
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=approver
        )
        with self.assertRaises(UploadRejectedError):
            future.result()
        # Nothing may be sent for a PutObject when rejected.
        self.assertEqual(self.operations, [])
        self.assertEqual(self.sent_bodies, [])

    def test_false_decision_rejects(self):
        self._assert_rejected(RecordingApprover(decision=False))

    def test_truthy_non_true_value_rejects(self):
        # Only an exact True is an approval.
        self._assert_rejected(RecordingApprover(decision='yes'))
        self._assert_rejected(RecordingApprover(decision=1))

    def test_exception_in_check_rejects_and_chains_cause(self):
        class MyError(Exception):
            pass

        future = self.manager.upload(
            self.filename,
            self.bucket,
            self.key,
            approve=RecordingApprover(raise_exc=MyError('boom')),
        )
        with self.assertRaises(UploadRejectedError) as ctx:
            future.result()
        self.assertIsInstance(ctx.exception.__cause__, MyError)
        self.assertEqual(self.operations, [])

    def test_rejected_transfer_is_done(self):
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=lambda *a: False
        )
        with self.assertRaises(UploadRejectedError):
            future.result()
        self.assertTrue(future.done())


class TestApprovedMultipart(BaseApprovalTest):
    def setUp(self):
        super().setUp()
        self.chunksize = 4
        self.config = TransferConfig(
            max_request_concurrency=1,
            multipart_threshold=1,
            multipart_chunksize=self.chunksize,
        )
        self._manager = TransferManager(self.client, self.config)
        self.upload_id = 'upload-id'

    def _expected_parts(self):
        parts = []
        for i in range(0, len(self.content), self.chunksize):
            parts.append(self.content[i : i + self.chunksize])
        return parts

    def _add_multipart_stubs(self):
        self.stubber.add_response(
            'create_multipart_upload', {'UploadId': self.upload_id}
        )
        for _ in self._expected_parts():
            self.stubber.add_response('upload_part', {'ETag': 'etag'})
        self.stubber.add_response('complete_multipart_upload', {})

    def test_approval_runs_after_parts_and_allows_complete(self):
        self._add_multipart_stubs()
        approver = RecordingApprover()
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=approver
        )
        future.result()
        self.assertEqual(len(approver.calls), 1)
        self.assertEqual(approver.calls[0]['sha256'], self.expected_sha256())
        self.assertEqual(self.sent_bodies, self._expected_parts())
        self.assertEqual(
            self.operation_names,
            ['CreateMultipartUpload']
            + ['UploadPart'] * len(self._expected_parts())
            + ['CompleteMultipartUpload'],
        )

    def test_parts_are_concatenated_in_order_for_hash(self):
        self._add_multipart_stubs()
        approver = RecordingApprover()
        self.manager.upload(
            self.filename, self.bucket, self.key, approve=approver
        ).result()
        joined = b''.join(self.sent_bodies)
        self.assertEqual(joined, self.content)
        self.assertEqual(
            approver.calls[0]['sha256'], hashlib.sha256(joined).hexdigest()
        )
        self.assertEqual(approver.calls[0]['size'], len(self.content))

    def test_rejected_multipart_aborts_and_never_completes(self):
        self.stubber.add_response(
            'create_multipart_upload', {'UploadId': self.upload_id}
        )
        for _ in self._expected_parts():
            self.stubber.add_response('upload_part', {'ETag': 'etag'})
        self.stubber.add_response(
            'abort_multipart_upload',
            {},
            expected_params={
                'Bucket': self.bucket,
                'Key': self.key,
                'UploadId': self.upload_id,
            },
        )
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=lambda *a: False
        )
        with self.assertRaises(UploadRejectedError):
            future.result()
        self.stubber.assert_no_pending_responses()
        self.assertNotIn('CompleteMultipartUpload', self.operation_names)
        self.assertIn('AbortMultipartUpload', self.operation_names)
        # The parts that were sent before the decision remain unchanged.
        self.assertEqual(self.sent_bodies, self._expected_parts())

    def test_abort_error_is_propagated_verbatim(self):
        self.stubber.add_response(
            'create_multipart_upload', {'UploadId': self.upload_id}
        )
        for _ in self._expected_parts():
            self.stubber.add_response('upload_part', {'ETag': 'etag'})
        self.stubber.add_client_error('abort_multipart_upload')
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=lambda *a: False
        )
        with self.assertRaises(ClientError):
            future.result()
        self.assertNotIn('CompleteMultipartUpload', self.operation_names)

    def test_only_one_abort_is_ever_made(self):
        # Rejection triggers an explicit abort; ensure the failure cleanup
        # does not issue a second one.
        self.stubber.add_response(
            'create_multipart_upload', {'UploadId': self.upload_id}
        )
        for _ in self._expected_parts():
            self.stubber.add_response('upload_part', {'ETag': 'etag'})
        self.stubber.add_response('abort_multipart_upload', {})
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=lambda *a: False
        )
        with self.assertRaises(UploadRejectedError):
            future.result()
        self.assertEqual(self.operation_names.count('AbortMultipartUpload'), 1)

    def test_create_failure_does_not_abort_without_upload_id(self):
        self.stubber.add_client_error('create_multipart_upload')
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=lambda *a: True
        )
        with self.assertRaises(ClientError):
            future.result()
        self.assertNotIn('AbortMultipartUpload', self.operation_names)
        self.assertNotIn('CompleteMultipartUpload', self.operation_names)

    def test_part_failure_after_approval_still_aborts(self):
        self.stubber.add_response(
            'create_multipart_upload', {'UploadId': self.upload_id}
        )
        self.stubber.add_response('upload_part', {'ETag': 'etag'})
        self.stubber.add_client_error('upload_part')
        self.stubber.add_response('abort_multipart_upload', {})
        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=lambda *a: True
        )
        with self.assertRaises(ClientError):
            future.result()
        self.assertIn('AbortMultipartUpload', self.operation_names)
        self.assertNotIn('CompleteMultipartUpload', self.operation_names)

    def test_exception_in_check_aborts_and_chains_cause(self):
        class ApprovalBoom(Exception):
            pass

        self.stubber.add_response(
            'create_multipart_upload', {'UploadId': self.upload_id}
        )
        for _ in self._expected_parts():
            self.stubber.add_response('upload_part', {'ETag': 'etag'})
        self.stubber.add_response('abort_multipart_upload', {})

        def check(bucket, key, size, sha256):
            raise ApprovalBoom('refused')

        future = self.manager.upload(
            self.filename, self.bucket, self.key, approve=check
        )
        with self.assertRaises(UploadRejectedError) as ctx:
            future.result()
        self.assertIsInstance(ctx.exception.__cause__, ApprovalBoom)
        self.stubber.assert_no_pending_responses()
        self.assertIn('AbortMultipartUpload', self.operation_names)
        self.assertNotIn('CompleteMultipartUpload', self.operation_names)


class TestApprovalCancellation(BaseApprovalTest):
    @skip_if_using_serial_implementation(
        'Blocking callbacks require real threads to be interruptible.'
    )
    def test_cancel_returns_while_check_blocks_and_raises_cancelled(self):
        block = BlockingApproval()
        self.stubber.add_response('put_object', {})
        future = self.manager.upload(
            BytesIO(self.content), self.bucket, self.key, approve=block
        )
        self.assertTrue(block.entered.wait(5))
        future.cancel()
        with self.assertRaises(CancelledError):
            future.result()
        # A late approval must not publish the object.
        block.release.set()
        # Give the worker a moment to record its decision.
        block.release.wait(10)
        self.assertNotIn('PutObject', self.operation_names)
        self.assertEqual(self.sent_bodies, [])

    @skip_if_using_serial_implementation(
        'Blocking callbacks require real threads to be interruptible.'
    )
    def test_late_approval_after_cancel_does_not_publish(self):
        block = BlockingApproval()
        self.stubber.add_response('put_object', {})
        future = self.manager.upload(
            BytesIO(self.content), self.bucket, self.key, approve=block
        )
        self.assertTrue(block.entered.wait(5))
        future.cancel()
        with self.assertRaises(CancelledError):
            future.result()
        block.release.set()
        # Shut the manager down (joining workers) and confirm no request.
        self.manager.shutdown()
        self.assertNotIn('PutObject', self.operation_names)

    @skip_if_using_serial_implementation(
        'Blocking callbacks require real threads to be interruptible.'
    )
    def test_cancel_during_multipart_approval_aborts(self):
        config = TransferConfig(
            max_request_concurrency=1,
            multipart_threshold=1,
            multipart_chunksize=4,
        )
        manager = TransferManager(self.client, config)
        block = BlockingApproval()
        self.stubber.add_response(
            'create_multipart_upload', {'UploadId': 'uid'}
        )
        for _ in range(3):
            self.stubber.add_response('upload_part', {'ETag': 'e'})
        self.stubber.add_response('abort_multipart_upload', {})
        future = manager.upload(
            BytesIO(b'1234567890'), self.bucket, self.key, approve=block
        )
        self.assertTrue(block.entered.wait(5))
        future.cancel()
        with self.assertRaises(CancelledError):
            future.result()
        block.release.set()
        manager.shutdown()
        self.assertIn('AbortMultipartUpload', self.operation_names)
        self.assertNotIn('CompleteMultipartUpload', self.operation_names)


class TestApprovalConcurrency(BaseApprovalTest):
    @skip_if_using_serial_implementation(
        'A blocking callback cannot overlap other work in the serial model.'
    )
    def test_other_upload_completes_while_check_blocks(self):
        block = BlockingApproval()
        # The non-approval upload's PutObject runs while the gated upload is
        # blocked in its callback, so its stub must be queued first.  The
        # key-specific expected_params also guard against cross-talk.
        self.stubber.add_response(
            'put_object',
            {},
            expected_params={
                'Bucket': self.bucket,
                'Key': 'other-key',
                'Body': ANY,
                'ChecksumAlgorithm': ANY,
            },
        )
        self.stubber.add_response(
            'put_object',
            {},
            expected_params={
                'Bucket': self.bucket,
                'Key': 'blocked-key',
                'Body': ANY,
                'ChecksumAlgorithm': ANY,
            },
        )

        blocked_future = self.manager.upload(
            BytesIO(b'blocked-bytes'),
            self.bucket,
            'blocked-key',
            approve=block,
        )
        self.assertTrue(block.entered.wait(5))

        other_future = self.manager.upload(
            BytesIO(b'other-bytes'), self.bucket, 'other-key'
        )
        # The unrelated upload finishes even though the approval is blocked.
        other_future.result()
        self.assertEqual(self.operations, [('PutObject', 'other-key')])

        block.release.set()
        blocked_future.result()
        self.manager.shutdown()
        self.assertIn(('PutObject', 'blocked-key'), self.operations)


class TestApprovalMemoryBound(BaseApprovalTest):
    def test_body_at_or_under_limit_can_stay_in_memory(self):
        self.stubber.add_response('put_object', {})
        data = b'z' * APPROVED_BODY_IN_MEMORY_LIMIT
        approver = RecordingApprover()
        manager = TransferManager(
            self.client,
            TransferConfig(
                multipart_threshold=APPROVED_BODY_IN_MEMORY_LIMIT * 2
            ),
        )
        manager.upload(
            BytesIO(data), self.bucket, self.key, approve=approver
        ).result()
        self.assertEqual(approver.calls[0]['size'], len(data))
        self.assertEqual(self.sent_bodies, [data])

    def test_body_over_limit_spills_but_uploads_identical_bytes(self):
        self.stubber.add_response('put_object', {})
        data = b'q' * (APPROVED_BODY_IN_MEMORY_LIMIT + 4096)
        approver = RecordingApprover()
        manager = TransferManager(
            self.client,
            TransferConfig(
                multipart_threshold=APPROVED_BODY_IN_MEMORY_LIMIT * 4
            ),
        )
        manager.upload(
            BytesIO(data), self.bucket, self.key, approve=approver
        ).result()
        self.assertEqual(approver.calls[0]['size'], len(data))
        self.assertEqual(
            approver.calls[0]['sha256'], hashlib.sha256(data).hexdigest()
        )
        self.assertEqual(self.sent_bodies, [data])
