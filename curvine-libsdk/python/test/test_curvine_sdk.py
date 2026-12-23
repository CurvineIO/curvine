"""Unit tests for Curvine Python SDK.

This module provides comprehensive unit tests for the Curvine SDK classes
using mocking to avoid requiring a live Curvine cluster.
"""
import ctypes
import os
import sys
import tempfile
import unittest
from unittest.mock import Mock, MagicMock, patch, call
from typing import Optional, Dict, Any, List

# Add parent directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# Import SDK classes
from curvinefs.curvineClient import CurvineClient
from curvinefs.curvineFileSystem import CurvineFileSystem
from curvinefs.curvineReader import CurvineReader
from curvinefs.curvineWriter import CurvineWriter


class _FakeNativeReader:
    """Stub for the native reader: sequential chunked reads with seek support."""

    def __init__(self, data: bytes, chunk_size: int) -> None:
        self.data = data
        self.chunk_size = chunk_size
        self.pos = 0
        self.backing = None

    def seek(self, handle: Any, pos: int) -> None:
        self.pos = pos

    def read(self, handle: Any, addr_len: Any) -> None:
        chunk = self.data[self.pos:self.pos + self.chunk_size]
        if chunk:
            # Keep the backing alive while the caller copies out of it.
            self.backing = (ctypes.c_char * len(chunk)).from_buffer_copy(chunk)
            addr_len[0] = ctypes.addressof(self.backing)
            addr_len[1] = len(chunk)
        else:
            addr_len[0] = 0
            addr_len[1] = 0
        self.pos += len(chunk)


class _VariableChunkNativeReader(_FakeNativeReader):
    """Stub whose chunk sizes vary, like the shorter last chunk of a file."""

    def __init__(self, data: bytes, chunk_sizes: List[int]) -> None:
        super().__init__(data, chunk_sizes[0] if chunk_sizes else len(data))
        self.chunk_sizes = list(chunk_sizes)

    def read(self, handle: Any, addr_len: Any) -> None:
        if self.chunk_sizes:
            self.chunk_size = self.chunk_sizes.pop(0)
        super().read(handle, addr_len)


class TestCurvineClient(unittest.TestCase):
    """Unit tests for CurvineClient class."""

    def setUp(self) -> None:
        """Set up test fixtures."""
        self.config_path = "/test/config.toml"
        self.write_chunk_num = 4
        self.write_chunk_size = 1024

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_init_success(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test successful initialization."""
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = "mock_ptr"
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        self.assertEqual(client.file_system_ptr, "mock_ptr")
        self.assertEqual(client.write_chunk_num, self.write_chunk_num)
        self.assertEqual(client.write_chunk_size, self.write_chunk_size)
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.assert_called_once_with(self.config_path)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_init_failure(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test initialization failure."""
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.side_effect = Exception("Connection failed")
        with self.assertRaises(IOError) as context:
            CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        self.assertIn("Native create file system failed", str(context.exception))

    @patch("curvinefs.curvineClient.curvine_libsdk")
    @patch("curvinefs.curvineClient.GetFileStatusResponse")
    def test_get_file_status_success(self, mock_response_class: MagicMock, mock_curvine_libsdk: MagicMock) -> None:
        """Test successful get_file_status."""
        # Setup mocks
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        mock_curvine_libsdk.python_io_curvine_curvine_native_get_file_status.return_value = b"mock_data"

        # Setup response mock
        mock_response = MagicMock()
        mock_response.status = MagicMock()
        mock_response.status.id = 123
        mock_response.status.path = "/test/file.txt"
        mock_response.status.name = "file.txt"
        mock_response.status.is_dir = False
        mock_response.status.mtime = 1234567890
        mock_response.status.atime = 1234567891
        mock_response.status.children_num = 0
        mock_response.status.is_complete = True
        mock_response.status.len = 1024
        mock_response.status.replicas = 3
        mock_response.status.block_size = 4096
        mock_response.status.file_type = 1
        mock_response_class.return_value = mock_response

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        result = client.get_file_status("/test/file.txt")

        self.assertIsNotNone(result)
        self.assertEqual(result["id"], 123)
        self.assertEqual(result["path"], "/test/file.txt")
        self.assertEqual(result["name"], "file.txt")
        self.assertEqual(result["is_dir"], False)
        self.assertEqual(result["len"], 1024)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_get_file_status_not_found(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test get_file_status when file is not found."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        mock_curvine_libsdk.python_io_curvine_curvine_native_get_file_status.side_effect = FileNotFoundError("File not found")

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        result = client.get_file_status("/nonexistent/file.txt")

        self.assertIsNone(result)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_file_status_errors_propagate(self, mock_curvine_libsdk: MagicMock) -> None:
        """Native failures propagate through the client and filesystem helpers."""
        fs = CurvineFileSystem(self.config_path, 1024, 4, skip_instance_cache=True)
        for error_type in (TimeoutError, ConnectionError, IOError):
            for method in (fs.client.get_file_status, fs.info, fs.isfile, fs.isdir, fs.exists):
                with self.subTest(error=error_type.__name__, method=method.__name__):
                    error = error_type("Native status failure")
                    mock_curvine_libsdk.python_io_curvine_curvine_native_get_file_status.side_effect = error
                    with self.assertRaises(error_type) as context:
                        method("/test/file.txt")
                    self.assertIs(context.exception, error)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_mkdir_success(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test successful mkdir."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        mock_curvine_libsdk.python_io_curvine_curvine_native_mkdir.return_value = True

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.mkdir("/test/dir", create_parents=True)

        mock_curvine_libsdk.python_io_curvine_curvine_native_mkdir.assert_called_once_with(mock_fs_ptr, "/test/dir", True)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_mkdir_invalid_bool(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test mkdir with invalid boolean parameter."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        with self.assertRaises(TypeError) as context:
            client.mkdir("/test/dir", create_parents="yes")
        self.assertIn("create_parents must be a boolean", str(context.exception))

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_mkdir_failure(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test mkdir when native call returns False."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        mock_curvine_libsdk.python_io_curvine_curvine_native_mkdir.return_value = False

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        with self.assertRaises(IOError) as context:
            client.mkdir("/test/dir", create_parents=True)
        self.assertEqual("mkdir failed", str(context.exception))

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_rm_success(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test successful rm."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.rm("/test/file.txt", recursive=False)

        mock_curvine_libsdk.python_io_curvine_curvine_native_delete.assert_called_once_with(
            mock_fs_ptr, "/test/file.txt", False, False
        )

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_rename_success(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test successful rename."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.rename("/test/old.txt", "/test/new.txt")

        mock_curvine_libsdk.python_io_curvine_curvine_native_rename.assert_called_once_with(mock_fs_ptr, "/test/old.txt", "/test/new.txt")

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_mv_success(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test successful mv."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.mv("/test/file.txt", "/test/moved.txt")

        mock_curvine_libsdk.python_io_curvine_curvine_native_rename.assert_called_once_with(mock_fs_ptr, "/test/file.txt", "/test/moved.txt")

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_mv_failure(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test mv when rename fails."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        mock_curvine_libsdk.python_io_curvine_curvine_native_rename.side_effect = OSError("Rename failed")

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        with self.assertRaises(OSError) as context:
            client.mv("/test/file.txt", "/test/moved.txt")
        self.assertIn("Move file failed", str(context.exception))

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_write_string(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test write_string."""
        mock_fs_ptr = "mock_ptr"
        mock_writer_handle = "mock_writer"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        mock_curvine_libsdk.python_io_curvine_curvine_native_create.return_value = mock_writer_handle
        mock_curvine_libsdk.python_io_curvine_curvine_native_close_writer.return_value = None

        with patch.object(CurvineWriter, 'write') as mock_write, \
             patch.object(CurvineWriter, 'close') as mock_close:
            client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
            client.write_string("/test/file.txt", "Hello, Curvine!")

            mock_write.assert_called_once_with(b"Hello, Curvine!")
            mock_close.assert_called_once()

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_touch_new_file(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test touch creating a new file."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.get_file_status = MagicMock(return_value=None)

        with patch.object(client, 'create') as mock_create:
            mock_writer = MagicMock()
            mock_create.return_value = mock_writer
            client.touch("/test/newfile.txt")

            mock_create.assert_called_once_with("/test/newfile.txt", True)
            mock_writer.close.assert_called_once()

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_touch_truncate(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test touch with truncate."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.get_file_status = MagicMock(return_value={"is_dir": False})
        client.rm = MagicMock()
        client.create = MagicMock()

        mock_writer = MagicMock()
        client.create.return_value = mock_writer
        client.touch("/test/existing.txt", truncate=True)

        client.rm.assert_called_once_with("/test/existing.txt")
        client.create.assert_called_once_with("/test/existing.txt", True)
        mock_writer.close.assert_called_once()

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_touch_no_truncate(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test touch without truncate (should raise NotImplementedError)."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.get_file_status = MagicMock(return_value={"is_dir": False})

        with self.assertRaises(NotImplementedError) as context:
            client.touch("/test/existing.txt", truncate=False)
        self.assertIn("Update timestamp operation is not implemented", str(context.exception))

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_write_to_new_file_bytes(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test write_to_new_file with bytes data."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        with patch.object(CurvineWriter, 'write') as mock_write, \
             patch.object(CurvineWriter, 'close') as mock_close:
            client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
            client.write_to_new_file("/test/file.txt", b"binary data")

            mock_write.assert_called_once_with(b"binary data")
            mock_close.assert_called_once()

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_write_to_new_file_string(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test write_to_new_file with string data."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        with patch.object(CurvineWriter, 'write') as mock_write, \
             patch.object(CurvineWriter, 'close') as mock_close:
            client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
            client.write_to_new_file("/test/file.txt", "string data")

            mock_write.assert_called_once_with(b"string data")
            mock_close.assert_called_once()

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_download_writes_remote_bytes(self, mock_curvine_libsdk: MagicMock) -> None:
        """download writes exact read_range bytes and returns byte count."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        payload = b"\x00\x01\x02\xff\xfe binary \x00 tail"
        client.read_range = MagicMock(return_value=payload)

        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, "download.bin")
            written = client.download("/remote/file.bin", local_path)

            self.assertEqual(written, len(payload))
            with open(local_path, "rb") as f:
                self.assertEqual(f.read(), payload)
            client.read_range.assert_called_once_with("/remote/file.bin", 0, -1)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_upload_forwards_local_bytes(self, mock_curvine_libsdk: MagicMock) -> None:
        """upload reads local bytes and forwards them to write_to_new_file."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        payload = b"\x00\xff\xfe\x01 binary \x00 upload"
        client.write_to_new_file = MagicMock()

        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, "upload.bin")
            with open(local_path, "wb") as f:
                f.write(payload)

            client.upload(local_path, "/remote/upload.bin")

            client.write_to_new_file.assert_called_once_with("/remote/upload.bin", payload)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_download_binary_payload_preserved(self, mock_curvine_libsdk: MagicMock) -> None:
        """download preserves arbitrary binary bytes including NUL and invalid UTF-8."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        payload = b"\x00\x80\x81\xff\xfe binary\x00\x01\x02"
        client.read_range = MagicMock(return_value=payload)

        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, "binary-download.bin")
            written = client.download("/remote/binary.bin", local_path)

            self.assertEqual(written, len(payload))
            with open(local_path, "rb") as f:
                self.assertEqual(f.read(), payload)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_upload_binary_payload_forwarded(self, mock_curvine_libsdk: MagicMock) -> None:
        """upload forwards binary payload without text decoding."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        payload = b"\x00\xff\x80\x81 binary\x00data"
        client.write_to_new_file = MagicMock()

        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, "binary-upload.bin")
            with open(local_path, "wb") as f:
                f.write(payload)

            client.upload(local_path, "/remote/binary-upload.bin")

            client.write_to_new_file.assert_called_once_with("/remote/binary-upload.bin", payload)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_download_local_open_error_skips_remote_read(self, mock_curvine_libsdk: MagicMock) -> None:
        """download local open errors propagate and do not call read_range."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.read_range = MagicMock()

        with tempfile.TemporaryDirectory() as tmpdir:
            # Opening a directory in write-binary mode raises IsADirectoryError.
            local_dir = os.path.join(tmpdir, "local-dir")
            os.mkdir(local_dir)
            with self.assertRaises(IsADirectoryError):
                client.download("/remote/file.bin", local_dir)
            client.read_range.assert_not_called()

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_upload_local_open_error_skips_remote_write(self, mock_curvine_libsdk: MagicMock) -> None:
        """upload local open errors propagate and do not call write_to_new_file."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.write_to_new_file = MagicMock()

        with tempfile.TemporaryDirectory() as tmpdir:
            missing_local_path = os.path.join(tmpdir, "missing.bin")
            with self.assertRaises(FileNotFoundError):
                client.upload(missing_local_path, "/remote/upload.bin")
            client.write_to_new_file.assert_not_called()

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_download_remote_read_error_propagates(self, mock_curvine_libsdk: MagicMock) -> None:
        """download propagates read_range errors without hiding them."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.read_range = MagicMock(side_effect=IOError("remote read failed"))

        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, "download.bin")
            with self.assertRaises(IOError) as context:
                client.download("/remote/file.bin", local_path)
            self.assertIn("remote read failed", str(context.exception))
            client.read_range.assert_called_once_with("/remote/file.bin", 0, -1)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_upload_remote_write_error_propagates(self, mock_curvine_libsdk: MagicMock) -> None:
        """upload propagates write_to_new_file errors without hiding them."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.write_to_new_file = MagicMock(side_effect=IOError("remote write failed"))

        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, "upload.bin")
            with open(local_path, "wb") as f:
                f.write(b"data")
            with self.assertRaises(IOError) as context:
                client.upload(local_path, "/remote/upload.bin")
            self.assertIn("remote write failed", str(context.exception))
            client.write_to_new_file.assert_called_once_with("/remote/upload.bin", b"data")

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_close(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test close."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr
        mock_curvine_libsdk.python_io_curvine_curvine_native_close_filesystem.return_value = None

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.close()

        mock_curvine_libsdk.python_io_curvine_curvine_native_close_filesystem.assert_called_once_with(mock_fs_ptr)
        self.assertIsNone(client.file_system_ptr)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_head(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test head method."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.read_range = MagicMock(return_value=b"first 10 bytes")

        result = client.head("/test/file.txt", 10)
        self.assertEqual(result, b"first 10 bytes")
        client.read_range.assert_called_once_with("/test/file.txt", 0, 10)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_head_invalid_size(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test head with invalid size."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)

        with self.assertRaises(ValueError) as context:
            client.head("/test/file.txt", -1)
        self.assertIn("size must be non-negative integer", str(context.exception))

        with self.assertRaises(ValueError) as context:
            client.head("/test/file.txt", None)
        self.assertIn("size must be non-negative integer", str(context.exception))

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_tail(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test tail method."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.get_file_status = MagicMock(return_value={"len": 100})
        client.read_range = MagicMock(return_value=b"last 10 bytes")

        result = client.tail("/test/file.txt", 10)
        self.assertEqual(result, b"last 10 bytes")
        client.read_range.assert_called_once_with("/test/file.txt", 90, 10)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_tail_empty_file(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test tail with empty file."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.get_file_status = MagicMock(return_value={"len": 0})

        result = client.tail("/test/file.txt", 10)
        self.assertEqual(result, b"")

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_tail_invalid_size(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test tail with invalid size."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)

        with self.assertRaises(ValueError) as context:
            client.tail("/test/file.txt", -1)
        self.assertIn("size must be non-negative", str(context.exception))

        with self.assertRaises(ValueError) as context:
            client.tail("/test/file.txt", None)
        self.assertIn("size must be non-negative", str(context.exception))

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_tail_missing_file(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test tail raises FileNotFoundError when the file does not exist."""
        mock_fs_ptr = "mock_ptr"
        mock_curvine_libsdk.python_io_curvine_curvine_native_new_filesystem.return_value = mock_fs_ptr

        client = CurvineClient(self.config_path, self.write_chunk_num, self.write_chunk_size)
        client.get_file_status = MagicMock(return_value=None)

        with self.assertRaises(FileNotFoundError) as context:
            client.tail("/test/missing.txt", 10)
        self.assertIn("File not found", str(context.exception))


class TestCurvineFileSystem(unittest.TestCase):
    """Unit tests for CurvineFileSystem class."""

    def setUp(self) -> None:
        """Set up test fixtures."""
        self.config_path = "/test/config.toml"
        self.write_chunk_size = 1024
        self.write_chunk_num = 4

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_init(self, mock_curvine_client: MagicMock) -> None:
        """Test initialization."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)

        mock_curvine_client.CurvineClient.assert_called_once_with(
            self.config_path, self.write_chunk_num, self.write_chunk_size
        )
        self.assertEqual(fs.client, mock_client_instance)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_format_path_normal(self, mock_curvine_client: MagicMock) -> None:
        """Test _format_path with normal path."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs._format_path("/test/path/to/file.txt")
        self.assertEqual(result, "/test/path/to/file.txt")

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_format_path_with_trailing_slash(self, mock_curvine_client: MagicMock) -> None:
        """Test _format_path with trailing slash."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs._format_path("/test/path/")
        self.assertEqual(result, "/test/path")

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_format_path_windows_style(self, mock_curvine_client: MagicMock) -> None:
        """Test _format_path with Windows-style path."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs._format_path("test\\path\\to\\file.txt")
        self.assertEqual(result, "test/path/to/file.txt")

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_format_path_none(self, mock_curvine_client: MagicMock) -> None:
        """Test _format_path with None."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        with self.assertRaises(ValueError) as context:
            fs._format_path(None)
        self.assertIn("Path must be non-empty string", str(context.exception))

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_exists_true(self, mock_curvine_client: MagicMock) -> None:
        """Test exists when file exists."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = {"is_dir": False}

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.exists("/test/file.txt")
        self.assertTrue(result)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_exists_false(self, mock_curvine_client: MagicMock) -> None:
        """Test exists when file doesn't exist."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = None

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.exists("/test/nonexistent.txt")
        self.assertFalse(result)

    @patch("curvinefs.curvineClient.curvine_libsdk")
    def test_exists_file_not_found(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test exists returns False for a native missing-file error."""
        mock_curvine_libsdk.python_io_curvine_curvine_native_get_file_status.side_effect = FileNotFoundError("File not found")
        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num, skip_instance_cache=True)
        self.assertFalse(fs.exists("/test/file.txt"))

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_isdir(self, mock_curvine_client: MagicMock) -> None:
        """Test isdir."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = {"is_dir": True}

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.isdir("/test/dir")
        self.assertTrue(result)
        mock_client_instance.get_file_status.assert_called_once_with("/test/dir")

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_isdir_missing_path(self, mock_curvine_client: MagicMock) -> None:
        """Test isdir returns False when the path does not exist."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = None

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.isdir("/test/missing")
        self.assertFalse(result)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_isfile(self, mock_curvine_client: MagicMock) -> None:
        """Test isfile."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = {"file_type": 1}

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.isfile("/test/file.txt")
        self.assertTrue(result)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_isfile_not_a_file(self, mock_curvine_client: MagicMock) -> None:
        """Test isfile when path is not a file."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = {"file_type": 0}

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.isfile("/test/dir")
        self.assertFalse(result)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_isfile_missing_path(self, mock_curvine_client: MagicMock) -> None:
        """Test isfile returns False when the path does not exist."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = None

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.isfile("/test/missing")
        self.assertFalse(result)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_cat_file(self, mock_curvine_client: MagicMock) -> None:
        """Test cat_file."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.read_range.return_value = b"file content"

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.cat_file("/test/file.txt", 10, 20)

        self.assertEqual(result, b"file content")
        mock_client_instance.read_range.assert_called_once_with("/test/file.txt", 10, 10)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_cat_file_to_end(self, mock_curvine_client: MagicMock) -> None:
        """Test cat_file reading to end."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.read_range.return_value = b"file content"

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.cat_file("/test/file.txt", 10, end=None)

        self.assertEqual(result, b"file content")
        mock_client_instance.read_range.assert_called_once_with("/test/file.txt", 10, -1)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_cat_single_file(self, mock_curvine_client: MagicMock) -> None:
        """Test cat on a single file path returns its bytes."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = {"file_type": 1}
        mock_client_instance.read_range.return_value = b"file content"

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.cat("/test/file.txt")

        self.assertEqual(result, b"file content")
        mock_client_instance.read_range.assert_called_once_with("/test/file.txt", 0, -1)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_cat_single_directory(self, mock_curvine_client: MagicMock) -> None:
        """Test cat on a directory path returns the listing."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = {"file_type": 0}
        mock_client_instance.ls.return_value = ["a.txt", "b.txt"]

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.cat("/test/dir")

        self.assertEqual(result, ["a.txt", "b.txt"])
        mock_client_instance.ls.assert_called_once_with("/test/dir", False)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_cat_list_returns_mapping(self, mock_curvine_client: MagicMock) -> None:
        """Test cat on a list of paths returns a dict keyed by formatted path."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = {"file_type": 1}
        mock_client_instance.read_range.side_effect = [b"aaa", b"bbb"]

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.cat(["/test//a.txt", "/test/b.txt/"])

        self.assertEqual(result, {"/test/a.txt": b"aaa", "/test/b.txt": b"bbb"})
        self.assertEqual(mock_client_instance.read_range.call_count, 2)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_cat_list_with_directory(self, mock_curvine_client: MagicMock) -> None:
        """Test cat on a list handles a directory entry via ls."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.side_effect = [{"file_type": 1}, {"file_type": 0}]
        mock_client_instance.read_range.return_value = b"file content"
        mock_client_instance.ls.return_value = ["c.txt"]

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.cat(["/test/a.txt", "/test/dir"])

        self.assertEqual(result, {"/test/a.txt": b"file content", "/test/dir": ["c.txt"]})

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_cat_invalid_type(self, mock_curvine_client: MagicMock) -> None:
        """Test cat raises ValueError for a non-string, non-list path."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        for bad_path in (123, {"path": "/test"}, ("/test",)):
            with self.assertRaises(ValueError) as context:
                fs.cat(bad_path)
            self.assertIn("string or list", str(context.exception))

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_copy(self, mock_curvine_client: MagicMock) -> None:
        """Test copy."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        fs.copy("/test/src.txt", "/test/dest.txt")

        mock_client_instance.copy.assert_called_once_with("/test/src.txt", "/test/dest.txt")

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_delete(self, mock_curvine_client: MagicMock) -> None:
        """Test delete."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        fs.delete("/test/file.txt", recursive=True)

        mock_client_instance.rm.assert_called_once_with("/test/file.txt", True, False)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_delete_async(self, mock_curvine_client: MagicMock) -> None:
        """Test delete with async_delete forwards the flag."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        fs.delete("/test/dir", recursive=True, async_delete=True)

        mock_client_instance.rm.assert_called_once_with("/test/dir", True, True)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_rm_async(self, mock_curvine_client: MagicMock) -> None:
        """Test rm forwards async_delete like delete does."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        fs.rm("/test/dir", recursive=True, async_delete=True)

        mock_client_instance.rm.assert_called_once_with("/test/dir", True, True)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_get_file_status(self, mock_curvine_client: MagicMock) -> None:
        """Test get_file_status."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_status = {"id": 123, "path": "/test/file.txt", "is_dir": False}
        mock_client_instance.get_file_status.return_value = mock_status

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.get_file_status("/test/file.txt")

        self.assertEqual(result, mock_status)
        mock_client_instance.get_file_status.assert_called_once_with("/test/file.txt")

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_info(self, mock_curvine_client: MagicMock) -> None:
        """Test info returns the file status for an existing path."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_status = {"id": 123, "path": "/test/file.txt", "is_dir": False}
        mock_client_instance.get_file_status.return_value = mock_status

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.info("/test/file.txt")

        self.assertEqual(result, mock_status)
        mock_client_instance.get_file_status.assert_called_once_with("/test/file.txt")

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_info_missing_path(self, mock_curvine_client: MagicMock) -> None:
        """Test info raises FileNotFoundError when the path does not exist."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_client_instance.get_file_status.return_value = None

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        with self.assertRaises(FileNotFoundError) as context:
            fs.info("/test/missing.txt")
        self.assertIn("/test/missing.txt", str(context.exception))

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_get_filesystem_info(self, mock_curvine_client: MagicMock) -> None:
        """Test get_filesystem_info."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_info = {"active_master": "node1", "capacity": 1000000}
        mock_client_instance.get_filesystem_info.return_value = mock_info

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        result = fs.get_filesystem_info()

        self.assertEqual(result, mock_info)
        mock_client_instance.get_filesystem_info.assert_called_once()

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_get_master_info_deprecated_alias(self, mock_curvine_client: MagicMock) -> None:
        """Deprecated get_master_info() forwards to get_filesystem_info() and warns."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        mock_info = {"active_master": "node1", "capacity": 1000000}
        mock_client_instance.get_filesystem_info.return_value = mock_info

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        with self.assertWarns(DeprecationWarning):
            result = fs.get_master_info()

        self.assertEqual(result, mock_info)
        mock_client_instance.get_filesystem_info.assert_called_once()

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_close(self, mock_curvine_client: MagicMock) -> None:
        """Test close."""
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance

        fs = CurvineFileSystem(self.config_path, self.write_chunk_size, self.write_chunk_num)
        fs.close()

        mock_client_instance.close.assert_called_once()


class TestCurvineReader(unittest.TestCase):
    """Unit tests for CurvineReader class."""

    def setUp(self) -> None:
        """Set up test fixtures."""
        self.mock_handle = "mock_reader_handle"
        self.file_size = 1024

    def test_init(self) -> None:
        """Test initialization."""
        reader = CurvineReader(self.mock_handle, self.file_size)
        self.assertEqual(reader.reader_handle, self.mock_handle)
        self.assertEqual(reader.file_size, self.file_size)
        self.assertIsNone(reader.read_buffer)
        self.assertEqual(reader.read_pos, 0)

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_negative_position(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test read with negative position."""
        reader = CurvineReader(self.mock_handle, self.file_size)
        reader.read_pos = -10

        with self.assertRaises(IOError) as context:
            reader.read(0, 10)
        self.assertIn("Position is negative", str(context.exception))

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_past_end(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test read past end of file."""
        reader = CurvineReader(self.mock_handle, self.file_size)
        reader.read_pos = 2000

        result = reader.read(0, 10)
        self.assertEqual(result, b"")

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_returns_bytes(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test read returns raw bytes, including non-UTF-8 content."""
        import ctypes

        payload = b"\x89\xff\xfe binary \x00 data"
        backing = (ctypes.c_char * len(payload)).from_buffer_copy(payload)
        buf_addr = ctypes.addressof(backing)

        def fake_native_read(reader_handle: Any, addr_len: Any) -> None:
            addr_len[0] = buf_addr
            addr_len[1] = len(payload)

        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = fake_native_read

        reader = CurvineReader(self.mock_handle, self.file_size)
        result = reader.read(0, len(payload))

        self.assertIsInstance(result, bytes)
        self.assertEqual(result, payload)

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_sequential_reads_advance(self, mock_curvine_libsdk: MagicMock) -> None:
        """Sequential read(0, n) calls advance through the file."""
        native = _FakeNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", chunk_size=10)
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read

        reader = CurvineReader(native, 36)
        self.assertEqual(reader.read(0, 10), b"0123456789")
        self.assertEqual(reader.read(0, 10), b"abcdefghij")
        self.assertEqual(reader.read(0, 10), b"klmnopqrst")

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_after_in_buffer_seek(self, mock_curvine_libsdk: MagicMock) -> None:
        """read(0, n) after an in-buffer seek returns bytes at the seek target."""
        native = _FakeNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", chunk_size=36)
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read

        reader = CurvineReader(native, 36)
        reader.read(0, 10)
        reader.seek(5)
        self.assertEqual(reader.read(0, 4), b"5678")

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_seek_inside_buffer_avoids_native_seek(self, mock_curvine_libsdk: MagicMock) -> None:
        """A backward seek inside the cached chunk must not hit the native stream."""
        native = _FakeNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", chunk_size=36)
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read

        reader = CurvineReader(native, 36)
        reader.read(0, 10)
        reader.seek(5)
        mock_curvine_libsdk.python_io_curvine_curvine_native_seek.assert_not_called()

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_after_cross_chunk_seek(self, mock_curvine_libsdk: MagicMock) -> None:
        """A seek outside the cached chunk repositions the native stream."""
        native = _FakeNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", chunk_size=10)
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read
        mock_curvine_libsdk.python_io_curvine_curvine_native_seek.side_effect = native.seek

        reader = CurvineReader(native, 36)
        reader.read(0, 10)
        reader.seek(20)
        self.assertEqual(reader.read(0, 4), b"klmn")

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_spans_chunks(self, mock_curvine_libsdk: MagicMock) -> None:
        """A read longer than one native chunk accumulates across chunks."""
        native = _FakeNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", chunk_size=10)
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read

        reader = CurvineReader(native, 36)
        self.assertEqual(reader.read(0, 25), b"0123456789abcdefghijklmno")

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_with_offset_starts_at_offset(self, mock_curvine_libsdk: MagicMock) -> None:
        """Reading from a fresh reader with offset > 0 starts at that position."""
        native = _FakeNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", chunk_size=36)
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read
        mock_curvine_libsdk.python_io_curvine_curvine_native_seek.side_effect = native.seek

        reader = CurvineReader(native, 36)
        self.assertEqual(reader.read(12, 5), b"cdefg")

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_past_eof_across_chunks(self, mock_curvine_libsdk: MagicMock) -> None:
        """A read that crosses a chunk boundary stops at EOF, not at chunk end."""
        native = _VariableChunkNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", [30, 6])
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read
        mock_curvine_libsdk.python_io_curvine_curvine_native_seek.side_effect = native.seek

        reader = CurvineReader(native, 36)
        self.assertEqual(reader.read(0, 30), b"0123456789abcdefghijklmnopqrst")
        # The refilled chunk is shorter than the previous one; a read must not
        # return bytes past the end of the file.
        self.assertEqual(reader.read(0, 100), b"uvwxyz")
        self.assertEqual(reader.read_pos, 36)

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_spans_shrinking_chunks(self, mock_curvine_libsdk: MagicMock) -> None:
        """A read spanning chunks of different sizes returns exactly the payload."""
        native = _VariableChunkNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", [10, 4, 100])
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read

        reader = CurvineReader(native, 36)
        self.assertEqual(reader.read(0, 36), b"0123456789abcdefghijklmnopqrstuvwxyz")

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_read_negative_position_keeps_position(self, mock_curvine_libsdk: MagicMock) -> None:
        """A rejected read does not move the current position."""
        native = _FakeNativeReader(b"0123456789abcdefghijklmnopqrstuvwxyz", chunk_size=36)
        mock_curvine_libsdk.python_io_curvine_curvine_native_read.side_effect = native.read
        mock_curvine_libsdk.python_io_curvine_curvine_native_seek.side_effect = native.seek

        reader = CurvineReader(native, 36)
        reader.seek(5)
        with self.assertRaises(IOError):
            reader.read(-10, 4)
        self.assertEqual(reader.read_pos, 5)
        self.assertEqual(reader.read(0, 2), b"56")

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_seek_negative(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test seek with negative position."""
        reader = CurvineReader(self.mock_handle, self.file_size)

        with self.assertRaises(ValueError) as context:
            reader.seek(-10)
        self.assertIn("Seek position cannot be negative", str(context.exception))

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_seek_past_end(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test seek past end of file."""
        reader = CurvineReader(self.mock_handle, self.file_size)

        with self.assertRaises(ValueError) as context:
            reader.seek(2000)
        self.assertIn("exceeds file length", str(context.exception))

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_close_none_handle(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test close with None handle."""
        reader = CurvineReader(self.mock_handle, self.file_size)
        reader.reader_handle = None

        reader.close()  # Should not raise
        self.assertIsNone(reader.reader_handle)

    @patch("curvinefs.curvineReader.curvine_libsdk")
    def test_close_success(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test successful close."""
        reader = CurvineReader(self.mock_handle, self.file_size)
        mock_curvine_libsdk.python_io_curvine_curvine_native_close_reader.return_value = None

        reader.close()

        mock_curvine_libsdk.python_io_curvine_curvine_native_close_reader.assert_called_once_with(self.mock_handle)
        self.assertIsNone(reader.reader_handle)


class TestCurvineWriter(unittest.TestCase):
    """Unit tests for CurvineWriter class."""

    def setUp(self) -> None:
        """Set up test fixtures."""
        self.mock_handle = "mock_writer_handle"
        self.write_chunk_num = 4
        self.write_chunk_size = 1024

    @patch("curvinefs.curvineWriter.ctypes")
    def test_init(self, mock_ctypes: MagicMock) -> None:
        """Test initialization."""
        mock_buffer = MagicMock()
        mock_ctypes.c_char.__mul__ = MagicMock(return_value=mock_buffer)
        mock_buffer.return_value = MagicMock()

        writer = CurvineWriter(self.mock_handle, self.write_chunk_num, self.write_chunk_size)
        self.assertEqual(writer.writer_handle, self.mock_handle)
        self.assertEqual(writer.write_chunk_num, self.write_chunk_num)
        self.assertEqual(writer.buffer_size, self.write_chunk_size)
        self.assertEqual(writer.write_buffer_index, 0)

    @patch("curvinefs.curvineWriter.ctypes")
    @patch("curvinefs.curvineWriter.curvine_libsdk")
    def test_write_empty_data(self, mock_curvine_libsdk: MagicMock, mock_ctypes: MagicMock) -> None:
        """Test write with empty data."""
        mock_buffer = MagicMock()
        mock_ctypes.c_char.__mul__ = MagicMock(return_value=mock_buffer)
        mock_buffer.return_value = MagicMock()

        writer = CurvineWriter(self.mock_handle, self.write_chunk_num, self.write_chunk_size)
        writer.write(b"")

        # Should not call any write operations
        mock_curvine_libsdk.python_io_curvine_curvine_native_write.assert_not_called()

    @patch("curvinefs.curvineWriter.curvine_libsdk")
    def test_write_appends_within_chunk(self, mock_curvine_libsdk: MagicMock) -> None:
        """Test consecutive write calls append within a chunk instead of overwriting."""
        import ctypes

        flushed = []

        def fake_native_write(handle: Any, buf_address: int, length: int) -> None:
            flushed.append(ctypes.string_at(buf_address, length))

        mock_curvine_libsdk.python_io_curvine_curvine_native_write.side_effect = fake_native_write

        writer = CurvineWriter(self.mock_handle, self.write_chunk_num, self.write_chunk_size)
        writer.write(b"AA")
        writer.write(b"BB")
        writer.write(b"CC")
        writer.flush()

        self.assertEqual(flushed, [b"AABBCC"])

    @patch("curvinefs.curvineWriter.ctypes")
    def test_write_none_handle(self, mock_ctypes: MagicMock) -> None:
        """Test write with None handle."""
        mock_buffer = MagicMock()
        mock_ctypes.c_char.__mul__ = MagicMock(return_value=mock_buffer)
        mock_buffer.return_value = MagicMock()

        writer = CurvineWriter(self.mock_handle, self.write_chunk_num, self.write_chunk_size)
        writer.writer_handle = None

        with self.assertRaises(IOError) as context:
            writer.write(b"test data")
        self.assertIn("Writer handle is None", str(context.exception))

    @patch("curvinefs.curvineWriter.ctypes")
    @patch("curvinefs.curvineWriter.curvine_libsdk")
    def test_flush_none_handle(self, mock_curvine_libsdk: MagicMock, mock_ctypes: MagicMock) -> None:
        """Test flush with None handle."""
        mock_buffer = MagicMock()
        mock_ctypes.c_char.__mul__ = MagicMock(return_value=mock_buffer)
        mock_buffer.return_value = MagicMock()

        writer = CurvineWriter(self.mock_handle, self.write_chunk_num, self.write_chunk_size)
        writer.writer_handle = None

        with self.assertRaises(IOError) as context:
            writer.flush()
        self.assertIn("Writer handle is None", str(context.exception))

    @patch("curvinefs.curvineWriter.ctypes")
    @patch("curvinefs.curvineWriter.curvine_libsdk")
    def test_close_success(self, mock_curvine_libsdk: MagicMock, mock_ctypes: MagicMock) -> None:
        """Test successful close."""
        mock_buffer = MagicMock()
        mock_ctypes.c_char.__mul__ = MagicMock(return_value=mock_buffer)
        mock_buffer.return_value = MagicMock()
        mock_ctypes.addressof.return_value = "mock_address"

        writer = CurvineWriter(self.mock_handle, self.write_chunk_num, self.write_chunk_size)
        mock_curvine_libsdk.python_io_curvine_curvine_native_close_writer.return_value = None

        writer.close()

        mock_curvine_libsdk.python_io_curvine_curvine_native_close_writer.assert_called_once_with(self.mock_handle)
        self.assertIsNone(writer.writer_handle)


class TestCurvineFileSystemOpenModes(unittest.TestCase):
    """fsspec calls open() with a mode argument; the SDK must accept it."""

    def setUp(self) -> None:
        self.config_path = "/test/config.toml"
        self.write_chunk_size = 1024
        self.write_chunk_num = 4

    def _make_fs(self, mock_curvine_client: MagicMock) -> CurvineFileSystem:
        mock_client_instance = MagicMock()
        mock_curvine_client.CurvineClient.return_value = mock_client_instance
        return CurvineFileSystem(
            self.config_path,
            self.write_chunk_size,
            self.write_chunk_num,
            skip_instance_cache=True,
        )

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_open_read_mode_returns_reader(self, mock_curvine_client: MagicMock) -> None:
        fs = self._make_fs(mock_curvine_client)
        reader = object()
        fs.client.open.return_value = reader

        result = fs.open("/data/a.txt", "rb")

        self.assertIs(result, reader)
        fs.client.open.assert_called_once_with("/data/a.txt")

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_open_write_mode_returns_writer(self, mock_curvine_client: MagicMock) -> None:
        fs = self._make_fs(mock_curvine_client)
        writer = object()
        fs.client.create.return_value = writer

        result = fs.open("/data/a.txt", "wb")

        self.assertIs(result, writer)
        fs.client.create.assert_called_once_with("/data/a.txt", True)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_open_append_mode_returns_writer(self, mock_curvine_client: MagicMock) -> None:
        for mode in ("a", "ab"):
            with self.subTest(mode=mode):
                fs = self._make_fs(mock_curvine_client)
                writer = object()
                fs.client.append.return_value = writer

                result = fs.open("/data/a.txt", mode)

                self.assertIs(result, writer)
                fs.client.append.assert_called_once_with("/data/a.txt")
                fs.client.create.assert_not_called()

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_open_readwrite_mode_raises(self, mock_curvine_client: MagicMock) -> None:
        fs = self._make_fs(mock_curvine_client)

        for mode in ("r+", "rw", "w+", "a+"):
            with self.subTest(mode=mode), self.assertRaises(ValueError) as context:
                fs.open("/data/a.txt", mode)
            self.assertIn("not supported", str(context.exception))

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_open_defaults_to_read_binary(self, mock_curvine_client: MagicMock) -> None:
        fs = self._make_fs(mock_curvine_client)
        reader = object()
        fs.client.open.return_value = reader

        self.assertIs(fs.open("/data/a.txt"), reader)

    @patch("curvinefs.curvineFileSystem.curvine_client")
    def test_internal_open_never_returns_filesystem(self, mock_curvine_client: MagicMock) -> None:
        fs = self._make_fs(mock_curvine_client)
        reader = object()
        fs.client.open.return_value = reader

        self.assertIs(fs._open("/data/a.txt", "rb"), reader)
        for mode in ("r+", "rw", "w+", "a+"):
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                fs._open("/data/a.txt", mode)


if __name__ == "__main__":
    unittest.main()