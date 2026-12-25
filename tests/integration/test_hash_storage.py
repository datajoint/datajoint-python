"""
Tests for hash-addressed storage (hash_registry.py).
"""

import re
from unittest.mock import MagicMock, patch

import pytest

from datajoint.hash_registry import (
    build_hash_path,
    compute_hash,
    delete_path,
    get_hash,
    put_hash,
)
from datajoint.errors import DataJointError


# Base32 pattern for validation (26 lowercase alphanumeric chars)
BASE32_PATTERN = re.compile(r"^[a-z2-7]{26}$")


class TestComputeHash:
    """Tests for compute_hash function."""

    def test_returns_base32_format(self):
        """Test that hash is returned as Base32 string."""
        data = b"Hello, World!"
        result = compute_hash(data)

        # Should be valid Base32 format (26 lowercase chars)
        assert len(result) == 26
        assert BASE32_PATTERN.match(result)

    def test_empty_bytes(self):
        """Test hashing empty bytes."""
        result = compute_hash(b"")
        assert BASE32_PATTERN.match(result)

    def test_different_content_different_hash(self):
        """Test that different content produces different hashes."""
        hash1 = compute_hash(b"content1")
        hash2 = compute_hash(b"content2")
        assert hash1 != hash2

    def test_same_content_same_hash(self):
        """Test that same content produces same hash."""
        data = b"identical content"
        hash1 = compute_hash(data)
        hash2 = compute_hash(data)
        assert hash1 == hash2


class TestBuildHashPath:
    """Tests for build_hash_path function."""

    def test_builds_flat_path(self):
        """Test that path is built as _hash/{schema}/{hash}."""
        test_hash = "abcdefghijklmnopqrstuvwxyz"[:26]  # 26 char base32
        result = build_hash_path(test_hash, "my_schema", hash_prefix="_hash")

        assert result == f"_hash/my_schema/{test_hash}"

    def test_builds_subfolded_path(self):
        """Test path with subfolding."""
        test_hash = "abcdefghijklmnopqrstuvwxyz"[:26]
        result = build_hash_path(test_hash, "my_schema", subfolding=(2, 2), hash_prefix="_hash")

        assert result == f"_hash/my_schema/ab/cd/{test_hash}"

    def test_rejects_invalid_hash(self):
        """Test that invalid hash raises error."""
        with pytest.raises(DataJointError, match="Invalid content hash"):
            build_hash_path("not-a-hash", "my_schema", hash_prefix="_hash")

        with pytest.raises(DataJointError, match="Invalid content hash"):
            build_hash_path("a" * 64, "my_schema", hash_prefix="_hash")  # Too long

        with pytest.raises(DataJointError, match="Invalid content hash"):
            build_hash_path("ABCDEFGHIJKLMNOPQRSTUVWXYZ"[:26], "my_schema", hash_prefix="_hash")  # Uppercase

    def test_real_hash_path(self):
        """Test path building with a real computed hash."""
        data = b"test content"
        content_hash = compute_hash(data)
        path = build_hash_path(content_hash, "test_schema", hash_prefix="_hash")

        # Verify structure: _hash/{schema}/{hash}
        parts = path.split("/")
        assert len(parts) == 3
        assert parts[0] == "_hash"
        assert parts[1] == "test_schema"
        assert parts[2] == content_hash
        assert BASE32_PATTERN.match(parts[2])


class TestPutHash:
    """Tests for put_hash function."""

    @patch("datajoint.gc_lock.clear_label")
    @patch("datajoint.hash_registry.get_store_backend")
    def test_stores_new_content(self, mock_get_backend, mock_clear_label):
        """Test storing new content (spec-driven: put_hash reads the store
        spec for subfolding and hash_prefix)."""
        import datajoint as dj

        mock_backend = MagicMock()
        mock_backend.exists.return_value = False
        mock_get_backend.return_value = mock_backend

        original_stores = dj.config.stores.copy()
        dj.config.stores["test_store"] = {"protocol": "file", "location": "/tmp/test_hash_store"}
        try:
            data = b"new content"
            result = put_hash(data, schema_name="test_schema", store_name="test_store", connection=MagicMock())
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)

        # Verify return value includes hash and path
        assert "hash" in result
        assert "path" in result
        assert result["hash"] == compute_hash(data)
        assert result["path"] == f"_hash/test_schema/{result['hash']}"
        assert result["schema"] == "test_schema"
        assert result["store"] == "test_store"
        assert result["size"] == len(data)

        # Verify backend was called, after the label was cleared
        mock_backend.put_buffer.assert_called_once()
        mock_clear_label.assert_called_once()
        assert mock_clear_label.call_args.args[1:] == ("test_schema", result["path"])

    def test_requires_connection(self):
        """put_hash raises without the connection that clears the label."""
        with pytest.raises(DataJointError, match="connection"):
            put_hash(b"x", schema_name="test_schema")

    @patch("datajoint.gc_lock.clear_label")
    @patch("datajoint.hash_registry.get_store_backend")
    def test_deduplicates_existing_content(self, mock_get_backend, mock_clear_label):
        """Test that existing content is not re-uploaded."""
        import datajoint as dj

        mock_backend = MagicMock()
        mock_backend.exists.return_value = True  # Content already exists
        mock_get_backend.return_value = mock_backend

        original_stores = dj.config.stores.copy()
        dj.config.stores["test_store"] = {"protocol": "file", "location": "/tmp/test_hash_store"}
        try:
            data = b"existing content"
            result = put_hash(data, schema_name="test_schema", store_name="test_store", connection=MagicMock())
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)

        # Verify return value is still correct
        assert result["hash"] == compute_hash(data)
        assert "path" in result
        assert result["schema"] == "test_schema"
        assert result["size"] == len(data)

        # Verify put_buffer was NOT called (deduplication)
        mock_backend.put_buffer.assert_not_called()


class TestGetHash:
    """Tests for get_hash function."""

    @patch("datajoint.hash_registry.get_store_backend")
    def test_retrieves_content(self, mock_get_backend):
        """Test retrieving content using metadata."""
        data = b"stored content"
        content_hash = compute_hash(data)

        mock_backend = MagicMock()
        mock_backend.get_buffer.return_value = data
        mock_get_backend.return_value = mock_backend

        metadata = {
            "hash": content_hash,
            "path": f"_hash/test_schema/{content_hash}",
            "store": "test_store",
        }
        result = get_hash(metadata)

        assert result == data
        mock_backend.get_buffer.assert_called_once_with(metadata["path"])

    @patch("datajoint.hash_registry.get_store_backend")
    def test_verifies_hash(self, mock_get_backend):
        """Test that hash is verified on retrieval."""
        data = b"original content"
        content_hash = compute_hash(data)

        # Return corrupted data
        mock_backend = MagicMock()
        mock_backend.get_buffer.return_value = b"corrupted content"
        mock_get_backend.return_value = mock_backend

        metadata = {
            "hash": content_hash,
            "path": f"_hash/test_schema/{content_hash}",
            "store": "test_store",
        }

        with pytest.raises(DataJointError, match="Hash mismatch"):
            get_hash(metadata)


class TestDeletePath:
    """Tests for delete_path function."""

    @patch("datajoint.hash_registry.get_store_backend")
    def test_deletes_existing_content(self, mock_get_backend):
        """Test deleting existing content by path."""
        mock_backend = MagicMock()
        mock_backend.exists.return_value = True
        mock_get_backend.return_value = mock_backend

        path = "_hash/test_schema/abcdefghijklmnopqrst"
        result = delete_path(path, store_name="test_store")

        assert result is True
        mock_backend.remove.assert_called_once_with(path)

    @patch("datajoint.hash_registry.get_store_backend")
    def test_returns_false_for_nonexistent(self, mock_get_backend):
        """Test that False is returned when content doesn't exist."""
        mock_backend = MagicMock()
        mock_backend.exists.return_value = False
        mock_get_backend.return_value = mock_backend

        path = "_hash/test_schema/abcdefghijklmnopqrst"
        result = delete_path(path, store_name="test_store")

        assert result is False
        mock_backend.remove.assert_not_called()
