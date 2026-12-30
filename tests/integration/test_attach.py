import os
import uuid
from pathlib import Path

import datajoint as dj

from tests.schema_external import Attach


def test_attach_attributes(schema_ext, s3_client, tmpdir_factory):
    """Test saving files in attachments"""
    import datajoint as dj

    # create a mock file
    table = Attach()
    source_folder = tmpdir_factory.mktemp("source")
    for i in range(2):
        attach1 = Path(source_folder, "attach1.img")
        data1 = os.urandom(100)
        with attach1.open("wb") as f:
            f.write(data1)
        attach2 = Path(source_folder, "attach2.txt")
        data2 = os.urandom(200)
        with attach2.open("wb") as f:
            f.write(data2)
        table.insert1(dict(attach=i, img=attach1, txt=attach2))

    download_folder = Path(tmpdir_factory.mktemp("download"))
    keys = table.keys(order_by="KEY")

    with dj.config.override(download_path=str(download_folder)):
        path1, path2 = table.to_arrays("img", "txt", order_by="KEY")

        # verify that different attachment are renamed if their filenames collide
        assert path1[0] != path2[0]
        assert path1[0] != path1[1]
        assert Path(path1[0]).parent == download_folder
        with Path(path1[-1]).open("rb") as f:
            check1 = f.read()
        with Path(path2[-1]).open("rb") as f:
            check2 = f.read()
        assert data1 == check1
        assert data2 == check2

        # verify that existing files are not duplicated if their filename matches issue #592
        p1, p2 = (Attach & keys[0]).fetch1("img", "txt")
        assert p1 == path1[0]
        assert p2 == path2[0]


def test_return_string(schema_ext, s3_client, tmpdir_factory):
    """Test returning string on fetch"""
    import datajoint as dj

    # create a mock file
    table = Attach()
    source_folder = tmpdir_factory.mktemp("source")

    attach1 = Path(source_folder, "attach1.img")
    data1 = os.urandom(100)
    with attach1.open("wb") as f:
        f.write(data1)
    attach2 = Path(source_folder, "attach2.txt")
    data2 = os.urandom(200)
    with attach2.open("wb") as f:
        f.write(data2)
    table.insert1(dict(attach=2, img=attach1, txt=attach2))

    download_folder = Path(tmpdir_factory.mktemp("download"))
    with dj.config.override(download_path=str(download_folder)):
        path1, path2 = table.to_arrays("img", "txt", order_by="KEY")

    assert isinstance(path1[0], str)


class ReversedBytes(dj.Codec):
    """A codec as another package would write it: it expects the bytes it stored."""

    name = "test_reversed_bytes"

    def get_dtype(self, is_store):
        return "bytes"

    def encode(self, value, *, key=None, context=None, store_name=None):
        return value[::-1]

    def decode(self, stored, *, key=None, context=None):
        assert type(stored) is bytes
        return stored[::-1]


def test_bytes_are_fetched_as_bytes(connection_by_backend):
    """Every fetch gives `bytes` for a plain attribute, and passes `bytes` to a codec, on every backend."""
    schema = dj.Schema(f"test_fetch_bytes_{uuid.uuid4().hex[:8]}", connection=connection_by_backend)
    try:

        @schema
        class Packet(dj.Manual):
            definition = """
            packet_id : int32
            ---
            plain : bytes
            coded : <test_reversed_bytes>
            """

        values = [b"\x00a\xff", b"\x00\x00", b"abc"]  # zero bytes at the end, and values of equal length
        rows = [{"packet_id": i, "plain": value, "coded": value} for i, value in enumerate(values)]
        Packet.insert(rows)
        query = Packet & dj.Top(None, order_by="packet_id")
        assert query.to_dicts() == list(query) == rows
        assert query.to_pandas().reset_index().to_dict("records") == rows
        assert (Packet & "packet_id = 1").fetch1() == rows[1]
        assert query.to_dicts()[0]["plain"].startswith(b"\x00")  # bytes, and not a memoryview
        for column in (*query.to_arrays("plain", "coded"), query.to_arrays()["plain"], query.to_arrays()["coded"]):
            assert column.shape == (3,)
            assert column.tolist() == values
            assert all(type(value) is bytes for value in column)
    finally:
        schema.drop(prompt=False)


def test_attach_in_table(connection_by_backend, tmp_path, monkeypatch):
    """A file attached in the table is read back on every backend, empty files and any bytes included."""
    monkeypatch.setitem(connection_by_backend._config, "download_path", str(tmp_path / "downloads"))
    schema = dj.Schema(f"test_attach_in_table_{uuid.uuid4().hex[:8]}", connection=connection_by_backend)
    try:

        @schema
        class Report(dj.Manual):
            definition = """
            report_id : int32
            ---
            report : <attach>
            """

        contents = [b"report", b"", b"\x00\xff\x00"]
        for i, content in enumerate(contents):
            source = tmp_path / f"report{i}.bin"
            source.write_bytes(content)
            Report.insert1((i, source))
        paths = Report.to_arrays("report", order_by="report_id")
        assert [Path(path).name for path in paths] == ["report0.bin", "report1.bin", "report2.bin"]
        assert [Path(path).read_bytes() for path in paths] == contents
    finally:
        schema.drop(prompt=False)
