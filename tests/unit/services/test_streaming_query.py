import pytest
import json
import sqlalchemy
from unittest.mock import patch, MagicMock, Mock
from decimal import Decimal
from datetime import datetime, date
from terno_dbi.core.models import DataSource
from terno_dbi.services.query import execute_streaming_query, _make_json_safe

@pytest.fixture
def datasource(db):
    """Create a test datasource."""
    return DataSource.objects.create(
        display_name='stream_test_db',
        type='postgres',
        connection_str='postgresql://localhost/streamtest',
        enabled=True
    )

class TestJsonSafety:
    """Detailed tests for _make_json_safe."""

    def test_primitives(self):
        assert _make_json_safe(100) == 100
        assert _make_json_safe("hello") == "hello"
        assert _make_json_safe(1.5) == 1.5
        assert _make_json_safe(True) is True
        assert _make_json_safe(None) is None

    def test_complex_types(self):
        # Decimal to string
        assert _make_json_safe(Decimal("10.50")) == "10.50"
        # Datetime to string
        dt = datetime(2025, 5, 8, 12, 0, 0)
        assert "2025-05-08" in _make_json_safe(dt)
        # Date to string
        d = date(2025, 5, 8)
        assert _make_json_safe(d) == "2025-05-08"
        # Bytes to Base64
        assert _make_json_safe(b"hello") == "aGVsbG8="

    def test_fallback_to_string(self):
        # Any unknown object should fall back to str()
        class UnknownObj:
            def __str__(self):
                return "Unknown"
        
        assert _make_json_safe(UnknownObj()) == "Unknown"

def _mock_connector(rows, columns):
    mock_connector = MagicMock()
    mock_conn = MagicMock()
    mock_connector.get_connection.return_value.__enter__ = Mock(return_value=mock_conn)

    remaining = list(rows)

    def _fetchmany(size):
        chunk = remaining[:size]
        del remaining[:size]
        return chunk

    mock_result = MagicMock()
    mock_result.keys.return_value = columns
    mock_result.fetchmany.side_effect = _fetchmany
    mock_conn.execute.return_value = mock_result
    return mock_connector


class TestExecuteStreamingQuery:
    """Tests for the execute_streaming_query generator."""

    @patch('terno_dbi.services.query.ConnectorFactory')
    def test_streaming_success(self, mock_factory, datasource):
        """Test a successful stream with column header and data batches."""
        mock_factory.create_connector.return_value = _mock_connector(
            [(1, 'Alice'), (2, 'Bob')], ['id', 'name']
        )

        # Run generator
        generator = execute_streaming_query(datasource, "SELECT * FROM users")
        chunks = list(generator)

        # 1. Column header
        header = json.loads(chunks[0])
        assert header == {"columns": ["id", "name"]}

        # 2. Data rows
        # Chunks[1] contains rows joined by \n
        rows = [json.loads(r) for r in chunks[1].strip().split('\n')]
        assert len(rows) == 2
        assert rows[0] == {"id": 1, "name": "Alice"}
        assert rows[1] == {"id": 2, "name": "Bob"}

        # 3. Done marker
        done = json.loads(chunks[2])
        assert done["__done__"] is True
        assert done["row_count"] == 2

    @patch('terno_dbi.services.query.ConnectorFactory')
    def test_streaming_batching(self, mock_factory, datasource):
        """Test that rows are batched correctly before yielding."""
        mock_factory.create_connector.return_value = _mock_connector(
            [(i,) for i in range(5)], ['id']
        )

        generator = execute_streaming_query(datasource, "SELECT *", yield_size=1000)
        chunks = list(generator)

        assert json.loads(chunks[0]) == {"columns": ["id"]}
        # 5 < 1000, so all rows arrive in one chunk
        rows_chunk = chunks[1].strip().split('\n')
        assert len(rows_chunk) == 5
        assert json.loads(chunks[2])["__done__"] is True

    @patch('terno_dbi.services.query.ConnectorFactory')
    def test_streaming_error(self, mock_factory, datasource):
        """Test that errors are caught and yielded as __error__."""
        mock_factory.create_connector.side_effect = Exception("Connection Refused")

        generator = execute_streaming_query(datasource, "SELECT * FROM users")
        chunks = list(generator)

        assert len(chunks) == 1
        error_msg = json.loads(chunks[0])
        assert "__error__" in error_msg
        assert "Connection Refused" in error_msg["__error__"]
