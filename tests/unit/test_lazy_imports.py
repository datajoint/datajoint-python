"""
Tests for lazy import behavior.

These tests verify that heavy dependencies (networkx, matplotlib, click)
are not loaded until their associated features are accessed, and that
``import datajoint`` loads no database driver.
"""

import subprocess
import sys


def test_lazy_diagram_import(fresh_datajoint_import):
    """Diagram module should not be loaded until dj.Diagram is accessed."""

    # Import datajoint
    import datajoint as dj

    # Diagram module should not be loaded yet
    assert "datajoint.diagram" not in sys.modules, "diagram module loaded eagerly"

    # Access Diagram - should trigger lazy load
    Diagram = dj.Diagram
    assert "datajoint.diagram" in sys.modules, "diagram module not loaded after access"
    assert Diagram.__name__ == "Diagram"


def test_lazy_cli_import(fresh_datajoint_import):
    """CLI module should not be loaded until dj.cli is accessed."""

    # Import datajoint
    import datajoint as dj

    # CLI module should not be loaded yet
    assert "datajoint.cli" not in sys.modules, "cli module loaded eagerly"

    # Access cli - should trigger lazy load and return the function
    cli_func = dj.cli
    assert "datajoint.cli" in sys.modules, "cli module not loaded after access"
    assert callable(cli_func), "dj.cli should be callable (the cli function)"


def test_diagram_module_access(fresh_datajoint_import):
    """dj.diagram should return the diagram module for accessing module-level attrs."""

    import datajoint as dj

    # Access dj.diagram should return the module
    diagram_module = dj.diagram
    assert hasattr(diagram_module, "diagram_active"), "diagram module should have diagram_active"
    assert hasattr(diagram_module, "Diagram"), "diagram module should have Diagram class"


def test_core_imports_available(fresh_datajoint_import):
    """Core functionality should be available immediately after import."""

    import datajoint as dj

    # Core classes should be available without triggering lazy loads
    assert hasattr(dj, "Schema")
    assert hasattr(dj, "Table")
    assert hasattr(dj, "Entry")
    assert hasattr(dj, "Lookup")
    assert hasattr(dj, "Ingest")
    assert hasattr(dj, "Compute")
    # The original names stay available as permanent aliases
    assert hasattr(dj, "Manual")
    assert hasattr(dj, "Imported")
    assert hasattr(dj, "Computed")
    assert hasattr(dj, "Part")
    assert hasattr(dj, "Connection")
    assert hasattr(dj, "config")
    assert hasattr(dj, "errors")

    # Heavy modules should still not be loaded
    assert "datajoint.diagram" not in sys.modules
    assert "datajoint.cli" not in sys.modules


def test_import_loads_no_database_driver():
    """import datajoint should not import pymysql or psycopg2.

    Drivers are optional extras, so the import must succeed without them and
    leave the driver to the adapter that connects. A fresh interpreter is used
    so that drivers already imported by other tests do not hide the import.
    """
    code = (
        "import sys, warnings\n"
        "warnings.simplefilter('ignore')\n"
        "import datajoint\n"
        "print(sorted(m for m in sys.modules if m.split('.')[0] in ('pymysql', 'psycopg2')))\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == "[]", f"import datajoint loaded database drivers: {result.stdout.strip()}"


def test_attribute_sql_needs_no_mysql_driver():
    """Attribute.sql quotes in MySQL syntax without the pymysql driver.

    A fresh interpreter blocks pymysql, as on an install with only the
    postgres extra; the MySQL quoting methods are static and need no adapter.
    """
    code = (
        "import sys, warnings\n"
        "warnings.simplefilter('ignore')\n"
        "sys.modules['pymysql'] = None\n"
        "from datajoint.heading import Attribute, default_attribute_properties\n"
        "properties = dict(default_attribute_properties, name='note', type='varchar(16)',\n"
        "                  original_type='varchar(16)', comment='say \"hi\"')\n"
        "print(Attribute(**properties).sql)\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == '`note` varchar(16) NOT NULL COMMENT ":varchar(16):say ""hi"""'
