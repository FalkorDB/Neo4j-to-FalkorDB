#!/usr/bin/env python3
"""Unit tests for multi-label node and relationship-type migration fixes."""

import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from neo4j_to_csv_extractor import (  # noqa: E402
    escape_cypher_ident,
    labels_to_file_key,
    safe_filename_component,
)
from falkordb_csv_loader import FalkorDBCSVLoader  # noqa: E402


class HelperTests(unittest.TestCase):
    def test_escape_cypher_ident(self):
        self.assertEqual(escape_cypher_ident('Person'), '`Person`')
        self.assertEqual(escape_cypher_ident('HAS-A'), '`HAS-A`')
        self.assertEqual(escape_cypher_ident('a`b'), '`a``b`')

    def test_safe_filename_component_stable(self):
        a = safe_filename_component('HAS/strange type')
        b = safe_filename_component('HAS/strange type')
        self.assertEqual(a, b)
        self.assertNotIn('/', a)
        self.assertTrue(a.startswith('HAS_strange_type') or 'HAS' in a)

    def test_labels_to_file_key_order_independent(self):
        self.assertEqual(
            labels_to_file_key(['Actor', 'Person']),
            labels_to_file_key(['Person', 'Actor']),
        )


class LoaderParsingTests(unittest.TestCase):
    def setUp(self):
        # Avoid connecting to FalkorDB by constructing with a dummy and patching connect.
        self.tmp = tempfile.TemporaryDirectory()
        self.csv_dir = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def _loader_no_connect(self):
        # Bypass __init__ network connection
        loader = object.__new__(FalkorDBCSVLoader)
        loader.csv_dir = self.csv_dir
        loader.merge_mode = False
        loader.node_type_schema = {}
        loader.relationship_type_schema = {}
        return loader

    def test_parse_labels_field_multi(self):
        loader = self._loader_no_connect()
        self.assertEqual(
            loader._parse_labels_field('Person:Actor'),
            ['Person', 'Actor'],
        )
        self.assertEqual(
            loader._parse_labels_field('', 'Person__Actor'),
            ['Person', 'Actor'],
        )

    def test_resolve_relationship_type_prefers_csv_type(self):
        loader = self._loader_no_connect()
        path = os.path.join(self.csv_dir, 'edges_foo.csv')
        rows = [{'type': 'REAL_TYPE', 'source': '1', 'target': '2'}]
        self.assertEqual(loader._resolve_relationship_type(path, rows), 'REAL_TYPE')

    def test_resolve_relationship_type_uses_sidecar(self):
        loader = self._loader_no_connect()
        path = os.path.join(self.csv_dir, 'edges_sanitized_abc123.csv')
        sidecar = os.path.join(self.csv_dir, 'relationship_type_files.json')
        with open(sidecar, 'w', encoding='utf-8') as handle:
            handle.write(
                '{"edges_sanitized_abc123.csv": {"original_type": "ORIG", "mapped_type": "MAPPED"}}'
            )
        self.assertEqual(loader._resolve_relationship_type(path, [{}]), 'MAPPED')




class ExportIdHelperTests(unittest.TestCase):
    def test_no_deprecated_id_function_in_extractor_source(self):
        source = (ROOT / 'neo4j_to_csv_extractor.py').read_text()
        # Allow comments mentioning id(n), but no live Cypher id(alias) calls.
        import re
        offenders = []
        for i, line in enumerate(source.splitlines(), 1):
            stripped = line.strip()
            if stripped.startswith('#'):
                continue
            if re.search(r'\bid\(\s*[a-zA-Z_][a-zA-Z0-9_]*\s*\)', line):
                offenders.append(f'{i}:{stripped}')
        self.assertEqual(offenders, [], f'deprecated id() still used: {offenders}')

    def test_cypher_node_id_expr_uses_property_and_element_id(self):
        # Build a bare instance without connecting
        from neo4j_to_csv_extractor import Neo4jToCSVExtractor
        obj = object.__new__(Neo4jToCSVExtractor)
        obj.node_id_property = 'id'
        obj._export_id_by_element_id = {}
        expr = Neo4jToCSVExtractor._cypher_node_id_expr(obj, 'n')
        self.assertIn('CASE WHEN', expr)
        self.assertIn('elementId(n)', expr)
        self.assertIn("IN keys(n)", expr)
        self.assertIn('n.`id`', expr)
        self.assertNotIn('id(n)', expr)

    def test_resolve_export_id_prefers_property(self):
        from neo4j_to_csv_extractor import Neo4jToCSVExtractor
        obj = object.__new__(Neo4jToCSVExtractor)
        obj.node_id_property = 'id'
        obj._export_id_by_element_id = {}
        export_id = Neo4jToCSVExtractor._resolve_export_id_from_node_data(
            obj, {'id': 42, 'name': 'x'}, '4:abc:1'
        )
        self.assertEqual(export_id, 42)
        export_id2 = Neo4jToCSVExtractor._resolve_export_id_from_node_data(
            obj, {'name': 'x'}, '4:abc:2'
        )
        self.assertEqual(export_id2, '4:abc:2')


if __name__ == '__main__':
    unittest.main()
