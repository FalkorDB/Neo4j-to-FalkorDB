import contextlib
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path

from neo4j import GraphDatabase
from falkordb import FalkorDB


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from neo4j_to_csv_extractor import Neo4jToCSVExtractor
from falkordb_csv_loader import FalkorDBCSVLoader


@contextlib.contextmanager
def pushd(path: str):
    current_dir = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(current_dir)


class VectorMigrationE2ETest(unittest.TestCase):
    neo4j_password = "neo4jpass"
    neo4j_username = "neo4j"
    neo4j_database = "neo4j"

    @staticmethod
    def _find_free_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]

    @staticmethod
    def _run_command(command: list[str]):
        result = subprocess.run(command, capture_output=True, text=True)
        if result.returncode != 0:
            raise RuntimeError(
                f"Command failed ({' '.join(command)}):\n"
                f"stdout:\n{result.stdout}\n"
                f"stderr:\n{result.stderr}"
            )
        return result

    @classmethod
    def setUpClass(cls):
        if shutil.which("docker") is None:
            raise unittest.SkipTest("Docker is required for end-to-end migration tests")

        cls.neo4j_bolt_port = cls._find_free_port()
        cls.neo4j_http_port = cls._find_free_port()
        cls.falkordb_port = cls._find_free_port()
        cls.neo4j_container_name = f"neo4j-migration-e2e-{uuid.uuid4().hex[:8]}"
        cls.falkordb_container_name = f"falkordb-migration-e2e-{uuid.uuid4().hex[:8]}"
        cls.neo4j_uri = f"bolt://127.0.0.1:{cls.neo4j_bolt_port}"

        cls._run_command(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "--name",
                cls.neo4j_container_name,
                "-p",
                f"{cls.neo4j_bolt_port}:7687",
                "-p",
                f"{cls.neo4j_http_port}:7474",
                "-e",
                f"NEO4J_AUTH={cls.neo4j_username}/{cls.neo4j_password}",
                "neo4j:5.26.0",
            ]
        )

        cls._run_command(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "--name",
                cls.falkordb_container_name,
                "-p",
                f"{cls.falkordb_port}:6379",
                "falkordb/falkordb:latest",
            ]
        )

        cls._wait_for_neo4j_ready()
        cls._wait_for_falkordb_ready()

    @classmethod
    def tearDownClass(cls):
        for container_name in [
            getattr(cls, "neo4j_container_name", None),
            getattr(cls, "falkordb_container_name", None),
        ]:
            if not container_name:
                continue
            subprocess.run(
                ["docker", "rm", "-f", container_name],
                capture_output=True,
                text=True,
            )

    @classmethod
    def _wait_for_neo4j_ready(cls, timeout_seconds: int = 180):
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            driver = None
            try:
                driver = GraphDatabase.driver(
                    cls.neo4j_uri,
                    auth=(cls.neo4j_username, cls.neo4j_password),
                )
                with driver.session(database=cls.neo4j_database) as session:
                    session.run("RETURN 1").single()
                return
            except Exception:
                time.sleep(2)
            finally:
                if driver is not None:
                    driver.close()
        raise RuntimeError("Neo4j container did not become ready in time")

    @classmethod
    def _wait_for_falkordb_ready(cls, timeout_seconds: int = 120):
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            try:
                db = FalkorDB(host="127.0.0.1", port=cls.falkordb_port)
                graph = db.select_graph("healthcheck")
                graph.query("RETURN 1")
                return
            except Exception:
                time.sleep(1)
        raise RuntimeError("FalkorDB container did not become ready in time")

    def setUp(self):
        self._reset_neo4j_state()

    def _neo4j_session(self):
        driver = GraphDatabase.driver(
            self.neo4j_uri,
            auth=(self.neo4j_username, self.neo4j_password),
        )
        return driver

    def _reset_neo4j_state(self):
        driver = self._neo4j_session()
        try:
            with driver.session(database=self.neo4j_database) as session:
                constraint_rows = session.run("SHOW CONSTRAINTS YIELD name RETURN name").data()
                for row in constraint_rows:
                    name = str(row["name"]).replace("`", "``")
                    session.run(f"DROP CONSTRAINT `{name}` IF EXISTS")

                index_rows = session.run("SHOW INDEXES YIELD name, type RETURN name, type").data()
                for row in index_rows:
                    if str(row["type"]).upper() == "LOOKUP":
                        continue
                    name = str(row["name"]).replace("`", "``")
                    session.run(f"DROP INDEX `{name}` IF EXISTS")

                session.run("MATCH (n) DETACH DELETE n")
        finally:
            driver.close()

    def _wait_for_neo4j_index_online(self, index_name: str, timeout_seconds: int = 120):
        deadline = time.time() + timeout_seconds
        driver = self._neo4j_session()
        try:
            while time.time() < deadline:
                with driver.session(database=self.neo4j_database) as session:
                    record = session.run(
                        "SHOW INDEXES YIELD name, state WHERE name = $name RETURN state",
                        {"name": index_name},
                    ).single()
                    if record and str(record["state"]).upper() == "ONLINE":
                        return
                time.sleep(1)
        finally:
            driver.close()
        raise RuntimeError(f"Neo4j index {index_name} did not become ONLINE in time")

    @staticmethod
    def _build_embedding(seed: float) -> list[float]:
        return [round(seed + (index * 0.001), 6) for index in range(128)]

    @staticmethod
    def _has_vector_index(index_rows, label: str, property_name: str, entity_type: str = "NODE") -> bool:
        label_upper = label.upper()
        property_upper = property_name.upper()
        entity_upper = entity_type.upper()

        for row in index_rows:
            row_label = str(row[0]).upper()
            row_properties = str(row[1]).upper()
            row_types = str(row[2]).upper()
            row_entity_type = str(row[3]).upper()

            if (
                label_upper in row_label
                and property_upper in row_properties
                and "VECTOR" in row_types
                and entity_upper in row_entity_type
            ):
                return True
        return False

    def _seed_neo4j_docs(self, label: str, rows: list[dict], with_vector_index: bool):
        driver = self._neo4j_session()
        try:
            with driver.session(database=self.neo4j_database) as session:
                session.run(
                    f"UNWIND $rows AS row CREATE (d:{label} {{doc_id: row.doc_id, title: row.title, embedding: row.embedding}})",
                    {"rows": rows},
                )
                if with_vector_index:
                    index_name = f"{label.lower()}_embedding_index"
                    session.run(
                        f"""
                        CREATE VECTOR INDEX {index_name}
                        FOR (d:{label}) ON (d.embedding)
                        OPTIONS {{indexConfig: {{`vector.dimensions`: 128, `vector.similarity_function`: 'cosine'}}}}
                        """
                    )
        finally:
            driver.close()

        if with_vector_index:
            self._wait_for_neo4j_index_online(f"{label.lower()}_embedding_index")

    def test_vector_property_with_neo4j_vector_index(self):
        rows = [
            {"doc_id": "doc-a", "title": "Doc A", "embedding": self._build_embedding(0.10)},
            {"doc_id": "doc-b", "title": "Doc B", "embedding": self._build_embedding(0.20)},
            {"doc_id": "doc-c", "title": "Doc C", "embedding": self._build_embedding(0.30)},
        ]
        self._seed_neo4j_docs("DocIndexed", rows, with_vector_index=True)

        with tempfile.TemporaryDirectory() as workdir:
            with pushd(workdir):
                extractor = Neo4jToCSVExtractor(
                    uri=self.neo4j_uri,
                    username=self.neo4j_username,
                    password=self.neo4j_password,
                    database=self.neo4j_database,
                    config_file=None,
                )
                try:
                    extractor.extract_all(batch_size=200)
                finally:
                    extractor.close()

                loader = FalkorDBCSVLoader(
                    host="127.0.0.1",
                    port=self.falkordb_port,
                    graph_name="E2E_VECTOR_INDEXED",
                    csv_dir=os.path.join(workdir, "csv_output"),
                )
                loader.load_all_csvs(batch_size=200)

                value_type_result = loader.graph.query(
                    "MATCH (d:DocIndexed) RETURN typeof(d.embedding) AS value_type LIMIT 1"
                )
                self.assertGreaterEqual(len(value_type_result.result_set), 1)
                embedding_type = str(value_type_result.result_set[0][0]).upper()
                self.assertIn("VECTOR", embedding_type)

                indexes_result = loader.graph.query(
                    "CALL db.indexes() YIELD label, properties, types, entitytype RETURN label, properties, types, entitytype"
                )
                self.assertTrue(
                    self._has_vector_index(indexes_result.result_set, "DocIndexed", "embedding", "NODE"),
                    "Expected FalkorDB vector index for DocIndexed.embedding",
                )

                query_vector = self._build_embedding(0.11)
                vector_search_result = loader.graph.query(
                    "CALL db.idx.vector.queryNodes('DocIndexed', 'embedding', 1, vecf32($query)) "
                    "YIELD node, score RETURN node.doc_id, score",
                    {"query": query_vector},
                )
                self.assertGreaterEqual(len(vector_search_result.result_set), 1)

    def test_vector_property_without_neo4j_vector_index(self):
        rows = [
            {"doc_id": "doc-x", "title": "Doc X", "embedding": self._build_embedding(1.10)},
            {"doc_id": "doc-y", "title": "Doc Y", "embedding": self._build_embedding(1.20)},
        ]
        self._seed_neo4j_docs("DocNoIndex", rows, with_vector_index=False)

        with tempfile.TemporaryDirectory() as workdir:
            with pushd(workdir):
                extractor = Neo4jToCSVExtractor(
                    uri=self.neo4j_uri,
                    username=self.neo4j_username,
                    password=self.neo4j_password,
                    database=self.neo4j_database,
                    config_file=None,
                )
                try:
                    extractor.extract_all(batch_size=200)
                finally:
                    extractor.close()

                loader = FalkorDBCSVLoader(
                    host="127.0.0.1",
                    port=self.falkordb_port,
                    graph_name="E2E_VECTOR_NO_INDEX",
                    csv_dir=os.path.join(workdir, "csv_output"),
                )
                loader.load_all_csvs(batch_size=200)

                value_type_result = loader.graph.query(
                    "MATCH (d:DocNoIndex) RETURN typeof(d.embedding) AS value_type LIMIT 1"
                )
                self.assertGreaterEqual(len(value_type_result.result_set), 1)
                embedding_type = str(value_type_result.result_set[0][0]).upper()
                self.assertIn("VECTOR", embedding_type)

                indexes_result = loader.graph.query(
                    "CALL db.indexes() YIELD label, properties, types, entitytype RETURN label, properties, types, entitytype"
                )
                self.assertFalse(
                    self._has_vector_index(indexes_result.result_set, "DocNoIndex", "embedding", "NODE"),
                    "Did not expect a FalkorDB vector index when Neo4j vector index is absent",
                )


if __name__ == "__main__":
    unittest.main()
