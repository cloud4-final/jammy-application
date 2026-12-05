import os
import subprocess
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from render import RenderError, render

HERE = os.path.dirname(os.path.abspath(__file__))
FULL_ENV = {
    "HADR_SCOPE": "jammy-a-5433",
    "HADR_MEMBER": "db_main",
    "HADR_NODE_IP": "10.11.11.1",
    "HADR_PG_PORT": "5433",
    "HADR_REST_PORT": "8009",
    "HADR_ETCD_CLIENT": "12379",
    "HADR_ETCD_PEER": "12380",
    "HADR_PGDATA": "/var/lib/postgresql/17/hadr5433",
    "HADR_ETC_DIR": "/etc/postgresql/17/hadr5433",
    "HADR_HADR_VAR": "/var/lib/jammy-hadr-5433",
    "HADR_REPLICATION_PASSWORD": "replpw",
    "HADR_REST_PASSWORD": "restpw",
}


class RenderTest(unittest.TestCase):
    def test_substitutes_with_and_without_spaces(self):
        self.assertEqual(
            render("a={{ x }} b={{y}}", {"HADR_X": "1", "HADR_Y": "2"}), "a=1 b=2"
        )

    def test_missing_variable_fails(self):
        with self.assertRaises(RenderError):
            render("{{ nope }}", {})

    def test_leftover_braces_fail(self):
        with self.assertRaises(RenderError):
            render("{{ Bad-Name }}", {})

    def test_templates_render_completely(self):
        for name in ("patroni.yml.j2", "etcd.conf.j2"):
            with open(os.path.join(HERE, name), encoding="utf-8") as f:
                out = render(f.read(), FULL_ENV)
            self.assertNotIn("{{", out)
            self.assertIn("10.11.11.1", out)

    def test_patroni_template_keeps_plan_values(self):
        with open(os.path.join(HERE, "patroni.yml.j2"), encoding="utf-8") as f:
            out = render(f.read(), FULL_ENV)
        for line in (
            "scope: jammy-a-5433",
            "synchronous_mode: true",
            "synchronous_node_count: 1",
            "use_pg_rewind: true",
            "maximum_lag_on_failover: 16777216",
            "db_b2:",
        ):
            self.assertIn(line, out)

    def test_cli_reads_env_only(self):
        env = dict(os.environ, HADR_X="v")
        tmpl = os.path.join(HERE, "test_render_fixture.txt")
        with open(tmpl, "w", encoding="utf-8") as f:
            f.write("x={{ x }}\n")
        try:
            out = subprocess.run(
                [sys.executable, os.path.join(HERE, "render.py"), tmpl],
                env=env,
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertEqual(out.stdout, "x=v\n")
        finally:
            os.remove(tmpl)


if __name__ == "__main__":
    unittest.main()
