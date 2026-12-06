import os
import subprocess
import sys
import tempfile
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


class PatroniValidationTest(unittest.TestCase):
    @staticmethod
    def write_executable(path, contents):
        with open(path, "w", encoding="utf-8") as f:
            f.write(contents)
        os.chmod(path, 0o755)

    def run_validate(self, validator_output, validator_exit, port=5433):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = os.path.join(tmp, "bin")
            os.makedirs(bin_dir)
            patroni_stub = os.path.join(tmp, "patroni")
            self.write_executable(
                patroni_stub,
                "#!/bin/sh\n"
                '[ "$1" = "--validate-config" ] || exit 91\n'
                'if [ -n "$VALIDATOR_OUTPUT" ]; then printf "%s\\n" "$VALIDATOR_OUTPUT" >&2; fi\n'
                'exit "$VALIDATOR_EXIT"\n',
            )
            self.write_executable(
                os.path.join(bin_dir, "id"),
                '#!/bin/sh\n[ "$1" = "-u" ] || exit 92\nprintf \'0\\n\'\n',
            )
            self.write_executable(
                os.path.join(bin_dir, "runuser"),
                "#!/bin/sh\n"
                '[ "$1" = "-u" ] && [ "$2" = "postgres" ] && [ "$3" = "--" ] || exit 93\n'
                "shift 3\n"
                "shift\n"
                'exec "$STUB_PATRONI" "$@"\n',
            )
            self.write_executable(
                os.path.join(bin_dir, "hostname"),
                "#!/bin/sh\nprintf 'test-node\\n'\n",
            )
            env = dict(os.environ)
            env.update(
                {
                    "PATH": bin_dir + os.pathsep + env.get("PATH", ""),
                    "STUB_PATRONI": patroni_stub,
                    "VALIDATOR_OUTPUT": validator_output,
                    "VALIDATOR_EXIT": str(validator_exit),
                }
            )
            with open(os.path.join(HERE, "..", "common.sh"), encoding="utf-8") as f:
                common_script = f.read()
            with open(os.path.join(HERE, "node.sh"), encoding="utf-8") as f:
                node_script = f.read()
            return subprocess.run(
                ["/bin/bash", "-s", "--", "validate", str(port)],
                input=common_script + "\n" + node_script,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )

    def test_validate_only_accepts_pre_takeover_findings_for_this_port(self):
        etcd_findings = [
            (
                "etcd3.hosts.0 10.11.11.1:12379 didn't pass validation: "
                "10.11.11.1:12379 is not reachable"
            ),
            (
                "etcd3.hosts.1 10.11.21.1:12379 didn't pass validation: "
                "10.11.21.1:12379 is not reachable"
            ),
            (
                "etcd3.hosts.2 10.11.31.1:12379 didn't pass validation: "
                "10.11.31.1:12379 is not reachable"
            ),
        ]
        port_finding = (
            "postgresql.listen *:5433 didn't pass validation: "
            "Port 5433 is already in use."
        )
        expected_findings = "\n".join(etcd_findings + [port_finding])
        scenarios = (
            (
                "validator succeeds",
                "",
                0,
                5433,
                0,
                "CONFIG_OK test-node\n",
                "",
            ),
            (
                "only expected pre-takeover findings",
                expected_findings,
                1,
                5433,
                0,
                "".join(f"VALIDATE_EXPECTED {line}\n" for line in etcd_findings)
                + f"VALIDATE_EXPECTED {port_finding}\nCONFIG_OK test-node\n",
                "",
            ),
            (
                "unexpected finding",
                expected_findings
                + "\npostgresql.data_dir /var/lib/postgresql/17/hadr5433 "
                "didn't pass validation: invalid",
                1,
                5433,
                1,
                "",
                expected_findings
                + "\npostgresql.data_dir /var/lib/postgresql/17/hadr5433 "
                "didn't pass validation: invalid\n",
            ),
            (
                "finding for a different port",
                (
                    "postgresql.listen *:5432 didn't pass validation: "
                    "Port 5432 is already in use."
                ),
                1,
                5433,
                1,
                "",
                (
                    "postgresql.listen *:5432 didn't pass validation: "
                    "Port 5432 is already in use.\n"
                ),
            ),
        )
        for name, output, exit_code, port, expected_rc, stdout, stderr in scenarios:
            with self.subTest(name=name):
                result = self.run_validate(output, exit_code, port)
                if expected_rc == 0:
                    self.assertEqual(result.returncode, 0, result.stderr)
                else:
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertEqual(result.stdout, stdout)
                self.assertEqual(result.stderr, stderr)


if __name__ == "__main__":
    unittest.main()
