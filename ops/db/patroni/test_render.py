import json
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
                "nonzero validator with empty output",
                "",
                7,
                5433,
                7,
                "",
                "PATRONI_VALIDATION_FAILED: validator exited 7 with no findings; refusing CONFIG_OK\n",
            ),
            (
                "nonzero validator with blank-only output",
                "\n\n",
                7,
                5433,
                7,
                "",
                "PATRONI_VALIDATION_FAILED: validator exited 7 with no findings; refusing CONFIG_OK\n",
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
                self.assertEqual(result.returncode, expected_rc, result.stderr)
                self.assertEqual(result.stdout, stdout)
                self.assertEqual(result.stderr, stderr)


class PatroniClusterConvergenceTest(unittest.TestCase):
    @staticmethod
    def cluster_json(db_a1_tl, db_a2_tl=2):
        return json.dumps(
            [
                {"Member": "db_main", "Role": "Leader", "State": "running", "TL": 2},
                {
                    "Member": "db_a1",
                    "Role": "Replica",
                    "State": "streaming",
                    "TL": db_a1_tl,
                },
                {
                    "Member": "db_a2",
                    "Role": "Sync Standby",
                    "State": "streaming",
                    "TL": db_a2_tl,
                },
            ]
        )

    def run_check_cluster(self, first_json, later_json):
        with tempfile.TemporaryDirectory() as tmp:
            calls_file = os.path.join(tmp, "calls")
            sleeps_file = os.path.join(tmp, "sleeps")
            harness = (
                'source "$INSTALL_SCRIPT" --port 5433\n'
                "patronictl_json() {\n"
                '  printf x >> "$CHECK_CALLS"\n'
                '  calls=$(wc -c < "$CHECK_CALLS")\n'
                '  if [ "$calls" -eq 1 ]; then printf "%s\\n" "$FIRST_JSON"; '
                'else printf "%s\\n" "$LATER_JSON"; fi\n'
                "}\n"
                "sleep() {\n"
                '  [ "$1" = 2 ] || return 91\n'
                '  printf x >> "$CHECK_SLEEPS"\n'
                "}\n"
                "check_cluster\n"
            )
            env = dict(os.environ)
            env.update(
                {
                    "INSTALL_SCRIPT": os.path.join(HERE, "install.sh"),
                    "FIRST_JSON": first_json,
                    "LATER_JSON": later_json,
                    "CHECK_CALLS": calls_file,
                    "CHECK_SLEEPS": sleeps_file,
                }
            )
            result = subprocess.run(
                ["/bin/bash", "-c", harness],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            calls = os.path.getsize(calls_file) if os.path.exists(calls_file) else 0
            sleeps = os.path.getsize(sleeps_file) if os.path.exists(sleeps_file) else 0
            return result, calls, sleeps

    def test_waits_for_timeline_convergence_before_cluster_ok(self):
        first = self.cluster_json(1)
        converged = self.cluster_json(2)
        result, calls, sleeps = self.run_check_cluster(first, converged)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "CLUSTER_OK leader=db_main sync=db_a2\n")
        self.assertEqual(calls, 2)
        self.assertEqual(sleeps, 1)

    def test_nonconverging_cluster_fails_after_sixty_seconds(self):
        mismatch = self.cluster_json(1)
        result, calls, sleeps = self.run_check_cluster(mismatch, mismatch)
        self.assertEqual(result.returncode, 4, result.stderr)
        self.assertNotIn("CLUSTER_OK", result.stdout)
        self.assertIn("cluster check failed after 60 seconds", result.stderr)
        self.assertEqual(calls, 31)
        self.assertEqual(sleeps, 30)


class PatroniHandbackArtifactTest(unittest.TestCase):
    @staticmethod
    def write_executable(path, contents):
        with open(path, "w", encoding="utf-8") as f:
            f.write(contents)
        os.chmod(path, 0o755)

    def run_handback(self, backup_in_before):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = os.path.join(tmp, "bin")
            pgdata = os.path.join(tmp, "pgdata")
            hadr_var = os.path.join(tmp, "hadr-var")
            os.makedirs(bin_dir)
            os.makedirs(pgdata)
            os.makedirs(hadr_var)
            with open(
                os.path.join(pgdata, "postgresql.auto.conf"), "w", encoding="utf-8"
            ) as f:
                f.write("# existing auto config\n")
            backup_path = os.path.join(pgdata, "postgresql.conf.backup")
            with open(backup_path, "w", encoding="utf-8") as f:
                f.write("Patroni backup artifact\n")
            with open(
                os.path.join(hadr_var, "postgresql.auto.conf.pre-hadr"),
                "w",
                encoding="utf-8",
            ) as f:
                f.write("# saved auto config\n")
            before = ["postgresql.auto.conf"]
            if backup_in_before:
                before.append("postgresql.conf.backup")
            with open(
                os.path.join(hadr_var, "pgdata-before.txt"), "w", encoding="utf-8"
            ) as f:
                f.write("".join(f"{name}\n" for name in sorted(before)))

            self.write_executable(
                os.path.join(bin_dir, "id"),
                "#!/bin/sh\n[ \"$1\" = -u ] || exit 92\nprintf '0\\n'\n",
            )
            self.write_executable(
                os.path.join(bin_dir, "systemctl"),
                "#!/bin/sh\nexit 0\n",
            )
            self.write_executable(
                os.path.join(bin_dir, "runuser"),
                "#!/bin/sh\n"
                'case " $* " in\n'
                "  *pg_ctl*status*) exit 1 ;;\n"
                "  *pg_isready*) exit 0 ;;\n"
                '  *) printf "streaming\\n"; exit 0 ;;\n'
                "esac\n",
            )
            self.write_executable(
                os.path.join(bin_dir, "install"),
                '#!/bin/sh\ntarget=\nfor arg do target=$arg; done\n: > "$target"\n',
            )
            self.write_executable(
                os.path.join(bin_dir, "find"),
                "#!/bin/sh\ndir=$1\n"
                'for path in "$dir"/*; do\n'
                '  [ -e "$path" ] && printf "%s\\n" "${path##*/}"\n'
                "done\n",
            )
            self.write_executable(os.path.join(bin_dir, "sleep"), "#!/bin/sh\nexit 0\n")

            with open(os.path.join(HERE, "..", "common.sh"), encoding="utf-8") as f:
                common_script = f.read()
            with open(os.path.join(HERE, "node.sh"), encoding="utf-8") as f:
                node_script = f.read()
            test_port_vars = (
                "hadr_port_vars() {\n"
                '  PG_PORT="$1" PGDATA="$TEST_PGDATA" HADR_VAR="$TEST_HADR_VAR"\n'
                "  PG_UNIT=postgresql@17-hadr5433.service\n"
                "  PATRONI_UNIT=jammy-hadr-patroni-5433.service\n"
                "  ETCD_UNIT=jammy-hadr-etcd-5433.service\n"
                "  HADR_ROOT=/opt/jammy-hadr-5433 HADR_ETC=/etc/jammy-hadr-5433\n"
                "  export PG_PORT PGDATA HADR_VAR PG_UNIT PATRONI_UNIT ETCD_UNIT HADR_ROOT HADR_ETC\n"
                "}\n"
            )
            env = dict(os.environ)
            env.update(
                {
                    "PATH": bin_dir + os.pathsep + env.get("PATH", ""),
                    "TEST_PGDATA": pgdata,
                    "TEST_HADR_VAR": hadr_var,
                }
            )
            result = subprocess.run(
                ["/bin/bash", "-s", "--", "handback", "5433", "replica"],
                input=common_script + "\n" + test_port_vars + "\n" + node_script,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            return result, os.path.exists(backup_path)

    def test_removes_postgresql_config_backup_absent_from_before_list(self):
        result, backup_remains = self.run_handback(backup_in_before=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("HANDBACK_OK", result.stdout)
        self.assertFalse(backup_remains)

    def test_keeps_postgresql_config_backup_present_in_before_list(self):
        result, backup_remains = self.run_handback(backup_in_before=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("HANDBACK_OK", result.stdout)
        self.assertTrue(backup_remains)


class IsolatedClusterCleanupGuardTest(unittest.TestCase):
    @staticmethod
    def write_executable(path, contents):
        with open(path, "w", encoding="utf-8") as f:
            f.write(contents)
        os.chmod(path, 0o755)

    def run_build_with_existing_config(self, existing_host, existing_cluster):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = os.path.join(tmp, "bin")
            home_dir = os.path.join(tmp, "home")
            os.makedirs(bin_dir)
            os.makedirs(home_dir)
            self.write_executable(
                os.path.join(bin_dir, "ssh"),
                "#!/bin/sh\n"
                "host=$7\nremote=$8\n"
                'case "$host:$remote" in\n'
                '  "$EXISTING_HOST":*"$EXISTING_CLUSTER"*) printf "EXISTS\\n" ;;\n'
                '  *) printf "ABSENT\\n" ;;\n'
                "esac\n",
            )
            self.write_executable(os.path.join(bin_dir, "sleep"), "#!/bin/sh\nexit 0\n")
            env = dict(os.environ)
            env.update(
                {
                    "PATH": bin_dir + os.pathsep + env.get("PATH", ""),
                    "HOME": home_dir,
                    "EXISTING_HOST": existing_host,
                    "EXISTING_CLUSTER": existing_cluster,
                }
            )
            build_script = os.path.join(HERE, "..", "isolated", "build-5433.sh")
            result = subprocess.run(
                ["/bin/bash", build_script],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            secrets_dir = os.path.join(home_dir, ".cache", "jammy-hadr-5433")
            return result, os.path.exists(secrets_dir)

    def test_build_refuses_existing_temporary_config_before_creating_secrets(self):
        for host, cluster in (("db-a1", "hadr5433"), ("db-a2", "hadr5434")):
            with self.subTest(host=host, cluster=cluster):
                result, secrets_created = self.run_build_with_existing_config(
                    host, cluster
                )
                self.assertEqual(result.returncode, 3, result.stderr)
                self.assertIn("TEMP_CONFIG_DIR_EXISTS", result.stderr)
                self.assertIn(f"/etc/postgresql/17/{cluster}", result.stderr)
                self.assertFalse(secrets_created)

    def run_node_destroy(self, cluster, port):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = os.path.join(tmp, "bin")
            trace = os.path.join(tmp, "trace")
            os.makedirs(bin_dir)
            self.write_executable(
                os.path.join(bin_dir, "id"),
                "#!/bin/sh\n[ \"$1\" = -u ] || exit 92\nprintf '0\\n'\n",
            )
            self.write_executable(
                os.path.join(bin_dir, "pg_lsclusters"),
                "#!/bin/sh\n"
                'printf "Ver Cluster Port Status Owner Data directory Log file\\n"\n'
                'printf "17 %s %s down postgres /var/lib/postgresql/17/%s /var/log/postgresql/postgresql-17-%s.log\\n" "$TEST_CLUSTER" "$TEST_PORT" "$TEST_CLUSTER" "$TEST_CLUSTER"\n',
            )
            self.write_executable(
                os.path.join(bin_dir, "pg_dropcluster"),
                '#!/bin/sh\nprintf \'pg_dropcluster %s\\n\' "$*" >> "$TRACE"\nexit 0\n',
            )
            self.write_executable(
                os.path.join(bin_dir, "rm"),
                '#!/bin/sh\nprintf \'rm %s\\n\' "$*" >> "$TRACE"\nexit 0\n',
            )
            common_script = os.path.join(HERE, "..", "common.sh")
            node_script = os.path.join(HERE, "..", "isolated", "node5433.sh")
            with open(common_script, encoding="utf-8") as f:
                common_text = f.read()
            with open(node_script, encoding="utf-8") as f:
                node_text = f.read()
            env = dict(os.environ)
            env.update(
                {
                    "PATH": bin_dir + os.pathsep + env.get("PATH", ""),
                    "TEST_CLUSTER": cluster,
                    "TEST_PORT": str(port),
                    "TRACE": trace,
                }
            )
            result = subprocess.run(
                ["/bin/bash", "-s", "--", "destroy", cluster, str(port)],
                input=common_text + "\n" + node_text,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            if os.path.exists(trace):
                with open(trace, encoding="utf-8") as f:
                    trace_text = f.read()
            else:
                trace_text = ""
            return result, trace_text

    def test_destroy_removes_only_temporary_config_after_cluster_drop(self):
        for cluster, port in (("hadr5433", 5433), ("hadr5434", 5434)):
            with self.subTest(cluster=cluster):
                result, trace = self.run_node_destroy(cluster, port)
                conf_path = f"/etc/postgresql/17/{cluster}"
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"pg_dropcluster 17 {cluster} --stop", trace)
                self.assertIn(f"rm -rf {conf_path}", trace)
                self.assertLess(
                    trace.index("pg_dropcluster"), trace.index(f"rm -rf {conf_path}")
                )
                self.assertNotIn("/etc/postgresql/17/main", trace)

    def test_destroy_name_guard_rejects_main_before_any_drop_or_remove(self):
        result, trace = self.run_node_destroy("main", 5432)
        self.assertEqual(result.returncode, 2)
        self.assertIn("refusing cluster main port 5432", result.stderr)
        self.assertEqual(trace, "")


class PatroniRevertSyncModeTest(unittest.TestCase):
    @staticmethod
    def write_executable(path, contents):
        with open(path, "w", encoding="utf-8") as f:
            f.write(contents)
        os.chmod(path, 0o755)

    @staticmethod
    def cluster_rows(db_main_role):
        db_a1_role = "Replica" if db_main_role == "Sync Standby" else "Sync Standby"
        return [
            {
                "Member": "db_a1",
                "Role": db_a1_role,
                "State": "streaming",
                "TL": 3,
            },
            {
                "Member": "db_a2",
                "Role": "Leader",
                "State": "running",
                "TL": 3,
            },
            {
                "Member": "db_main",
                "Role": db_main_role,
                "State": "streaming",
                "TL": 3,
            },
        ]

    def run_revert(self, db_main_role, edit_config_fails=False):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = os.path.join(tmp, "bin")
            os.makedirs(bin_dir)
            initial_json = os.path.join(tmp, "initial.json")
            after_json = os.path.join(tmp, "after.json")
            trace = os.path.join(tmp, "patronictl.trace")
            with open(initial_json, "w", encoding="utf-8") as f:
                json.dump(self.cluster_rows(db_main_role), f)
            with open(after_json, "w", encoding="utf-8") as f:
                json.dump(
                    [
                        {
                            "Member": "db_a1",
                            "Role": "Sync Standby",
                            "State": "streaming",
                            "TL": 3,
                        },
                        {
                            "Member": "db_a2",
                            "Role": "Replica",
                            "State": "streaming",
                            "TL": 3,
                        },
                        {
                            "Member": "db_main",
                            "Role": "Leader",
                            "State": "running",
                            "TL": 3,
                        },
                    ],
                    f,
                )
            self.write_executable(
                os.path.join(bin_dir, "patronictl"),
                "#!/bin/sh\n"
                'case "$1" in\n'
                '  list) printf "list\\n" >> "$TRACE"; '
                'if grep -qx switchover "$TRACE"; then cat "$AFTER_JSON"; '
                'else cat "$INITIAL_JSON"; fi ;;\n'
                '  edit-config) printf "edit-config\\n" >> "$TRACE"; '
                '[ "$2" = "--force" ] && [ "$3" = "-s" ] && '
                '[ "$4" = "synchronous_mode=false" ] || exit 92; '
                '[ "$EDIT_CONFIG_FAILS" = 0 ] || exit 1 ;;\n'
                '  show-config) printf "show-config\\n" >> "$TRACE"; '
                'printf "synchronous_mode: false\\n" ;;\n'
                '  switchover) printf "switchover\\n" >> "$TRACE"; '
                '[ "$2" = "--candidate" ] && [ "$3" = "db_main" ] && '
                '[ "$4" = "--force" ] || exit 93 ;;\n'
                '  *) printf "unexpected patronictl call: %s\\n" "$*" >&2; exit 94 ;;\n'
                "esac\n",
            )
            self.write_executable(
                os.path.join(bin_dir, "ssh"),
                "#!/bin/sh\n"
                "while [ $# -gt 0 ]; do\n"
                '  if [ "$1" = "-o" ]; then shift 2; else host=$1; shift; break; fi\n'
                "done\n"
                "remote=${1:-}\n"
                'case "$remote" in\n'
                '  *"systemctl is-active --quiet jammy-hadr-patroni-5433.service"*) '
                '[ "$host" = db-main ] && exit 1 || exit 0 ;;\n'
                '  *patronictl*" list -f json"*) '
                'exec "$PATRONICTL_STUB" list -f json ;;\n'
                '  *patronictl*" edit-config --force -s synchronous_mode=false"*) '
                'exec "$PATRONICTL_STUB" edit-config --force -s synchronous_mode=false ;;\n'
                '  *patronictl*" show-config"*) exec "$PATRONICTL_STUB" show-config ;;\n'
                '  *patronictl*" switchover --candidate db_main --force"*) '
                'exec "$PATRONICTL_STUB" switchover --candidate db_main --force ;;\n'
                '  *"show synchronous_standby_names"*) printf "ANY 1 (db_a1, db_a2)\\n" ;;\n'
                "  *pg_stat_replication*) "
                'printf "db_a1:streaming:quorum,db_a2:streaming:quorum,db_b2:streaming:async\\n" ;;\n'
                '  *"sudo bash -s -- "*) printf "NODE_OK\\n" ;;\n'
                '  *) printf "unexpected ssh command host=%s remote=%s\\n" "$host" "$remote" >&2; exit 91 ;;\n'
                "esac\n",
            )
            env = dict(os.environ)
            env.update(
                {
                    "PATH": bin_dir + os.pathsep + env.get("PATH", ""),
                    "PATRONICTL_STUB": os.path.join(bin_dir, "patronictl"),
                    "TRACE": trace,
                    "INITIAL_JSON": initial_json,
                    "AFTER_JSON": after_json,
                    "EDIT_CONFIG_FAILS": "1" if edit_config_fails else "0",
                }
            )
            revert_script = os.path.join(HERE, "revert.sh")
            result = subprocess.run(
                ["/bin/bash", revert_script, "--port", "5433"],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            if os.path.exists(trace):
                with open(trace, encoding="utf-8") as f:
                    trace_text = f.read()
            else:
                trace_text = ""
            return result, trace_text.splitlines()

    def test_sync_standby_db_main_skips_edit_config_before_switchover(self):
        result, calls = self.run_revert("Sync Standby")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("switchover", calls)
        self.assertNotIn("edit-config", calls)
        self.assertNotIn("show-config", calls)

    def test_replica_db_main_disables_sync_mode_before_switchover(self):
        result, calls = self.run_revert("Replica")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("edit-config", calls)
        self.assertLess(calls.index("edit-config"), calls.index("switchover"))
        self.assertLess(calls.index("show-config"), calls.index("switchover"))

    def test_edit_config_failure_exits_four_without_switchover(self):
        result, calls = self.run_revert("Replica", edit_config_fails=True)
        self.assertEqual(result.returncode, 4, result.stderr)
        self.assertIn("edit-config", calls)
        self.assertNotIn("switchover", calls)


if __name__ == "__main__":
    unittest.main()
