"""Run the three database tests on an isolated disposable PostgreSQL instance."""
import subprocess
import time


def docker(*args):
    subprocess.run(["docker", *args], check=True)


image = "lakewatch:postgres-test"
docker("build", "--target", "postgres-test", "-t", image, ".")
# No host ports or mounted data. Only the test container shares this network namespace.
db = subprocess.check_output([
    "docker", "run", "--rm", "-d", "--network", "none",
    "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:17-alpine"
], text=True).strip()
try:
    for _ in range(60):
        if subprocess.run(["docker", "exec", db, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "postgres"]).returncode == 0:
            break
        time.sleep(0.5)
    else:
        raise SystemExit("Test PostgreSQL did not become ready")
    env = []
    for suffix, name in [("", "lw_test"), ("CAP_", "lw_cap"), ("UI_", "lw_ui")]:
        docker("exec", db, "createdb", "-U", "postgres", name)
        env.extend(["-e", f"LAKEWATCH_TEST_{suffix}POSTGRES=postgres://postgres@127.0.0.1/{name}"])
    docker("run", "--rm", "--network", f"container:{db}", *env, image)
finally:
    docker("stop", db)
