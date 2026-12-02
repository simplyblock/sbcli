import subprocess

TIMED_OUT = 124


def run_command(cmd, timeout=None):
    """Run ``cmd`` and return ``(stdout, stderr, returncode)``.

    With ``timeout`` (seconds) a command that has not finished by then is
    killed and reported with return code TIMED_OUT, as timeout(1) does: a
    command that reads a device hangs for as long as the device does not
    answer."""
    try:
        process = subprocess.Popen(
            cmd.split(), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            return "", f"timed out after {timeout}s", TIMED_OUT
        return stdout.strip().decode("utf-8"), stderr.strip(), process.returncode
    except Exception as e:
        return "", str(e), 1

