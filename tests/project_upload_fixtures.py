"""Secure only newly owned S5 test roots; never production filesystem ACLs."""
from pathlib import Path
import os
import subprocess

CODE = Path(__file__).resolve().parents[1]
BASE = CODE / ".cache" / "s5-project-tests"


def secure_owned_root(path):
    path = Path(path).resolve(strict=True)
    base = BASE.resolve(strict=True)
    if path == base or not path.is_relative_to(base) or path.is_symlink():
        raise ValueError("S5_TEST_ROOT_OUTSIDE_FIXTURE")
    if os.name != "nt":
        path.chmod(0o700)
        return
    # Protected DACL for this owned fixture only. No changes to cache parent,
    # existing project roots, production paths or account/login policies.
    command = ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
        "$ErrorActionPreference='Stop'; $p='" + str(path).replace("'", "''") + "'; "
        "$sid=[Security.Principal.WindowsIdentity]::GetCurrent().User.Value; "
        "$acl=[Security.AccessControl.DirectorySecurity]::new(); "
        "$acl.SetSecurityDescriptorSddlForm('D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;'+$sid+')',[Security.AccessControl.AccessControlSections]::Access); "
        "[IO.Directory]::SetAccessControl($p,$acl)"]
    result = subprocess.run(command, capture_output=True, timeout=20,
                            creationflags=subprocess.CREATE_NO_WINDOW)
    if result.returncode:
        raise ValueError("S5_TEST_ROOT_ACL_FAILED")
