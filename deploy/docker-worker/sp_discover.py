#!/usr/bin/env python3
import base64, errno, getpass, glob, io, json, os, platform, shlex, shutil, socket, subprocess, sys, tempfile, time, zipfile

KEY_PIP_PKGS = (
    "requests", "httpx", "aiohttp", "curl_cffi", "fastapi", "uvicorn",
    "playwright", "selenium", "DrissionPage", "scrapy", "parsel", "lxml",
    "beautifulsoup4", "pyexecjs", "pydantic", "psycopg", "redis",
    "cryptography", "pandas", "numpy",
)

PY_PROBE_SNIPPET = (
    "import json, sys\n"
    "pkgs = []\n"
    "all_pkgs = []\n"
    "try:\n"
    "    import importlib.metadata as md\n"
    "    by_low = {d.metadata['Name'].lower().replace('-', '_'): (d.metadata['Name'], d.version) for d in md.distributions() if d.metadata and d.metadata.get('Name')}\n"
    "    for k in " + repr(KEY_PIP_PKGS) + ":\n"
    "        hit = by_low.get(k.lower().replace('-', '_'))\n"
    "        if hit: pkgs.append(hit[0] + '==' + hit[1])\n"
    "    all_pkgs = sorted(n + '==' + str(v or 'installed') for n, v in by_low.values())[:300]\n"
    "except Exception:\n"
    "    pass\n"
    "print(json.dumps({'version': sys.version.split()[0], 'executable': sys.executable, 'prefix': sys.prefix, 'packages': pkgs[:12], 'all_packages': all_pkgs}))\n"
)

def scan_host():
    is_win = os.name == "nt"
    excl_file = os.path.join(os.environ.get("TEMP") or "/var/tmp", ".spiderpro-excluded-runtimes.json")
    local_excluded = set()
    if os.path.isfile(excl_file):
        try:
            with open(excl_file, "r", encoding="utf-8") as ef:
                for ep in (json.load(ef) or []):
                    local_excluded.add(os.path.normcase(os.path.normpath(str(ep))))
        except Exception:
            pass
    py_cands = []
    if sys.executable:
        py_cands.append(sys.executable)
    if is_win:
        prog_data = os.environ.get("ProgramData") or r"C:\ProgramData"
        prog_files = os.environ.get("ProgramFiles") or r"C:\Program Files"
        sys_drive = os.environ.get("SystemDrive") or "C:"
        win_pats = [
            os.path.join(prog_data, "miniconda3", "python.exe"),
            os.path.join(prog_data, "miniconda3", "envs", "*", "python.exe"),
            os.path.join(prog_data, "anaconda3", "python.exe"),
            os.path.join(prog_data, "anaconda3", "envs", "*", "python.exe"),
            sys_drive + r"\Python*\python.exe",
            os.path.join(prog_files, "Python*", "python.exe"),
            sys_drive + r"\CrawlerEnvs\*\Scripts\python.exe",
            sys_drive + r"\CrawlerWorker\envs\*\Scripts\python.exe",
        ]
        custom_envs_dir = os.environ.get("SPIDERPRO_ENVS_DIR") or os.environ.get("MANAGED_ENVS_DIR")
        if custom_envs_dir:
            win_pats.append(os.path.join(custom_envs_dir, "*", "Scripts", "python.exe"))
        users_root = os.path.join(sys_drive + "\\", "Users")
        for u_dir in glob.glob(os.path.join(users_root, "*")):
            if os.path.basename(u_dir).lower() in ("all users", "default", "default user", "public"):
                continue
            win_pats.extend([
                os.path.join(u_dir, "miniconda3", "python.exe"),
                os.path.join(u_dir, "miniconda3", "envs", "*", "python.exe"),
                os.path.join(u_dir, "AppData", "Local", "Programs", "Python", "Python*", "python.exe"),
            ])
        for pat in win_pats:
            py_cands.extend(glob.glob(pat))
    else:
        home_dir = os.path.expanduser("~")
        lin_pats = [
            "/usr/bin/python3",
            "/usr/local/bin/python3",
            os.path.join(home_dir, "miniconda3/bin/python"),
            os.path.join(home_dir, "miniconda3/envs/*/bin/python"),
            os.path.join(home_dir, "anaconda3/bin/python"),
            os.path.join(home_dir, "anaconda3/envs/*/bin/python"),
            "/opt/miniconda3/bin/python",
            "/opt/miniconda3/envs/*/bin/python",
            "/opt/conda/bin/python",
            "/opt/conda/envs/*/bin/python",
            "/opt/python/*/bin/python3",
            "/home/*/miniconda3/bin/python",
            "/home/*/miniconda3/envs/*/bin/python",
            "/home/crawler-envs/*/bin/python",
            "/opt/crawler-envs/*/bin/python",
            "/data/envs/*/bin/python",
        ]
        custom_envs_dir = os.environ.get("SPIDERPRO_ENVS_DIR") or os.environ.get("MANAGED_ENVS_DIR")
        if custom_envs_dir:
            lin_pats.append(os.path.join(custom_envs_dir, "*/bin/python"))
        for pat in lin_pats:
            py_cands.extend(glob.glob(pat))
    for w in ("python3", "python"):
        wp = shutil.which(w)
        if wp and (not is_win or "windowsapps" not in wp.lower()):
            py_cands.append(wp)

    seen_cands = set()
    ordered_py_cands = []
    for c in py_cands:
        if not c or not os.path.isfile(c):
            continue
        if is_win and "windowsapps" in c.lower():
            continue
        if not is_win and not os.access(c, os.X_OK):
            continue
        if c.endswith("-config"):
            continue
        if is_win and c.upper().endswith(".EXE"):
            c = c[:-4] + ".exe"
        nc = os.path.normcase(os.path.normpath(c))
        if nc not in seen_cands:
            seen_cands.add(nc)
            ordered_py_cands.append(os.path.normpath(c))

    no_win = getattr(subprocess, "CREATE_NO_WINDOW", 0) if is_win else 0
    pythons = []
    seen_py_keys = set()
    for c in ordered_py_cands:
        try:
            if os.path.normcase(os.path.normpath(c)) in local_excluded:
                continue
            proc = subprocess.run([c, "-c", PY_PROBE_SNIPPET], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=5, creationflags=no_win)
            if proc.returncode != 0 or not (proc.stdout or "").strip():
                continue
            info = json.loads(proc.stdout.strip().splitlines()[-1])
            ver = str(info.get("version") or "").strip()
            prefix = str(info.get("prefix") or "").strip()
            if not ver:
                continue
            real_pref = os.path.normcase(os.path.realpath(prefix or c))
            dedup_k = (real_pref, ver)
            if dedup_k in seen_py_keys:
                continue
            seen_py_keys.add(dedup_k)
            low_p = c.replace("\\", "/").lower()
            is_self_rt = bool(sys.executable and os.path.normcase(os.path.realpath(c)) == os.path.normcase(os.path.realpath(sys.executable)))
            if "/envs/" in low_p and ("miniconda" in low_p or "anaconda" in low_p or "/conda/" in low_p):
                env_seg = low_p.split("/envs/", 1)[1].split("/", 1)[0]
                tag = "conda-" + env_seg
                kind_label = "Conda 虚拟环境 (" + env_seg + ")"
            elif "crawlerenvs" in low_p or "crawler-envs" in low_p or "/data/envs/" in low_p or "/envs/" in low_p:
                tag = "venv"
                kind_label = "独立虚拟环境"
            elif is_self_rt and low_p not in ("/usr/bin/python3", "/usr/local/bin/python3") and "miniconda" not in low_p:
                tag = "runtime"
                kind_label = "平台服务运行环境"
            elif "miniconda" in low_p or "anaconda" in low_p or "/conda/" in low_p:
                tag = "miniconda"
                kind_label = "Miniconda Base 环境"
            else:
                tag = "system"
                kind_label = "系统基础 Python"
            pythons.append({
                "path": c,
                "resolved_path": os.path.realpath(c),
                "prefix": prefix,
                "version": ver,
                "tag": tag,
                "kind_label": kind_label,
                "packages": list(info.get("packages") or []),
                "all_packages": list(info.get("all_packages") or []),
            })
        except Exception:
            pass

    node_cands = []
    if is_win:
        sys_drive = os.environ.get("SystemDrive") or "C:"
        prog_files = os.environ.get("ProgramFiles") or r"C:\Program Files"
        prog_data = os.environ.get("ProgramData") or r"C:\ProgramData"
        for pat in [
            sys_drive + r"\nvm4w\nodejs\node.exe",
            os.path.join(prog_files, "nodejs", "node.exe"),
            sys_drive + r"\Users\*\AppData\Roaming\nvm\v*\node.exe",
            sys_drive + r"\Users\*\AppData\Local\nvm\v*\node.exe",
            os.path.join(prog_data, "nvm", "v*", "node.exe"),
        ]:
            node_cands.extend(glob.glob(pat))
    else:
        home_dir = os.path.expanduser("~")
        nvm_dir = os.environ.get("NVM_DIR") or os.path.join(home_dir, ".nvm")
        for pat in [
            "/usr/bin/node",
            "/usr/local/bin/node",
            os.path.join(nvm_dir, "versions/node/*/bin/node"),
            "/home/*/.nvm/versions/node/*/bin/node",
            "/opt/node*/bin/node",
            "/usr/local/node*/bin/node",
        ]:
            node_cands.extend(glob.glob(pat))
    wn = shutil.which("node")
    if wn:
        node_cands.append(wn)

    nodes = []
    seen_node_keys = set()
    for nc_raw in node_cands:
        if not nc_raw or not os.path.isfile(nc_raw):
            continue
        if not is_win and not os.access(nc_raw, os.X_OK):
            continue
        if is_win and nc_raw.upper().endswith(".EXE"):
            nc_raw = nc_raw[:-4] + ".exe"
        np_clean = os.path.normpath(nc_raw)
        if os.path.normcase(np_clean) in local_excluded:
            continue
        try:
            proc = subprocess.run(
                [np_clean, "-e", "console.log(JSON.stringify({version:process.version.replace(/^v/,''),execPath:process.execPath}))"],
                capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=5, creationflags=no_win,
            )
            if proc.returncode != 0 or not (proc.stdout or "").strip():
                continue
            ninfo = json.loads(proc.stdout.strip().splitlines()[-1])
            nver = str(ninfo.get("version") or "").strip()
            if not nver:
                continue
            real_np = os.path.normcase(os.path.realpath(ninfo.get("execPath") or np_clean))
            if (real_np, nver) in seen_node_keys:
                continue
            seen_node_keys.add((real_np, nver))
            npm_ver = ""
            for cand_dir in (os.path.dirname(np_clean), os.path.dirname(os.path.realpath(ninfo.get("execPath") or np_clean))):
                npm_bin = os.path.join(cand_dir, "npm.cmd" if is_win else "npm")
                if os.path.isfile(npm_bin):
                    try:
                        sub_env = dict(os.environ)
                        sub_env["PATH"] = cand_dir + os.pathsep + sub_env.get("PATH", "")
                        sub_env.setdefault("PYTHONUTF8", "1")
                        sub_env.setdefault("PYTHONIOENCODING", "utf-8")
                        npm_p = subprocess.run([npm_bin, "--version"], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=5, env=sub_env, creationflags=no_win)
                        if npm_p.returncode == 0 and (npm_p.stdout or "").strip():
                            npm_ver = npm_p.stdout.strip().splitlines()[-1].strip()
                            break
                    except Exception:
                        pass
            nodes.append({
                "path": np_clean,
                "resolved_path": os.path.realpath(np_clean),
                "version": nver,
                "npm_version": npm_ver,
            })
        except Exception:
            pass

    return {
        "os": "windows" if is_win else "linux",
        "arch": "arm64" if "arm" in platform.machine().lower() or "aarch64" in platform.machine().lower() else "amd64",
        "hostname": socket.gethostname(),
        "pythons": pythons,
        "nodes": nodes,
    }

def uninstall_isolated_dir(target_dir):
    if not target_dir:
        return {"removed": False, "reason": "EMPTY_TARGET"}
    norm = os.path.normpath(os.path.abspath(target_dir))
    excl_file = os.path.join(os.environ.get("TEMP") or "/var/tmp", ".spiderpro-excluded-runtimes.json")
    low = norm.replace("\\", "/").rstrip("/").lower()
    parts = [p for p in low.split("/") if p]
    forbidden = {
        "", "/", "usr", "usr/bin", "usr/local", "bin", "sbin", "lib", "lib64", "etc", "var", "opt", "home", "root",
        "c:", "c:/windows", "c:/program files", "c:/program files (x86)", "c:/programdata", "c:/users",
    }
    if len(parts) < 2 or low in forbidden:
        return {"removed": False, "reason": "FORBIDDEN_ROOT"}
    is_managed_isolated = any(
        seg in low for seg in (
            "/opt/python/", "/crawler-envs/", "/crawlerenvs/", "/data/envs/", "crawlerworker/envs",
            "/miniconda3/envs/", "/anaconda3/envs/",
        )
    ) or (len(parts) >= 3 and parts[-2] == "envs")
    if not is_managed_isolated:
        return {"removed": False, "reason": "RUNTIME_PATH_NOT_MANAGED", "target_dir": norm}
    if sys.executable:
        self_real = os.path.normcase(os.path.realpath(sys.executable))
        targ_real = os.path.normcase(os.path.realpath(norm))
        if self_real == targ_real or self_real.startswith(targ_real + os.sep):
            return {"removed": False, "reason": "SELF_RUNTIME_PROTECTED"}
    try:
        if not os.path.exists(norm):
            removed = True
        else:
            shutil.rmtree(norm)
            removed = not os.path.exists(norm)
    except FileNotFoundError:
        removed = not os.path.exists(norm)
    except OSError as exc:
        return {
            "removed": False,
            "reason": "FILESYSTEM_READ_ONLY" if exc.errno == errno.EROFS else "RUNTIME_UNINSTALL_FAILED",
            "target_dir": norm,
        }
    if removed:
        try:
            cur_ex = []
            if os.path.isfile(excl_file):
                with open(excl_file, "r", encoding="utf-8") as ef:
                    cur_ex = list(json.load(ef) or [])
            if norm not in cur_ex:
                cur_ex.append(norm)
                with open(excl_file, "w", encoding="utf-8") as ef:
                    json.dump(cur_ex, ef)
        except Exception:
            pass
    return {"removed": removed, "already_absent": not os.path.exists(norm), "target_dir": norm}

def _split_shell_tokens(cmd_clean):
    if '"' in cmd_clean or "'" in cmd_clean:
        try:
            return shlex.split(cmd_clean)
        except ValueError:
            pass
    return cmd_clean.split()

def _mask_env_value(key, val):
    up = str(key).upper()
    if any(s in up for s in ("SECRET", "PASSWORD", "TOKEN", "KEY", "PASS", "AUTH", "CREDENTIAL")):
        return "\u2022\u2022\u2022\u2022\u2022\u2022\u2022\u2022"
    return val

def _resolve_node_npm(node_path):
    if node_path:
        nd = os.path.dirname(node_path)
        for cand in (("npm.cmd", "npm.exe", "npm") if os.name == "nt" else ("npm",)):
            p = os.path.join(nd, cand)
            if os.path.isfile(p):
                return p
    return shutil.which("npm") or "npm"

def _infer_worker_install_dir(py_path=""):
    inst_env = (os.environ.get("INSTALL_DIR") or "").strip()
    if inst_env and os.path.isdir(inst_env):
        return os.path.abspath(inst_env)
    envs_env = (os.environ.get("MANAGED_ENVS_DIR") or os.environ.get("SPIDERPRO_ENVS_DIR") or "").strip()
    if envs_env:
        parent = os.path.dirname(os.path.abspath(envs_env.rstrip("/\\")))
        if parent and os.path.isdir(parent):
            return parent
    seeds = [os.path.abspath(os.getcwd())]
    script_f = globals().get("__file__")
    if script_f:
        seeds.append(os.path.dirname(os.path.abspath(script_f)))
    if py_path:
        seeds.append(os.path.abspath(py_path))
    for seed in seeds:
        cur = seed
        for _ in range(8):
            if not cur:
                break
            if os.path.isdir(os.path.join(cur, "envs")) and (os.path.isdir(os.path.join(cur, "projects")) or os.path.isdir(os.path.join(cur, "runs"))):
                return cur
            parent = os.path.dirname(cur)
            if parent == cur:
                break
            cur = parent
    if os.path.isdir("/data/envs"):
        return "/data"
    return ""

def _exec_debug_bundle(bundle):
    is_win = os.name == "nt"
    no_win = getattr(subprocess, "CREATE_NO_WINDOW", 0) if is_win else 0
    eff_timeout = max(1, min(600, int(bundle.get("timeout_sec") or 25)))
    py_path = str(bundle.get("python_path") or "").strip()
    nd_path = str(bundle.get("node_path") or "").strip()
    raw_argv = [str(x) for x in (bundle.get("argv") or []) if str(x)]
    if not raw_argv:
        raw_argv = ["python", "main.py"]
    head = raw_argv[0].lower()
    if head in ("python", "python3"):
        real_bin = py_path if (py_path and os.path.isfile(py_path)) else (sys.executable or shutil.which("python3") or shutil.which("python") or "")
    elif head == "node":
        real_bin = nd_path if (nd_path and os.path.isfile(nd_path)) else (shutil.which("node") or "")
    else:
        return {"executed": False, "reason": "SHELL_COMMAND_FORBIDDEN"}
    if not real_bin:
        return {"executed": False, "reason": "EXECUTABLE_NOT_FOUND"}
    argv = [real_bin, *raw_argv[1:]]
    zip_bytes = b""
    bfile = os.path.basename(str(bundle.get("bundle_file") or "").strip())
    if bfile:
        script_f = globals().get("__file__")
        b_cands = ([os.path.join(os.path.dirname(os.path.abspath(script_f)), bfile)] if script_f else []) + [os.path.abspath(bfile)]
        for cand_p in b_cands:
            if os.path.isfile(cand_p):
                with open(cand_p, "rb") as zfh:
                    zip_bytes = zfh.read()
                break
    elif bundle.get("bundle_zip_b64"):
        zip_bytes = base64.b64decode(str(bundle["bundle_zip_b64"]).encode("ascii"))
    inst_dir = _infer_worker_install_dir(py_path)
    tmp_parent = None
    if inst_dir:
        runs_d = os.path.join(inst_dir, "runs")
        if os.path.isdir(runs_d) and os.access(runs_d, os.W_OK):
            tmp_parent = runs_d
    sub_env = dict(os.environ)
    for ek, ev in (bundle.get("env_vars") or {}).items():
        ks = str(ek).strip()
        if ks and "\x00" not in ks and "=" not in ks:
            sub_env[ks] = str(ev)
    extra_dirs = []
    if os.path.isfile(real_bin):
        extra_dirs.append(os.path.dirname(real_bin))
    if py_path and os.path.isfile(py_path):
        extra_dirs.append(os.path.dirname(py_path))
    if nd_path and os.path.isfile(nd_path):
        extra_dirs.append(os.path.dirname(nd_path))
    if extra_dirs:
        sub_env["PATH"] = os.pathsep.join(dict.fromkeys(extra_dirs)) + os.pathsep + sub_env.get("PATH", "")
    if inst_dir and os.path.isdir(os.path.join(inst_dir, "node_modules")):
        nm_dir = os.path.join(inst_dir, "node_modules")
        sub_env["NODE_PATH"] = nm_dir + (os.pathsep + sub_env["NODE_PATH"] if sub_env.get("NODE_PATH") else "")
    t0 = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix="tp-dbg-", dir=tmp_parent) as tmpd:
        real_root = os.path.realpath(tmpd)
        if zip_bytes:
            with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
                for zinfo in zf.infolist():
                    if zinfo.is_dir():
                        continue
                    rel_n = zinfo.filename.replace("\\", "/").lstrip("/")
                    if not rel_n or ".." in rel_n.split("/"):
                        continue
                    dest = os.path.realpath(os.path.join(real_root, *rel_n.split("/")))
                    if os.path.commonpath([real_root, dest]) != real_root:
                        continue
                    os.makedirs(os.path.dirname(dest), exist_ok=True)
                    with open(dest, "wb") as out_f:
                        out_f.write(zf.read(zinfo.filename))
        sub_cwd = str(bundle.get("workdir") or "").strip().strip("/\\")
        exec_cwd = real_root
        if sub_cwd and ".." not in sub_cwd.replace("\\", "/").split("/"):
            cand_cwd = os.path.realpath(os.path.join(real_root, *sub_cwd.replace("\\", "/").split("/")))
            if os.path.commonpath([real_root, cand_cwd]) == real_root and os.path.isdir(cand_cwd):
                exec_cwd = cand_cwd
        try:
            proc = subprocess.run(
                argv, cwd=exec_cwd, env=sub_env,
                capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=eff_timeout, creationflags=no_win,
            )
            dur_ms = int(round((time.perf_counter() - t0) * 1000))
            return {
                "executed": True,
                "exit_code": int(proc.returncode),
                "stdout": (proc.stdout or "")[:32768],
                "stderr": (proc.stderr or "")[:32768],
                "output": ((proc.stdout or "") + (proc.stderr or ""))[:32768],
                "interpreter": real_bin,
                "duration_ms": dur_ms,
            }
        except subprocess.TimeoutExpired as tex:
            dur_ms = int(round((time.perf_counter() - t0) * 1000))
            s_out = tex.stdout.decode("utf-8", "replace") if isinstance(tex.stdout, bytes) else (tex.stdout or "")
            return {
                "executed": True,
                "exit_code": 124,
                "timed_out": True,
                "stdout": s_out[:16384],
                "stderr": f"[TIMEOUT] \u5728\u7ebf\u8c03\u8bd5\u8fd0\u884c\u8d85\u8fc7 {eff_timeout} \u79d2\u4e0a\u9650\uff0c\u5df2\u5b89\u5168\u7ec8\u6b62\u3002",
                "output": s_out[:16384],
                "interpreter": real_bin,
                "duration_ms": dur_ms,
            }

def _exec_offline_pkg(off_spec):
    is_win = os.name == "nt"
    no_win = getattr(subprocess, "CREATE_NO_WINDOW", 0) if is_win else 0
    fname = os.path.basename(str(off_spec.get("filename") or "").strip())
    if not fname or not fname.endswith((".whl", ".tar.gz", ".tgz", ".zip")):
        return {"executed": False, "reason": "INVALID_OFFLINE_PKG"}
    py_path = str(off_spec.get("python_path") or "").strip()
    nd_path = str(off_spec.get("node_path") or "").strip()
    pypi_index = str(off_spec.get("pypi_index_url") or "").strip()
    eff_timeout = max(10, min(300, int(off_spec.get("timeout_sec") or 180)))
    raw_bytes = b""
    pfile = os.path.basename(str(off_spec.get("package_file") or "").strip())
    if pfile:
        script_f = globals().get("__file__")
        p_cands = ([os.path.join(os.path.dirname(os.path.abspath(script_f)), pfile)] if script_f else []) + [os.path.abspath(pfile)]
        for cand_p in p_cands:
            if os.path.isfile(cand_p):
                with open(cand_p, "rb") as pfh:
                    raw_bytes = pfh.read()
                break
    elif off_spec.get("content_b64"):
        raw_bytes = base64.b64decode(str(off_spec["content_b64"]).encode("ascii"))
    if not raw_bytes:
        return {"executed": False, "reason": "EMPTY_OFFLINE_PKG"}
    inst_dir = _infer_worker_install_dir(py_path)
    sub_env = dict(os.environ)
    for ek, ev in ((off_spec or {}).get("env_vars") or {}).items():
        ks = str(ek).strip()
        if ks and "\x00" not in ks and "=" not in ks:
            sub_env[ks] = str(ev)
    sub_env.setdefault("PYTHONUTF8", "1")
    sub_env.setdefault("PYTHONIOENCODING", "utf-8")
    extra_dirs = [os.path.dirname(p) for p in (py_path, nd_path) if p and os.path.isfile(p)]
    if extra_dirs:
        sub_env["PATH"] = os.pathsep.join(extra_dirs) + os.pathsep + sub_env.get("PATH", "")
    with tempfile.TemporaryDirectory(prefix="tp-offpkg-") as tmpd:
        pkg_path = os.path.join(tmpd, fname)
        with open(pkg_path, "wb") as out_f:
            out_f.write(raw_bytes)
        if fname.endswith(".tgz"):
            npm_bin = _resolve_node_npm(nd_path)
            proc = subprocess.run([npm_bin, "install", "-g", pkg_path], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=eff_timeout, env=sub_env, creationflags=no_win)
            rc = int(proc.returncode)
            out_txt = ((proc.stdout or "") + (proc.stderr or "")).strip()
            if inst_dir and os.access(inst_dir, os.W_OK):
                p2 = subprocess.run([npm_bin, "install", "--no-save", "--prefix", inst_dir, pkg_path], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=eff_timeout, env=sub_env, creationflags=no_win)
                if p2.returncode == 0 and rc != 0:
                    rc = 0
                    out_txt = ((p2.stdout or "") + (p2.stderr or "")).strip()
            return {"executed": True, "exit_code": rc, "output": out_txt[:16000]}
        real_py = py_path if (py_path and os.path.isfile(py_path)) else (sys.executable or shutil.which("python3") or shutil.which("python") or "python3")
        p1 = subprocess.run([real_py, "-m", "pip", "install", "--no-cache-dir", "--no-index", "--find-links", tmpd, pkg_path], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=eff_timeout, env=sub_env, creationflags=no_win)
        if p1.returncode == 0:
            return {"executed": True, "exit_code": 0, "output": ((p1.stdout or "") + (p1.stderr or "")).strip()[:16000]}
        pip_cmd = [real_py, "-m", "pip", "install", "--no-cache-dir"]
        if pypi_index:
            pip_cmd.extend(["-i", pypi_index])
            if pypi_index.lower().startswith("http://"):
                from urllib.parse import urlparse as _up
                _h = (_up(pypi_index).hostname or "").strip()
                if _h:
                    pip_cmd.extend(["--trusted-host", _h])
        pip_cmd.append(pkg_path)
        p2 = subprocess.run(pip_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=eff_timeout, env=sub_env, creationflags=no_win)
        return {"executed": True, "exit_code": int(p2.returncode), "output": ((p2.stdout or "") + (p2.stderr or "")).strip()[:16000]}

def run_shell_command(payload):
    if isinstance((payload or {}).get("debug_bundle"), dict):
        return _exec_debug_bundle(payload["debug_bundle"])
    if isinstance((payload or {}).get("offline_pkg"), dict):
        return _exec_offline_pkg(payload["offline_pkg"])
    raw_argv = (payload or {}).get("raw_argv")
    if isinstance(raw_argv, list) and len(raw_argv) >= 2:
        tokens = [str(x).strip() for x in raw_argv if str(x).strip()]
        if (not tokens or tokens[0].lower() not in {"pip", "npm"}
                or len(tokens) < 2 or tokens[1].lower() not in {"install", "uninstall"}
                or len(tokens) > 48
                or any(any(c in t for c in (";", "&", "|", "`", "$", "\n", "\r", "\x00")) or len(t) > 256 for t in tokens)):
            return {"executed": False, "reason": "SHELL_COMMAND_FORBIDDEN"}
        head_cmd = tokens[0].lower()
    else:
        cmd_clean = str((payload or {}).get("command") or "").strip()
        if not 1 <= len(cmd_clean) <= 512 or any(tok in cmd_clean for tok in ("&&", "||", ";", "|", "`", "$(", ">", "<", "\n", "\r")):
            return {"executed": False, "reason": "SHELL_COMMAND_FORBIDDEN"}
        tokens = _split_shell_tokens(cmd_clean)
        if not tokens:
            return {"executed": False, "reason": "SHELL_COMMAND_FORBIDDEN"}
        head_cmd = tokens[0].lower()
        if head_cmd not in {"pip", "python", "python3", "node", "npm", "env", "pwd", "whoami"}:
            return {"executed": False, "reason": "SHELL_COMMAND_FORBIDDEN"}
    workdir = str((payload or {}).get("workdir") or "").strip()[:256]
    if workdir and ("\x00" in workdir or any(ord(c) < 32 or ord(c) == 127 for c in workdir) or ".." in workdir.replace("\\", "/").split("/")):
        return {"executed": False, "reason": "SHELL_WORKDIR_INVALID"}
    eff_timeout = max(1, min(600, int((payload or {}).get("timeout_sec") or 120)))
    if workdir and not os.path.isdir(workdir):
        return {"executed": True, "exit_code": 2, "output": "[ERROR] \u5de5\u4f5c\u76ee\u5f55\u4e0d\u5b58\u5728: " + workdir}
    py_path = str((payload or {}).get("python_path") or "").strip()
    nd_path = str((payload or {}).get("node_path") or "").strip()
    sub_env = dict(os.environ)
    for ek, ev in ((payload or {}).get("env_vars") or {}).items():
        ks = str(ek).strip()
        if ks and "\x00" not in ks and "=" not in ks:
            sub_env[ks] = str(ev)
    sub_env.setdefault("PYTHONUTF8", "1")
    sub_env.setdefault("PYTHONIOENCODING", "utf-8")
    extra_dirs = []
    if py_path:
        extra_dirs.append(os.path.dirname(py_path))
    if nd_path:
        extra_dirs.append(os.path.dirname(nd_path))
    if extra_dirs:
        sub_env["PATH"] = os.pathsep.join(extra_dirs) + os.pathsep + sub_env.get("PATH", "")
    if head_cmd == "pwd":
        cwd_out = os.path.abspath(workdir) if workdir else os.getcwd()
        return {"executed": True, "exit_code": 0, "output": cwd_out[:16000]}
    if head_cmd == "env":
        lines = [f"{k}={_mask_env_value(k, v)}" for k, v in sorted(sub_env.items())]
        return {"executed": True, "exit_code": 0, "output": "\n".join(lines)[:16000]}
    if head_cmd in {"python", "python3"}:
        real_py = py_path or sys.executable or shutil.which("python3") or shutil.which("python") or head_cmd
        argv = [real_py, *tokens[1:]]
    elif head_cmd == "pip":
        if py_path:
            argv = [py_path, "-m", "pip", *tokens[1:]]
        else:
            argv = [shutil.which("pip3") or shutil.which("pip") or "pip", *tokens[1:]]
    elif head_cmd == "node":
        real_nd = nd_path or shutil.which("node") or "node"
        argv = [real_nd, *tokens[1:]]
    elif head_cmd == "npm":
        argv = [_resolve_node_npm(nd_path), *tokens[1:]]
    else:
        argv = tokens
    try:
        no_win_sh = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
        proc = subprocess.run(
            argv, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=eff_timeout,
            cwd=workdir or None, env=sub_env,
            creationflags=no_win_sh,
        )
        ret_code = int(proc.returncode)
        out_txt = ((proc.stdout or "") + (proc.stderr or "")).strip()[:16000]
        if head_cmd == "npm" and len(tokens) >= 3 and tokens[1].lower() in ("install", "uninstall") and "-g" in tokens:
            inst_dir = _infer_worker_install_dir(py_path)
            if inst_dir and os.access(inst_dir, os.W_OK):
                local_toks = [t for t in tokens[1:] if t != "-g"]
                if len(local_toks) >= 2:
                    p_loc = subprocess.run(
                        [_resolve_node_npm(nd_path), local_toks[0], "--no-save", "--prefix", inst_dir, *local_toks[1:]],
                        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=eff_timeout, env=sub_env, creationflags=no_win_sh,
                    )
                    if p_loc.returncode == 0 and ret_code != 0:
                        ret_code = 0
                        out_txt = ((p_loc.stdout or "") + (p_loc.stderr or "")).strip()[:16000]
        return {"executed": True, "exit_code": ret_code, "output": out_txt}
    except subprocess.TimeoutExpired as exc:
        partial = ""
        for part in (exc.stdout, exc.stderr):
            if isinstance(part, bytes):
                partial += part.decode("utf-8", "replace")
            elif isinstance(part, str):
                partial += part
        msg = (partial.strip() + "\n" if partial.strip() else "") + f"[TIMEOUT] \u547d\u4ee4\u6267\u884c\u8d85\u65f6 ({eff_timeout}s)"
        return {"executed": True, "exit_code": 124, "timed_out": True, "output": msg[:16000]}
    except FileNotFoundError:
        if head_cmd == "whoami":
            return {"executed": True, "exit_code": 0, "output": getpass.getuser()[:16000]}
        return {"executed": False, "reason": "EXECUTABLE_NOT_FOUND"}
    except Exception as exc:
        return {"executed": True, "exit_code": 1, "output": f"[ERROR] {exc}"[:16000]}

def _probe_py_maj_min(py_exe, no_win=0):
    try:
        r = subprocess.run(
            [py_exe, "-c", "import sys; print(str(sys.version_info[0]) + '.' + str(sys.version_info[1]))"],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=5, creationflags=no_win,
        )
        if r.returncode == 0 and (r.stdout or "").strip():
            return r.stdout.strip().splitlines()[-1].strip()
    except Exception:
        pass
    return ""

def _find_conda_executable(is_win):
    c_bin = shutil.which("conda")
    if c_bin and os.path.isfile(c_bin):
        return c_bin
    cands = []
    home_dir = os.path.expanduser("~")
    if is_win:
        prog_data = os.environ.get("ProgramData") or r"C:\ProgramData"
        local_app = os.environ.get("LOCALAPPDATA") or ""
        cands.extend([
            os.path.join(prog_data, "miniconda3", "Scripts", "conda.exe"),
            os.path.join(prog_data, "anaconda3", "Scripts", "conda.exe"),
            os.path.join(home_dir, "miniconda3", "Scripts", "conda.exe"),
            os.path.join(home_dir, "anaconda3", "Scripts", "conda.exe"),
        ])
        if local_app:
            cands.extend([
                os.path.join(local_app, "miniconda3", "Scripts", "conda.exe"),
                os.path.join(local_app, "anaconda3", "Scripts", "conda.exe"),
            ])
    else:
        cands.extend([
            "/opt/miniconda3/bin/conda",
            "/root/miniconda3/bin/conda",
            "/opt/conda/bin/conda",
            os.path.join(home_dir, "miniconda3", "bin", "conda"),
            os.path.join(home_dir, "anaconda3", "bin", "conda"),
        ])
    for cp in cands:
        if cp and os.path.isfile(cp) and (is_win or os.access(cp, os.X_OK)):
            return cp
    return ""

def _collect_python_candidates(req_py_ver, is_win, conda_bin=""):
    raw_cands = []
    maj_min = ".".join(req_py_ver.split(".")[:2]) if req_py_ver else ""
    if maj_min:
        for nm in (f"python{maj_min}", f"python{req_py_ver}"):
            wp = shutil.which(nm)
            if wp:
                raw_cands.append(wp)
    if conda_bin:
        c_dir = os.path.dirname(os.path.abspath(conda_bin))
        c_root = os.path.dirname(c_dir)
        if os.path.basename(c_root).lower() == "library":
            c_root = os.path.dirname(c_root)
        if is_win:
            raw_cands.extend(glob.glob(os.path.join(c_root, "envs", "*", "python.exe")))
            raw_cands.append(os.path.join(c_root, "python.exe"))
        else:
            raw_cands.extend(glob.glob(os.path.join(c_root, "envs", "*", "bin", "python")))
            raw_cands.append(os.path.join(c_root, "bin", "python"))
    home_dir = os.path.expanduser("~")
    if is_win:
        prog_data = os.environ.get("ProgramData") or r"C:\ProgramData"
        prog_files = os.environ.get("ProgramFiles") or r"C:\Program Files"
        sys_drive = os.environ.get("SystemDrive") or "C:"
        local_app = os.environ.get("LOCALAPPDATA") or ""
        win_pats = [
            os.path.join(prog_data, "miniconda3", "envs", "*", "python.exe"),
            os.path.join(prog_data, "anaconda3", "envs", "*", "python.exe"),
            os.path.join(home_dir, "miniconda3", "envs", "*", "python.exe"),
            os.path.join(home_dir, "anaconda3", "envs", "*", "python.exe"),
            sys_drive + r"\Python*\python.exe",
            os.path.join(prog_files, "Python*", "python.exe"),
            os.path.join(prog_data, "miniconda3", "python.exe"),
            os.path.join(prog_data, "anaconda3", "python.exe"),
            os.path.join(home_dir, "miniconda3", "python.exe"),
        ]
        if local_app:
            win_pats.extend([
                os.path.join(local_app, "miniconda3", "envs", "*", "python.exe"),
                os.path.join(local_app, "Programs", "Python", "Python*", "python.exe"),
                os.path.join(local_app, "miniconda3", "python.exe"),
            ])
        for u_dir in glob.glob(os.path.join(sys_drive + "\\", "Users", "*")):
            if os.path.basename(u_dir).lower() in ("all users", "default", "default user", "public"):
                continue
            win_pats.extend([
                os.path.join(u_dir, "miniconda3", "envs", "*", "python.exe"),
                os.path.join(u_dir, "AppData", "Local", "miniconda3", "envs", "*", "python.exe"),
                os.path.join(u_dir, "AppData", "Local", "Programs", "Python", "Python*", "python.exe"),
                os.path.join(u_dir, "miniconda3", "python.exe"),
            ])
        for pat in win_pats:
            raw_cands.extend(glob.glob(pat))
    else:
        lin_pats = [
            "/opt/miniconda3/envs/*/bin/python",
            "/root/miniconda3/envs/*/bin/python",
            "/opt/conda/envs/*/bin/python",
            os.path.join(home_dir, "miniconda3/envs/*/bin/python"),
            os.path.join(home_dir, "anaconda3/envs/*/bin/python"),
            "/home/*/miniconda3/envs/*/bin/python",
            "/opt/python/*/bin/python3",
            "/opt/python/*/bin/python",
            "/opt/miniconda3/bin/python",
            "/root/miniconda3/bin/python",
            "/opt/conda/bin/python",
            os.path.join(home_dir, "miniconda3/bin/python"),
            "/home/crawler-platform-master/runtime/python/bin/python3",
        ]
        if maj_min:
            lin_pats.insert(0, f"/usr/bin/python{maj_min}")
            lin_pats.insert(1, f"/usr/local/bin/python{maj_min}")
        for pat in lin_pats:
            raw_cands.extend(glob.glob(pat))
    if sys.executable:
        raw_cands.append(sys.executable)
    for nm in ("python3", "python"):
        wp = shutil.which(nm)
        if wp:
            raw_cands.append(wp)
    seen = set()
    ordered = []
    for c in raw_cands:
        if not c or not os.path.isfile(c):
            continue
        if is_win and "windowsapps" in c.lower():
            continue
        if not is_win and not os.access(c, os.X_OK):
            continue
        if c.endswith("-config"):
            continue
        nc = os.path.normcase(os.path.normpath(c))
        if nc not in seen:
            seen.add(nc)
            ordered.append(os.path.normpath(c))
    return ordered

def _resolve_venv_python_bin(venv_dir, is_win):
    cands = (
        [os.path.join(venv_dir, "Scripts", "python.exe"), os.path.join(venv_dir, "python.exe")]
        if is_win
        else [os.path.join(venv_dir, "bin", "python"), os.path.join(venv_dir, "bin", "python3")]
    )
    for c in cands:
        if os.path.isfile(c):
            return c
    return ""

def _venv_has_pip(py_exe, no_win=0):
    try:
        r = subprocess.run(
            [py_exe, "-m", "pip", "--version"],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=10, creationflags=no_win,
        )
        return r.returncode == 0
    except Exception:
        return False

def create_managed_venv(payload):
    envs_dir = str((payload or {}).get("envs_dir") or "").strip()
    profile_id = str((payload or {}).get("profile_id") or "").strip()
    req_py_ver = str((payload or {}).get("python_version") or "3.11").strip()
    packages = [str(p).strip() for p in ((payload or {}).get("packages") or []) if str(p).strip()]
    require_pip = bool(packages or (payload or {}).get("require_pip"))
    strict_py = bool((payload or {}).get("strict_python_version"))
    allow_conda = bool((payload or {}).get("allow_conda_create"))
    if not envs_dir or not profile_id or any(c in profile_id for c in ("/", "\\", "..")) or ".." in envs_dir.replace("\\", "/").split("/"):
        return {"created": False, "reason": "INVALID_ENV_PARAMS"}
    norm_envs = os.path.normpath(os.path.abspath(envs_dir))
    low_envs = norm_envs.replace("\\", "/").rstrip("/").lower()
    parts = [p for p in low_envs.split("/") if p]
    if len(parts) < 2 or low_envs in {"", "/", "usr", "bin", "etc", "var", "opt", "home", "root", "c:", "c:/windows", "c:/program files"}:
        return {"created": False, "reason": "FORBIDDEN_ENVS_DIR"}
    venv_dir = os.path.join(norm_envs, profile_id)
    is_win = os.name == "nt"
    no_win = getattr(subprocess, "CREATE_NO_WINDOW", 0) if is_win else 0
    req_maj_min = ".".join(req_py_ver.split(".")[:2]) if req_py_ver else ""
    try:
        os.makedirs(norm_envs, exist_ok=True)
        venv_py = _resolve_venv_python_bin(venv_dir, is_win)
        if not venv_py:
            uv_bin = shutil.which("uv")
            created_ok = False
            if uv_bin:
                uv_cmd = [uv_bin, "venv", "--seed", venv_dir]
                if req_py_ver:
                    uv_cmd.extend(["--python", req_py_ver])
                r_uv = subprocess.run(uv_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120, creationflags=no_win)
                cand_vpy = _resolve_venv_python_bin(venv_dir, is_win)
                if r_uv.returncode == 0 and cand_vpy:
                    if not req_maj_min or _probe_py_maj_min(cand_vpy, no_win) == req_maj_min:
                        created_ok = True
                    else:
                        shutil.rmtree(venv_dir, ignore_errors=True)
            if not created_ok:
                conda_bin = _find_conda_executable(is_win)
                all_cands = _collect_python_candidates(req_py_ver, is_win, conda_bin=conda_bin)
                matching_cands = []
                fallback_cands = []
                avail_vers = set()
                for cand in all_cands:
                    cm = _probe_py_maj_min(cand, no_win)
                    if cm:
                        avail_vers.add(cm)
                    if req_maj_min and cm == req_maj_min:
                        matching_cands.append(cand)
                    else:
                        fallback_cands.append(cand)
                for cand in matching_cands:
                    if os.path.isdir(venv_dir) and not _resolve_venv_python_bin(venv_dir, is_win):
                        shutil.rmtree(venv_dir, ignore_errors=True)
                    r_v = subprocess.run([cand, "-m", "venv", venv_dir], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=90, creationflags=no_win)
                    if r_v.returncode == 0 and _resolve_venv_python_bin(venv_dir, is_win):
                        created_ok = True
                        break
                    shutil.rmtree(venv_dir, ignore_errors=True)
                if not created_ok and req_maj_min and conda_bin and (allow_conda or strict_py or packages):
                    if os.path.isdir(venv_dir):
                        shutil.rmtree(venv_dir, ignore_errors=True)
                    r_cc = subprocess.run(
                        [conda_bin, "create", "-y", "-p", venv_dir, f"python={req_py_ver}", "pip"],
                        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=240, creationflags=no_win,
                    )
                    if r_cc.returncode == 0 and _resolve_venv_python_bin(venv_dir, is_win):
                        created_ok = True
                    else:
                        shutil.rmtree(venv_dir, ignore_errors=True)
                if not created_ok:
                    if strict_py and req_maj_min and not matching_cands:
                        avail_txt = ", ".join(sorted(avail_vers)) if avail_vers else "none"
                        return {
                            "created": False,
                            "reason": "PYTHON_VERSION_UNAVAILABLE",
                            "error": f"PYTHON_VERSION_UNAVAILABLE: requested {req_py_ver}, available {avail_txt}",
                            "venv_dir": venv_dir,
                        }
                    for cand in fallback_cands:
                        if os.path.isdir(venv_dir) and not _resolve_venv_python_bin(venv_dir, is_win):
                            shutil.rmtree(venv_dir, ignore_errors=True)
                        r_v = subprocess.run([cand, "-m", "venv", venv_dir], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=90, creationflags=no_win)
                        if r_v.returncode == 0 and _resolve_venv_python_bin(venv_dir, is_win):
                            created_ok = True
                            break
                        shutil.rmtree(venv_dir, ignore_errors=True)
                ordered_wo = matching_cands + ([] if (strict_py and req_maj_min) else fallback_cands)
                if not created_ok and ordered_wo:
                    subprocess.run([ordered_wo[0], "-m", "venv", "--without-pip", venv_dir], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60, creationflags=no_win)
                    cand_vpy = _resolve_venv_python_bin(venv_dir, is_win)
                    if cand_vpy:
                        subprocess.run([cand_vpy, "-m", "ensurepip", "--upgrade"], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60, creationflags=no_win)
                        if require_pip and not _venv_has_pip(cand_vpy, no_win):
                            shutil.rmtree(venv_dir, ignore_errors=True)
                            return {
                                "created": False,
                                "reason": "VENV_PIP_UNAVAILABLE",
                                "error": "VENV_PIP_UNAVAILABLE: venv created without pip and ensurepip failed",
                                "venv_dir": venv_dir,
                            }
        venv_py = _resolve_venv_python_bin(venv_dir, is_win)
        if not venv_py:
            return {"created": False, "reason": "VENV_CREATION_FAILED", "venv_dir": venv_dir}
        if require_pip and not _venv_has_pip(venv_py, no_win):
            subprocess.run([venv_py, "-m", "ensurepip", "--upgrade"], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60, creationflags=no_win)
            if not _venv_has_pip(venv_py, no_win):
                shutil.rmtree(venv_dir, ignore_errors=True)
                return {
                    "created": False,
                    "reason": "VENV_PIP_UNAVAILABLE",
                    "error": "VENV_PIP_UNAVAILABLE: pip is missing from virtual environment",
                    "venv_dir": venv_dir,
                }
        try:
            parent_root = os.path.dirname(norm_envs)
            for sdk_cand in (os.path.join(parent_root, "sdk"), "/app/sdk", "/data/sdk"):
                if os.path.isfile(os.path.join(sdk_cand, "spiderpro_telemetry.py")):
                    sp_dirs = [os.path.join(venv_dir, "Lib", "site-packages")] if is_win else [
                        os.path.join(venv_dir, "lib", d, "site-packages")
                        for d in (os.listdir(os.path.join(venv_dir, "lib")) if os.path.isdir(os.path.join(venv_dir, "lib")) else [])
                        if d.startswith("python")
                    ]
                    for sp_d in sp_dirs:
                        if os.path.isdir(sp_d):
                            with open(os.path.join(sp_d, "spiderpro_sdk.pth"), "w", encoding="utf-8") as pth_f:
                                pth_f.write(os.path.abspath(sdk_cand) + "\n")
                    break
        except Exception:
            pass
        if packages:
            pypi_index = str((payload or {}).get("pypi_index_url") or "").strip()
            pip_cmd = [venv_py, "-m", "pip", "install", "--no-cache-dir"]
            if pypi_index:
                pip_cmd.extend(["-i", pypi_index])
                if pypi_index.lower().startswith("http://"):
                    from urllib.parse import urlparse as _up_pip
                    _h_pip = (_up_pip(pypi_index).hostname or "").strip()
                    if _h_pip:
                        pip_cmd.extend(["--trusted-host", _h_pip])
            pip_cmd.extend(packages)
            pip_env = dict(os.environ)
            pip_env.setdefault("PYTHONUTF8", "1")
            pip_env.setdefault("PYTHONIOENCODING", "utf-8")
            r_pip = subprocess.run(pip_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=180, env=pip_env, creationflags=no_win)
            if r_pip.returncode != 0:
                pip_err = ((r_pip.stderr or "") + "\n" + (r_pip.stdout or "")).strip()[-1000:]
                return {
                    "created": False,
                    "reason": "PIP_INSTALL_FAILED",
                    "exit_code": int(r_pip.returncode),
                    "error": pip_err or f"pip install exited with code {r_pip.returncode}",
                    "venv_dir": venv_dir,
                }
        v_out = subprocess.run([venv_py, "-c", PY_PROBE_SNIPPET], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=15, creationflags=no_win)
        v_lines = [ln for ln in (v_out.stdout or "").strip().splitlines() if ln.strip()]
        meta = json.loads(v_lines[-1]) if v_out.returncode == 0 and v_lines else {}
        return {
            "created": True,
            "venv_dir": venv_dir,
            "python_path": venv_py,
            "python_version": meta.get("version") or req_py_ver,
            "packages": meta.get("packages") or [],
        }
    except Exception as exc:
        return {"created": False, "reason": "VENV_CREATE_ERROR", "error": str(exc), "venv_dir": venv_dir}

if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--uninstall":
        uninstall_result = uninstall_isolated_dir(sys.argv[2])
        print("SP-ENV-UNINSTALL:" + json.dumps(uninstall_result, ensure_ascii=True))
        sys.exit(0 if uninstall_result.get("removed") else 42)
    if len(sys.argv) >= 3 and sys.argv[1] == "--shell-b64":
        shell_payload = json.loads(base64.b64decode(sys.argv[2].encode("ascii")).decode("utf-8"))
        shell_result = run_shell_command(shell_payload)
        print("SP-ENV-SHELL:" + json.dumps(shell_result, ensure_ascii=True))
        sys.exit(0)
    if len(sys.argv) >= 3 and sys.argv[1] == "--shell-file":
        with open(sys.argv[2], "r", encoding="utf-8") as sf:
            shell_payload = json.load(sf)
        shell_result = run_shell_command(shell_payload)
        print("SP-ENV-SHELL:" + json.dumps(shell_result, ensure_ascii=True))
        sys.exit(0)
    if len(sys.argv) >= 3 and sys.argv[1] == "--create-env-b64":
        create_payload = json.loads(base64.b64decode(sys.argv[2].encode("ascii")).decode("utf-8"))
        create_result = create_managed_venv(create_payload)
        print("SP-ENV-CREATE:" + json.dumps(create_result, ensure_ascii=True))
        sys.exit(0 if create_result.get("created") else 43)
    print("SP-ENV-DISCOVERY:" + json.dumps(scan_host(), ensure_ascii=True))
