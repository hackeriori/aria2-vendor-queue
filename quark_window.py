#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
quark_window.py —— 夸克"转存窗口"调度器

解决的问题:
    夸克免费账号容量很小（本例 30G），4K 单集 8G 左右，一次只放得下两三集。
    手工流程（删网盘 → 网页转存 → Alist 复制链接 → AriaNg 添加 → 等 → 循环）
    每集要重复一遍，而免费号 490KB/s 下载一集要 5 小时，全程得人守着。

本模块把这条流水线闭环自动化:
    1. 算容量：只转存"放得下"的集，留出 reserve 余量；
    2. 转存：调夸克 API 把分享里的下一集转进 saveDir；
    3. 入队：让 Alist 刷新缓存 → 取 /d/ 直链 → aria2.addUri；
    4. 回收：本地文件大小 == 网盘文件大小（确认下完）→ 删除网盘文件释放配额；
    5. 补位：回到第 1 步，直到分享里的集全部下完；
    6. 收尾：分享里的文件全部下完、saveDir 已清空 → 删掉空的 saveDir 目录，
       并从 config.json 的 quark.jobs 里移除本任务（默认开启，removeJobOnDone=false 可关）。

安全边界（重要）:
    - 只删除"本任务管理目录内"的文件，绝不跨越 saveDir / quarkDir；
    - 只有 本地存在 且 大小完全相等 且 不在 aria2 活跃队列 时才删；
    - saveDir 目录只有在"完全为空"（没有文件、没有子目录）时才删；
    - 删除进夸克回收站，可恢复；
    - dryRun=true 时只打印不动手。
"""

import json
import os
import re
import time
import urllib.parse

WINDOW_TAG = "[quark-window]"


def _natural_key(s):
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", s or "")]


class WindowScheduler:
    def __init__(self, quark, alist, rpc, cfg, cfg_dir, dry_run=False, verbose=False,
                 logger=None, config_file=None):
        self.quark = quark
        self.alist = alist
        self.rpc = rpc
        self.cfg = cfg
        self.dry_run = dry_run or bool(cfg.get("dryRun"))
        self.verbose = verbose
        self.log = logger or (lambda msg: None)

        self.interval = float(cfg.get("pollIntervalSec", 60))
        self.reserve_bytes = int(float(cfg.get("reserveGB", 4)) * (1024 ** 3))
        self.max_saved = int(cfg.get("maxSavedEpisodes", 2))
        self.delete_after_done = bool(cfg.get("deleteAfterDone", True))
        self.remove_job_on_done = bool(cfg.get("removeJobOnDone", True))
        self.max_retries = int(cfg.get("maxRetries", 6))
        self.mount_path = (cfg.get("alistMountPath") or "/夸克").rstrip("/")
        raw_jobs = list(cfg.get("jobs") or [])
        for j in raw_jobs:  # 分享链接里直接解析 pwd_id，配置只写 shareUrl 即可
            if j.get("type", "share") == "share" and not j.get("pwdId"):
                m = re.search(r"/s/([0-9a-zA-Z]+)", j.get("shareUrl") or "")
                if m:
                    j["pwdId"] = m.group(1)
        # 全部任务都建索引（含 enabled=false）：after 闸门要能查看已禁用上游的进度
        self.all_jobs = {j["name"]: j for j in raw_jobs if j.get("name")}
        self.jobs = [j for j in raw_jobs if j.get("enabled", True)]
        self._log_throttle = {}   # key -> 上次打印时间，用于抑制重复日志
        self._gate_prev = {}      # 任务名 -> 上一轮闸门是否放行
        self._break_cycles()

        state_file = cfg.get("stateFile") or os.path.join(cfg_dir, "state", "quark-window.json")
        self.state_file = os.path.abspath(
            state_file if os.path.isabs(state_file) else os.path.join(cfg_dir, state_file))
        # 收尾时要回写配置文件（移除已完成的任务），路径与启动时 -c 指定的一致
        self.config_file = os.path.abspath(
            config_file if config_file else os.path.join(cfg_dir, "config.json"))
        self.state = {"jobs": {}}
        self._load_state()
        self._stoken_cache = {}
        self._items_cache = {}
        self.items_ttl = float(cfg.get("shareCacheSec", 300))

    # ---------- 状态 ----------

    def _load_state(self):
        if not os.path.exists(self.state_file):
            return
        try:
            with open(self.state_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict) and isinstance(data.get("jobs"), dict):
                self.state = data
                total = sum(len(v.get("done") or {}) for v in self.state["jobs"].values())
                self.log("已加载转存状态: %s（已完成 %d 个文件）" % (self.state_file, total))
        except Exception as e:
            self.log("转存状态文件损坏，将重建: %s" % e)

    def _save_state(self):
        tmp = self.state_file + ".tmp"
        try:
            os.makedirs(os.path.dirname(self.state_file), exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.state, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.state_file)
            return True
        except Exception as e:
            self.log("保存转存状态失败: %s" % e)
            return False

    def _job_state(self, job):
        return self.state["jobs"].setdefault(job["name"], {"done": {}, "retry": {}})

    # ---------- 通用工具 ----------

    def _gb(self, n):
        return "%.2fG" % (float(n) / (1024 ** 3))

    @staticmethod
    def _local_size(path):
        try:
            return os.path.getsize(path)
        except OSError:
            return -1

    def _local_done(self, path, expected):
        """判断本地是否真的下载完成。

        不能只看大小：aria2 开了 file-allocation=falloc 时，文件在开始下载的瞬间
        就被预分配到完整大小，此时"大小相等"但内容还没下完。必须同时满足：
          1. 没有 .aria2 控制文件（有它 = 任务还没下完/中断了）；
          2. 文件大小与网盘完全相等。
        """
        if os.path.exists(path + ".aria2"):
            return False
        size = self._local_size(path)
        return size >= 0 and size == expected

    def _inflight(self):
        """aria2 里处于 active / waiting / paused 的文件名集合。
        RPC 异常时直接抛出，避免本轮误判为空队列而重复入队。
        """
        keys = ["gid", "status", "files"]
        names = {}
        for method, args in (("aria2.tellActive", (keys,)),
                             ("aria2.tellWaiting", (0, 1000, keys)),
                             ("aria2.tellStopped", (0, 1000, keys))):
            for t in self.rpc.call(method, *args):
                if t.get("status") not in ("active", "waiting", "paused"):
                    continue
                for f in t.get("files") or []:
                    p = f.get("path") or ""
                    if p:
                        names.setdefault(os.path.basename(p), []).append(t.get("gid"))
        return names

    def _clear_stopped_same_target(self, local_path):
        """入队前清掉 aria2 tellStopped 里同目标路径的旧记录，防止重启时从 session 复活导致重复下载。"""
        keys = ["gid", "status", "files"]
        norm_target = os.path.normpath(local_path)
        try:
            stopped = self.rpc.call("aria2.tellStopped", 0, 1000, keys)
        except Exception:
            return
        for t in stopped:
            if t.get("status") in ("active", "waiting", "paused"):
                continue
            for f in t.get("files") or []:
                p = f.get("path") or ""
                if p and os.path.normpath(p) == norm_target:
                    try:
                        self.rpc.call("aria2.removeDownloadResult", t.get("gid"))
                    except Exception:
                        pass
                    break

    def _resolve_quark_dir(self, path):
        fid = "0"
        for seg in [s for s in path.split("/") if s]:
            found = None
            for item in self.quark.list_dir(fid):
                if item["dir"] and item["name"] == seg:
                    found = item["fid"]
                    break
            if not found:
                raise RuntimeError("夸克目录不存在: %s（在 %s 处中断）" % (path, seg))
            fid = found
        return fid

    def _alist_path(self, save_dir, name):
        return "%s/%s/%s" % (self.mount_path, save_dir.strip("/"), name)

    def _stoken(self, pwd_id, passcode=""):
        key = "%s|%s" % (pwd_id, passcode)
        cached = self._stoken_cache.get(key)
        if cached and time.time() - cached[1] < 1800:
            return cached[0]
        st = self.quark.share_stoken(pwd_id, passcode)
        self._stoken_cache[key] = (st, time.time())
        return st

    # ---------- 分享清单 ----------

    @staticmethod
    def _match(job, rel):
        inc = job.get("include") or []
        exc = job.get("exclude") or []
        if any(x in rel for x in exc):
            return False
        return not inc or any(x in rel for x in inc)

    def _share_items(self, job):
        """递归列出分享里匹配 include 规则的文件（含所在分享目录 fid）。"""
        cached = self._items_cache.get(job["name"])
        if cached and time.time() - cached[1] < self.items_ttl:
            return cached[0]
        pwd_id = job["pwdId"]
        stoken = self._stoken(pwd_id, job.get("passcode", ""))
        out = []

        def walk(fid, prefix, depth):
            if depth > 5:
                return
            for it in self.quark.share_list(pwd_id, stoken, fid):
                rel = "%s/%s" % (prefix, it["name"]) if prefix else it["name"]
                if it["dir"]:
                    walk(it["fid"], rel, depth + 1)
                elif self._match(job, rel):
                    out.append({
                        "name": it["name"], "rel": rel, "size": it["size"],
                        "fid": it["fid"], "token": it["share_fid_token"],
                        "pdir_fid": fid,
                    })

        walk("0", "", 0)
        out.sort(key=lambda x: _natural_key(x["rel"]))
        self._items_cache[job["name"]] = (out, time.time())
        return out

    # ---------- 删除（唯一的高风险动作） ----------

    def _try_delete(self, job, item, local_path, inflight):
        name = item["name"]
        st = self._job_state(job)
        if name in st["done"]:
            return False
        if name in inflight:
            if self.verbose:
                self.log("跳过删除 %s：aria2 里仍在队列/下载中" % name)
            return False
        if not self._local_done(local_path, item["size"]):
            return False
        if not self.delete_after_done:
            return False
        if self.dry_run:
            self.log("[dry-run] 将删除网盘文件 %s（%s，本地已下完）" % (name, self._gb(item["size"])))
            return False
        try:
            self.quark.delete([item["fid"]])
        except Exception as e:
            self.log("删除网盘文件失败 %s: %s" % (name, e))
            return False
        st["done"][name] = {"size": item["size"], "deletedAt": int(time.time()),
                            "job": job.get("name")}
        st["retry"].pop(name, None)
        self.log("已释放配额：删除网盘文件 %s（%s）" % (name, self._gb(item["size"])))
        return True

    # ---------- 收尾：整部剧下完后清空目录 + 移出配置 ----------

    def _all_local_done(self, job, items):
        """分享里匹配到的文件是否全部已在本地下完（不依赖 state 里的 done 记录）。"""
        for it in items:
            local = os.path.join(job["localDir"], it["name"])
            if not self._local_done(local, it["size"]):
                return False
        return True

    def _drop_job(self, name):
        """把任务从本次运行的调度列表里摘掉。

        all_jobs 里保留该任务：下游任务的 after 闸门还要靠它（以及 state 里的
        completedAt）判断"上游已完成"，不必等下一季重启后才发现上游被删了。
        """
        self.jobs = [j for j in self.jobs if j.get("name") != name]

    def _finish_job(self, job, total):
        """整部剧下完后的收尾：删掉空的 saveDir 目录 + 从 config.json 移除该任务。

        触发条件（由 _handle_share 判断）：分享里匹配到的文件全部本地下完，
        且 saveDir 里已没有残留文件。完成标记先写进 state 再回写 config，
        这样即使写配置失败/进程被杀，重启后也能认出"这单已经收尾过"，
        不会把已经下完的剧重新转存一遍。
        """
        name = job.get("name", "?")
        st = self._job_state(job)

        if not st.get("completedAt"):
            if self.dry_run:
                self._log_throttled(
                    "finish:" + name,
                    "%s｜[dry-run] 将删除空的网盘目录 %s，并从 config.json 移除该任务"
                    % (name, job["saveDir"]), ttl=3600)
                return False
            # 只删 saveDir 自身，而且必须完全为空（有文件/子目录一律不动）
            try:
                fid = self._resolve_quark_dir(job["saveDir"])
            except RuntimeError:
                fid = None  # 目录已经不在了，说明清空动作早已完成
            if fid:
                left = self.quark.list_dir(fid)
                if left:
                    self.log("%s｜网盘目录 %s 里还有 %d 项，暂不收尾"
                             % (name, job["saveDir"], len(left)))
                    return False
                try:
                    self.quark.delete([fid])
                    self.log("%s｜已删除空的网盘目录 %s" % (name, job["saveDir"]))
                except Exception as e:
                    self.log("%s｜删除空的网盘目录 %s 失败（下轮重试）: %s"
                             % (name, job["saveDir"], e))
                    return False
            st["completedAt"] = int(time.time())
            if not self._save_state():
                return False
            self.log("%s｜分享里的 %d 个文件已全部下完，开始收尾" % (name, total))
        # 首轮收尾和"上轮写配置失败"都走这里，_remove_job_from_config 是幂等的
        if self.remove_job_on_done:
            self._remove_job_from_config(job)
        self._drop_job(name)
        return True

    def _remove_job_from_config(self, job):
        """从 config.json 的 quark.jobs 里删掉本任务（原子写回，保留原文件属主/权限）。

        幂等：配置里已经没有该任务时直接返回 False。同时清理其他任务 after 里对
        本任务的引用 —— 本任务已完成并移出配置，重启后不该再等一个不存在的上游。
        """
        name = job.get("name")
        path = self.config_file
        if not name or not path or not os.path.exists(path):
            return False
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception as e:
            self.log("读取 %s 失败，无法移除任务 %s: %s" % (path, name, e))
            return False
        quark = data.get("quark")
        if not isinstance(quark, dict) or not isinstance(quark.get("jobs"), list):
            return False
        jobs = quark["jobs"]
        kept = [j for j in jobs if j.get("name") != name]
        if len(kept) == len(jobs):
            return False
        for j in kept:
            a = j.get("after")
            if isinstance(a, str) and a == name:
                j.pop("after", None)
            elif isinstance(a, list) and name in a:
                rest = [x for x in a if x != name]
                if rest:
                    j["after"] = rest
                else:
                    j.pop("after", None)
            else:
                continue
            self.log("配置维护：%s 的 after 引用 %s 已移除（上游已完成）"
                     % (j.get("name"), name))
        quark["jobs"] = kept
        data["quark"] = quark
        tmp = path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
                f.write("\n")
            try:  # 尽量保持原文件的属主/权限（容器里通常是 root 写的）
                orig = os.stat(path)
                os.chmod(tmp, orig.st_mode & 0o7777)
                try:
                    os.chown(tmp, orig.st_uid, orig.st_gid)
                except (OSError, AttributeError):
                    pass
            except OSError:
                pass
            os.replace(tmp, path)
        except Exception as e:
            self.log("写回 %s 失败（任务 %s 仍在配置里，下轮重试）: %s" % (path, name, e))
            try:
                os.remove(tmp)
            except OSError:
                pass
            return False
        self.log("%s｜已从 %s 的 quark.jobs 中移除" % (name, os.path.basename(path)))
        return True

    # ---------- 入队 ----------

    @staticmethod
    def _normalize_url(raw):
        """把 Alist 的 /p/（代理）直链改写成 /d/。

        两者签名都是按"文件路径"生成的，/p/ 改成 /d/ 后签名依然有效；
        而厂商队列调度器是按 URL 里 "/d/<挂载名>/" 分类的，统一成 /d/ 才能被正确归类。
        """
        try:
            p = urllib.parse.urlsplit(raw)
            if p.path.startswith("/p/"):
                return urllib.parse.urlunsplit(p._replace(path="/d/" + p.path[3:]))
        except Exception:
            pass
        return raw

    def _enqueue(self, job, name, local_path):
        st = self._job_state(job)
        retry = st["retry"].get(name, {"count": 0, "ts": 0})
        if retry["count"] >= self.max_retries:
            if time.time() - retry["ts"] > 3600:
                self.log("警告：%s 已重试 %d 次仍未完成，暂停自动重试（1 小时后再试）"
                         % (name, retry["count"]))
                retry["ts"] = time.time()
            return False
        path = self._alist_path(job["saveDir"], name)
        try:
            raw = self._normalize_url(self.alist.get_raw_url(path))
        except Exception as e:
            self.log("取直链失败（下轮重试）%s: %s" % (name, e))
            return False
        if self.dry_run:
            self.log("[dry-run] 将添加 aria2 任务 %s -> %s" % (name, job["localDir"]))
            retry["count"] += 1
            retry["ts"] = time.time()
            st["retry"][name] = retry
            return False
        try:
            os.makedirs(job["localDir"], exist_ok=True)
        except OSError:
            pass
        self._clear_stopped_same_target(local_path)
        try:
            self.rpc.call("aria2.addUri", [raw],
                          {"dir": job["localDir"], "out": name, "continue": "true"})
        except Exception as e:
            self.log("添加 aria2 任务失败 %s: %s" % (name, e))
            return False
        retry["count"] += 1
        retry["ts"] = time.time()
        st["retry"][name] = retry
        self.log("已入队：%s（第 %d 次）" % (name, retry["count"]))
        return True

    # ---------- after 顺序闸门 ----------

    @staticmethod
    def _after_names(job):
        """job.after 支持单个任务名，也支持名称数组（全部满足才放行）。"""
        a = job.get("after")
        if not a:
            return []
        if isinstance(a, str):
            return [a]
        return [x for x in a if x]

    def _break_cycles(self):
        """after 成环会让相关任务永远等下去：检测到环就报警，并对环上任务强制放行。"""
        graph = {n: [x for x in self._after_names(j) if x in self.all_jobs]
                 for n, j in self.all_jobs.items()}
        color, stack, cyc = {}, [], set()

        def dfs(u):
            color[u] = 1
            stack.append(u)
            for v in graph.get(u, []):
                if color.get(v) == 1:
                    cyc.update(stack[stack.index(v):])
                elif v not in color:
                    dfs(v)
            stack.pop()
            color[u] = 2

        for n in graph:
            if n not in color:
                dfs(n)
        for n in cyc:
            self.all_jobs[n]["afterIgnore"] = True
        if cyc:
            self.log("配置错误：after 成环（%s），已对环上任务强制放行以免永久卡住"
                     % ", ".join(sorted(cyc)))

    def _log_throttled(self, key, msg, ttl=1800, force=False):
        """同一个 key 的消息在 ttl 秒内只打一次（force 时立即打），避免每轮刷屏。"""
        now = time.time()
        if force or now - self._log_throttle.get(key, 0) >= ttl:
            self.log(msg)
            self._log_throttle[key] = now

    def _upstream_state(self, name):
        """上游任务的状态：分享里匹配到的文件是否全部已本地下完。

        以“本地文件完整”而不是 state 里的 done 记录判断，这样 deleteAfterDone=false、
        换过 state 文件、或上游被 enabled=false 禁用时都不会误判。分享清单有
        shareCacheSec 缓存，重复调用开销可接受。

        任务完成收尾后会从 config.json 移除，此时 all_jobs 里已经查不到它；
        state 里的 completedAt 就是"上游已完成"的持久记录。
        """
        st = (self.state.get("jobs") or {}).get(name) or {}
        if st.get("completedAt"):
            return "done", 0, 0
        up = self.all_jobs.get(name)
        if up is None:
            return "missing", 0, 0
        if up.get("type", "share") != "share" or not up.get("localDir"):
            return "invalid", 0, 0
        items = self._share_items(up)
        if not items:
            return "empty", 0, 0
        remain = 0
        for it in items:
            if not self._local_done(os.path.join(up["localDir"], it["name"]), it["size"]):
                remain += 1
        return ("done" if remain == 0 else "pending"), remain, len(items)

    def _gate(self, job):
        """返回 (是否放行, 未放行的原因)。after 里的任务全部下完才放行。"""
        names = self._after_names(job)
        if job.get("afterIgnore") or not names:
            return True, ""
        for n in names:
            try:
                state, remain, total = self._upstream_state(n)
            except Exception as e:
                return False, "检查上游 %s 出错（下轮重试）: %s" % (n, e)
            if state == "missing":
                return False, "after 指向的任务不存在: %s" % n
            if state == "invalid":
                return False, "after 只能指向 share 类型且有 localDir 的任务: %s" % n
            if state == "empty":
                return False, "上游 %s 的 include 未匹配到任何文件（规则写错或分享失效）" % n
            if state == "pending":
                return False, ("等待上游 %s（分享 %d 个文件，还有 %d 个未下完）"
                               % (n, total, remain))
        return True, ""

    # ---------- 两类任务 ----------

    def _handle_share(self, job, inflight):
        save_fid = self.quark.ensure_dir(job["saveDir"])
        saved = [x for x in self.quark.list_dir(save_fid) if not x["dir"]]
        st = self._job_state(job)
        changed = False
        # 窗口大小、预留空间都允许按任务覆盖（单集补漏可以只占 1 格、少留余量）
        max_saved = int(job.get("maxSavedEpisodes", self.max_saved))
        reserve = int(float(job.get("reserveGB", self.cfg.get("reserveGB", 4))) * (1024 ** 3))

        remain = []
        for item in saved:
            local = os.path.join(job["localDir"], item["name"])
            if self._try_delete(job, item, local, inflight):
                changed = True
                continue
            if item["name"] in st["done"]:
                continue
            remain.append(item)

        for item in remain:
            if item["name"] in inflight:
                continue
            local = os.path.join(job["localDir"], item["name"])
            if self._local_done(local, item["size"]):
                continue
            if self._enqueue(job, item["name"], local):
                changed = True

        # 补位：只转存"放得下"的集
        items = self._share_items(job)
        if not items:
            self.log("分享里没有匹配到任何文件（检查 include 规则）")
            return changed
        done = st["done"]
        have = {x["name"] for x in remain}
        todo = [i for i in items if i["name"] not in done and i["name"] not in have]
        total, used = self.quark.capacity()
        budget = total - used - reserve
        slots = max_saved - len(remain)
        todo_n = max(0, min(slots, len(todo)))
        msg = ("%s｜分享 %d 集，已完成 %d，网盘在盘 %d 集，剩余空间 %s，本轮可再转存 %d 集"
               % (job["name"], len(items), len(done), len(remain), self._gb(total - used), todo_n))
        if self.verbose or changed or remain or todo:
            self.log(msg)
        else:  # 已经全部下完、无事可做的任务：每小时提一次即可，不要每分钟刷
            self._log_throttled("idle:" + job["name"], msg, ttl=3600)
        for item in todo:
            if slots <= 0:
                break
            if item["size"] > budget:
                self._log_throttled(
                    "nospace:" + job["name"],
                    "空间不足，暂停转存：下一集 %s 需要 %s，可用 %s（预留 %s）"
                    % (item["name"], self._gb(item["size"]), self._gb(budget),
                       self._gb(reserve)), ttl=900)
                break
            if self.dry_run:
                self.log("[dry-run] 将转存 %s（%s）" % (item["name"], self._gb(item["size"])))
            else:
                try:
                    self.quark.share_save(job["pwdId"], self._stoken(job["pwdId"], job.get("passcode", "")),
                                          item["fid"], item["token"], save_fid,
                                          from_pdir_fid=item["pdir_fid"])
                    self.log("已转存：%s（%s）" % (item["name"], self._gb(item["size"])))
                    changed = True
                except Exception as e:
                    self.log("转存失败 %s: %s" % (item["name"], e))
                    break
            budget -= item["size"]
            slots -= 1

        # 整部剧下完：分享里的文件全部本地下完，且网盘目录已清空 → 删空目录 + 从 config 移除
        if not remain and self._all_local_done(job, items):
            self._finish_job(job, len(items))
        return changed

    def _handle_reclaim(self, job, inflight):
        fid = self._resolve_quark_dir(job["quarkDir"])
        files = [x for x in self.quark.list_dir(fid) if not x["dir"]]
        changed = False
        freed = 0
        for item in files:
            local = os.path.join(job["localDir"], item["name"])
            if self._try_delete(job, item, local, inflight):
                changed = True
                freed += item["size"]
        if freed:
            self.log("%s｜本轮共释放 %s" % (job["name"], self._gb(freed)))
        elif self.verbose:
            self.log("%s｜%d 个文件均未满足删除条件" % (job["name"], len(files)))
        return changed

    # ---------- 主循环 ----------

    def tick(self):
        inflight = self._inflight()
        changed = False
        # 收尾会把已完成的任务从 self.jobs 里摘掉，迭代副本避免漏跑其余任务
        for job in list(self.jobs):
            name = job.get("name", "?")
            try:
                ok, why = self._gate(job)
                if not ok:
                    prev = self._gate_prev.get(name)
                    # 首次被拦、或刚从放行变为拦截时立即打；之后每 30 分钟提醒一次
                    self._log_throttled("gate:" + name, "%s｜本轮跳过：%s" % (name, why),
                                        force=(prev is not False))
                    self._gate_prev[name] = False
                    continue
                if self._gate_prev.get(name) is False:
                    self.log("%s｜上游已完成，开始参与调度" % name)
                self._gate_prev[name] = True
                if job.get("type", "share") == "reclaim":
                    changed |= self._handle_reclaim(job, inflight)
                else:
                    changed |= self._handle_share(job, inflight)
            except Exception as e:
                self.log("任务[%s]本轮出错（下轮继续）: %s" % (name, e))
        if changed:
            self._save_state()

    def run(self, once=False):
        names = ", ".join(j.get("name", "?") for j in self.jobs)
        self.log("转存窗口调度器启动：%d 个任务（%s）｜窗口 %d 集｜预留 %s｜轮询 %ss｜dry_run=%s"
                 % (len(self.jobs), names, self.max_saved, self._gb(self.reserve_bytes),
                    self.interval, self.dry_run))
        skipped = [n for n in self.all_jobs if n not in {j.get("name") for j in self.jobs}]
        if skipped:
            self.log("已按 enabled=false 跳过 %d 个任务：%s" % (len(skipped), ", ".join(skipped)))
        gated = ["%s←%s" % (j.get("name"), "+".join(self._after_names(j)))
                 for j in self.jobs if self._after_names(j) and not j.get("afterIgnore")]
        if gated:
            self.log("顺序闸门生效（上游全部下完才启动）：%s" % ", ".join(gated))
        while True:
            try:
                self.tick()
            except KeyboardInterrupt:
                self._save_state()
                return
            except Exception as e:
                self.log("本轮异常（下轮继续）: %s" % e)
            if once:
                return
            try:
                time.sleep(self.interval)
            except KeyboardInterrupt:
                self._save_state()
                return
