#!/usr/bin/env python3
"""锁存储的 SLA 运维工具：在线备份、完整性校验、磁盘水位、保留期状态。

为什么要有：SQLite 已经用 WAL + synchronous=FULL 保证单次提交落盘，
但这只解决"进程崩溃不丢数据"。真正的 SLA 还需要：
  1. 能拿到一致性快照（备份），而不是拷贝一个正在写的 WAL 库；
  2. 定期证明库没坏（integrity_check）；
  3. 磁盘涨满前报警（公共服务最常见的猝死原因）；
  4. 能看到保留期是否跟得上。

用法：
  sla.py backup   --db /srv/remote-storage/data/remote-locks.db --out /srv/remote-storage/backups
  sla.py check    --db /srv/remote-storage/data/remote-locks.db
  sla.py status   --db /srv/remote-storage/data/remote-locks.db
"""
import argparse
import json
import os
import shutil
import sqlite3
import sys
import time

MB = 1024 * 1024


def connect_ro(db):
    # 只读打开，避免运维脚本自己触发 checkpoint 或改库。
    uri = f"file:{db}?mode=ro"
    return sqlite3.connect(uri, uri=True, timeout=10)


def do_backup(args):
    """用 sqlite 的在线备份 API 拿一致性快照。

    直接 cp 一个 WAL 模式的库会漏掉 -wal 里尚未 checkpoint 的数据。
    backup API 走的是 SQLite 自己的一致性读，备份出来的文件可以直接打开。
    """
    os.makedirs(args.out, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    dst_path = os.path.join(args.out, f"remote-locks-{stamp}.db")

    src = connect_ro(args.db)
    dst = sqlite3.connect(dst_path)
    try:
        with dst:
            src.backup(dst)
    finally:
        src.close()
        dst.close()

    # 备份必须能被完整打开，否则这个备份等于不存在。
    chk = sqlite3.connect(dst_path)
    try:
        ok = chk.execute("pragma integrity_check").fetchone()[0]
        rows = chk.execute(
            "select count(*) from sqlite_master where type='table'").fetchone()[0]
    finally:
        chk.close()
    size = os.path.getsize(dst_path)
    print(json.dumps({
        "backup": dst_path,
        "bytes": size,
        "integrity_check": ok,
        "tables": rows,
        "ok": ok == "ok" and rows > 0,
    }, ensure_ascii=False))

    # 只保留最近 N 份，免费服务的磁盘不能无限涨。
    backups = sorted(
        [f for f in os.listdir(args.out) if f.startswith("remote-locks-") and f.endswith(".db")])
    for stale in backups[: max(0, len(backups) - args.keep)]:
        os.remove(os.path.join(args.out, stale))
        print(f"removed stale backup {stale}", file=sys.stderr)

    return 0 if ok == "ok" else 2


def do_check(args):
    """完整性校验 + 关键 pragma 是否符合预期。"""
    conn = connect_ro(args.db)
    try:
        integrity = conn.execute("pragma integrity_check").fetchone()[0]
        fk = conn.execute("pragma foreign_key_check").fetchall()
        tables = [r[0] for r in conn.execute(
            "select name from sqlite_master where type='table'").fetchall()]
        locked_rows = 0
        if "remote_locks" in tables:
            locked_rows = conn.execute(
                "select count(*) from remote_locks").fetchone()[0]
    finally:
        conn.close()

    result = {
        "integrity_check": integrity,
        "foreign_key_violations": len(fk),
        "tables": tables,
        "record_count": locked_rows,
        "ok": integrity == "ok" and len(fk) == 0,
    }
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["ok"] else 2


def do_checkpoint(args):
    """把 WAL 落回主库并截断到合理尺寸。

    为什么需要：WAL 在一次 checkpoint 之后**不会自动缩回**，会停在历史高水位。
    实测批量清理后 WAL 卡在 70MB 而主库只有 2.4MB——磁盘白占，崩溃恢复时还要重放它。
    `journal_size_limit` 是**连接级** pragma，服务进程设了也只对它自己的连接有效
    （而且它只在 checkpoint 那一刻生效），所以这里用 TRUNCATE 模式主动截断一次。

    用 mode=rw 而不是 ro：checkpoint 要写主库。
    """
    conn = sqlite3.connect(f"file:{args.db}?mode=rw", uri=True, timeout=30)
    try:
        row = conn.execute("pragma wal_checkpoint(TRUNCATE)").fetchone()
        # 返回 (busy, log_pages, checkpointed_pages)
        busy, log_pages, done = row if row else (0, 0, 0)

        # 空闲页回收：大批记录删掉后主库会留下一堆空页（实测 2.4MB 文件里 628 页是空的）。
        # auto_vacuum 在库创建时就定死了，改不了，只能靠 VACUUM 重写一次。
        freelist = conn.execute("pragma freelist_count").fetchone()[0]
        pages = conn.execute("pragma page_count").fetchone()[0]
        vacuumed = False
        if args.vacuum and pages > 0 and freelist / pages >= args.vacuum_ratio:
            conn.execute("vacuum")
            vacuumed = True
    finally:
        conn.close()
    size_after = os.path.getsize(args.db) if os.path.exists(args.db) else 0
    wal = args.db + "-wal"
    wal_after = os.path.getsize(wal) if os.path.exists(wal) else 0
    print(json.dumps({
        "busy": busy,
        "wal_pages": log_pages,
        "checkpointed_pages": done,
        "db_bytes": size_after,
        "wal_bytes": wal_after,
        "freelist_pages": freelist,
        "vacuumed": vacuumed,
        "ok": busy == 0,
    }, ensure_ascii=False))
    return 0 if busy == 0 else 2


def do_status(args):
    """磁盘水位 + WAL 体积 + 保留期相关的可用信息。"""
    out = {"db": args.db}
    if os.path.exists(args.db):
        conn = connect_ro(args.db)
        try:
            out["journal_mode"] = conn.execute("pragma journal_mode").fetchone()[0]
            out["page_count"] = conn.execute("pragma page_count").fetchone()[0]
            out["page_size"] = conn.execute("pragma page_size").fetchone()[0]
            out["freelist_count"] = conn.execute("pragma freelist_count").fetchone()[0]
            # auto_vacuum=1 是 incremental，说明空间会逐步回收。
            out["auto_vacuum"] = conn.execute("pragma auto_vacuum").fetchone()[0]
        finally:
            conn.close()

    db_dir = os.path.dirname(os.path.abspath(args.db))
    stat = shutil.disk_usage(db_dir)
    out["disk_total_mb"] = round(stat.total / MB, 1)
    out["disk_free_mb"] = round(stat.free / MB, 1)
    out["disk_used_pct"] = round(stat.used / stat.total * 100, 1)

    sizes = {}
    for suffix in ("", "-wal", "-shm"):
        p = args.db + suffix
        if os.path.exists(p):
            sizes[os.path.basename(p)] = os.path.getsize(p)
    out["files"] = sizes
    out["db_mb"] = round(sizes.get(os.path.basename(args.db), 0) / MB, 2)
    out["wal_mb"] = round(sizes.get(os.path.basename(args.db) + "-wal", 0) / MB, 2)

    warnings = []
    if out["disk_used_pct"] >= args.disk_warn_pct:
        warnings.append(f"disk usage {out['disk_used_pct']}% >= {args.disk_warn_pct}%")
    if out["wal_mb"] >= args.wal_warn_mb:
        warnings.append(f"wal size {out['wal_mb']}MB >= {args.wal_warn_mb}MB (checkpoint not keeping up)")
    if out.get("journal_mode") not in (None, "wal"):
        warnings.append(f"journal_mode is {out.get('journal_mode')}, expected wal")
    out["warnings"] = warnings
    out["ok"] = not warnings
    print(json.dumps(out, ensure_ascii=False))
    return 0 if not warnings else 2


def main():
    p = argparse.ArgumentParser(description="lock store SLA tooling")
    sub = p.add_subparsers(dest="cmd", required=True)

    b = sub.add_parser("backup", help="consistent online backup")
    b.add_argument("--db", required=True)
    b.add_argument("--out", required=True)
    b.add_argument("--keep", type=int, default=14)
    b.set_defaults(func=do_backup)

    c = sub.add_parser("check", help="integrity check")
    c.add_argument("--db", required=True)
    c.set_defaults(func=do_check)

    k = sub.add_parser("checkpoint", help="flush and truncate the WAL")
    k.add_argument("--db", required=True)
    k.add_argument("--vacuum", action="store_true",
                   help="also VACUUM when the freelist is large (rewrites the file)")
    k.add_argument("--vacuum-ratio", type=float, default=0.3,
                   help="VACUUM when free pages / total pages >= this ratio (default 0.3)")
    k.set_defaults(func=do_checkpoint)

    s = sub.add_parser("status", help="disk / wal / schema health")
    s.add_argument("--db", required=True)
    s.add_argument("--disk-warn-pct", type=float, default=85.0)
    s.add_argument("--wal-warn-mb", type=float, default=256.0)
    s.set_defaults(func=do_status)

    args = p.parse_args()
    sys.exit(args.func(args))


if __name__ == "__main__":
    main()
