"""Apply Landlock, seccomp, resource limits, and fd hygiene, then exec a command.

Intended to be invoked with `python3 -I /app/jail.py ... -- /path/to/cmd ...`.
Standard library only. Fails closed if Landlock or seccomp cannot be applied.
"""

from __future__ import annotations

import ctypes
import errno
import os
import platform
import resource
import stat
import struct
import sys

# Syscall numbers common to x86_64 and aarch64.
SYS_CLOSE_RANGE = 436
SYS_LANDLOCK_CREATE_RULESET = 444
SYS_LANDLOCK_ADD_RULE = 445
SYS_LANDLOCK_RESTRICT_SELF = 446

# prctl constants.
PR_SET_DUMPABLE = 4
PR_SET_SECCOMP = 22
PR_SET_NO_NEW_PRIVS = 38
SECCOMP_MODE_FILTER = 2

# Landlock constants.
LANDLOCK_CREATE_RULESET_VERSION = 1 << 0
LANDLOCK_RULE_PATH_BENEATH = 1

LANDLOCK_ACCESS_FS_EXECUTE = 1 << 0
LANDLOCK_ACCESS_FS_WRITE_FILE = 1 << 1
LANDLOCK_ACCESS_FS_READ_FILE = 1 << 2
LANDLOCK_ACCESS_FS_READ_DIR = 1 << 3
LANDLOCK_ACCESS_FS_REMOVE_DIR = 1 << 4
LANDLOCK_ACCESS_FS_REMOVE_FILE = 1 << 5
LANDLOCK_ACCESS_FS_MAKE_CHAR = 1 << 6
LANDLOCK_ACCESS_FS_MAKE_DIR = 1 << 7
LANDLOCK_ACCESS_FS_MAKE_REG = 1 << 8
LANDLOCK_ACCESS_FS_MAKE_SOCK = 1 << 9
LANDLOCK_ACCESS_FS_MAKE_FIFO = 1 << 10
LANDLOCK_ACCESS_FS_MAKE_BLOCK = 1 << 11
LANDLOCK_ACCESS_FS_MAKE_SYM = 1 << 12
LANDLOCK_ACCESS_FS_REFER = 1 << 13
LANDLOCK_ACCESS_FS_TRUNCATE = 1 << 14
LANDLOCK_ACCESS_FS_IOCTL_DEV = 1 << 15

LANDLOCK_ACCESS_NET_BIND_TCP = 1 << 0
LANDLOCK_ACCESS_NET_CONNECT_TCP = 1 << 1

LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET = 1 << 0
LANDLOCK_SCOPE_SIGNAL = 1 << 1

# Rights valid on non-directory inodes (passing directory-only bits yields EINVAL).
LANDLOCK_FILE_RIGHTS = (
    LANDLOCK_ACCESS_FS_EXECUTE
    | LANDLOCK_ACCESS_FS_WRITE_FILE
    | LANDLOCK_ACCESS_FS_READ_FILE
    | LANDLOCK_ACCESS_FS_TRUNCATE
    | LANDLOCK_ACCESS_FS_IOCTL_DEV
)

# Rights granted for --ro, --rx, and --rw paths (masked to kernel ABI at runtime).
RO_RIGHTS = LANDLOCK_ACCESS_FS_READ_FILE | LANDLOCK_ACCESS_FS_READ_DIR
RX_RIGHTS = RO_RIGHTS | LANDLOCK_ACCESS_FS_EXECUTE
RW_RIGHTS = (
    LANDLOCK_ACCESS_FS_READ_FILE
    | LANDLOCK_ACCESS_FS_WRITE_FILE
    | LANDLOCK_ACCESS_FS_READ_DIR
    | LANDLOCK_ACCESS_FS_REMOVE_DIR
    | LANDLOCK_ACCESS_FS_REMOVE_FILE
    | LANDLOCK_ACCESS_FS_MAKE_DIR
    | LANDLOCK_ACCESS_FS_MAKE_REG
    | LANDLOCK_ACCESS_FS_REFER
    | LANDLOCK_ACCESS_FS_TRUNCATE
)

# Seccomp BPF constants.
BPF_LD = 0x00
BPF_W = 0x00
BPF_ABS = 0x20
BPF_JMP = 0x05
BPF_JEQ = 0x10
BPF_JGE = 0x30
BPF_K = 0x00
BPF_RET = 0x06

SECCOMP_RET_KILL_PROCESS = 0x80000000
SECCOMP_RET_ERRNO = 0x00050000
SECCOMP_RET_ALLOW = 0x7FFF0000

AUDIT_ARCH_X86_64 = 0xC000003E
AUDIT_ARCH_AARCH64 = 0xC00000B7
X32_SYSCALL_BIT = 0x40000000
AF_UNIX = 1

ARCH_CONFIG: dict[str, dict[str, object]] = {
    "x86_64": {
        "audit_arch": AUDIT_ARCH_X86_64,
        "block_x32": True,
        "socket": 41,
        "socketpair": 53,
        "denied": [
            42,   # connect (blocks pathname & abstract Unix sockets + net)
            49,   # bind
            101,  # ptrace
            155,  # pivot_root
            165,  # mount
            166,  # umount2
            272,  # unshare
            308,  # setns
            310,  # process_vm_readv
            311,  # process_vm_writev
            321,  # bpf
            323,  # userfaultfd
            425,  # io_uring_setup
            426,  # io_uring_enter
            427,  # io_uring_register
            428,  # open_tree
            429,  # move_mount
            430,  # fsopen
            431,  # fsconfig
            432,  # fsmount
            433,  # fspick
            442,  # mount_setattr
            200,  # tkill
            129,  # rt_sigqueueinfo
            297,  # rt_tgsigqueueinfo
            424,  # pidfd_send_signal
            434,  # pidfd_open
            438,  # pidfd_getfd
            141,  # setpriority
            142,  # sched_setparam
            144,  # sched_setscheduler
            203,  # sched_setaffinity
            314,  # sched_setattr
            251,  # ioprio_set
            256,  # migrate_pages
            279,  # move_pages
            29,   # shmget
            30,   # shmat
            64,   # semget
            68,   # msgget
            69,   # msgsnd
            70,   # msgrcv
            240,  # mq_open
            248,  # add_key
            249,  # request_key
            250,  # keyctl
            254,  # inotify_add_watch
            300,  # fanotify_init
            92,   # chown
            93,   # fchown
            94,   # lchown
            260,  # fchownat
            188,  # setxattr
            189,  # lsetxattr
            190,  # fsetxattr
            197,  # removexattr
            198,  # lremovexattr
            199,  # fremovexattr
            463,  # setxattrat
            466,  # removexattrat
        ],
        # Allowed only on the process itself.
        "self_only": [
            62,   # kill
            234,  # tgkill
            302,  # prlimit64
        ],
        # Answered with success and not done, see IGNORED in the filter.
        "ignored": [
            90,   # chmod
            91,   # fchmod
            132,  # utime
            235,  # utimes
            261,  # futimesat
            268,  # fchmodat
            280,  # utimensat
            452,  # fchmodat2
        ],
    },
    "aarch64": {
        "audit_arch": AUDIT_ARCH_AARCH64,
        "block_x32": False,
        "socket": 198,
        "socketpair": 199,
        "denied": [
            39,   # umount2
            40,   # mount
            41,   # pivot_root
            97,   # unshare
            117,  # ptrace
            200,  # bind
            203,  # connect
            268,  # setns
            270,  # process_vm_readv
            271,  # process_vm_writev
            280,  # bpf
            282,  # userfaultfd
            425,  # io_uring_setup
            426,  # io_uring_enter
            427,  # io_uring_register
            428,  # open_tree
            429,  # move_mount
            430,  # fsopen
            431,  # fsconfig
            432,  # fsmount
            433,  # fspick
            442,  # mount_setattr
            130,  # tkill
            138,  # rt_sigqueueinfo
            240,  # rt_tgsigqueueinfo
            424,  # pidfd_send_signal
            434,  # pidfd_open
            438,  # pidfd_getfd
            140,  # setpriority
            118,  # sched_setparam
            119,  # sched_setscheduler
            122,  # sched_setaffinity
            274,  # sched_setattr
            30,   # ioprio_set
            238,  # migrate_pages
            239,  # move_pages
            194,  # shmget
            196,  # shmat
            190,  # semget
            186,  # msgget
            189,  # msgsnd
            188,  # msgrcv
            180,  # mq_open
            217,  # add_key
            218,  # request_key
            219,  # keyctl
            27,   # inotify_add_watch
            262,  # fanotify_init
            54,   # fchownat
            55,   # fchown
            5,    # setxattr
            6,    # lsetxattr
            7,    # fsetxattr
            14,   # removexattr
            15,   # lremovexattr
            16,   # fremovexattr
            463,  # setxattrat
            466,  # removexattrat
        ],
        # Allowed only on the process itself.
        "self_only": [
            129,  # kill
            131,  # tgkill
            261,  # prlimit64
        ],
        # Answered with success and not done, see IGNORED in the filter.
        "ignored": [
            52,   # fchmod
            53,   # fchmodat
            88,   # utimensat
            452,  # fchmodat2
        ],
    },
}

DEFAULT_FSIZE_BYTES = 256 * 1024 * 1024
DEFAULT_OOM_SCORE_ADJ = 500
MAX_OPEN_FILES = 512


def _load_libc() -> ctypes.CDLL:
    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    libc.prctl.restype = ctypes.c_int
    return libc


def _check(ret: int, what: str) -> int:
    if ret < 0:
        err = ctypes.get_errno()
        raise OSError(err, f"{what}: {os.strerror(err)}")
    return ret


def close_inherited_fds(libc: ctypes.CDLL) -> None:
    """Close every open file descriptor above stderr (fd > 2)."""
    ret = libc.syscall(
        ctypes.c_long(SYS_CLOSE_RANGE),
        ctypes.c_uint(3),
        ctypes.c_uint(0xFFFFFFFF),
        ctypes.c_uint(0),
    )
    if ret == 0:
        return
    try:
        fds = [int(name) for name in os.listdir("/proc/self/fd") if int(name) > 2]
        for fd in fds:
            try:
                os.close(fd)
            except OSError:
                pass
        return
    except OSError:
        pass
    soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    os.closerange(3, min(soft if soft > 0 else 1024, 65536))


def set_oom_score_adj(score: int) -> None:
    """Raise oom_score_adj so the OOM killer targets this sandbox before the server."""
    try:
        with open("/proc/self/oom_score_adj", "w", encoding="ascii") as fh:
            fh.write(str(score))
    except OSError:
        # Non-fatal if /proc is not mounted or kernel disallows writing.
        pass


def set_resource_limits(libc: ctypes.CDLL, fsize_bytes: int) -> None:
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    # Open files are counted against the disk limit, so keep them few.
    resource.setrlimit(resource.RLIMIT_NOFILE, (MAX_OPEN_FILES, MAX_OPEN_FILES))
    if fsize_bytes > 0:
        resource.setrlimit(resource.RLIMIT_FSIZE, (fsize_bytes, fsize_bytes))
    _check(
        libc.prctl(
            ctypes.c_int(PR_SET_DUMPABLE),
            ctypes.c_ulong(0),
            ctypes.c_ulong(0),
            ctypes.c_ulong(0),
            ctypes.c_ulong(0),
        ),
        "prctl(PR_SET_DUMPABLE, 0)",
    )


def get_landlock_abi(libc: ctypes.CDLL) -> int:
    abi = libc.syscall(
        ctypes.c_long(SYS_LANDLOCK_CREATE_RULESET),
        ctypes.c_void_p(0),
        ctypes.c_size_t(0),
        ctypes.c_uint32(LANDLOCK_CREATE_RULESET_VERSION),
    )
    if abi < 1:
        err = ctypes.get_errno()
        raise RuntimeError(
            f"Landlock is required but unavailable on this kernel "
            f"(errno={err}: {os.strerror(err)})"
        )
    return int(abi)


def build_landlock_ruleset(
    libc: ctypes.CDLL,
    ro_paths: list[str],
    rx_paths: list[str],
    rw_paths: list[str],
) -> tuple[int, int]:
    """Create and populate a Landlock ruleset; returns (ruleset_fd, abi)."""
    abi = get_landlock_abi(libc)

    handled_fs = (1 << 13) - 1
    if abi >= 2:
        handled_fs |= LANDLOCK_ACCESS_FS_REFER
    if abi >= 3:
        handled_fs |= LANDLOCK_ACCESS_FS_TRUNCATE
    if abi >= 5:
        handled_fs |= LANDLOCK_ACCESS_FS_IOCTL_DEV

    handled_net = (
        (LANDLOCK_ACCESS_NET_BIND_TCP | LANDLOCK_ACCESS_NET_CONNECT_TCP)
        if abi >= 4
        else 0
    )
    scoped = (
        (LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | LANDLOCK_SCOPE_SIGNAL)
        if abi >= 6
        else 0
    )

    if abi < 4:
        attr = struct.pack("=Q", handled_fs)
    elif abi < 6:
        attr = struct.pack("=QQ", handled_fs, handled_net)
    else:
        attr = struct.pack("=QQQ", handled_fs, handled_net, scoped)

    attr_buf = ctypes.create_string_buffer(attr)
    ruleset_fd = _check(
        libc.syscall(
            ctypes.c_long(SYS_LANDLOCK_CREATE_RULESET),
            ctypes.byref(attr_buf),
            ctypes.c_size_t(len(attr)),
            ctypes.c_uint32(0),
        ),
        "landlock_create_ruleset",
    )

    def add_path(path: str, rights: int) -> None:
        fd = os.open(path, os.O_PATH | os.O_CLOEXEC)
        try:
            st = os.fstat(fd)
            eff = rights
            if not stat.S_ISDIR(st.st_mode):
                eff &= LANDLOCK_FILE_RIGHTS
            eff &= handled_fs
            if eff == 0:
                return
            rule = struct.pack("=Qi", eff, fd)
            rule_buf = ctypes.create_string_buffer(rule)
            _check(
                libc.syscall(
                    ctypes.c_long(SYS_LANDLOCK_ADD_RULE),
                    ctypes.c_int(ruleset_fd),
                    ctypes.c_int(LANDLOCK_RULE_PATH_BENEATH),
                    ctypes.byref(rule_buf),
                    ctypes.c_uint32(0),
                ),
                f"landlock_add_rule({path})",
            )
        finally:
            os.close(fd)

    try:
        for p in ro_paths:
            add_path(p, RO_RIGHTS)
        for p in rx_paths:
            add_path(p, RX_RIGHTS)
        for p in rw_paths:
            add_path(p, RW_RIGHTS)
    except BaseException:
        os.close(ruleset_fd)
        raise

    return ruleset_fd, abi


def build_seccomp_bpf(machine: str) -> bytes:
    """Compile a seccomp-bpf program for x86_64 or aarch64."""
    cfg = ARCH_CONFIG.get(machine)
    if cfg is None:
        raise RuntimeError(f"Unsupported architecture for seccomp: {machine}")

    audit_arch: int = cfg["audit_arch"]  # type: ignore[assignment]
    block_x32: bool = cfg["block_x32"]  # type: ignore[assignment]
    nr_socket: int = cfg["socket"]  # type: ignore[assignment]
    nr_socketpair: int = cfg["socketpair"]  # type: ignore[assignment]
    denied: list[int] = cfg["denied"]  # type: ignore[assignment]
    self_only: list[int] = cfg["self_only"]  # type: ignore[assignment]
    ignored: list[int] = cfg["ignored"]  # type: ignore[assignment]

    # Symbolic instruction list: (op, jt_or_label, jf_or_label, k)
    ops: list[tuple[int, int | str, int | str, int]] = []
    labels: dict[str, int] = {}

    def label(name: str) -> None:
        labels[name] = len(ops)

    def emit(code: int, jt: int | str, jf: int | str, k: int) -> None:
        ops.append((code, jt, jf, k))

    # 1. Verify architecture matches native 64-bit ABI.
    emit(BPF_LD | BPF_W | BPF_ABS, 0, 0, 4)  # seccomp_data.arch
    emit(BPF_JMP | BPF_JEQ | BPF_K, 1, 0, audit_arch)
    emit(BPF_RET | BPF_K, 0, 0, SECCOMP_RET_KILL_PROCESS)

    # 2. Load syscall number and reject x32 ABI on x86_64.
    emit(BPF_LD | BPF_W | BPF_ABS, 0, 0, 0)  # seccomp_data.nr
    if block_x32:
        emit(BPF_JMP | BPF_JGE | BPF_K, 0, 1, X32_SYSCALL_BIT)
        emit(BPF_RET | BPF_K, 0, 0, SECCOMP_RET_KILL_PROCESS)

    # 3. Unconditionally deny dangerous syscalls.
    for nr in denied:
        emit(BPF_JMP | BPF_JEQ | BPF_K, "deny", 0, nr)

    # All sessions and the server share one uid, and Landlock does not cover modes
    # and times: without this, code could lock or age the files of other sessions.
    # An error would break shutil.copy, so the calls are ignored instead.
    for nr in ignored:
        emit(BPF_JMP | BPF_JEQ | BPF_K, "ignore", 0, nr)
    for nr in self_only:
        emit(BPF_JMP | BPF_JEQ | BPF_K, "check_self", 0, nr)

    # 4. Restrict socket() and socketpair() to AF_UNIX only.
    emit(BPF_JMP | BPF_JEQ | BPF_K, "check_af_unix", 0, nr_socket)
    emit(BPF_JMP | BPF_JEQ | BPF_K, "check_af_unix", 0, nr_socketpair)

    # 5. Default allow.
    emit(BPF_RET | BPF_K, 0, 0, SECCOMP_RET_ALLOW)

    # 6. Verify args[0] == AF_UNIX (both low and high 32-bit halves on LE 64-bit).
    label("check_af_unix")
    emit(BPF_LD | BPF_W | BPF_ABS, 0, 0, 16)  # args[0] low 32 bits
    emit(BPF_JMP | BPF_JEQ | BPF_K, 0, "deny", AF_UNIX)
    emit(BPF_LD | BPF_W | BPF_ABS, 0, 0, 20)  # args[0] high 32 bits
    emit(BPF_JMP | BPF_JEQ | BPF_K, "allow", "deny", 0)

    # exec keeps the pid, so it is known here. 0 also means the caller.
    label("check_self")
    emit(BPF_LD | BPF_W | BPF_ABS, 0, 0, 16)
    emit(BPF_JMP | BPF_JEQ | BPF_K, "allow", 0, 0)
    emit(BPF_JMP | BPF_JEQ | BPF_K, "allow", "deny", os.getpid())

    label("ignore")
    emit(BPF_RET | BPF_K, 0, 0, SECCOMP_RET_ERRNO)

    label("allow")
    emit(BPF_RET | BPF_K, 0, 0, SECCOMP_RET_ALLOW)

    label("deny")
    emit(BPF_RET | BPF_K, 0, 0, SECCOMP_RET_ERRNO | errno.EACCES)

    out = bytearray()
    for idx, (code, jt, jf, k) in enumerate(ops):
        jt_off = (labels[jt] - idx - 1) if isinstance(jt, str) else jt
        jf_off = (labels[jf] - idx - 1) if isinstance(jf, str) else jf
        if not (0 <= jt_off <= 255 and 0 <= jf_off <= 255):
            raise RuntimeError(f"BPF jump offset out of range at {idx}: {jt_off}, {jf_off}")
        out.extend(struct.pack("=HBBI", code, jt_off, jf_off, k))
    return bytes(out)


def apply_seccomp(libc: ctypes.CDLL) -> None:
    prog_bytes = build_seccomp_bpf(platform.machine())
    prog_buf = ctypes.create_string_buffer(prog_bytes)
    fprog = struct.pack("=H6xQ", len(prog_bytes) // 8, ctypes.addressof(prog_buf))
    fprog_buf = ctypes.create_string_buffer(fprog)
    _check(
        libc.prctl(
            ctypes.c_int(PR_SET_SECCOMP),
            ctypes.c_ulong(SECCOMP_MODE_FILTER),
            ctypes.byref(fprog_buf),
            ctypes.c_ulong(0),
            ctypes.c_ulong(0),
        ),
        "prctl(PR_SET_SECCOMP)",
    )


def apply_no_new_privs(libc: ctypes.CDLL) -> None:
    _check(
        libc.prctl(
            ctypes.c_int(PR_SET_NO_NEW_PRIVS),
            ctypes.c_ulong(1),
            ctypes.c_ulong(0),
            ctypes.c_ulong(0),
            ctypes.c_ulong(0),
        ),
        "prctl(PR_SET_NO_NEW_PRIVS)",
    )


def parse_args(argv: list[str]) -> tuple[list[str], list[str], list[str], int, int | None, list[str]]:
    ro: list[str] = []
    rx: list[str] = []
    rw: list[str] = []
    fsize = DEFAULT_FSIZE_BYTES
    oom_score_adj: int | None = DEFAULT_OOM_SCORE_ADJ

    i = 0
    n = len(argv)
    while i < n:
        arg = argv[i]
        if arg == "--":
            cmd = argv[i + 1 :]
            if not cmd:
                raise ValueError("Missing command after '--'")
            return ro, rx, rw, fsize, oom_score_adj, cmd
        if arg == "--ro" and i + 1 < n:
            ro.append(argv[i + 1])
            i += 2
        elif arg == "--rx" and i + 1 < n:
            rx.append(argv[i + 1])
            i += 2
        elif arg == "--rw" and i + 1 < n:
            rw.append(argv[i + 1])
            i += 2
        elif arg == "--fsize" and i + 1 < n:
            fsize = int(argv[i + 1])
            i += 2
        elif arg == "--oom-score-adj" and i + 1 < n:
            val = argv[i + 1]
            oom_score_adj = None if val.lower() == "none" else int(val)
            i += 2
        else:
            raise ValueError(f"Unknown or incomplete argument: {arg}")
    raise ValueError("Missing '--' separator before command")


def main(argv: list[str]) -> None:
    ro, rx, rw, fsize, oom_score_adj, cmd = parse_args(argv)
    libc = _load_libc()

    close_inherited_fds(libc)
    if oom_score_adj is not None:
        set_oom_score_adj(oom_score_adj)
    set_resource_limits(libc, fsize)

    ruleset_fd, _abi = build_landlock_ruleset(libc, ro, rx, rw)
    try:
        apply_no_new_privs(libc)
        apply_seccomp(libc)
        _check(
            libc.syscall(
                ctypes.c_long(SYS_LANDLOCK_RESTRICT_SELF),
                ctypes.c_int(ruleset_fd),
                ctypes.c_uint32(0),
            ),
            "landlock_restrict_self",
        )
    finally:
        os.close(ruleset_fd)

    os.execv(cmd[0], cmd)


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except Exception as exc:
        sys.stderr.write(f"jail.py: {exc}\n")
        sys.exit(126)
