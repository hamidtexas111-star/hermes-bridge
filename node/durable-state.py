#!/usr/bin/env python3
"""Archive every ordinary entry in the explicitly mounted application roots.
No host home, repository, secrets directory, or container OS is scanned.
"""
import contextlib, os, pathlib, shutil, sqlite3, stat, sys, tempfile, zipfile

FORMAT = 'hermes-durable-runtime-v1'
MAX_BYTES = 2 * 1024**3
MAX_ENTRIES = 100_000
ROOTS = ('profile', 'workspace')
MAGIC = b'SQLite format 3\x00'

def signature(p):
    s = p.lstat()
    return (s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns, s.st_mode)

def entries(root):
    result = {}
    def walk(p):
        for child in sorted(p.iterdir(), key=lambda x: x.name):
            if len(result) >= MAX_ENTRIES: raise ValueError('too many persistent entries')
            s = child.lstat()
            if stat.S_ISSOCK(s.st_mode): continue # runtime sockets, never durable data
            if not (stat.S_ISDIR(s.st_mode) or stat.S_ISREG(s.st_mode) or stat.S_ISLNK(s.st_mode)):
                raise ValueError('unsupported persistent entry type')
            result[child.relative_to(root).as_posix()] = child
            if stat.S_ISDIR(s.st_mode): walk(child)
    walk(root)
    return result

def info(name, mode):
    z = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
    z.create_system = 3
    z.external_attr = mode << 16
    z.compress_type = zipfile.ZIP_DEFLATED
    return z

def is_sqlite(p):
    if not stat.S_ISREG(p.lstat().st_mode): return False
    with p.open('rb') as f: return f.read(16) == MAGIC

def pack(archive, profile, workspace):
    total = 0
    roots = dict(zip(ROOTS, (profile, workspace)))
    with tempfile.TemporaryDirectory() as temp, zipfile.ZipFile(archive, 'x', compression=zipfile.ZIP_DEFLATED, compresslevel=4) as z:
        z.writestr(info('.format', stat.S_IFREG | 0o600), FORMAT)
        for label, root in roots.items():
            if not root.is_dir() or root.is_symlink(): raise ValueError('invalid root')
            paths = entries(root)
            dbs = {name for name,p in paths.items() if is_sqlite(p)}
            z.writestr(info(label+'/', stat.S_IFDIR | 0o700), b'')
            for name,p in paths.items():
                # WAL/SHM/journal are incorporated by the online SQLite backup API.
                if any(name.endswith(s) and name[:-len(s)] in dbs for s in ('-wal','-shm','-journal')): continue
                typ = p.lstat().st_mode
                arc = label+'/'+name
                if stat.S_ISDIR(typ):
                    z.writestr(info(arc+'/', stat.S_IFDIR | 0o700), b'')
                    continue
                if stat.S_ISLNK(typ):
                    target = os.readlink(p)
                    validate_link(arc, target)
                    z.writestr(info(arc, stat.S_IFLNK | 0o700), target.encode())
                    continue
                item = p
                if name in dbs:
                    item = pathlib.Path(temp)/'sqlite-copy'
                    item.unlink(missing_ok=True)
                    with contextlib.closing(sqlite3.connect(p.resolve().as_uri()+'?mode=ro', uri=True, timeout=10)) as src, contextlib.closing(sqlite3.connect(item)) as dst:
                        src.backup(dst, pages=256, sleep=0.05)
                        if dst.execute('PRAGMA quick_check').fetchall() != [('ok',)]: raise ValueError('SQLite integrity')
                before = signature(item)
                total += before[1]
                if total > MAX_BYTES: raise ValueError('persistent data exceeds uncompressed limit')
                mode = stat.S_IFREG | (0o700 if typ & 0o111 else 0o600)
                with item.open('rb') as f,z.open(info(arc, mode), 'w') as out: shutil.copyfileobj(f,out)
                if signature(item) != before: raise ValueError('persistent file changed while being read')
            # Detect additions/deletions/renames during the scan, ignoring SQLite transient files.
            later = entries(root)
            ignored = lambda n: any(n.endswith(s) and n[:-len(s)] in dbs for s in ('-wal','-shm','-journal'))
            if {n for n in later if not ignored(n)} != {n for n in paths if not ignored(n)}:
                raise ValueError('persistent directory changed while being read')

def validate_link(name, target):
    # Never dereference links during pack or unpack. Internal paths are relocatable.
    # Absolute links to the mounted container roots and base OS executables may be
    # recreated but are never followed by the extractor.
    if not target or '\x00' in target or len(target)>4096: raise ValueError('invalid symlink')
    if target.startswith('/'):
        if not any(target == p or target.startswith(p+'/') for p in ('/opt/data','/workspace','/usr/bin','/usr/local/bin','/bin','/opt/hermes-agent')):
            raise ValueError('unsupported absolute link')
        return
    parts = pathlib.PurePosixPath(name).parts[:-1]
    stack = list(parts)
    for x in pathlib.PurePosixPath(target).parts:
        if x=='..':
            if len(stack)<=1: raise ValueError('link escapes persistent root')
            stack.pop()
        elif x!='.': stack.append(x)

def unpack(archive, out):
    total=0
    seen=set()
    links=[]
    with zipfile.ZipFile(archive) as z:
        if len(z.infolist())>MAX_ENTRIES+3 or z.read('.format').decode()!=FORMAT: raise ValueError('runtime format')
        for item in z.infolist():
            name=item.filename
            if name=='.format': continue
            p=pathlib.PurePosixPath(name)
            normalized=p.as_posix()
            if p.is_absolute() or '..' in p.parts or '\\' in name or not p.parts or p.parts[0] not in ROOTS or normalized in seen:
                raise ValueError('invalid archive entry')
            seen.add(normalized)
            target=out.joinpath(*p.parts)
            mode=item.external_attr>>16
            if item.is_dir():
                if not stat.S_ISDIR(mode): raise ValueError('invalid directory')
                target.mkdir(parents=True,exist_ok=True,mode=0o700)
                continue
            if len(p.parts)<2: raise ValueError('invalid root entry')
            target.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
            if stat.S_ISLNK(mode):
                if item.file_size>4096: raise ValueError('oversized link')
                value=z.read(item).decode()
                validate_link(normalized,value)
                links.append((target,value))
                continue
            if not stat.S_ISREG(mode): raise ValueError('invalid file type')
            total+=item.file_size
            if total>MAX_BYTES: raise ValueError('persistent restore limit')
            with z.open(item) as f,target.open('xb') as dest: shutil.copyfileobj(f,dest)
            os.chmod(target,0o700 if mode&0o111 else 0o600)
            if is_sqlite(target):
                with contextlib.closing(sqlite3.connect(target.resolve().as_uri()+'?mode=ro',uri=True)) as db:
                    if db.execute('PRAGMA quick_check').fetchall()!=[('ok',)]: raise ValueError('SQLite integrity')
        for target,value in links: target.symlink_to(value)
    if not all((out/r).is_dir() and not (out/r).is_symlink() for r in ROOTS): raise ValueError('persistent roots missing')
    if not (out/'profile'/'config.yaml').is_file() or (out/'profile'/'config.yaml').is_symlink(): raise ValueError('profile config missing')

def main():
    mode,*args=sys.argv[1:]
    if mode=='pack' and len(args)==3:
        pack(*map(pathlib.Path,args))
    elif mode=='unpack' and len(args)==2:
        unpack(*map(pathlib.Path,args))
    else: raise ValueError('usage')
if __name__=='__main__':
    try: main()
    except Exception as e:
        # Do not print filesystem names or credential-bearing contents on a public CI log.
        print('Durable state operation failed:', type(e).__name__, file=sys.stderr)
        raise SystemExit(1)
